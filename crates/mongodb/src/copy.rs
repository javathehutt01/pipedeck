//! A cópia do que já existe: várias leituras seguem faixas de `_id`, e as faixas saem em ordem.
//!
//! As faixas usam `min` e `max` do índice, e não `$gt`: uma comparação só acha valores do mesmo tipo, e o `_id` pode ter
//! vários.

use std::{collections::VecDeque, sync::Arc, time::Duration};

use mongodb::{
    SessionCursor,
    bson::{Bson, Document, RawDocumentBuf, Timestamp, doc},
    options::{Hint, ReadConcern},
};
use pipedeck_core::{Error, ErrorKind, Op, Result, driver::Tuning};
use tokio::{
    sync::mpsc,
    task::JoinSet,
    time::{sleep, timeout},
};

use crate::{
    collections::{Found, Kind},
    conn::Server,
    learn::{Decoded, Learned, Row, SAMPLE, learn},
    position::Key,
    problem::{QUICK, explain, slow, within},
};

/// O maior silêncio de uma leitura.
const SILENCE: Duration = Duration::from_secs(5 * 60);
/// Documentos por faixa. Uma coleção enorme tem faixas maiores, para a lista não crescer sem fim.
const RANGE: u64 = 50_000;
const MAX_RANGES: u64 = 512;
/// Sorteios por faixa. Mais sorteios deixam as faixas mais iguais.
const DRAWS: u64 = 20;
/// Lotes prontos que cada faixa guarda enquanto espera a vez.
const READY: usize = 2;
/// Tentativas seguidas sem nenhum documento novo.
const TRIES: u32 = 5;

/// Uma coleção para copiar.
#[derive(Clone)]
pub struct Work {
    pub stream: Arc<str>,
    pub found: Arc<Found>,
    pub keys: Vec<String>,
    /// Vazio: ainda precisa da amostra.
    pub learned: Option<Learned>,
    pub after: Option<Key>,
}

pub struct Piece {
    pub decoded: Decoded,
    pub bytes: u64,
    /// O último `_id` deste pedaço. Vazio quando a cópia não pode continuar do meio.
    pub after: Option<Key>,
}

/// Uma faixa, na ordem em que ela precisa sair.
pub struct Stretch {
    pub stream: Arc<str>,
    /// Vazio só quando a coleção está vazia.
    pub learned: Option<Learned>,
    /// `None` marca o fim da faixa. Um canal que fecha sem ele é uma leitura que parou no meio.
    pub pieces: mpsc::Receiver<Result<Option<Piece>>>,
    /// A última faixa da coleção.
    pub last: bool,
}

struct Job {
    stream: Arc<str>,
    found: Arc<Found>,
    learned: Arc<Learned>,
    low: Low,
    high: Option<Document>,
    last: bool,
}

/// De onde uma leitura começa. O `min` do índice inclui o próprio valor.
#[derive(Clone)]
enum Low {
    Start,
    From(Document),
    After(Key),
}

pub struct Copy {
    server: Server,
    document: bool,
    /// As leituras veem pelo menos tudo o que o banco confirmou até esta hora.
    since: Option<Timestamp>,
    readers: usize,
    tuning: Tuning,
    work: VecDeque<Work>,
    jobs: VecDeque<Job>,
    open: VecDeque<Stretch>,
    // Ao sair de uso, para todas as leituras.
    tasks: JoinSet<()>,
}

impl Copy {
    pub fn new(
        server: Server,
        work: Vec<Work>,
        document: bool,
        since: Option<Timestamp>,
        readers: usize,
        tuning: Tuning,
    ) -> Self {
        let (jobs, open, tasks) = (VecDeque::new(), VecDeque::new(), JoinSet::new());
        Self { server, document, since, readers, tuning, work: work.into(), jobs, open, tasks }
    }

    /// A próxima faixa, em ordem. `None`: tudo foi copiado. Enquanto ela sai, as seguintes já estão sendo lidas.
    pub async fn next(&mut self) -> Result<Option<Stretch>> {
        while self.tasks.try_join_next().is_some() {}
        while self.open.len() < self.readers {
            if self.jobs.is_empty() {
                let Some(work) = self.work.pop_front() else { break };
                self.plan(work).await?;
                continue;
            }
            let Some(job) = self.jobs.pop_front() else { break };
            let (out, pieces) = mpsc::channel(READY);
            self.open.push_back(Stretch {
                stream: job.stream.clone(),
                learned: Some(job.learned.as_ref().clone()),
                pieces,
                last: job.last,
            });
            let (server, tuning, since) = (self.server.clone(), self.tuning, self.since);
            self.tasks.spawn(async move {
                let end = read(&server, job, since, tuning, &out).await.map(|()| None);
                // Quem pediu a cópia pode ter desistido.
                _ = out.send(end).await;
            });
        }
        Ok(self.open.pop_front())
    }

    /// Lê a amostra e divide a coleção.
    async fn plan(&mut self, work: Work) -> Result<()> {
        let Work { stream, found, keys, learned, after } = work;
        let learned = match learned {
            Some(learned) => Some(learned),
            None => learn(&found, self.document, SAMPLE, &keys).await?,
        };
        let Some(learned) = learned else {
            // Vazia: uma faixa que já terminou.
            let (out, pieces) = mpsc::channel(1);
            _ = out.send(Ok(None)).await;
            self.open.push_back(Stretch { stream, learned: None, pieces, last: true });
            return Ok(());
        };
        let learned = Arc::new(learned);
        let cuts = if self.readers > 1 { cuts(&found, after.as_ref()).await? } else { Vec::new() };
        let mut low = after.map_or(Low::Start, Low::After);
        let mut highs: Vec<Option<Document>> = cuts.into_iter().map(Some).collect();
        highs.push(None);
        for high in highs {
            let next = high.clone().map_or(Low::Start, Low::From);
            let last = high.is_none();
            let (stream, found, learned) = (stream.clone(), found.clone(), learned.clone());
            self.jobs.push_back(Job { stream, found, learned, low, high, last });
            low = next;
        }
        Ok(())
    }
}

/// Os valores de `_id` onde uma coleção é cortada, em ordem.
async fn cuts(found: &Found, after: Option<&Key>) -> Result<Vec<Document>> {
    if !found.seekable() {
        return Ok(Vec::new());
    }
    let ranges = (found.count().await? / RANGE).min(MAX_RANGES);
    if ranges < 2 {
        return Ok(Vec::new());
    }
    let what = format!("dividir {} em faixas", found.name);
    let size = i64::try_from(ranges * DRAWS).unwrap_or(i64::MAX);
    let mut stages = vec![doc! { "$sample": { "size": size } }, doc! { "$project": { "_id": 1 } }];
    if let Some(after) = after {
        // `$expr` compara valores de tipos diferentes, e um `$gt` comum não.
        let id = after.document()?.remove("_id").unwrap_or(Bson::Null);
        stages.push(doc! { "$match": { "$expr": { "$gt": ["$_id", { "$literal": id }] } } });
    }
    stages.push(doc! { "$sort": { "_id": 1 } });
    let read = async {
        let mut cursor = found.coll.aggregate(stages).allow_disk_use(true).await?;
        let mut drawn: Vec<Document> = Vec::new();
        while cursor.advance().await? {
            drawn.push(cursor.deserialize_current()?);
        }
        Ok(drawn)
    };
    let drawn = within(SILENCE, &what, read).await?;
    let mut cuts: Vec<Document> = drawn.into_iter().skip(DRAWS as usize).step_by(DRAWS as usize).collect();
    cuts.dedup();
    Ok(cuts)
}

/// Lê uma faixa inteira. Uma leitura que cai continua depois do último documento que passou.
async fn read(
    server: &Server,
    mut job: Job,
    since: Option<Timestamp>,
    tuning: Tuning,
    out: &mpsc::Sender<Result<Option<Piece>>>,
) -> Result<()> {
    let mut tries = 0;
    let mut pause = Duration::from_millis(200);
    loop {
        let mut moved = false;
        let error = match scan(server, &mut job, since, tuning, out, &mut moved).await {
            Ok(()) => return Ok(()),
            Err(e) => e,
        };
        if moved {
            (tries, pause) = (0, Duration::from_millis(200));
        }
        tries += 1;
        if error.kind != ErrorKind::Unavailable || !job.found.seekable() || tries >= TRIES {
            return Err(error);
        }
        tracing::warn!(collection = %job.found.name, error = %error, "a cópia continua de onde a leitura caiu");
        sleep(pause).await;
        pause = (pause * 2).min(Duration::from_secs(5));
    }
}

async fn scan(
    server: &Server,
    job: &mut Job,
    since: Option<Timestamp>,
    tuning: Tuning,
    out: &mpsc::Sender<Result<Option<Piece>>>,
    moved: &mut bool,
) -> Result<()> {
    let what = format!("copiar {}", job.found.name);
    let mut session = within(QUICK, &what, server.client.start_session().into_future()).await?;
    if let Some(since) = since {
        // Sem isto, a leitura em um nó atrasado perderia o que foi gravado logo antes do ponto do change stream.
        session.advance_operation_time(since);
    }
    let mut find = job.found.coll.find(Document::new());
    if job.found.kind != Kind::View {
        find = find.read_concern(ReadConcern::majority());
    }
    let mut skip = None;
    if job.found.seekable() {
        find = find.hint(Hint::Keys(doc! { "_id": 1 })).sort(doc! { "_id": 1 });
        match &job.low {
            Low::Start => {}
            Low::From(low) => find = find.min(low.clone()),
            Low::After(key) => {
                find = find.min(key.document()?);
                skip = Some(key.clone());
            }
        }
        if let Some(high) = &job.high {
            find = find.max(high.clone());
        }
    }
    let mut cursor: SessionCursor<RawDocumentBuf> =
        within(SILENCE, &what, find.session(&mut session).into_future()).await?;
    let mut rows: Vec<Row> = Vec::new();
    let mut bytes = 0;
    loop {
        let more = timeout(SILENCE, cursor.advance(&mut session)).await.map_err(|_| slow(SILENCE, &what))?;
        let more = more.map_err(|e| explain(&e, &what))?;
        if more {
            let doc = cursor.current();
            if let Some(skip) = skip.take()
                && Key::of(doc).as_ref() == Some(&skip)
            {
                continue;
            }
            bytes += doc.as_bytes().len();
            rows.push(Row { op: Op::Insert, doc: doc.to_raw_document_buf() });
        }
        if !rows.is_empty() && (!more || rows.len() >= tuning.rows || bytes >= tuning.bytes) {
            let after = rows.last().and_then(|r| Key::of(&r.doc)).filter(|_| job.found.seekable());
            let decoded =
                decode(job.learned.clone(), job.stream.clone(), std::mem::take(&mut rows), &job.found.name).await?;
            let piece = Piece { decoded, bytes: std::mem::take(&mut bytes) as u64, after: after.clone() };
            if out.send(Ok(Some(piece))).await.is_err() {
                // Ninguém espera mais por esta faixa: a cópia inteira parou.
                return Ok(());
            }
            *moved = true;
            if let Some(after) = after {
                job.low = Low::After(after);
            }
        }
        if !more {
            return Ok(());
        }
    }
}

async fn decode(learned: Arc<Learned>, stream: Arc<str>, rows: Vec<Row>, name: &str) -> Result<Decoded> {
    let origin = format!("cópia de {name}");
    let work = tokio::task::spawn_blocking(move || learned.decode(&stream, &rows, &origin, None));
    work.await.map_err(|_| Error::internal("a leitura de um lote de documentos falhou"))?
}
