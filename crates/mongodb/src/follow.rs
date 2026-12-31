//! O change stream: lê os eventos das coleções do pipeline e monta passos.
//!
//! Um só change stream, do banco inteiro, mantém a ordem entre as coleções e tem uma posição só. O servidor filtra as
//! coleções, e a posição anda mesmo quando só as outras mudam.

use std::{
    collections::{BTreeMap, HashSet},
    sync::Arc,
    time::Duration,
};

use chrono::{DateTime, Utc};
use mongodb::{
    bson::{Document, RawDocument, RawDocumentBuf, doc},
    change_stream::ChangeStream,
    options::FullDocumentType,
};
use pipedeck_core::{
    Error, Op, Result,
    driver::{Reading, SourceContext, SourceEnd, SourceUnit, Tuning},
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc},
    task::JoinSet,
    time::{Instant, timeout, timeout_at},
};

use crate::{
    conn::Server,
    learn::{Learned, Observer, Row, check_keys},
    position::{Log, Reached, Start},
    problem::{explain, slow, within},
    source::{Herald, Stream, emit, replaced, unit},
    values::date,
};

const WHAT: &str = "seguir as mudanças";
/// O servidor espera este tempo por um evento antes de responder que não há nenhum.
const AWAIT: Duration = Duration::from_secs(1);
/// O maior silêncio do servidor. Ele responde pelo menos a cada [`AWAIT`].
const SILENCE: Duration = Duration::from_secs(90);
/// Quanto a abertura pode levar. O servidor lê o oplog do ponto pedido até achar um evento nosso ou chegar ao fim, e só
/// então responde. Com um prazo curto, cada tentativa recomeçaria do mesmo ponto até ele sair do oplog.
const OPENING: Duration = Duration::from_secs(15 * 60);
/// Sem nenhum evento nosso, a posição anda pelo menos neste ritmo. Uma posição parada sairia do oplog.
const IDLE: Duration = Duration::from_secs(10);
/// Memória dos eventos lidos que esperam a vez, em KiB.
const AHEAD: usize = 32 << 10;

enum Seen {
    Event(
        RawDocumentBuf,
        #[allow(dead_code, reason = "segura a memória até o evento sair de uso")] OwnedSemaphorePermit,
    ),
    /// Nada novo até este ponto.
    Quiet(Log),
}

/// O filtro que roda no servidor.
fn stages(names: &[&str]) -> [Document; 2] {
    [
        doc! { "$match": { "$or": [
            { "ns.coll": { "$in": names } },
            // Outra coleção pode tomar o nome de uma nossa. É assim que um `$out` termina.
            { "to.coll": { "$in": names } },
            { "operationType": { "$in": ["dropDatabase", "invalidate"] } },
        ] } },
        // A lista do que mudou não é usada, e poderia fazer o evento passar de 16 MB.
        doc! { "$unset": ["updateDescription", "lsid", "txnNumber"] },
    ]
}

pub async fn open(
    server: &Server,
    names: &[&str],
    from: Start,
    limit: Duration,
) -> Result<ChangeStream<RawDocumentBuf>> {
    let watch =
        server.db.watch().pipeline(stages(names)).full_document(FullDocumentType::UpdateLookup).max_await_time(AWAIT);
    let watch = match from {
        Start::Time(time) => watch.start_at_operation_time(time),
        Start::Token(token) => watch.resume_after(token),
    };
    Ok(within(limit, WHAT, watch.into_future()).await?.with_type())
}

/// Lê sem parar. Fica em uma tarefa própria porque desistir de um pedido no meio perderia os eventos da resposta.
async fn read(mut stream: ChangeStream<RawDocumentBuf>, out: &mpsc::Sender<Result<Seen>>) -> Result<()> {
    let room = Arc::new(Semaphore::new(AHEAD));
    loop {
        let next = timeout(SILENCE, stream.next_if_any()).await.map_err(|_| slow(SILENCE, WHAT))?;
        let seen = match next.map_err(|e| explain(&e, WHAT))? {
            Some(event) => {
                let size = (event.as_bytes().len() >> 10).clamp(1, AHEAD);
                let permit = room.clone().acquire_many_owned(size as u32).await;
                Seen::Event(event, permit.map_err(|_| Error::internal("a fila de eventos fechou"))?)
            }
            None => match stream.resume_token() {
                Some(token) => Seen::Quiet(Log::token(&token)?),
                None => continue,
            },
        };
        if out.send(Ok(seen)).await.is_err() {
            return Ok(());
        }
    }
}

/// O que um evento quer dizer.
enum Change {
    Row {
        name: String,
        row: Row,
    },
    /// A coleção deixou de ser a que o pipeline copiou.
    Gone(String),
    Other,
}

fn odd() -> Error {
    Error::internal("um evento do change stream veio com outra forma")
}

fn change(event: &RawDocument, streams: &[Stream]) -> Result<Change> {
    let kind = event.get_str("operationType").map_err(|_| odd())?;
    let place = |field| event.get_document(field).ok().and_then(|ns| ns.get_str("coll").ok());
    let ours = |name: Option<&str>| name.filter(|n| streams.iter().any(|s| s.found.name == *n)).map(str::to_owned);
    let name = ours(place("ns"));
    let op = match kind {
        "insert" => Op::Insert,
        "update" | "replace" => Op::Update,
        "delete" => Op::Delete,
        "drop" => return Ok(name.map_or(Change::Other, Change::Gone)),
        "rename" => return Ok(name.or_else(|| ours(place("to"))).map_or(Change::Other, Change::Gone)),
        "dropDatabase" | "invalidate" => {
            return Ok(streams.first().map_or(Change::Other, |s| Change::Gone(s.found.name.clone())));
        }
        _ => return Ok(Change::Other),
    };
    let Some(name) = name else { return Ok(Change::Other) };
    let key = event.get_document("documentKey").map_err(|_| odd())?;
    let (op, doc) = match event.get_document("fullDocument") {
        Ok(doc) if op != Op::Delete => (op, doc),
        // O documento saiu entre a mudança e a busca. A exclusão dele ainda vai chegar, e dizer agora dá no mesmo.
        _ if op != Op::Insert => (Op::Delete, key),
        _ => return Err(odd()),
    };
    Ok(Change::Row { name, row: Row { op, doc: doc.to_raw_document_buf() } })
}

/// A hora da mudança no banco.
fn moment(event: &RawDocument) -> Option<DateTime<Utc>> {
    event
        .get_datetime("wallTime")
        .ok()
        .and_then(|at| date(at.timestamp_millis()))
        .or_else(|| DateTime::from_timestamp(event.get_timestamp("clusterTime").ok()?.time.into(), 0))
}

struct Follow<'a> {
    streams: &'a [Stream],
    reached: Reached,
    herald: &'a Herald,
    /// Os objetos que já tiveram o aviso de repetição.
    told: HashSet<String>,
    document: bool,
    pending: BTreeMap<String, Vec<Row>>,
    /// Mantém a conta da memória até o passo ficar pronto.
    held: Vec<OwnedSemaphorePermit>,
    /// A soma de `held`, em KiB. Um evento pequeno conta mais do que os bytes dele.
    room: usize,
    rows: usize,
    bytes: usize,
    at: Option<DateTime<Utc>>,
    origin: String,
}

impl Follow<'_> {
    /// Sem chave, uma mudança feita enquanto a cópia lia entra ao lado do que a cópia trouxe.
    async fn overlap(&mut self, name: &str, op: Op, event: &RawDocument) -> Result<()> {
        if op == Op::Delete || self.told.contains(name) {
            return Ok(());
        }
        let stream = self.streams.iter().find(|s| s.found.name == name && s.keys.is_empty());
        let until = stream.and_then(|s| self.reached.collections.get(&*s.name)?.until);
        let (Some(until), Ok(time)) = (until, event.get_timestamp("clusterTime")) else { return Ok(()) };
        if (time.time, time.increment) <= until {
            self.herald.repeats(name).await?;
            self.told.insert(name.to_owned());
        }
        Ok(())
    }

    /// Fecha o passo com tudo o que chegou.
    async fn unit(&mut self) -> Result<SourceUnit> {
        let (at, origin) = (self.at.take(), std::mem::take(&mut self.origin));
        let mut work = Vec::new();
        for (name, rows) in std::mem::take(&mut self.pending) {
            let stream = self.streams.iter().find(|s| s.found.name == name).ok_or_else(odd)?;
            let copied = self.reached.collections.get_mut(&*stream.name).ok_or_else(odd)?;
            let learned = match &copied.learned {
                Some(learned) => learned.clone(),
                None => {
                    // A coleção estava vazia no começo. Os primeiros documentos dizem as colunas.
                    let mut observer = Observer::new(self.document, true);
                    for row in &rows {
                        if row.op == Op::Delete { observer.see_key(&row.doc) } else { observer.see(&row.doc) }
                    }
                    let full = rows.iter().any(|r| r.op != Op::Delete);
                    let learned = observer.guess();
                    if full {
                        check_keys(&stream.name, &stream.keys, &learned)?;
                        copied.learned = Some(learned.clone());
                    }
                    learned
                }
            };
            work.push((stream.name.clone(), learned, rows));
        }
        let decode = move |work: Vec<(Arc<str>, Learned, Vec<Row>)>| {
            work.into_iter().map(|(stream, learned, rows)| learned.decode(&stream, &rows, &origin, at)).collect()
        };
        let done: Result<Vec<_>> = tokio::task::spawn_blocking(move || decode(work))
            .await
            .map_err(|_| Error::internal("a leitura de um lote de eventos falhou"))?;
        let (mut batches, mut rejects) = (Vec::new(), Vec::new());
        for decoded in done? {
            rejects.extend(decoded.rejects);
            if !decoded.batch.is_empty() {
                batches.push(decoded.batch);
            }
        }
        let mut unit = unit(&self.reached, batches, Reading::Follow)?;
        unit.rejects = rejects;
        unit.bytes = std::mem::take(&mut self.bytes) as u64;
        unit.lag.at = at;
        self.rows = 0;
        self.held.clear();
        self.room = 0;
        Ok(unit)
    }
}

pub async fn run(
    server: &Server,
    streams: Vec<Stream>,
    reached: Reached,
    context: &mut SourceContext,
    tuning: Tuning,
    document: bool,
    herald: &Herald,
) -> Result<SourceEnd> {
    let names: Vec<&str> = streams.iter().map(|s| s.found.name.as_str()).collect();
    let from = reached.log.as_ref().ok_or_else(|| Error::internal("a leitura começou sem um ponto"))?.resume()?;
    let stream = open(server, &names, from, OPENING).await?;
    let (out, mut events) = mpsc::channel(1_024);
    // Ao sair de uso, para a leitura.
    let mut tasks = JoinSet::new();
    tasks.spawn(async move {
        if let Err(e) = read(stream, &out).await {
            _ = out.send(Err(e)).await;
        }
    });
    let mut follow = Follow {
        streams: &streams,
        reached,
        herald,
        told: HashSet::new(),
        document,
        pending: BTreeMap::new(),
        held: Vec::new(),
        room: 0,
        rows: 0,
        bytes: 0,
        at: None,
        origin: String::new(),
    };
    let mut sent = Instant::now();
    let mut due = None;
    loop {
        let limit = due.unwrap_or_else(|| Instant::now() + SILENCE * 2);
        let next = tokio::select! {
            () = context.cancel.cancelled() => return Ok(SourceEnd::Cancelled),
            next = timeout_at(limit, events.recv()) => next,
        };
        let mut gone = None;
        match next {
            // O prazo do passo acabou.
            Err(_) if due.is_some() => {}
            Err(_) => return Err(slow(SILENCE * 2, WHAT)),
            Ok(None) => return Err(Error::unavailable("A leitura das mudanças parou no meio.")),
            Ok(Some(Err(e))) => return Err(e),
            Ok(Some(Ok(Seen::Quiet(log)))) => {
                follow.reached.log = Some(log);
                if follow.rows == 0 && sent.elapsed() < IDLE {
                    continue;
                }
            }
            Ok(Some(Ok(Seen::Event(event, permit)))) => {
                match change(&event, &streams)? {
                    Change::Row { name, row } => {
                        follow.overlap(&name, row.op, &event).await?;
                        follow.rows += 1;
                        follow.bytes += event.as_bytes().len();
                        follow.room += permit.num_permits();
                        follow.held.push(permit);
                        follow.pending.entry(name).or_default().push(row);
                        follow.at = moment(&event).or(follow.at);
                        if let Ok(time) = event.get_timestamp("clusterTime") {
                            follow.origin = format!("oplog {}:{}", time.time, time.increment);
                        }
                    }
                    // A posição fica antes deste evento, para uma nova tentativa parar no mesmo lugar.
                    Change::Gone(name) => gone = Some(name),
                    Change::Other => {}
                }
                if gone.is_none() {
                    follow.reached.log = Some(Log::event(event.get_document("_id").map_err(|_| odd())?)?);
                    let full = follow.rows >= tuning.rows || follow.bytes >= tuning.bytes || follow.room >= AHEAD / 2;
                    if !full {
                        if follow.rows > 0 && due.is_none() {
                            due = Some(tuning.due(Instant::now(), sent));
                        }
                        continue;
                    }
                }
            }
        }
        due = None;
        if gone.is_none() || follow.rows > 0 {
            let unit = follow.unit().await?;
            if !emit(context, unit).await? {
                return Ok(SourceEnd::Cancelled);
            }
            // O motor pode ter demorado a ter lugar. O próximo passo junta o que chegou enquanto isso.
            sent = Instant::now();
        }
        if let Some(name) = gone {
            return Err(replaced(&name));
        }
    }
}

#[cfg(test)]
mod tests {
    use mongodb::{
        Client,
        bson::{DateTime as BsonDate, Timestamp},
        options::ClientOptions,
    };

    use super::*;
    use crate::{
        collections::{Found, Kind},
        values::tests::raw_doc,
    };

    async fn streams() -> Vec<Stream> {
        let options = ClientOptions::parse("mongodb://127.0.0.1:1").await.expect("endereço");
        let coll = Client::with_options(options).expect("cliente").database("loja").collection("pedidos");
        let found =
            Found { name: "pedidos".into(), kind: Kind::Plain, uuid: None, collation: false, capped: false, coll };
        vec![Stream { name: "pedidos".into(), found: Arc::new(found), keys: vec!["_id".into()] }]
    }

    fn event(kind: &str, coll: &str, rest: Document) -> RawDocumentBuf {
        let mut event =
            doc! { "operationType": kind, "ns": { "db": "loja", "coll": coll }, "documentKey": { "_id": 1 } };
        event.extend(rest);
        raw_doc(event)
    }

    #[tokio::test]
    async fn documento_que_sumiu_antes_da_busca_vira_exclusao() {
        let streams = streams().await;
        let read = |e: RawDocumentBuf| change(&e, &streams).expect("lê");
        let full = doc! { "fullDocument": { "_id": 1, "a": 2 } };
        let Change::Row { row, .. } = read(event("update", "pedidos", full.clone())) else { panic!("linha") };
        assert_eq!((row.op, row.doc.get_i32("a").ok()), (Op::Update, Some(2)));
        for gone in [event("update", "pedidos", doc! { "fullDocument": null }), event("delete", "pedidos", doc! {})] {
            let Change::Row { row, .. } = read(gone) else { panic!("linha") };
            assert_eq!((row.op, row.doc.get_i32("_id").ok()), (Op::Delete, Some(1)));
        }
        assert!(change(&event("insert", "pedidos", doc! {}), &streams).is_err(), "inserção sem documento");
    }

    #[tokio::test]
    async fn colecao_que_deixou_de_ser_a_mesma_para_a_leitura() {
        let streams = streams().await;
        let gone = |e: RawDocumentBuf| matches!(change(&e, &streams).expect("lê"), Change::Gone(_));
        let to = |coll: &str| doc! { "to": { "db": "loja", "coll": coll } };
        assert!(gone(event("drop", "pedidos", doc! {})));
        assert!(gone(event("rename", "pedidos", to("velhos"))));
        assert!(gone(event("rename", "tmp", to("pedidos"))), "outra coleção tomou o nome");
        assert!(gone(raw_doc(doc! { "operationType": "dropDatabase", "ns": { "db": "loja" } })));
        assert!(!gone(event("rename", "tmp", to("outra"))));
        assert!(!gone(event("drop", "outra", doc! {})));
    }

    #[test]
    fn hora_da_mudanca_vem_do_relogio_do_servidor() {
        let cluster = doc! { "clusterTime": Timestamp { time: 7, increment: 1 } };
        assert_eq!(moment(&raw_doc(cluster.clone())).map(|t| t.timestamp_millis()), Some(7_000));
        let mut both = cluster;
        both.insert("wallTime", BsonDate::from_millis(7_250));
        assert_eq!(moment(&raw_doc(both)).map(|t| t.timestamp_millis()), Some(7_250));
    }
}
