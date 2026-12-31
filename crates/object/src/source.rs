//! A leitura. Vários arquivos abrem ao mesmo tempo, e as linhas saem na ordem dos arquivos.

use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use chrono::DateTime;
use pipedeck_core::{
    ChangeBatch, Error, Result,
    driver::{Reading, Source, SourceContext, SourceEnd, SourceLag, SourcePlan, SourceReject, SourceUnit, Tuning},
    infer::Inferred,
    learn::{self, Cells, Learner},
    model::{Op, SyncMode},
};
use tokio::{sync::mpsc, time::Instant};

use crate::{
    conn::Store,
    folder::{Current, File, Reached, label, list},
    format::{Choice, Format},
    read::{Body, Event, Piece, start},
};

/// Quantos arquivos e quantas linhas de cada um dizem as colunas de uma pasta JSON.
const SAMPLED: (usize, usize) = (10, 200);

pub struct FileSource {
    store: Store,
    plan: SourcePlan,
    choice: Choice,
    readers: usize,
    interval: Duration,
}

pub fn number(
    options: &pipedeck_core::Config,
    name: &str,
    label: &str,
    default: u32,
    range: std::ops::RangeInclusive<u32>,
) -> Result<u32> {
    let Some(text) = options.get(name) else { return Ok(default) };
    text.parse().ok().filter(|n| range.contains(n)).ok_or_else(|| {
        Error::invalid(format!("O campo {label} precisa ser um número de {} a {}.", range.start(), range.end()))
    })
}

impl FileSource {
    pub fn new(store: Store, plan: SourcePlan) -> Result<Self> {
        Ok(Self {
            choice: Choice::new(&plan.options)?,
            readers: number(&plan.options, "readers", "Leituras em paralelo", 4, 1..=16)? as usize,
            interval: Duration::from_secs(number(&plan.options, "interval", "Intervalo", 60, 1..=86_400)?.into()),
            store,
            plan,
        })
    }
}

#[async_trait]
impl Source for FileSource {
    async fn run(self: Box<Self>, context: SourceContext) -> Result<SourceEnd> {
        let SourceContext { from, out, cancel, .. } = context;
        let mut reached = from.as_ref().map(Reached::read).transpose()?.unwrap_or_default();
        let closed = out.clone();
        tokio::select! {
            biased;
            () = cancel.cancelled() => return Ok(SourceEnd::Cancelled),
            same = reached.confirm(&self.store) => same?,
        }
        let reader = Reader::new(*self, reached, from.is_none(), out);
        // Largar o leitor fecha os canais, e cada arquivo aberto para sozinho.
        tokio::select! {
            biased;
            () = cancel.cancelled() => Ok(SourceEnd::Cancelled),
            () = closed.closed() => Ok(SourceEnd::Cancelled),
            end = reader.run() => end,
        }
    }
}

/// Uma linha JSON que espera as colunas.
type Waiting = (Arc<str>, u64, Op, Cells);

struct Job {
    folder: String,
    file: File,
    skip: u64,
}

struct Reader {
    source: FileSource,
    out: mpsc::Sender<SourceUnit>,
    first: bool,
    reached: Reached,
    names: BTreeMap<String, (Arc<str>, Vec<String>)>,
    waiting: BTreeMap<String, Vec<Waiting>>,
    batches: Vec<ChangeBatch>,
    rejects: Vec<SourceReject>,
    rows: usize,
    bytes: u64,
    /// A data do arquivo mais novo deste passo.
    newest: i64,
    since: Option<Instant>,
    /// Bytes dos arquivos que ainda faltam nesta volta.
    left: u64,
}

impl Reader {
    fn new(source: FileSource, mut reached: Reached, first: bool, out: mpsc::Sender<SourceUnit>) -> Self {
        let names: BTreeMap<_, _> = source
            .plan
            .streams
            .iter()
            .map(|s| (s.source.clone(), (s.source.as_str().into(), s.keys.clone())))
            .collect();
        reached.folders.retain(|name, _| names.contains_key(name));
        for name in names.keys() {
            reached.folders.entry(name.clone()).or_default();
        }
        Self {
            source,
            out,
            first,
            reached,
            names,
            waiting: BTreeMap::new(),
            batches: Vec::new(),
            rejects: Vec::new(),
            rows: 0,
            bytes: 0,
            newest: i64::MIN,
            since: None,
            left: 0,
        }
    }

    async fn run(mut self) -> Result<SourceEnd> {
        let batch = self.source.plan.mode == SyncMode::Batch;
        if batch && self.reached.folders.values().all(|f| f.copied) {
            return Ok(SourceEnd::Finished);
        }
        loop {
            let (jobs, more) = self.list(batch).await?;
            self.read(jobs).await?;
            if more {
                self.flush(Vec::new()).await?;
                continue;
            }
            let mut copied = Vec::new();
            for (name, folder) in &mut self.reached.folders {
                if !std::mem::replace(&mut folder.copied, true) {
                    copied.extend(self.names.get(name).map(|n| Arc::clone(&n.0)));
                }
            }
            if self.since.is_some() || !copied.is_empty() {
                self.flush(copied).await?;
            }
            if batch {
                return Ok(SourceEnd::Finished);
            }
            tokio::time::sleep(self.source.interval).await;
        }
    }

    /// Os arquivos que faltam em todas as pastas, do mais velho para o mais novo.
    async fn list(&mut self, batch: bool) -> Result<(Vec<Job>, bool)> {
        let store = &self.source.store;
        let lists =
            self.reached.folders.iter().map(async |(name, folder)| (name.clone(), list(store, name, folder).await));
        let lists = futures::future::join_all(lists).await;
        let (mut jobs, mut more) = (Vec::new(), false);
        for (name, listing) in lists {
            let listing = listing?;
            if batch && self.first && listing.total == 0 {
                // Um armazenamento não tem pastas: uma pasta com o nome errado é igual a uma vazia.
                return Err(Error::not_found(format!("A pasta {name} está vazia ou não existe."))
                    .with_fix("Confira o nome da pasta. Nomes que começam com _ ou . não são lidos."));
            }
            more |= listing.more;
            let Some(folder) = self.reached.folders.get_mut(&name) else { continue };
            // Se o arquivo pela metade mudou ou sumiu, ele não está na lista com o mesmo código, e recomeça do zero.
            let half = folder.current.take().filter(|c| listing.files.first().is_some_and(|f| f.id() == c.id));
            folder.current.clone_from(&half);
            for (at, file) in listing.files.into_iter().enumerate() {
                let skip = half.as_ref().filter(|_| at == 0).map_or(0, |c| c.lines);
                jobs.push(Job { folder: name.clone(), file, skip });
            }
        }
        self.first = false;
        // Estável: dentro de uma pasta, o arquivo pela metade continua na frente.
        jobs.sort_by_key(|j| if j.skip > 0 { i64::MIN } else { j.file.at });
        self.learn(&jobs).await;
        Ok((jobs, more))
    }

    /// Olha o começo de alguns arquivos JSON antes do primeiro lote. Sem isso, um campo que só aparece no segundo arquivo
    /// não viraria coluna.
    async fn learn(&mut self, jobs: &[Job]) {
        for (name, folder) in &mut self.reached.folders {
            if !folder.learned.inferred.is_empty() {
                continue;
            }
            let choice = self.source.choice;
            let json =
                |j: &&Job| j.folder == *name && choice.of(j.file.path.as_ref()).is_some_and(|f| f.0 == Format::Jsonl);
            let files: Vec<&File> = jobs.iter().filter(json).map(|j| &j.file).collect();
            let step = files.len().div_ceil(SAMPLED.0).max(1);
            let tuning = Tuning { rows: SAMPLED.1, bytes: 1 << 20, ..Tuning::default() };
            let heads = files.iter().step_by(step).map(async |file| {
                let mut events = start(&self.source.store, (*file).clone(), 0, choice, tuning);
                loop {
                    match events.recv().await {
                        Some(Ok(Event::Piece(Piece { body: Body::Cells(rows), .. }))) => return rows,
                        Some(Ok(Event::Changed(_))) => {}
                        // Se houver um erro, a leitura de verdade o encontra e o conta.
                        _ => return Vec::new(),
                    }
                }
            });
            let rows: Vec<Cells> = futures::future::join_all(heads).await.into_iter().flatten().map(|r| r.2).collect();
            let keys = self.names.get(name).map_or(&[][..], |n| &n.1);
            folder.learned.observe(rows.iter(), keys);
        }
    }

    async fn read(&mut self, jobs: Vec<Job>) -> Result<()> {
        self.left = jobs.iter().map(|j| j.file.size).sum();
        let tuning = self.source.plan.tuning;
        let mut waiting = VecDeque::from(jobs);
        let mut open: VecDeque<(Job, mpsc::Receiver<Result<Event>>)> = VecDeque::new();
        loop {
            while open.len() < self.source.readers
                && let Some(job) = waiting.pop_front()
            {
                let events = start(&self.source.store, job.file.clone(), job.skip, self.source.choice, tuning);
                open.push_back((job, events));
            }
            let Some((job, events)) = open.front_mut() else { return Ok(()) };
            let event = match self.since {
                Some(since) => match tokio::time::timeout_at(since + tuning.wait, events.recv()).await {
                    Ok(event) => event,
                    Err(_) => {
                        self.flush(Vec::new()).await?;
                        continue;
                    }
                },
                None => events.recv().await,
            };
            let event = event.ok_or_else(|| Error::internal("a leitura de um arquivo parou sem avisar"))??;
            let done = match event {
                Event::Piece(piece) => {
                    let (folder, file) = (job.folder.clone(), job.file.clone());
                    self.take(&folder, &file, piece).await?;
                    false
                }
                Event::Changed(file) => {
                    tracing::info!(path = %file.path, "o arquivo mudou depois da lista e recomeça");
                    job.file = file;
                    if let Some(folder) = self.reached.folders.get_mut(&job.folder) {
                        folder.current = None;
                    }
                    false
                }
                Event::Gone => {
                    tracing::warn!(path = %job.file.path, "o arquivo saiu da pasta antes da leitura");
                    if let Some(folder) = self.reached.folders.get_mut(&job.folder) {
                        folder.current = None;
                    }
                    true
                }
                Event::End => {
                    if let Some(folder) = self.reached.folders.get_mut(&job.folder) {
                        folder.finish(&job.file);
                    }
                    self.since.get_or_insert_with(Instant::now);
                    true
                }
            };
            if done {
                self.left = self.left.saturating_sub(job.file.size);
                open.pop_front();
            }
            if self.rows >= tuning.rows || self.bytes >= tuning.bytes as u64 {
                self.flush(Vec::new()).await?;
            }
        }
    }

    async fn take(&mut self, folder: &str, file: &File, piece: Piece) -> Result<()> {
        let path = label(&file.path);
        self.since.get_or_insert_with(Instant::now);
        self.rows += piece.rows();
        self.bytes += piece.bytes;
        self.newest = self.newest.max(file.at);
        if let Some(folder) = self.reached.folders.get_mut(folder) {
            folder.current = Some(Current { path: file.path.to_string(), id: file.id(), lines: piece.lines });
        }
        let Some((stream, _)) = self.names.get(folder) else { return Ok(()) };
        let stream = Arc::clone(stream);
        self.rejects.extend(piece.broken.into_iter().map(|b| SourceReject {
            stream: Arc::clone(&stream),
            op: b.op,
            record: b.record,
            reason: b.reason,
            origin: format!("{path}, linha {}", b.line),
        }));
        match piece.body {
            Body::Cells(rows) => {
                let rows = rows.into_iter().map(|(line, op, cells)| (Arc::clone(&path), line, op, cells));
                self.waiting.entry(folder.to_owned()).or_default().extend(rows);
            }
            Body::Columns(rows, ops) => {
                // Uma pasta pode misturar formatos, e a ordem dos arquivos vale para todos.
                self.settle(folder).await?;
                if rows.num_rows() > 0 {
                    let mut batch = ChangeBatch::new(stream, rows, ops, path)?;
                    batch.at = DateTime::from_timestamp_millis(file.at);
                    self.batches.push(batch);
                }
            }
        }
        Ok(())
    }

    /// Monta as linhas JSON que esperavam. Um passo cheio custa CPU demais para a thread que atende todo mundo.
    async fn settle(&mut self, folder: &str) -> Result<()> {
        let rows = self.waiting.remove(folder).unwrap_or_default();
        let (Some(state), Some((stream, keys))) = (self.reached.folders.get_mut(folder), self.names.get(folder)) else {
            return Ok(());
        };
        let (Some(first), Some(last)) = (rows.first(), rows.last()) else { return Ok(()) };
        let origin: Arc<str> =
            if first.0 == last.0 { Arc::clone(&first.0) } else { format!("{} a {}", first.0, last.0).into() };
        let (mut learned, stream, keys) = (state.learned.clone(), Arc::clone(stream), keys.clone());
        let work = move || -> Result<_> {
            learned.observe(rows.iter().map(|r| &r.3), &keys);
            let (batch, rejects) = json_batch(&learned.inferred, &stream, origin, &rows)?;
            Ok((learned, batch, rejects))
        };
        let (learned, batch, rejects) = pipedeck_core::blocking("a leitura de linhas JSON", work).await?;
        state.learned = learned;
        self.batches.extend(batch.map(|mut batch| {
            batch.at = DateTime::from_timestamp_millis(self.newest);
            batch
        }));
        self.rejects.extend(rejects);
        Ok(())
    }

    async fn flush(&mut self, copied: Vec<Arc<str>>) -> Result<()> {
        for folder in self.waiting.keys().cloned().collect::<Vec<_>>() {
            self.settle(&folder).await?;
        }
        let copying = !copied.is_empty() || self.reached.folders.values().any(|f| !f.copied);
        let unit = SourceUnit {
            batches: std::mem::take(&mut self.batches),
            rejects: std::mem::take(&mut self.rejects),
            position: self.reached.write()?,
            bytes: std::mem::take(&mut self.bytes),
            reading: if copying { Reading::Copy } else { Reading::Follow },
            copied,
            lag: SourceLag { rows: None, bytes: Some(self.left), at: DateTime::from_timestamp_millis(self.newest) },
        };
        (self.rows, self.since, self.newest) = (0, None, i64::MIN);
        // Um canal fechado é um pedido para parar, e quem chamou já o observa.
        _ = self.out.send(unit).await;
        Ok(())
    }
}

/// Linhas JSON em colunas, e as que não couberam.
fn json_batch(
    inferred: &Inferred,
    stream: &Arc<str>,
    origin: Arc<str>,
    rows: &[Waiting],
) -> Result<(Option<ChangeBatch>, Vec<SourceReject>)> {
    let decoded = inferred.decode_cells(rows.iter().map(|r| Ok(r.3.clone())))?;
    let rejects = decoded.rejects.into_iter().map(|r| {
        let (path, line, op, cells) = &rows[r.row];
        SourceReject {
            stream: Arc::clone(stream),
            op: *op,
            record: learn::record(cells),
            reason: format!("Linha {line}: {}", r.reason),
            origin: format!("{path}, linha {line}"),
        }
    });
    let ops = decoded.kept.iter().map(|k| rows[*k].2 as u8).collect();
    let batch = if decoded.kept.is_empty() {
        None
    } else {
        Some(ChangeBatch::new(Arc::clone(stream), decoded.batch, ops, origin)?)
    };
    Ok((batch, rejects.collect()))
}

/// Um pedaço de um arquivo como lote, com as colunas que ele mesmo mostra, e quantas linhas não couberam nelas. Serve
/// para a prévia e para a verificação.
pub fn one_piece(
    stream: &Arc<str>,
    path: Arc<str>,
    body: Body,
    learned: &mut Learner,
) -> Result<(Option<ChangeBatch>, usize)> {
    match body {
        Body::Columns(rows, ops) => Ok((Some(ChangeBatch::new(Arc::clone(stream), rows, ops, path)?), 0)),
        Body::Cells(rows) => {
            let rows: Vec<Waiting> =
                rows.into_iter().map(|(line, op, cells)| (Arc::clone(&path), line, op, cells)).collect();
            learned.observe(rows.iter().map(|r| &r.3), &[]);
            let (batch, rejects) = json_batch(&learned.inferred, stream, path, &rows)?;
            Ok((batch, rejects.len()))
        }
    }
}
