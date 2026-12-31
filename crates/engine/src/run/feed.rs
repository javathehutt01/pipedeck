//! Da leitura até os passos prontos para gravar, em ordem.
//!
//! ```text
//! origem ──► despacho ──► etapas em paralelo ──► deduplicação, em ordem ──► gravação
//!               ▲                                                              │
//!               └───────────────────────── reenvios ◄──────────────────────────┘
//! ```
//!
//! Todo canal tem limite: quando o destino é lento, a origem espera.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, Instant},
};

use arrow::datatypes::{FieldRef, Schema, SchemaRef};
use pipedeck_core::{
    ChangeBatch, Config, Error, ErrorKind, Position, Result,
    change::NATIVE_TYPE,
    driver::{Driver, Reading, Source, SourceContext, SourceEnd, SourceLag, SourceUnit},
    json::decode_rows,
    model::StreamSpec,
    state::Replay,
};
use tokio::{
    sync::{mpsc, watch},
    task::{JoinError, JoinHandle, spawn_blocking},
};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use tracing::Instrument;

use super::{
    limits::Throttle,
    unit::{Piece, Undelivered, Unit},
};
use crate::{
    dedup::{Memory, marks},
    keys::{canonical, hash_rows, short},
    steps::{Program, frame::Paths},
};

/// Quantas linhas a amostra traz para descobrir as colunas de um reenvio.
const SAMPLE: usize = 100;
const SAMPLE_DEADLINE: Duration = Duration::from_secs(30);

pub struct Stream {
    pub spec: StreamSpec,
    pub program: Program,
}

/// O que as tarefas de uma execução dividem.
pub struct Shared {
    pub streams: Vec<Stream>,
    pub load: i64,
    pub memory: Mutex<Memory>,
    pub undelivered: Mutex<Undelivered>,
    /// Por objeto, os campos de documento que os lotes já resolvidos mostraram.
    pub paths: Mutex<Vec<Arc<Paths>>>,
    pub source: Arc<dyn Driver>,
    pub source_config: Config,
    pub source_options: Config,
}

impl Shared {
    fn paths(&self, stream: usize) -> Arc<Paths> {
        self.paths.lock().unwrap_or_else(PoisonError::into_inner)[stream].clone()
    }
    pub fn index(&self, name: &str) -> Option<usize> {
        self.streams.iter().position(|s| s.spec.source == name)
    }
}

pub enum Item {
    Unit(Box<Unit>),
    /// Um reenvio que não chegou às etapas. Sem motivo: a origem não respondeu, e ele fica para depois.
    LostReplay {
        id: String,
        reason: Option<String>,
    },
    /// A leitura terminou ou falhou. Depois de uma falha não vem mais nada.
    End(Result<SourceEnd>),
}

enum Pending {
    Work { replay: Option<String>, work: JoinHandle<Result<Unit>> },
    Other(Item),
}

/// Um pânico em uma tarefa vira erro deste pipeline. A mensagem do pânico pode citar um dado e não vai para a tela.
pub fn defect(error: &JoinError) -> Error {
    tracing::error!(panic = error.is_panic(), "uma tarefa do motor não terminou");
    Error::internal("Houve um defeito no Pipedeck ou no conector, e o pipeline parou.")
        .with_fix("Veja o log deste horário e abra um relato com ele.")
}

/// De onde a leitura começa e quem manda nela.
pub struct Start {
    pub from: Option<Position>,
    pub acked: watch::Receiver<Option<Position>>,
    pub cancel: CancellationToken,
    /// Colunas que a máscara cobriu em outra execução, com o objeto.
    pub masked: HashSet<(usize, String)>,
}

pub struct Feed {
    pub items: mpsc::Receiver<Item>,
    pub replays: mpsc::Sender<Replay>,
    stop: CancellationToken,
    source: AbortOnDropHandle<()>,
    _tasks: [AbortOnDropHandle<()>; 2],
}

impl Feed {
    pub fn start(shared: Arc<Shared>, source: Box<dyn Source>, start: Start, read: Throttle, parallel: usize) -> Self {
        let stop = start.cancel.child_token();
        let (out, units) = mpsc::channel(2);
        let context = SourceContext { from: start.from, out, acked: start.acked, cancel: stop.clone() };
        let (end_tx, end) = tokio::sync::oneshot::channel();
        let span = tracing::Span::current();
        let source = AbortOnDropHandle::new(tokio::spawn(
            async move {
                // Uma tarefa própria, para um pânico do conector virar um erro em ordem.
                let work = AbortOnDropHandle::new(tokio::spawn(source.run(context).in_current_span()));
                _ = end_tx.send(work.await.unwrap_or_else(|e| Err(defect(&e))));
            }
            .instrument(span.clone()),
        ));
        let (pending_tx, pending) = mpsc::channel(parallel);
        let (items_tx, items) = mpsc::channel(2);
        let (replays, replays_rx) = mpsc::channel(1);
        let dispatch = Dispatch { shared: shared.clone(), ticket: 0, schemas: HashMap::new(), read, out: pending_tx };
        let dispatch = dispatch.run(units, end, replays_rx);
        let resolve = Resolve { shared, masked: start.masked }.run(pending, items_tx);
        let _tasks = [
            AbortOnDropHandle::new(tokio::spawn(dispatch.instrument(span.clone()))),
            AbortOnDropHandle::new(tokio::spawn(resolve.instrument(span))),
        ];
        Self { items, replays, stop, source, _tasks }
    }

    /// Pede para a origem parar e espera ela fechar as conexões dela.
    pub async fn close(self, limit: Duration) {
        let Self { items, stop, source, _tasks, .. } = self;
        stop.cancel();
        drop((items, _tasks));
        if tokio::time::timeout(limit, source).await.is_err() {
            tracing::warn!("a origem não parou no prazo e foi interrompida");
        }
    }
}

/// Junta as colunas de dois lotes. O tipo mais novo ganha.
fn union(old: Option<&SchemaRef>, new: &SchemaRef) -> SchemaRef {
    let Some(old) = old else { return new.clone() };
    if Arc::ptr_eq(old, new) || old.fields().iter().eq(new.fields()) {
        return old.clone();
    }
    let kept = old.fields().iter().map(|f| new.fields().iter().find(|n| n.name() == f.name()).unwrap_or(f));
    let added = new.fields().iter().filter(|n| old.fields().iter().all(|f| f.name() != n.name()));
    let fields: Vec<FieldRef> = kept.chain(added).cloned().collect();
    Arc::new(Schema::new(fields))
}

struct Dispatch {
    shared: Arc<Shared>,
    ticket: u64,
    /// As colunas que cada objeto já mostrou, para remontar um reenvio com os tipos certos.
    schemas: HashMap<usize, SchemaRef>,
    read: Throttle,
    out: mpsc::Sender<Pending>,
}

impl Dispatch {
    async fn run(
        mut self,
        mut units: mpsc::Receiver<SourceUnit>,
        end: tokio::sync::oneshot::Receiver<Result<SourceEnd>>,
        mut replays: mpsc::Receiver<Replay>,
    ) {
        let mut end = Some(end);
        loop {
            let pending = tokio::select! {
                Some(replay) = replays.recv() => self.replay(replay).await,
                unit = units.recv(), if end.is_some() => match (unit, end.take()) {
                    (Some(unit), still) => {
                        end = still;
                        self.read.pay(unit.bytes).await;
                        self.meet(&unit).await;
                        self.unit(unit)
                    }
                    (None, Some(end)) => {
                        let gone = || Err(Error::internal("a leitura parou sem dizer por quê"));
                        Pending::Other(Item::End(end.await.unwrap_or_else(|_| gone())))
                    }
                    (None, None) => return,
                },
                else => return,
            };
            if self.out.send(pending).await.is_err() {
                return;
            }
        }
    }

    fn start(&mut self, unit: SourceUnit, replay: Option<String>) -> Pending {
        self.ticket += 1;
        let (shared, ticket, id) = (self.shared.clone(), self.ticket, replay.clone());
        let span = tracing::Span::current();
        let streams = unit.rejects.iter().filter_map(|r| self.shared.index(&r.stream));
        let schemas = streams.filter_map(|i| Some((i, self.schemas.get(&i)?.clone()))).collect();
        let work = spawn_blocking(move || span.in_scope(|| transform(&shared, unit, &schemas, ticket, id)));
        Pending::Work { replay, work }
    }

    fn unit(&mut self, unit: SourceUnit) -> Pending {
        for batch in &unit.batches {
            if let Some(i) = self.shared.index(&batch.stream) {
                let known = union(self.schemas.get(&i), &batch.schema());
                self.schemas.insert(i, known);
            }
        }
        let at = unit.lag.at.or_else(|| unit.batches.iter().filter_map(|b| b.at).min());
        let pending = self.start(unit, None);
        if let Some(at) = at {
            self.shared.undelivered.lock().unwrap_or_else(PoisonError::into_inner).read(self.ticket, at);
        }
        pending
    }

    /// Um recusado da origem pode chegar antes de qualquer lote do objeto. Sem as colunas, a chave dele não teria código,
    /// e um reenvio passaria por cima de uma versão mais nova.
    async fn meet(&mut self, unit: &SourceUnit) {
        for reject in &unit.rejects {
            let Some(i) = self.shared.index(&reject.stream) else { continue };
            if self.schemas.contains_key(&i) || unit.batches.iter().any(|b| b.stream == reject.stream) {
                continue;
            }
            match self.sample(&reject.stream).await {
                Ok(schema) => _ = self.schemas.insert(i, schema),
                Err(e) => tracing::warn!(error = %e, "um recusado da origem ficou sem o código da chave"),
            }
        }
    }

    async fn sample(&self, stream: &str) -> Result<SchemaRef> {
        let shared = &self.shared;
        let sample = shared.source.sample(&shared.source_config, &shared.source_options, stream, SAMPLE);
        match tokio::time::timeout(SAMPLE_DEADLINE, sample).await {
            Err(_) => Err(Error::unavailable("A origem não respondeu a tempo.")),
            Ok(sample) => Ok(sample?.schema()),
        }
    }

    async fn replay(&mut self, replay: Replay) -> Pending {
        let id = replay.id.clone();
        match self.rebuild(replay).await {
            Ok(Ok(batch)) => {
                let unit = SourceUnit {
                    batches: vec![batch],
                    rejects: Vec::new(),
                    position: Position(serde_json::Value::Null),
                    bytes: 0,
                    reading: Reading::Follow,
                    copied: Vec::new(),
                    lag: SourceLag::default(),
                };
                self.start(unit, Some(id))
            }
            Ok(Err(reason)) => Pending::Other(Item::LostReplay { id, reason: Some(reason) }),
            Err(e) => {
                tracing::warn!(error = %e, "um reenvio ficou para depois");
                Pending::Other(Item::LostReplay { id, reason: None })
            }
        }
    }

    /// Remonta a linha com os tipos da origem. `Err` por fora: não dá para saber agora. Por dentro: não serve.
    async fn rebuild(&mut self, replay: Replay) -> Result<Result<ChangeBatch, String>> {
        let Some(stream) = self.shared.index(&replay.stream) else {
            return Ok(Err(format!("O pipeline não tem mais {}.", replay.stream)));
        };
        let Some(record) = replay.record.as_object() else {
            return Ok(Err("O registro precisa ser um objeto JSON.".into()));
        };
        let covers = |schema: &SchemaRef| record.keys().all(|k| schema.fields().iter().any(|f| f.name() == k));
        if !self.schemas.get(&stream).is_some_and(covers) {
            let sample = match self.sample(&replay.stream).await {
                Err(e) if e.kind == ErrorKind::NotFound => return Ok(Err(e.message)),
                sample => sample?,
            };
            // O que os lotes mostraram é mais novo que a amostra.
            let known = match self.schemas.get(&stream) {
                Some(seen) => union(Some(&sample), seen),
                None => sample,
            };
            self.schemas.insert(stream, known);
        }
        let known = &self.schemas[&stream];
        if let Some(name) = record.keys().find(|k| known.fields().iter().all(|f| f.name() != *k)) {
            return Ok(Err(format!("O registro tem o campo {name}, e a origem não tem essa coluna.")));
        }
        let (given, absent): (Vec<_>, Vec<_>) =
            known.fields().iter().cloned().partition(|f| record.contains_key(f.name()));
        let (rows, _, refused) = decode_rows(std::slice::from_ref(&replay.record), &Arc::new(Schema::new(given)))?;
        if let Some(refused) = refused.into_iter().next() {
            return Ok(Err(refused.reason));
        }
        let mut batch = ChangeBatch::new(replay.stream, rows, vec![replay.op as u8].into(), "reenvio")?;
        batch.unset = absent.iter().map(|f| f.name().clone()).collect();
        Ok(Ok(batch))
    }
}

/// O código da chave de um recusado da origem. Vazio quando não dá para ler a chave.
fn reject_key(shared: &Shared, stream: usize, schema: Option<&SchemaRef>, record: &serde_json::Value) -> Option<i64> {
    let (schema, program) = (schema?, &shared.streams[stream].program);
    let roots = program.roots().map(|r| r.to_vec()).or_else(|| program.roots_for(schema).ok())?;
    let fields = roots.iter().map(|r| schema.fields().iter().find(|f| f.name() == r).cloned());
    let schema = Arc::new(Schema::new(fields.collect::<Option<Vec<_>>>()?));
    let (rows, _, bad) = decode_rows(std::slice::from_ref(record), &schema).ok()?;
    if !bad.is_empty() {
        return None;
    }
    let columns = rows.columns().iter().zip(schema.fields()).map(|(c, f)| canonical(c, f));
    hash_rows(b"key", &columns.collect::<Result<Vec<_>>>().ok()?, 1)[0].as_ref().map(short)
}

fn piece(shared: &Shared, stream: usize, batch: ChangeBatch, paths: Arc<Paths>) -> Result<Piece> {
    let program = &shared.streams[stream].program;
    let applied = program.apply_after(batch, &paths)?;
    let marks = marks(program, &applied, shared.load)?;
    Ok(Piece::new(stream, applied, marks, paths))
}

/// As etapas de um passo. Roda fora das threads do tokio.
fn transform(
    shared: &Shared,
    unit: SourceUnit,
    schemas: &HashMap<usize, SchemaRef>,
    ticket: u64,
    replay: Option<String>,
) -> Result<Unit> {
    let started = Instant::now();
    let find = |name: &str| {
        shared.index(name).ok_or_else(|| Error::internal(format!("a origem mandou {name}, que o pipeline não pediu")))
    };
    let mut pieces = Vec::with_capacity(unit.batches.len());
    for batch in unit.batches {
        if batch.is_empty() {
            continue;
        }
        let stream = find(&batch.stream)?;
        pieces.push(piece(shared, stream, batch, shared.paths(stream))?);
    }
    let mut reject_keys = Vec::with_capacity(unit.rejects.len());
    for reject in &unit.rejects {
        let stream = find(&reject.stream)?;
        let key = reject_key(shared, stream, schemas.get(&stream), &reject.record);
        reject_keys.push(key.map(|hash| (stream, hash)));
    }
    Ok(Unit {
        ticket,
        pieces,
        reject_keys,
        rejects: unit.rejects,
        position: replay.is_none().then_some(unit.position),
        bytes: unit.bytes,
        reading: unit.reading,
        copied: unit.copied.iter().map(|name| find(name)).collect::<Result<_>>()?,
        lag: unit.lag,
        replay,
        took: started.elapsed(),
    })
}

/// Recebe os passos em ordem e faz o que depende da ordem.
struct Resolve {
    shared: Arc<Shared>,
    /// Colunas que a máscara já cobriu, com o objeto.
    masked: HashSet<(usize, String)>,
}

impl Resolve {
    async fn run(mut self, mut pending: mpsc::Receiver<Pending>, out: mpsc::Sender<Item>) {
        while let Some(next) = pending.recv().await {
            let item = match next {
                Pending::Other(item) => item,
                Pending::Work { replay, work } => match (self.finish(work).await, replay) {
                    (Ok(unit), _) => Item::Unit(Box::new(unit)),
                    // Um registro ruim que alguém reenviou não para o pipeline.
                    (Err(e), Some(id)) if matches!(e.kind, ErrorKind::Invalid | ErrorKind::Data) => {
                        Item::LostReplay { id, reason: Some(e.message) }
                    }
                    (Err(e), _) => Item::End(Err(e)),
                },
            };
            let failed = matches!(item, Item::End(Err(_)));
            if out.send(item).await.is_err() || failed {
                return;
            }
        }
    }

    async fn finish(&mut self, work: JoinHandle<Result<Unit>>) -> Result<Unit> {
        let mut unit = work.await.map_err(|e| defect(&e))??;
        if unit.pieces.iter().any(|p| self.shared.streams[p.stream].program.flattens()) {
            let shared = self.shared.clone();
            let work = spawn_blocking(move || flattened(&shared, unit));
            unit = work.await.map_err(|e| defect(&e))??;
        }
        if unit.replay.is_none() {
            self.check(&unit)?;
        }
        if unit.pieces.iter().all(|p| p.marks.is_empty()) {
            return Ok(unit);
        }
        let shared = self.shared.clone();
        let work = spawn_blocking(move || {
            let mut memory = shared.memory.lock().unwrap_or_else(PoisonError::into_inner);
            for piece in &mut unit.pieces {
                piece.repeated =
                    memory.resolve(unit.ticket, &mut piece.applied, &piece.marks, unit.replay.is_some())?;
            }
            Ok(unit)
        });
        work.await.map_err(|e| defect(&e))?
    }

    fn check(&mut self, unit: &Unit) -> Result<()> {
        for piece in &unit.pieces {
            let stream = &self.shared.streams[piece.stream];
            let steps = stream.program.steps();
            let stopping = |r: &&crate::steps::frame::RowError| r.step.is_some_and(|s| steps[s].stop);
            if let Some(reject) = piece.applied.rejects.iter().find(stopping) {
                let label = reject.step.map_or("", |s| &steps[s].label);
                return Err(Error::data(format!(
                    "Um registro de {} foi recusado na {label}: {}",
                    stream.spec.source, reject.reason
                ))
                .with_fix("Conserte o dado ou a etapa, ou mude a etapa para mandar o erro para a fila."));
            }
            // Um documento pode só não ter o campo. Em uma tabela, a coluna que sumiu pode ter mudado de nome, e o dado
            // sairia sem máscara.
            let schema = piece.applied.source.schema();
            let fixed = schema.fields().iter().all(|f| f.metadata().contains_key(NATIVE_TYPE));
            for name in &piece.applied.unmasked {
                if fixed && self.masked.contains(&(piece.stream, name.clone())) {
                    return Err(Error::invalid(format!(
                        "A coluna {name} de {} sumiu da origem, e a máscara dela parou de agir.",
                        stream.spec.source
                    ))
                    .with_fix(
                        "Se a coluna mudou de nome, ponha o nome novo na etapa de máscara. Depois inicie de novo.",
                    ));
                }
            }
            self.masked.extend(piece.applied.masked.iter().map(|name| (piece.stream, name.clone())));
        }
        Ok(())
    }
}

/// Os lotes correm em paralelo, e um deles pode ter sido feito sem os campos que o anterior mostrou. Aqui, em ordem, ele é
/// refeito com a lista certa. Os campos de um objeto logo param de aparecer, e isso fica raro.
fn flattened(shared: &Shared, mut unit: Unit) -> Result<Unit> {
    let mut pieces = Vec::with_capacity(unit.pieces.len());
    for mut item in unit.pieces {
        let known = shared.paths(item.stream);
        if known != item.paths {
            item = piece(shared, item.stream, item.applied.source, known)?;
        }
        if !item.applied.found.is_empty() {
            let mut all = item.paths.as_ref().clone();
            for (step, columns) in &item.applied.found {
                for (column, paths) in columns {
                    let known = all.entry(step.clone()).or_default().entry(column.clone()).or_default();
                    known.extend(paths.iter().cloned());
                }
            }
            item.paths = Arc::new(all);
            shared.paths.lock().unwrap_or_else(PoisonError::into_inner)[item.stream] = item.paths.clone();
        }
        pieces.push(item);
    }
    unit.pieces = pieces;
    Ok(unit)
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::{DataType, Field};

    use super::*;

    #[test]
    fn a_uniao_dos_esquemas_guarda_o_tipo_mais_novo() {
        let schema = |fields: &[(&str, DataType)]| {
            Arc::new(Schema::new(fields.iter().map(|(n, t)| Field::new(*n, t.clone(), true)).collect::<Vec<_>>()))
        };
        let old = schema(&[("id", DataType::Int32), ("a", DataType::Utf8)]);
        let new = schema(&[("id", DataType::Int64), ("b", DataType::Utf8)]);
        let expected = schema(&[("id", DataType::Int64), ("a", DataType::Utf8), ("b", DataType::Utf8)]);
        assert_eq!(union(Some(&old), &new), expected);
        assert!(Arc::ptr_eq(&union(Some(&old), &schema(&[("id", DataType::Int32), ("a", DataType::Utf8)])), &old));
    }
}
