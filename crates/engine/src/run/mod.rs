//! A execução de um pipeline, do começo ao fim.
//!
//! # A ordem que não perde nem repete
//!
//! 1. Os recusados vão para o estado, ainda invisíveis.
//! 2. O destino grava os dados, a posição e as contas.
//! 3. O estado confirma a posição, as contas e os recusados.
//! 4. A origem recebe a posição e só então libera o log dela.
//!
//! Uma queda entre dois passos volta ao começo: [`open`] lê o que o estado e o destino gravaram, fica com a entrega mais
//! nova e continua dela.

mod envelope;
mod feed;
mod limits;
mod report;
mod settle;
mod unit;
mod writer;

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use async_trait::async_trait;
use chrono::Utc;
use pipedeck_core::{
    Commit, Config, Error, Position, Result,
    change::Totals,
    driver::{Destination, DestinationPlan, Notice, NoticeSink, Source, SourcePlan, Tuning},
    model::{PipelineSpec, StreamSpec, StreamStatus, SyncMode},
    state::StateStore,
};
use tokio::{sync::watch, task::spawn_blocking, time::Instant};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use tracing::Instrument;

use self::{
    envelope::Envelope,
    feed::{Feed, Shared, Start, Stream, defect},
    limits::Throttle,
    report::Reporter,
    settle::Waiting,
    unit::Undelivered,
    writer::{Grace, Replays, Rules, Writer, balanced, waiting_keys},
};
use crate::{
    RunEnd, RunReport, RunRequest,
    dedup::{LIMIT, Memory},
    steps::Program,
};

const DISCOVER_DEADLINE: Duration = Duration::from_secs(60);
/// Quanto um aviso espera o estado. Enquanto isso, a origem não lê.
const NOTICE_DEADLINE: Duration = Duration::from_secs(5);

pub async fn run(request: RunRequest, report: watch::Sender<RunReport>, cancel: CancellationToken) -> Result<RunEnd> {
    let span =
        tracing::info_span!("pipeline", pipeline = %request.pipeline.slug, epoch = request.epoch, load = request.load);
    // Uma tarefa própria: um pânico para aqui e não alcança os outros pipelines.
    let work = AbortOnDropHandle::new(tokio::spawn(drive(request, report, cancel).instrument(span)));
    work.await.unwrap_or_else(|e| Err(defect(&e)))
}

async fn drive(request: RunRequest, report: watch::Sender<RunReport>, cancel: CancellationToken) -> Result<RunEnd> {
    let opened = tokio::select! {
        biased;
        () = cancel.cancelled() => return Ok(RunEnd::Cancelled),
        opened = open(request, report, cancel.clone()) => opened?,
    };
    let Opened { writer, source, start, read, expected } = opened;
    let parallel = std::thread::available_parallelism().map_or(2, |n| n.get().clamp(2, 4));
    let feed = Feed::start(writer.shared.clone(), source, start, read, parallel);
    let out = writer.run(feed).await;
    drop(expected);
    out
}

struct Opened {
    writer: Writer,
    source: Box<dyn Source>,
    start: Start,
    read: Throttle,
    /// Pergunta o tamanho das tabelas enquanto a cópia anda.
    expected: Option<AbortOnDropHandle<()>>,
}

/// A última entrega que vale. O destino pode estar à frente do estado, e nunca o contrário por mais de uma entrega sem
/// linhas para ele.
async fn latest(
    state: &dyn StateStore,
    pipeline: &str,
    epoch: i64,
    destination: Option<Commit>,
) -> Result<(Option<Commit>, bool)> {
    let known = state.load_commit(pipeline).await?;
    let ahead = destination.filter(|d| known.as_ref().is_none_or(|k| d.seq > k.seq));
    let adopted = ahead.is_some();
    let commit = match ahead {
        Some(mut commit) => {
            commit.epoch = epoch;
            let changes = Envelope::open(&commit.position)?.changes();
            state.save_commit(pipeline, &commit, &changes).await?;
            Some(commit)
        }
        None => known,
    };
    state.discard_staged(pipeline, epoch, commit.as_ref().map_or(0, |c| c.seq)).await?;
    Ok((commit, adopted))
}

/// Os destinos que esta carga já encheu. Uma tabela daqui não pode ser criada de novo.
fn written(envelope: &Envelope, spec: &PipelineSpec) -> Vec<String> {
    let filled = |s: &&StreamSpec| envelope.streams.get(&s.source).is_some_and(|c| c.delivered > 0);
    let mut targets: Vec<String> = spec.streams.iter().filter(filled).map(|s| s.target.clone()).collect();
    targets.sort_unstable();
    targets.dedup();
    targets
}

/// Anota os destinos que já têm linhas antes de este pipeline gravar neles. A resposta segue na primeira entrega: uma queda
/// antes dela pergunta de novo.
async fn survey(destination: &mut dyn Destination, envelope: &mut Envelope, spec: &PipelineSpec) -> Result<()> {
    let written = written(envelope, spec);
    let first = envelope.source.is_none() && envelope.load_start.is_some_and(|start| start.read == 0);
    let targets = || spec.streams.iter().map(|s| s.target.clone());
    let mut asked =
        envelope.cleaning.asked.take().unwrap_or_else(|| if first { BTreeSet::new() } else { targets().collect() });
    for target in targets() {
        if asked.contains(&target) {
            continue;
        }
        if !written.contains(&target) && destination.occupied(&target).await? {
            envelope.cleaning.occupied.insert(target.clone());
        }
        asked.insert(target);
    }
    envelope.cleaning.asked = Some(asked);
    Ok(())
}

/// Leva os avisos da origem para o estado.
struct Herald {
    state: Arc<dyn StateStore>,
    pipeline: String,
    epoch: i64,
}

#[async_trait]
impl NoticeSink for Herald {
    async fn notice(&self, notice: Notice) -> Result<()> {
        tokio::time::timeout(NOTICE_DEADLINE, self.state.notice(&self.pipeline, self.epoch, &notice))
            .await
            .unwrap_or_else(|_| Err(Error::unavailable("O banco de estado não gravou um aviso da origem a tempo.")))
    }
}

async fn open(request: RunRequest, report: watch::Sender<RunReport>, cancel: CancellationToken) -> Result<Opened> {
    let RunRequest { pipeline, spec, epoch, load, fresh, confirm_sweep, mixed, state, mask_key, limits, .. } = request;
    let batch = spec.sync.mode == SyncMode::Batch;
    let mut report = Reporter::new(report, pipeline.slug.clone(), batch);
    let deletes = request.destination.spec().capabilities.writes_deletes;
    let mut streams = Vec::with_capacity(spec.streams.len());
    for stream in &spec.streams {
        let program = Program::new(&stream.source, &stream.keys, &spec.steps, &mask_key, deletes)?;
        streams.push(Stream { spec: stream.clone(), program });
    }

    let mirror = spec.sync.mirror_deletes;
    // O destino precisa saber disto antes de dizer qual é a última entrega dele. Quase sempre o estado já a conhece.
    let known = state.load_commit(&pipeline.id).await?.filter(|c| c.load == load && !fresh);
    let known = known.and_then(|c| Envelope::open(&c.position).ok()).unwrap_or_default();
    let mut plan = DestinationPlan {
        pipeline: pipeline.clone(),
        epoch,
        streams: spec.streams.clone(),
        options: Config::from_values(spec.destination_options.clone()),
        track_load: mirror,
        written: written(&known, &spec),
    };
    let mut destination = request.destination.destination(&request.destination_config, plan.clone()).await?;
    let recovered = destination.recover().await?;
    let held = recovered.as_ref().map_or(0, |c| c.seq);
    let (commit, adopted) = latest(&*state, &pipeline.id, epoch, recovered).await?;

    // O número da carga manda. O destino pode ter gravado o começo desta carga sem o estado saber, e nesse caso quem
    // pediu ainda acha que ela é nova.
    let continues = commit.as_ref().is_some_and(|c| c.load == load && (adopted || !fresh));
    let totals = commit.as_ref().map_or_else(Totals::default, |c| c.totals);
    balanced(&totals)?;
    let mut envelope = match &commit {
        Some(commit) if continues => Envelope::open(&commit.position)?,
        Some(commit) => Envelope::after(Envelope::open(&commit.position).unwrap_or_default(), totals),
        None => Envelope::new(totals),
    };
    // Seguir daqui deixaria de fora, em silêncio, tudo o que o destino já não tem.
    if continues && destination.keeps_commits() && envelope.written.is_some_and(|written| held < written) {
        return Err(Error::position_lost("O destino não tem as entregas que este pipeline já fez nele.").with_fix(
            "Confira o endereço do conector de saída e se o destino voltou de uma cópia antiga. Depois, refaça a carga.",
        ));
    }
    // O destino estava à frente do estado, e a última entrega dele pode ter enchido uma tabela nova.
    let written = if continues { written(&envelope, &spec) } else { Vec::new() };
    if plan.written != written {
        plan.written = written;
        destination.close().await?;
        destination = request.destination.destination(&request.destination_config, plan).await?;
        destination.recover().await?;
    }
    // Uma execução sem a marca basta para a limpeza não saber o que esta carga trouxe.
    envelope.cleaning.marked = mirror && (!continues || envelope.cleaning.marked);
    if mirror {
        survey(&mut *destination, &mut envelope, &spec).await?;
    }
    let copied = spec.streams.iter().all(|s| envelope.streams.get(&s.source).is_some_and(|c| c.copied));
    // A opção ligada depois da cópia só vale para a próxima carga, e não há nada para dizer agora.
    let late = continues && copied && !envelope.cleaning.marked;
    report.cleaning = mirror && !batch && !late && envelope.cleaning.done.is_none();
    let seq = commit.as_ref().map_or(0, |c| c.seq);
    let position = Position(serde_json::Value::Null);
    let base = Commit { epoch, seq, position, totals, load, at: Utc::now() };

    let deduplicates = streams.iter().any(|s| s.program.has_dedup());
    let mut memory = Memory::new(LIMIT);
    let mut saved = None;
    if deduplicates && continues {
        match state.load_memory(&pipeline.id).await? {
            Some((at, bytes)) if at == seq => {
                memory = spawn_blocking(move || Memory::decode(LIMIT, &bytes)).await.map_err(|e| defect(&e))?;
                saved = Some(at);
            }
            Some(_) => tracing::warn!("a memória da deduplicação é de outra entrega e não foi usada"),
            None => {}
        }
    }

    let status = |s: &StreamSpec| {
        let c = envelope.streams.get(&s.source).copied().unwrap_or_default();
        StreamStatus {
            name: s.source.clone(),
            target: s.target.clone(),
            copied: c.copied,
            read: c.read,
            delivered: c.delivered,
            rejected: c.rejected,
            expected: None,
        }
    };
    let done = envelope.cleaning.done.clone().filter(|_| !batch);
    report.resume(totals, envelope.load_start, spec.streams.iter().map(status).collect(), done);

    let wanted = destination.tuning();
    let most = Tuning::default();
    let options = Config::from_values(spec.source_options.clone());
    let plan = SourcePlan {
        pipeline: pipeline.clone(),
        streams: spec.streams.clone(),
        mode: spec.sync.mode,
        options: options.clone(),
        load,
        tuning: Tuning {
            rows: wanted.rows.clamp(1, most.rows),
            bytes: wanted.bytes.clamp(1, most.bytes),
            wait: wanted.wait.min(most.wait),
        },
    };
    let copies = batch || request.source.copies(&options);
    let mut source = request.source.source(&request.source_config, plan).await?;
    source.notices(Arc::new(Herald { state: state.clone(), pipeline: pipeline.id.clone(), epoch }));

    let expected = Arc::new(OnceLock::new());
    let counting = (!copied).then(|| {
        let (driver, config, expected) = (request.source.clone(), request.source_config.clone(), expected.clone());
        let work = async move {
            // É só uma estimativa para a tela. Sem ela, a cópia segue igual.
            if let Ok(Ok(found)) = tokio::time::timeout(DISCOVER_DEADLINE, driver.discover(&config)).await {
                let rows: BTreeMap<String, u64> = found.into_iter().filter_map(|o| Some((o.name, o.rows?))).collect();
                _ = expected.set(rows);
            }
        };
        AbortOnDropHandle::new(tokio::spawn(work.in_current_span()))
    });

    let paths = streams.iter().map(|s| Arc::new(envelope.paths.get(&s.spec.source).cloned().unwrap_or_default()));
    let shared = Arc::new(Shared {
        paths: Mutex::new(paths.collect()),
        streams,
        load,
        memory: Mutex::new(memory),
        undelivered: Mutex::new(Undelivered::default()),
        source: request.source,
        source_config: request.source_config,
        source_options: options,
    });
    let (acked_tx, acked) = watch::channel(envelope.source.clone());
    let index = |name: &str| shared.index(name);
    let masked = envelope.masked.iter().filter_map(|(name, columns)| Some((index(name)?, columns)));
    let masked = masked.flat_map(|(i, columns)| columns.iter().map(move |c| (i, c.clone()))).collect();
    let start = Start { masked, from: envelope.source.clone(), acked, cancel: cancel.clone() };
    let mut waiting = Waiting::default();
    waiting.refresh(waiting_keys(&*state, &pipeline, &shared).await?);
    let writer = Writer {
        waiting: Arc::new(waiting),
        pipeline,
        shared,
        state,
        destination,
        tuning: wanted,
        base,
        envelope,
        acked: acked_tx,
        write: Throttle::new(limits.clone(), |l| l.write_bytes_per_second),
        report,
        grace: Grace::new(cancel),
        expected,
        sweep: mirror.then_some(Rules { confirmed: confirm_sweep, mixed, copies }),
        deduplicates,
        replays: Replays::new(),
        committed_at: Instant::now(),
        saved,
        limits: limits.clone(),
    };
    let read = Throttle::new(limits, |l| l.read_bytes_per_second);
    Ok(Opened { writer, source, start, read, expected: counting })
}
