//! A execução de um pipeline, do momento em que o worker o assume até ele soltar.
//!
//! O laço de fora lê o que a pessoa quer e escolhe entre executar, esperar e soltar. O de dentro ([`Runner::attempt`])
//! acompanha uma execução do motor: grava a situação, vê mudanças e vigia a posse. O motor nunca espera por ele.

use std::{
    collections::VecDeque,
    sync::{Arc, atomic::AtomicBool},
    time::{Duration, Instant},
};

use chrono::{TimeDelta, Utc};
use pipedeck_core::{
    Commit, Error, ErrorKind, Result,
    driver::PipelineKey,
    model::{
        Level, Limits, LoadState, Phase, Pipeline, PipelineSpec, PipelineStatus, Rates, RecordPair, StreamVerification,
        SyncMode, Totals, VerificationState,
    },
    state::StateStore,
    text::thousands,
};
use pipedeck_engine::{Cleaned, RunEnd, RunReport, RunRequest};
use sha2::{Digest, Sha256};
use tokio::{sync::watch, task::JoinHandle, time::MissedTickBehavior};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use super::{idle_message, stopped};
use crate::{
    App, checks,
    db::{Tx, db_error},
    lease::{self, Lease},
    store::{
        connectors::{self, Ready},
        history::{self, NewEvent, Window},
        pipelines::{self as store, Desired, OpenLoad},
        state::{State, commit_of},
    },
};

/// Depois deste tempo sem falhar, a próxima falha espera pouco de novo.
const STEADY: Duration = Duration::from_secs(60);
/// Um aviso de falha passageira por pipeline a cada este tempo. O resto fica na situação e no log.
const WARN_EVERY: Duration = Duration::from_secs(600);
/// Quanto o motor tem para terminar depois de alguém pedir.
const HALT: Duration = Duration::from_secs(30);
/// De quanto em quanto tempo gravar a medida de um pipeline em que nada muda. Com muitos pipelines parados, gravar zeros
/// a cada 5 s seria quase todo o trabalho do banco de estado. A leitura das medidas conta com este prazo.
const QUIET: Duration = Duration::from_millis(history::QUIET.unsigned_abs());
/// O maior tamanho dos registros recentes gravados.
const RECENT_BYTES: usize = 256 << 10;

/// Uma ordem lida do banco de uma vez só, com tudo o que uma execução precisa.
struct Plan {
    pipeline: Pipeline,
    desired: Desired,
    load: Option<OpenLoad>,
    /// A carga em andamento, ou a última de um contínuo.
    number: i64,
    source: Ready,
    destination: Ready,
    commit: Option<Commit>,
    /// A situação como o último worker a gravou.
    stored: PipelineStatus,
}

impl Plan {
    async fn read(app: &App, id: &str) -> Result<Self> {
        // Uma mudança entre duas consultas misturaria a especificação velha com a carga nova.
        let mut tx = app.db.snapshot().await?;
        let plan = Self::gather(app, &mut tx, id).await?;
        tx.commit().await.map_err(db_error)?;
        Ok(plan)
    }

    async fn gather(app: &App, tx: &mut Tx, id: &str) -> Result<Self> {
        let row = store::find(&app.db, tx, id).await?;
        if let Some(e) = row.unreadable {
            return Err(e);
        }
        let source = connectors::ready(tx, &app.vault, &row.pipeline.spec.source_id).await?;
        let destination = connectors::ready(tx, &app.vault, &row.pipeline.spec.destination_id).await?;
        let load = store::open_load_of(tx, id).await?;
        let last = store::last_load(tx, id).await?;
        let stored = store::stored_status(tx, id).await?;
        Ok(Self {
            desired: Desired {
                stop: row.deleting || row.pipeline.want == pipedeck_core::model::Want::Stopped,
                revision: row.pipeline.revision,
                connectors: (source.revision, destination.revision),
                load: load.as_ref().map(|l| l.number),
            },
            number: load.as_ref().map(|l| l.number).or(last.map(|l| l.number)).unwrap_or(1),
            pipeline: row.pipeline,
            load,
            source,
            destination,
            commit: commit_of(tx, id).await?,
            stored,
        })
    }

    fn batch(&self) -> bool {
        self.pipeline.spec.sync.mode == SyncMode::Batch
    }

    /// Nada a fazer até a próxima carga.
    fn idle(&self) -> bool {
        self.batch() && self.load.is_none()
    }

    /// O que obriga a reiniciar quando muda.
    fn core(&self) -> (PipelineSpec, (i64, i64), i64) {
        let mut spec = self.pipeline.spec.clone();
        spec.name.clear();
        spec.description.clear();
        spec.limits = Limits::default();
        spec.verify_every_hours = 0;
        (spec.sync.schedule, spec.sync.timezone, spec.sync.wait_first) = (None, None, false);
        (spec, self.desired.connectors, self.number)
    }

    /// O que decide quais linhas a carga traz e se elas levam a marca dela, em resumo. Vai para o banco de estado, e por
    /// isso é só um código: as opções e as etapas não se repetem ali.
    fn written_with(&self) -> Result<String> {
        let spec = &self.pipeline.spec;
        let text = crate::db::to_json(&(
            spec.sync.mirror_deletes,
            (&spec.streams, &spec.steps),
            (&spec.source_options, &spec.destination_options),
            (&spec.source_id, &spec.destination_id, self.desired.connectors),
        ))?;
        Ok(Sha256::digest(text).iter().map(|b| format!("{b:02x}")).collect())
    }

    /// A limpeza apagaria linhas que esta mesma carga trouxe.
    fn mixed(&self) -> bool {
        self.pipeline.spec.sync.mirror_deletes && self.load.as_ref().is_some_and(|l| l.mixed)
    }

    fn totals(&self) -> Totals {
        self.commit.as_ref().map(|c| c.totals).unwrap_or_default()
    }
}

/// Por que uma execução acabou.
enum End {
    /// O motor terminou por conta própria.
    Engine(Result<RunEnd>),
    /// A pessoa mudou algo. O laço de fora lê de novo o que fazer.
    Changed,
    /// O processo está parando.
    Draining,
    /// Outro pode assumir. Nada mais pode ser gravado.
    Lost,
}

/// Um trabalho do motor em uma tarefa só dele. Sair do escopo interrompe a tarefa.
struct Task<T>(JoinHandle<T>);

impl<T> Drop for Task<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub struct Runner {
    state: State,
    app: Arc<App>,
    id: String,
    lease: Lease,
    desired: watch::Receiver<Option<Desired>>,
    drain: CancellationToken,
    status: PipelineStatus,
    warned: Option<Instant>,
    /// As contas até a última medida gravada.
    sampled: (Instant, Totals),
    /// As contas dos últimos segundos, para a taxa.
    recent: VecDeque<(Instant, Totals)>,
    records: Option<Arc<VecDeque<RecordPair>>>,
    /// Os registros recentes que já estão no banco.
    recorded: Option<Arc<VecDeque<RecordPair>>>,
    /// O destino recusou a última tentativa porque outro dono mandou nele.
    fenced: bool,
    /// Como terminou a limpeza da carga de um contínuo. O motor repete a mesma resposta em cada início.
    sweep: Option<Cleaned>,
    /// A última situação gravada durante a execução. Um pipeline quieto não a grava de novo a cada volta.
    saved: Option<Saved>,
}

/// O que a última gravação tinha.
#[derive(PartialEq)]
struct Saved {
    /// A situação sem a vazão, e a revisão.
    status: (String, i64),
    rates: Rates,
}

impl Runner {
    pub fn new(
        app: Arc<App>,
        id: String,
        lease: Lease,
        desired: watch::Receiver<Option<Desired>>,
        drain: CancellationToken,
        resends: Arc<AtomicBool>,
    ) -> Self {
        Self {
            state: State::hinted(app.db.clone(), resends),
            app,
            id,
            lease,
            desired,
            drain,
            status: PipelineStatus::default(),
            warned: None,
            sampled: (Instant::now(), Totals::default()),
            recent: VecDeque::new(),
            records: None,
            recorded: None,
            fenced: false,
            sweep: None,
            saved: None,
        }
    }

    /// Volta quando o pipeline não é mais deste worker.
    pub async fn run(mut self) {
        let mut attempts = 0;
        loop {
            if self.lease.remaining().is_zero() {
                return self.gone();
            }
            let plan = match Plan::read(&self.app, &self.id).await {
                Ok(plan) => plan,
                // Sem ler o que a pessoa quer, não dá para continuar. O prazo da posse resolve se o banco não voltar.
                Err(e) => {
                    tracing::warn!(error = %e, "não foi possível ler o pipeline");
                    if e.kind == ErrorKind::NotFound {
                        return self.release().await;
                    }
                    if !e.retryable() {
                        match self.unreadable().await {
                            Ok(true) => return,
                            Ok(false) => continue,
                            Err(e) if e.kind == ErrorKind::Fenced => return self.gone(),
                            Err(e) => tracing::warn!(error = %e, "não foi possível gravar a falha"),
                        }
                    }
                    if self.pause(self.app.options.timings.backoff, None).await.is_some() {
                        return self.release().await;
                    }
                    continue;
                }
            };
            if attempts == 0 {
                self.status = plan.stored.clone();
            }
            if plan.desired.stop {
                stopped(&mut self.status);
                return self.leave(&plan).await;
            }
            if plan.idle() {
                self.enter(Phase::Idle, idle_message(&plan.pipeline.spec));
                return self.leave(&plan).await;
            }
            let began = Instant::now();
            let from = plan.commit.as_ref().map(|c| c.seq);
            let (end, plan) = self.attempt(plan).await;
            let error = match end {
                End::Lost => return self.gone(),
                End::Draining => {
                    self.enter(Phase::Queued, "Espera um worker com vaga.".into());
                    return self.leave(&plan).await;
                }
                End::Changed => {
                    attempts = 0;
                    continue;
                }
                End::Engine(Ok(RunEnd::Finished { sweep })) if plan.batch() => {
                    match self.finish(&plan, sweep).await {
                        Ok(()) => {
                            attempts = 0;
                            continue;
                        }
                        // A carga continua aberta. O motor retoma da última posição e termina de novo.
                        Err(e) => e,
                    }
                }
                End::Engine(Ok(_)) => Error::internal("O pipeline terminou sem ninguém pedir."),
                End::Engine(Err(e)) => e,
            };
            // Uma entrega confirmada é progresso. Ler e não entregar, não.
            let moved = matches!(self.state.load_commit(&self.id).await,
                Ok(now) if now.as_ref().map(|c| c.seq) > from);
            if began.elapsed() >= STEADY || moved {
                attempts = 0;
                self.fenced = false;
            }
            attempts += 1;
            if !self.failed(&plan, error, attempts).await {
                return;
            }
        }
    }

    /// O pipeline não abre, como quando a chave mestra é outra, e esperar não resolve. Grava a falha e solta a posse.
    /// Falso: alguém consertou enquanto isso.
    async fn unreadable(&mut self) -> Result<bool> {
        let mut tx = self.fenced().await?;
        // Quem conserta um conector espera nesta linha. Depois dela, ou eu vejo o conserto, ou ele vê a falha.
        store::lock_status(&mut tx, &self.id).await?;
        let error = match Plan::gather(&self.app, &mut tx, &self.id).await {
            Ok(_) => return Ok(false),
            Err(e) if e.retryable() || e.kind == ErrorKind::NotFound => return Err(e),
            Err(e) => e,
        };
        let row = store::find(&self.app.db, &mut tx, &self.id).await?;
        let p = row.pipeline;
        self.status = store::stored_status(&mut tx, &self.id).await?;
        if row.deleting || p.want == pipedeck_core::model::Want::Stopped {
            // Um segredo perdido não pode impedir ninguém de parar nem de apagar.
            stopped(&mut self.status);
            store::save_status(&mut tx, &self.id, &self.status, None).await?;
        } else if row.unreadable.is_some() {
            // Só esta versão não entende o pipeline. Uma falha no banco também pararia os workers da versão nova. Quem lê
            // a situação já vê o problema, e a fila não oferece o pipeline a esta versão.
            tracing::error!(error = %error, "outra versão gravou este pipeline, e este worker o soltou");
        } else {
            tracing::error!(error = %error, "o pipeline não abre e precisa de uma pessoa");
            self.enter(Phase::Failed, error.message.clone());
            self.status.error = Some(error.kind);
            self.status.fix = error.fix.or_else(|| Some("Corrija o que a mensagem diz e inicie de novo.".to_owned()));
            store::save_status(&mut tx, &self.id, &self.status, None).await?;
            if p.spec.sync.mode == SyncMode::Batch {
                store::close_load(&mut tx, &self.id, LoadState::Failed, None, &error.message).await?;
            }
            let event = NewEvent::new(Level::Error, format!("O pipeline parou: {}", error.message));
            history::add_event(&mut tx, &event.pipeline(&self.id, &p.spec.name)).await?;
        }
        lease::release_in(&mut tx, &self.lease.name, self.lease.epoch).await?;
        tx.commit().await.map_err(db_error)?;
        Ok(true)
    }

    /// Reage a uma falha. Falso: este worker soltou o pipeline.
    async fn failed(&mut self, plan: &Plan, mut error: Error, attempts: u32) -> bool {
        metrics::counter!("pipedeck_pipeline_failures_total",
            "pipeline" => plan.pipeline.slug.clone(), "kind" => crate::db::word(&error.kind))
        .increment(1);
        if error.kind == ErrorKind::Fenced && self.lease.remaining().is_zero() {
            self.gone();
            return false;
        }
        let fenced = error.kind == ErrorKind::Fenced;
        // Uma recusa só pode ser passageira, como uma transação do Kafka que venceu. Duas seguidas, com a posse em dia,
        // vêm de um dono que este banco de estado não conhece. Uma posse nova daqui tomaria o destino dele, ele faria o
        // mesmo, e os dois ficariam nisso. Uma pessoa diz quem fica.
        if fenced && self.fenced {
            error.message = "Outro Pipedeck assumiu este pipeline no destino.".into();
            error.fix = Some(
                "Pare o outro Pipedeck que usa uma cópia deste banco de estado. Depois, inicie aqui: quem inicia por \
                 último assume. Se não há outro, confira o relógio do banco de estado."
                    .into(),
            );
        }
        if (fenced && !self.fenced) || error.retryable() {
            self.fenced = fenced;
            let wait = backoff(&self.app.options.timings, attempts);
            tracing::warn!(error = %error, attempts, wait_ms = wait.as_millis() as u64, "o pipeline falhou e tenta de novo");
            self.enter(Phase::Retrying, error.message.clone());
            self.status.error = Some(error.kind);
            self.status.fix = error.fix.clone();
            self.status.attempts = attempts;
            self.status.retry_at = Some(Utc::now() + TimeDelta::from_std(wait).unwrap_or_default());
            let warn = self.warned.is_none_or(|t| t.elapsed() >= WARN_EVERY);
            if warn {
                self.warned = Some(Instant::now());
            }
            let event = NewEvent::new(Level::Warning, format!("Uma falha passageira: {}", error.message));
            self.settle(plan, warn.then_some(event)).await;
            let end = self.pause(wait, Some(&plan.desired)).await;
            if end.is_some() {
                if matches!(end, Some(End::Lost)) {
                    self.gone();
                } else {
                    self.enter(Phase::Queued, "Espera um worker com vaga.".into());
                    self.leave(plan).await;
                }
                return false;
            }
            return true;
        }
        tracing::error!(error = %error, "o pipeline parou e precisa de uma pessoa");
        let fix = error.fix.clone().or_else(|| {
            Some(
                match error.kind {
                    ErrorKind::PositionLost => "Refaça a carga.",
                    ErrorKind::Denied => "Confira o usuário, a senha e as permissões, e inicie de novo.",
                    _ => "Corrija o que a mensagem diz e inicie de novo.",
                }
                .to_owned(),
            )
        });
        self.enter(Phase::Failed, error.message.clone());
        self.status.error = Some(error.kind);
        self.status.fix = fix;
        self.status.attempts = attempts;
        // Um contínuo que parou no meio da cópia continua a mesma carga. Um batch abandona a dele.
        let ends_load = plan.batch() || error.kind == ErrorKind::PositionLost;
        let message = error.message;
        loop {
            let saved = async {
                let mut tx = self.fenced().await?;
                self.write(&mut tx, plan, true).await?;
                // A pessoa mudou algo depois que o motor começou, e a falha pode ser do que já foi consertado.
                if store::desired_of(&mut tx, &self.id).await?.is_some_and(|now| now != plan.desired) {
                    return Ok(false);
                }
                if ends_load {
                    store::end_load(&mut tx, &self.id, plan.number, LoadState::Failed, None, &message, false).await?;
                }
                self.event(&mut tx, plan, NewEvent::new(Level::Error, format!("O pipeline parou: {message}"))).await?;
                lease::release_in(&mut tx, &self.lease.name, self.lease.epoch).await?;
                tx.commit().await.map_err(db_error)?;
                Ok(true)
            };
            match self.guarded(saved).await {
                // A falha precisa ficar gravada: sem ela, outro worker repetiria o mesmo erro.
                Err(e) if e.kind != ErrorKind::Fenced => {
                    tracing::warn!(error = %e, "não foi possível gravar a falha");
                    if matches!(self.pause(self.app.options.timings.backoff, None).await, Some(End::Lost)) {
                        self.gone();
                        return false;
                    }
                }
                Err(_) => {
                    self.gone();
                    return false;
                }
                Ok(false) => return true,
                Ok(true) => break,
            }
        }
        if ends_load {
            metrics::counter!("pipedeck_loads_total", "pipeline" => plan.pipeline.slug.clone(), "state" => "failed")
                .increment(1);
        }
        false
    }

    /// Fecha a carga de um `batch`.
    async fn finish(&mut self, plan: &Plan, sweep: Option<Cleaned>) -> Result<()> {
        let Cleaned { removed, message, can_confirm } = sweep.unwrap_or_default();
        let base = plan.load.as_ref().and_then(|l| l.base).unwrap_or_else(|| plan.totals());
        let delivered = self.status.totals.delivered.saturating_sub(base.delivered);
        let mut text = format!("A carga {} terminou: {} entregues.", plan.number, counted(delivered));
        let level = if message.is_empty() { Level::Success } else { Level::Warning };
        if !message.is_empty() {
            let what = if removed.is_some() { "" } else { "A limpeza do destino não rodou: " };
            text.push_str(&format!(" {what}{message}"));
        }
        let done = async {
            let mut tx = self.fenced().await?;
            self.write(&mut tx, plan, true).await?;
            let (id, number) = (&self.id, plan.number);
            if store::end_load(&mut tx, id, number, LoadState::Done, removed, &message, can_confirm).await? {
                self.event(&mut tx, plan, NewEvent::new(level, text)).await?;
            }
            tx.commit().await.map_err(db_error)
        };
        self.guarded(done).await?;
        self.sampled = (Instant::now(), self.status.totals);
        metrics::counter!("pipedeck_loads_total", "pipeline" => plan.pipeline.slug.clone(), "state" => "done")
            .increment(1);
        Ok(())
    }

    /// Uma execução do motor. Devolve o plano, porque uma mudança pequena troca o plano sem parar o motor.
    async fn attempt(&mut self, mut plan: Plan) -> (End, Plan) {
        self.enter(Phase::Starting, "Abre a entrada e a saída.".into());
        let from = plan.totals();
        self.status.totals = from;
        self.sampled = (Instant::now(), from);
        self.recent.clear();
        self.saved = None;
        let started = async {
            let written_with = plan.written_with()?;
            let mut tx = self.fenced().await?;
            if let Some(load) = &mut plan.load {
                load.mixed = store::begin_load(&mut tx, &self.id, load.number, &from, &written_with).await?;
                load.base.get_or_insert(from);
            }
            store::save_status(&mut tx, &self.id, &self.status, Some(plan.desired.revision)).await?;
            tx.commit().await.map_err(db_error)
        };
        if let Err(e) = self.guarded(started).await {
            return (End::Engine(Err(e)), plan);
        }
        let drivers = (
            self.app.drivers.driver(&plan.source.connector.kind),
            self.app.drivers.driver(&plan.destination.connector.kind),
        );
        let (source, destination) = match drivers {
            (Ok(a), Ok(b)) => (a, b),
            (Err(e), _) | (_, Err(e)) => return (End::Engine(Err(e)), plan),
        };
        let (limits, limits_seen) = watch::channel(plan.pipeline.spec.limits.clone());
        let request = RunRequest {
            pipeline: PipelineKey { id: self.id.clone(), slug: plan.pipeline.slug.clone() },
            spec: plan.pipeline.spec.clone(),
            epoch: self.lease.epoch,
            load: plan.number,
            fresh: plan.commit.as_ref().is_none_or(|c| c.load != plan.number),
            confirm_sweep: plan.load.as_ref().is_some_and(|l| l.confirm_sweep),
            mixed: plan.mixed(),
            source,
            source_config: plan.source.config.clone(),
            destination,
            destination_config: plan.destination.config.clone(),
            state: Arc::new(self.state.clone()),
            mask_key: self.app.mask_key.clone(),
            limits: limits_seen,
        };
        let (report, mut seen) =
            watch::channel(RunReport { phase: Phase::Starting, totals: from, ..Default::default() });
        let cancel = CancellationToken::new();
        let work = (self.app.engine.run)(request, report, cancel.clone()).instrument(tracing::Span::current());
        let mut task = Task(tokio::spawn(work));

        let timings = self.app.options.timings;
        let mut tick = tokio::time::interval(timings.poll.min(Duration::from_secs(1)));
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut desired = self.desired.clone();
        let drain = self.drain.clone();
        // O motivo de parar e até quando o motor pode terminar.
        let mut leaving: Option<(End, Instant)> = None;
        let end = loop {
            let lost = matches!(leaving, Some((End::Lost, _)));
            tokio::select! {
                biased;
                () = self.lease.lost(), if !lost => {
                    cancel.cancel();
                    // O motor precisa ter saído antes de outro worker começar.
                    leaving = Some((End::Lost, Instant::now() + self.lease.remaining() / 2));
                }
                done = &mut task.0 => {
                    let result = done.unwrap_or_else(|e| {
                        if e.is_panic() {
                            Err(Error::internal("Houve um defeito no motor deste pipeline."))
                        } else {
                            Err(Error::internal("O motor não parou a tempo e foi interrompido."))
                        }
                    });
                    self.take(&seen.borrow_and_update().clone());
                    break match leaving {
                        None => End::Engine(result),
                        // A carga terminou enquanto a mudança chegava. O fim vale.
                        Some((End::Changed, _)) if matches!(result, Ok(RunEnd::Finished { .. })) => End::Engine(result),
                        Some((why, _)) => {
                            if let Err(e) = result {
                                tracing::warn!(error = %e, "o motor falhou enquanto parava");
                            }
                            why
                        }
                    };
                }
                () = drain.cancelled(), if leaving.is_none() => {
                    cancel.cancel();
                    leaving = Some((End::Draining, Instant::now() + timings.drain));
                }
                changed = desired.changed(), if leaving.is_none() => {
                    let wanted = desired.borrow_and_update().clone();
                    if changed.is_err() || wanted.is_none_or(|w| w == plan.desired) {
                        continue;
                    }
                    // O aviso pode ser velho. O banco diz o que vale.
                    match Plan::read(&self.app, &self.id).await {
                        Err(e) => {
                            tracing::warn!(error = %e, "não foi possível ler a mudança");
                            if e.retryable() {
                                desired.mark_changed();
                                tokio::time::sleep(Duration::from_millis(100)).await;
                            } else {
                                // Continuar seria obedecer a uma configuração que já não vale. O laço de fora decide.
                                cancel.cancel();
                                leaving = Some((End::Changed, Instant::now() + HALT));
                            }
                        }
                        Ok(new) if new.desired.stop || new.idle() || new.core() != plan.core() => {
                            cancel.cancel();
                            leaving = Some((End::Changed, Instant::now() + HALT));
                        }
                        Ok(new) => {
                            limits.send_if_modified(|l| std::mem::replace(l, new.pipeline.spec.limits.clone()) != new.pipeline.spec.limits);
                            let base = plan.load.as_ref().and_then(|l| l.base);
                            plan = new;
                            if let Some(load) = &mut plan.load {
                                load.base = load.base.or(base);
                            }
                        }
                    }
                }
                _ = tick.tick() => {
                    if leaving.as_ref().is_some_and(|(_, until)| Instant::now() >= *until) {
                        tracing::warn!("o motor não parou a tempo");
                        task.0.abort();
                    }
                    if lost {
                        continue;
                    }
                    self.take(&seen.borrow_and_update().clone());
                    if let Err(e) = self.progress(&mut plan).await {
                        if e.kind == ErrorKind::Fenced && leaving.is_none() {
                            cancel.cancel();
                            leaving = Some((End::Lost, Instant::now()));
                        } else {
                            tracing::warn!(error = %e, "não foi possível gravar a situação");
                        }
                    }
                }
            }
        };
        (end, plan)
    }

    /// Traz para a situação o que o motor conta.
    fn take(&mut self, report: &RunReport) {
        let now = Instant::now();
        self.recent.push_back((now, report.totals));
        self.sweep.clone_from(&report.sweep);
        while self.recent.len() > 2 && self.recent.front().is_some_and(|(t, _)| now - *t > Duration::from_secs(5)) {
            self.recent.pop_front();
        }
        let status = &mut self.status;
        if status.phase != report.phase {
            status.since = Some(Utc::now());
        }
        status.phase = report.phase;
        status.message.clone_from(&report.message);
        (status.error, status.fix, status.retry_at) = (None, None, None);
        status.parts = report.parts.clone();
        status.totals = report.totals;
        status.lag = report.lag;
        status.streams.clone_from(&report.streams);
        if let Some(at) = report.last_delivery_at {
            status.last_delivery_at = Some(at);
            status.first_delivery_at.get_or_insert(at);
        }
        status.rates = match (self.recent.front(), self.recent.back()) {
            (Some((t0, a)), Some((t1, b))) if t1 > t0 => {
                let rate = |x: u64, y: u64| y.saturating_sub(x) as f64 / (*t1 - *t0).as_secs_f64();
                Rates {
                    read: rate(a.read, b.read),
                    delivered: rate(a.delivered, b.delivered),
                    read_bytes: rate(a.read_bytes, b.read_bytes),
                    written_bytes: rate(a.written_bytes, b.written_bytes),
                }
            }
            _ => Rates::default(),
        };
        if !report.recent.is_empty() {
            self.records = Some(report.recent.clone());
        }
    }

    fn enter(&mut self, phase: Phase, message: String) {
        let status = &mut self.status;
        status.phase = phase;
        status.message = message;
        (status.error, status.fix, status.retry_at, status.attempts) = (None, None, None, 0);
        status.rates = Rates::default();
        status.since = Some(Utc::now());
    }

    /// Grava a situação durante a execução, e o fim da cópia de um contínuo.
    async fn progress(&mut self, plan: &mut Plan) -> Result<()> {
        let copied = self.status.phase == Phase::Running && !plan.batch() && plan.load.is_some();
        // A vazão é uma média móvel e muda a cada volta, mesmo depois da última entrega. Ela sozinha espera a medida.
        let rates = std::mem::take(&mut self.status.rates);
        let text = crate::db::to_json(&self.status);
        self.status.rates = rates;
        let now = Saved { status: (text?, plan.desired.revision), rates };
        let since = self.sampled.0.elapsed();
        let quiet = self.saved.as_ref() == Some(&now) && self.sampled.1 == self.status.totals;
        let full = copied || since >= if quiet { QUIET } else { self.app.options.timings.sample };
        if !full && self.saved.as_ref().is_some_and(|s| s.status == now.status) {
            return Ok(());
        }
        let Cleaned { removed, message, can_confirm } = self.sweep.clone().unwrap_or_default();
        let saved = async {
            let mut tx = self.fenced().await?;
            self.write(&mut tx, plan, full).await?;
            let (id, number) = (&self.id, plan.number);
            if copied && store::end_load(&mut tx, id, number, LoadState::Done, removed, &message, can_confirm).await? {
                let event = self.copied(&mut tx, plan).await?;
                self.event(&mut tx, plan, event).await?;
            }
            tx.commit().await.map_err(db_error)
        };
        self.guarded(saved).await?;
        self.saved = Some(now);
        if full {
            self.sampled = (Instant::now(), self.status.totals);
            self.recorded.clone_from(&self.records);
        }
        if copied {
            plan.load = None;
            plan.desired.load = None;
            metrics::counter!("pipedeck_loads_total", "pipeline" => plan.pipeline.slug.clone(), "state" => "done")
                .increment(1);
        }
        Ok(())
    }

    /// O que dizer quando a cópia de um contínuo termina. Só a primeira começa de um destino vazio: as outras não veem o
    /// que saiu da origem enquanto a posição estava perdida, e só a limpeza acha essas linhas.
    async fn copied(&self, tx: &mut Tx, plan: &Plan) -> Result<NewEvent> {
        let delivered = plan.load.as_ref().and_then(|l| l.base).is_some_and(|b| b.delivered > 0);
        let caveat = self.sweep.as_ref().filter(|s| s.removed.is_some()).map_or("", |s| s.message.as_str());
        if plan.number <= 1 || !delivered {
            // A tabela pode ser de um pipeline que alguém apagou, e as linhas dele continuam lá.
            let (level, text) = if caveat.is_empty() {
                (Level::Success, "A cópia inicial terminou. O pipeline segue as mudanças.".to_owned())
            } else {
                (Level::Warning, format!("A cópia inicial terminou. {caveat} {}", self.next(tx, plan).await?))
            };
            return Ok(NewEvent::new(level, text));
        }
        let cleaned = match &self.sweep {
            Some(Cleaned { removed: Some(n), message, .. }) if message.is_empty() => {
                let text = format!("A carga {} terminou. A limpeza apagou {} do destino.", plan.number, counted(*n));
                return Ok(NewEvent::new(Level::Success, text));
            }
            Some(Cleaned { removed: Some(n), message, .. }) => {
                format!("A limpeza apagou {} do destino. {message} ", counted(*n))
            }
            Some(Cleaned { removed: None, message, .. }) => format!("A limpeza do destino não rodou: {message} "),
            None => String::new(),
        };
        let text = format!(
            "A carga {} terminou. {cleaned}Linhas que saíram da entrada antes dela podem continuar na saída. {}",
            plan.number,
            self.next(tx, plan).await?
        );
        Ok(NewEvent::new(Level::Warning, text))
    }

    /// Como achar as linhas que sobraram na saída. Quando dá, a verificação já começa.
    async fn next(&self, tx: &mut Tx, plan: &Plan) -> Result<String> {
        Ok(match checks::cannot_verify(&self.app.drivers, &plan.pipeline) {
            Some(why) => format!("{why} Para ter certeza, esvazie a tabela da saída e refaça a carga."),
            None => {
                store::open_verification(tx, &self.id, "Pipedeck").await?;
                "A verificação vai dizer quais.".into()
            }
        })
    }

    /// Grava uma situação que fica depois que o motor para. Uma falha aqui só atrasa a tela: a posse e o que a pessoa
    /// quer continuam certos no banco.
    async fn settle(&mut self, plan: &Plan, event: Option<NewEvent>) {
        let saved = async {
            let mut tx = self.fenced().await?;
            self.write(&mut tx, plan, true).await?;
            if let Some(event) = event {
                self.event(&mut tx, plan, event).await?;
            }
            tx.commit().await.map_err(db_error)
        };
        match self.guarded(saved).await {
            Ok(()) => self.sampled = (Instant::now(), self.status.totals),
            Err(e) => tracing::warn!(error = %e, "não foi possível gravar a situação"),
        }
    }

    /// Grava a última situação e solta o pipeline.
    async fn leave(&self, plan: &Plan) {
        let saved = async {
            let mut tx = self.fenced().await?;
            self.write(&mut tx, plan, true).await?;
            lease::release_in(&mut tx, &self.lease.name, self.lease.epoch).await?;
            tx.commit().await.map_err(db_error)
        };
        if let Err(e) = self.guarded(saved).await {
            tracing::warn!(error = %e, "não foi possível gravar a situação");
            self.release().await;
        }
    }

    /// Uma transação que só vale enquanto a posse é deste worker.
    async fn fenced(&self) -> Result<Tx> {
        let mut tx = self.app.db.begin().await?;
        lease::fence(&self.app.db, &mut tx, &self.lease.name, self.lease.epoch).await?;
        Ok(tx)
    }

    /// Uma gravação não pode segurar este laço até depois do prazo da posse.
    async fn guarded<T>(&self, work: impl Future<Output = Result<T>>) -> Result<T> {
        let limit = self.lease.remaining().min(self.app.options.timings.lease / 2);
        tokio::time::timeout(limit, work)
            .await
            .unwrap_or_else(|_| Err(Error::unavailable("O banco de estado não respondeu a tempo.")))
    }

    async fn write(&self, tx: &mut Tx, plan: &Plan, full: bool) -> Result<()> {
        let mut status = self.status.clone();
        status.updated_at = Some(Utc::now());
        store::save_status(tx, &self.id, &status, Some(plan.desired.revision)).await?;
        if let Some((load, base)) = plan.load.as_ref().and_then(|l| l.base.map(|b| (l, b))) {
            store::count_load(tx, &self.id, load.number, &base, &status.totals).await?;
        }
        if !full {
            return Ok(());
        }
        let (a, b) = (&self.sampled.1, &status.totals);
        let since = |a: u64, b: u64| b.saturating_sub(a) as f64;
        let window = Window {
            read: since(a.read, b.read),
            delivered: since(a.delivered, b.delivered),
            rejected: since(a.rejected, b.rejected),
            read_bytes: since(a.read_bytes, b.read_bytes),
            written_bytes: since(a.written_bytes, b.written_bytes),
            lag_seconds: status.lag.seconds,
        };
        history::add_sample(tx, &self.id, &window).await?;
        let same = |a: &Arc<_>| self.recorded.as_ref().is_some_and(|b| Arc::ptr_eq(a, b));
        if let Some(records) = self.records.as_ref().filter(|r| !same(r)) {
            let mut room = RECENT_BYTES;
            let fit = records.iter().take_while(|r| {
                let size = serde_json::to_string(r).map_or(usize::MAX, |t| t.len());
                let fits = size <= room;
                room = room.saturating_sub(size);
                fits
            });
            store::save_records(tx, &self.id, &fit.collect::<Vec<_>>()).await?;
        }
        Ok(())
    }

    async fn event(&self, tx: &mut Tx, plan: &Plan, event: NewEvent) -> Result<()> {
        history::add_event(tx, &event.pipeline(&self.id, &plan.pipeline.spec.name)).await
    }

    /// Espera antes de tentar de novo. Devolve algo quando este worker precisa soltar o pipeline. Uma mudança em relação a `plan` corta a espera: a pessoa pode ter consertado o que falhou.
    async fn pause(&mut self, wait: Duration, plan: Option<&Desired>) -> Option<End> {
        let mut desired = self.desired.clone();
        let changed = async {
            let Some(plan) = plan else { return std::future::pending().await };
            if desired.wait_for(|now| now.as_ref().is_some_and(|now| now != plan)).await.is_err() {
                std::future::pending::<()>().await;
            }
        };
        tokio::select! {
            () = tokio::time::sleep(wait) => None,
            () = changed => None,
            () = self.lease.lost() => Some(End::Lost),
            () = self.drain.cancelled() => Some(End::Draining),
        }
    }

    async fn release(&self) {
        if let Err(e) = lease::release(&self.app.db, &self.lease.name, self.lease.epoch).await {
            tracing::warn!(error = %e, "não foi possível soltar a posse");
        }
    }

    fn gone(&self) {
        tracing::warn!("este worker perdeu a posse do pipeline e parou");
        metrics::counter!("pipedeck_leases_lost_total").increment(1);
    }
}

fn counted(n: u64) -> String {
    format!("{} {}", thousands(n), if n == 1 { "registro" } else { "registros" })
}

/// A espera dobra até o máximo, com 20% de variação para os pipelines não voltarem todos juntos.
fn backoff(timings: &crate::options::Timings, attempts: u32) -> Duration {
    let factor = 2u32.saturating_pow(attempts.saturating_sub(1).min(16));
    let wait = timings.backoff.saturating_mul(factor).min(timings.backoff_max);
    wait.mul_f64(rand::random_range(0.8..=1.2))
}

/// Roda a verificação `verification` do pipeline `id`. Quem chama já tem a posse dela.
pub async fn verify(app: &App, id: &str, verification: &str, lease: Lease, stop: &CancellationToken) {
    let cancel = stop.child_token();
    let work = async {
        let mut tries = 0;
        loop {
            tries += 1;
            let result = compare(app, id, cancel.clone()).await;
            match result {
                Err(e) if e.retryable() && tries < 3 && !cancel.is_cancelled() => {
                    tracing::warn!(error = %e, "a verificação falhou e tenta de novo");
                    tokio::time::sleep(backoff(&app.options.timings, tries + 1)).await;
                }
                other => return other,
            }
        }
    };
    let result = tokio::select! {
        result = tokio::time::timeout(Duration::from_secs(12 * 3600), work) => {
            result.unwrap_or_else(|_| Err(Error::unavailable("A verificação passou de 12 horas e foi interrompida.")))
        }
        // A posse vence e outro worker recomeça a verificação.
        () = lease.lost() => return,
        () = stop.cancelled() => return lease.release(&app.db).await,
    };
    let (state, streams, message) = match result {
        Ok(streams) => {
            let (state, message) = verdict(&streams);
            (state, streams, message)
        }
        Err(e) => {
            let text = e.fix.map_or(e.message.clone(), |fix| format!("{} {fix}", e.message));
            (VerificationState::Failed, Vec::new(), text)
        }
    };
    let saved = async {
        let mut tx = app.db.begin().await?;
        lease::fence(&app.db, &mut tx, &lease.name, lease.epoch).await?;
        let name = store::find(&app.db, &mut tx, id).await?.pipeline.spec.name;
        store::close_verification(&mut tx, verification, state, &streams, &message).await?;
        let sum = |f: fn(&StreamVerification) -> u64| streams.iter().map(f).sum::<u64>();
        let event = match state {
            VerificationState::Match => {
                let text = "A verificação terminou: origem e destino têm as mesmas chaves.";
                NewEvent::new(Level::Success, format!("{text} {message}").trim_end())
            }
            VerificationState::Mismatch => NewEvent::new(
                Level::Warning,
                format!(
                    "A verificação achou diferenças: faltam {} e sobram {} no destino. {message}",
                    counted(sum(|s| s.missing)),
                    counted(sum(|s| s.extra))
                )
                .trim_end(),
            ),
            _ => NewEvent::new(Level::Error, format!("A verificação falhou: {message}")),
        };
        history::add_event(&mut tx, &event.pipeline(id, &name)).await?;
        tx.commit().await.map_err(db_error)
    };
    if let Err(e) = saved.await {
        tracing::warn!(error = %e, "não foi possível gravar o resultado da verificação");
    }
    lease.release(&app.db).await;
}

/// O resultado de uma verificação e o que ela deixou de fora. Um objeto que não foi comparado não está igual.
fn verdict(streams: &[StreamVerification]) -> (VerificationState, String) {
    let skipped: Vec<_> = streams.iter().filter_map(|s| Some((s, s.skipped.as_deref()?))).collect();
    if let (Some((_, why)), true) = (skipped.first(), skipped.len() == streams.len()) {
        return (VerificationState::Failed, format!("Nenhum objeto pôde ser comparado. {why}"));
    }
    let differs = streams.iter().any(|s| s.missing > 0 || s.extra > 0);
    let names: Vec<_> = skipped.iter().map(|(s, _)| s.stream.as_str()).collect();
    let message = if names.is_empty() { String::new() } else { format!("Ficou de fora: {}.", names.join(", ")) };
    (if differs { VerificationState::Mismatch } else { VerificationState::Match }, message)
}

async fn compare(app: &App, id: &str, cancel: CancellationToken) -> Result<Vec<StreamVerification>> {
    let plan = Plan::read(app, id).await?;
    let request = pipedeck_engine::VerifyRequest {
        source: app.drivers.driver(&plan.source.connector.kind)?,
        source_config: plan.source.config,
        destination: app.drivers.driver(&plan.destination.connector.kind)?,
        destination_config: plan.destination.config,
        spec: plan.pipeline.spec,
        mask_key: app.mask_key.clone(),
    };
    // Um defeito na comparação não derruba o worker.
    let work = (app.engine.verify)(request, cancel).instrument(tracing::Span::current());
    let mut task = Task(tokio::spawn(work));
    (&mut task.0).await.unwrap_or_else(|_| Err(Error::internal("Houve um defeito na verificação.")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_espera_dobra_e_tem_um_teto() {
        let timings = crate::options::Timings::default();
        let secs = |n| backoff(&timings, n).as_secs_f64();
        assert!((0.8..=1.2).contains(&secs(1)));
        assert!((3.2..=4.8).contains(&secs(3)));
        assert!((240.0..=360.0).contains(&secs(40)));
    }

    #[test]
    fn um_objeto_que_ficou_de_fora_nao_conta_como_igual() {
        let stream = |name: &str, skipped: Option<&str>, extra| StreamVerification {
            stream: name.into(),
            skipped: skipped.map(Into::into),
            extra,
            ..Default::default()
        };
        let out = stream("itens", Some("A tabela não tem chave."), 0);
        assert_eq!(verdict(&[stream("a", None, 0)]), (VerificationState::Match, String::new()));
        let (state, message) = verdict(&[stream("a", None, 0), out.clone()]);
        assert_eq!((state, message.as_str()), (VerificationState::Match, "Ficou de fora: itens."));
        assert_eq!(verdict(&[stream("a", None, 3), out.clone()]).0, VerificationState::Mismatch);
        let (state, message) = verdict(&[out]);
        assert_eq!(state, VerificationState::Failed);
        assert!(message.contains("A tabela não tem chave."), "{message}");
    }

    #[test]
    fn a_contagem_tem_ponto_de_milhar() {
        assert_eq!(counted(1), "1 registro");
        assert_eq!(counted(1_234_567), "1.234.567 registros");
        assert_eq!(counted(999), "999 registros");
    }
}
