//! O worker: pega pipelines sem dono, executa cada um e solta tudo antes de sair.
//!
//! Ninguém distribui o trabalho. Cada worker faz a mesma conta com os mesmos dados do banco e pega só o que cabe a ele:
//! o próximo da fila vai para quem tem mais vagas. Se dois workers fizerem contas diferentes, a posse decide.

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use pipedeck_core::{Error, Result};
use sysinfo::{ProcessRefreshKind, ProcessesToUpdate, System};
use tokio::{
    sync::watch,
    task::{Id, JoinSet},
};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use super::runner::{self, Runner};
use crate::{
    App, VERSION,
    lease::{self, Beat, Holdings, Keeper, Lease},
    store::{
        pipelines::{self as store, Desired},
        workers::{self, Slots},
    },
};

/// Um pipeline que ninguém pega por este tempo vai para qualquer worker com vaga. Isto cobre um worker que aparece vivo
/// no banco e não consegue assumir nada.
const ANYONE_AFTER: Duration = Duration::from_secs(5);

pub struct Worker {
    app: Arc<App>,
    id: String,
    keeper: Keeper,
    draining: Arc<AtomicBool>,
    drain: CancellationToken,
    main: tokio::task::JoinHandle<()>,
}

impl Worker {
    pub fn start(app: &Arc<App>) -> Result<Self> {
        let id = uuid::Uuid::now_v7().to_string();
        let (holdings, draining) = (Holdings::default(), Arc::new(AtomicBool::new(false)));
        let timings = app.options.timings;
        let keeper = Keeper::start(
            &app.db,
            &id,
            holdings.clone(),
            timings.lease,
            timings.renew,
            vital_signs(app, &id, draining.clone()),
        )?;
        app.health.watch(keeper.last_beat());
        let drain = CancellationToken::new();
        let pool = Pool {
            app: app.clone(),
            id: id.clone(),
            holdings,
            drain: drain.clone(),
            running: HashMap::new(),
            tasks: JoinSet::new(),
            verifying: None,
            seen: HashMap::new(),
        };
        tracing::info!(worker = %app.options.worker_name, capacity = app.options.worker_capacity, "worker pronto");
        Ok(Self { app: app.clone(), id, keeper, draining, drain, main: tokio::spawn(pool.run()) })
    }

    /// Volta só se o laço que pega pipelines parar sozinho. O processo continuaria de pé e renovaria o sinal de vida sem
    /// executar nada.
    pub async fn broke(&mut self) -> Error {
        let defect = (&mut self.main).await.is_err();
        Error::internal(if defect { "O worker parou por um defeito." } else { "O worker parou sozinho." })
    }

    /// Para de aceitar trabalho, espera os pipelines entregarem o que está no ar e solta todos.
    pub async fn stop(mut self) {
        self.draining.store(true, Ordering::Relaxed);
        self.drain.cancel();
        let limit = self.app.options.timings.drain + Duration::from_secs(5);
        if !self.main.is_finished() && tokio::time::timeout(limit, &mut self.main).await.is_err() {
            tracing::warn!("um pipeline não parou a tempo; a posse dele vence sozinha");
            self.main.abort();
        }
        if let Err(e) = workers::remove(&self.app.db, &self.id).await {
            tracing::warn!(error = %e, "não foi possível avisar que o worker saiu");
        }
        self.keeper.stop().await;
    }
}

/// O sinal de vida, com o uso de CPU e de memória deste processo.
fn vital_signs(app: &App, id: &str, draining: Arc<AtomicBool>) -> Beat {
    let cores = std::thread::available_parallelism().map_or(1, std::num::NonZero::get);
    let base = workers::Beat {
        id: id.to_owned(),
        name: app.options.worker_name.clone(),
        version: VERSION.to_owned(),
        draining: false,
        started_at: crate::db::now_ms(),
        cpu_percent: 0.0,
        memory_bytes: 0,
        cores: i64::try_from(cores).unwrap_or(1),
        capacity: i64::from(app.options.worker_capacity),
    };
    // Sem estes números, o worker ainda trabalha. A tela mostra zero.
    let system = Mutex::new(System::new().ok());
    let own = sysinfo::get_current_pid().ok();
    Box::new(move |db| {
        let mut beat = workers::Beat { draining: draining.load(Ordering::Relaxed), ..base.clone() };
        let mut system = system.lock().unwrap_or_else(PoisonError::into_inner);
        if let (Some(pid), Some(system)) = (own, system.as_mut()) {
            let what = ProcessRefreshKind::nothing().with_cpu().with_memory();
            system.refresh_processes_specifics(ProcessesToUpdate::Some(&[pid]), false, what);
            if let Some(process) = system.process(pid) {
                beat.cpu_percent = f64::from(process.cpu_usage()) / cores as f64;
                beat.memory_bytes = i64::try_from(process.memory()).unwrap_or(i64::MAX);
            }
        }
        Box::pin(async move { workers::beat(db, &beat).await })
    })
}

struct Running {
    task: Id,
    desired: watch::Sender<Option<Desired>>,
    /// Alguém pode ter pedido um reenvio.
    resends: Arc<AtomicBool>,
}

/// Os pipelines deste worker.
struct Pool {
    app: Arc<App>,
    id: String,
    holdings: Holdings,
    drain: CancellationToken,
    running: HashMap<String, Running>,
    tasks: JoinSet<()>,
    /// Uma verificação por vez: ela lê duas tabelas inteiras.
    verifying: Option<Id>,
    /// Quando este worker viu cada pipeline sem dono pela primeira vez.
    seen: HashMap<String, Instant>,
}

impl Pool {
    async fn run(mut self) {
        let mut tick = tokio::time::interval(self.app.options.timings.poll);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = self.drain.cancelled() => break,
                Some(done) = self.tasks.join_next_with_id() => {
                    self.ended(done);
                    continue;
                }
                _ = tick.tick() => {}
            }
            let round = async {
                self.inform().await?;
                self.take_pipelines().await?;
                self.take_verification().await
            };
            // Sem banco, os pipelines seguem até o prazo da posse. A renovação cuida disso.
            if let Err(e) = round.await {
                tracing::warn!(error = %e, "o worker não conseguiu procurar trabalho");
            }
            metrics::gauge!("pipedeck_worker_pipelines").set(self.running.len() as f64);
            metrics::gauge!("pipedeck_worker_capacity").set(f64::from(self.app.options.worker_capacity));
        }
        while let Some(done) = self.tasks.join_next_with_id().await {
            self.ended(done);
        }
    }

    fn ended(&mut self, done: Result<(Id, ()), tokio::task::JoinError>) {
        let id = match done {
            Ok((id, ())) => id,
            Err(e) => {
                tracing::error!("a supervisão de um pipeline causou um defeito");
                e.id()
            }
        };
        self.running.retain(|_, r| r.task != id);
        self.verifying = self.verifying.filter(|v| *v != id);
    }

    /// Conta a cada pipeline o que a pessoa quer dele agora.
    async fn inform(&mut self) -> Result<()> {
        if self.running.is_empty() {
            return Ok(());
        }
        for (id, wanted) in store::desired(&self.app.db, &self.id).await? {
            if let Some(running) = self.running.get(&id) {
                running.desired.send_if_modified(|now| now.replace(wanted.clone()).as_ref() != Some(&wanted));
            }
        }
        let resending = store::resending(&self.app.db).await?;
        for (id, running) in &self.running {
            running.resends.store(resending.contains(id), Ordering::Relaxed);
        }
        Ok(())
    }

    async fn take_pipelines(&mut self) -> Result<()> {
        let waiting = store::waiting(&self.app.db).await?;
        self.seen.retain(|id, _| waiting.contains(id));
        let mut room = (self.app.options.worker_capacity as usize).saturating_sub(self.running.len());
        if waiting.is_empty() || room == 0 {
            return Ok(());
        }
        let now = Instant::now();
        let mine = share(&waiting, workers::free_slots(&self.app.db).await?, &self.id);
        for id in waiting {
            let since = *self.seen.entry(id.clone()).or_insert(now);
            if room == 0 || self.running.contains_key(&id) || self.drain.is_cancelled() {
                continue;
            }
            if !mine.contains(&id) && now - since < ANYONE_AFTER {
                continue;
            }
            let name = lease::pipeline(&id);
            let Some(lease) =
                self.holdings.claim(&self.app.db, &name, &self.id, self.app.options.timings.lease).await?
            else {
                continue;
            };
            room -= 1;
            self.seen.remove(&id);
            self.execute(id, lease);
        }
        Ok(())
    }

    fn execute(&mut self, id: String, lease: Lease) {
        let span = tracing::info_span!("pipeline", pipeline_id = %id, epoch = lease.epoch);
        let (desired, seen) = watch::channel(None);
        let resends = Arc::new(AtomicBool::new(true));
        let runner = Runner::new(self.app.clone(), id.clone(), lease, seen, self.drain.clone(), resends.clone());
        let task = self.tasks.spawn(runner.run().instrument(span)).id();
        self.running.insert(id, Running { task, desired, resends });
    }

    async fn take_verification(&mut self) -> Result<()> {
        if self.verifying.is_some() {
            return Ok(());
        }
        for (verification, pipeline) in store::open_verifications(&self.app.db).await? {
            let name = lease::verification(&verification);
            let Some(lease) =
                self.holdings.claim(&self.app.db, &name, &self.id, self.app.options.timings.lease).await?
            else {
                continue;
            };
            let span = tracing::info_span!("verification", pipeline_id = %pipeline);
            let (app, stop) = (self.app.clone(), self.drain.clone());
            let work = async move { runner::verify(&app, &pipeline, &verification, lease, &stop).await };
            self.verifying = Some(self.tasks.spawn(work.instrument(span)).id());
            break;
        }
        Ok(())
    }
}

/// O que cabe a este worker: cada pipeline da fila vai para quem tem mais vagas. No empate, o menor id.
fn share(waiting: &[String], mut slots: Vec<Slots>, me: &str) -> Vec<String> {
    let mut mine = Vec::new();
    for id in waiting {
        let best = slots.iter_mut().filter(|s| s.free > 0).max_by(|a, b| a.free.cmp(&b.free).then(b.id.cmp(&a.id)));
        let Some(best) = best else { break };
        best.free -= 1;
        if best.id == me {
            mine.push(id.clone());
        }
    }
    mine
}

/// Um worker sem vaga nunca executa nada, e quem instala precisa saber disso.
pub fn check_capacity(capacity: u32) -> Result<()> {
    if capacity == 0 {
        return Err(Error::invalid("A capacidade do worker é zero.")
            .with_fix("Defina PIPEDECK_WORKER_CAPACITY com 1 ou mais, ou use pipedeck server."));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cada_pipeline_vai_para_um_worker_so_e_o_mais_livre_recebe_mais() {
        let waiting: Vec<String> = (0..6).map(|n| format!("p{n}")).collect();
        let slots = || [("a", 1), ("b", 4), ("c", 0)].map(|(id, free)| Slots { id: id.into(), free }).to_vec();
        let (a, b, c) = (share(&waiting, slots(), "a"), share(&waiting, slots(), "b"), share(&waiting, slots(), "c"));
        assert_eq!((a.len(), b.len(), c.len()), (1, 4, 0));
        assert!(a.iter().all(|id| !b.contains(id)));
        // Não há vaga para o último. Ele espera.
        assert!(!a.contains(&waiting[5]) && !b.contains(&waiting[5]));
    }
}
