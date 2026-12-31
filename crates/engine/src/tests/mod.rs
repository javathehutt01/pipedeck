//! Testes do motor inteiro, com o conector e o estado em memória.

mod crash;
mod delivery;
mod leak;
mod lost_table;
mod notices;
mod random;
mod replay;
mod steps;
mod sweep;
mod verify;

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};

use pipedeck_core::{
    Config, Result, Secret,
    change::LOAD_COLUMN,
    driver::{PipelineKey, Tuning},
    model::{DeadLetterState, Limits, Phase, PipelineSpec, Step, StreamSpec, SyncMode},
};
use serde_json::{Value, json};
use tokio::{sync::watch, task::JoinHandle, time::Instant};
use tokio_util::sync::CancellationToken;

use crate::{
    RunEnd, RunReport, RunRequest, run,
    testkit::{Memory, MemoryState, StoredRejection},
};

pub const SLUG: &str = "loja";

pub fn step(kind: &str, config: Value) -> Step {
    serde_json::from_value(json!({"id": format!("s-{kind}"), "kind": kind, "config": config})).unwrap()
}

pub fn stream(name: &str, keys: &[&str]) -> StreamSpec {
    let keys = keys.iter().map(|k| (*k).to_owned()).collect();
    StreamSpec { source: name.into(), target: format!("copy_{name}"), keys }
}

/// Uma origem, um destino e um estado, com um pipeline entre eles.
pub struct Lab {
    pub source: Memory,
    pub destination: Memory,
    pub state: MemoryState,
    pub spec: PipelineSpec,
    pub load: i64,
    pub fresh: bool,
    pub confirm_sweep: bool,
    pub mixed: bool,
    pub limits: watch::Sender<Limits>,
    epoch: AtomicI64,
}

/// Uma execução em andamento.
pub struct Live {
    pub work: JoinHandle<Result<RunEnd>>,
    pub cancel: CancellationToken,
    pub report: watch::Receiver<RunReport>,
}

impl Live {
    pub async fn stop(self) -> Result<RunEnd> {
        self.cancel.cancel();
        self.work.await.unwrap()
    }
}

impl Lab {
    /// A tabela `orders`, com a chave `id`, um texto e um número.
    pub fn new(mode: SyncMode, steps: Vec<Step>) -> Self {
        let source = Memory::new("memory");
        source.create_table("orders", Memory::schema(&[("id", "int"), ("status", "text"), ("total", "int")]), &["id"]);
        let destination = Memory::new("memory");
        destination.set_tuning(Tuning { rows: 5, bytes: 1 << 20, wait: Duration::from_millis(5) });
        let spec: PipelineSpec = serde_json::from_value(json!({
            "name": "Loja", "source_id": "a", "destination_id": "b", "streams": [],
            "sync": {"mode": if mode == SyncMode::Batch { "batch" } else { "continuous" }},
        }))
        .unwrap();
        let spec = PipelineSpec { streams: vec![stream("orders", &["id"])], steps, ..spec };
        Self {
            source,
            destination,
            state: MemoryState::new(),
            spec,
            load: 1,
            fresh: false,
            confirm_sweep: false,
            mixed: false,
            limits: watch::Sender::new(Limits::default()),
            epoch: AtomicI64::new(0),
        }
    }

    pub fn request(&self) -> RunRequest {
        RunRequest {
            pipeline: PipelineKey { id: SLUG.into(), slug: SLUG.into() },
            spec: self.spec.clone(),
            epoch: self.epoch.fetch_add(1, Ordering::SeqCst) + 1,
            load: self.load,
            fresh: self.fresh,
            confirm_sweep: self.confirm_sweep,
            mixed: self.mixed,
            source: Arc::new(self.source.clone()),
            source_config: Config::default(),
            destination: Arc::new(self.destination.clone()),
            destination_config: Config::default(),
            state: Arc::new(self.state.clone()),
            mask_key: Secret::new("chave de teste"),
            limits: self.limits.subscribe(),
        }
    }

    pub fn start(&self) -> Live {
        let (tx, report) = watch::channel(RunReport::default());
        let cancel = CancellationToken::new();
        let work = tokio::spawn(run(self.request(), tx, cancel.clone()));
        Live { work, cancel, report }
    }

    /// Uma execução até o fim.
    pub async fn once(&self) -> Result<RunEnd> {
        let live = self.start();
        tokio::time::timeout(Duration::from_secs(120), live.work).await.expect("a execução não terminou").unwrap()
    }

    /// Todas as mudanças da origem foram entregues e liberadas.
    pub fn caught_up(&self, live: &Live) -> bool {
        let copied = {
            let report = live.report.borrow();
            report.phase == Phase::Running && !report.streams.is_empty() && report.streams.iter().all(|s| s.copied)
        };
        let resending = self.letters_in(DeadLetterState::Resending) > 0;
        copied && !resending && self.source.released(SLUG) == self.source.log_len()
    }

    /// Segue até alcançar a origem e para. Um erro no caminho volta na hora.
    pub async fn follow(&self) -> Result<RunReport> {
        let mut live = self.start();
        let deadline = Instant::now() + Duration::from_secs(20);
        while !self.caught_up(&live) {
            tokio::select! {
                end = &mut live.work => return end.unwrap().map(|_| panic!("a execução terminou sozinha")),
                () = tokio::time::sleep(Duration::from_millis(5)) => {}
            }
            assert!(Instant::now() < deadline, "não alcançou a origem: {:?}", live.report.borrow());
        }
        let report = live.report.borrow().clone();
        live.stop().await.map(|_| report)
    }

    /// A posição se perdeu e a pessoa manda refazer a carga: o que mudou desde a última leitura não aparece no log.
    pub fn reload(&mut self) {
        self.source.truncate_log();
        self.load += 1;
    }

    /// O mesmo pedido que o servidor faria agora: a carga só é nova enquanto nenhuma entrega dela está no estado.
    pub fn resume(&mut self) {
        self.fresh = self.state.commit(SLUG).is_none_or(|c| c.load != self.load);
    }

    /// As linhas do destino, sem a marca da carga.
    pub fn rows(&self) -> Vec<Value> {
        let mut rows = self.destination.rows("copy_orders");
        rows.iter_mut().filter_map(Value::as_object_mut).for_each(|r| _ = r.remove(LOAD_COLUMN));
        rows
    }
    pub fn totals(&self) -> pipedeck_core::change::Totals {
        self.state.commit(SLUG).map(|c| c.totals).unwrap_or_default()
    }
    pub fn letters(&self) -> Vec<StoredRejection> {
        self.state.dead_letters(SLUG)
    }
    pub fn letters_in(&self, state: DeadLetterState) -> usize {
        self.letters().iter().filter(|l| l.state == state).count()
    }
}

pub fn order(id: i64, status: &str, total: i64) -> Value {
    json!({"id": id, "status": status, "total": total})
}

pub fn by_id(rows: Vec<Value>) -> BTreeMap<i64, Value> {
    rows.into_iter().map(|r| (r["id"].as_i64().unwrap(), r)).collect()
}
