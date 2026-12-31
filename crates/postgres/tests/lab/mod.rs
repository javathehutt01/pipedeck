//! Dois bancos descartáveis e um motor mínimo, que entrega passo a passo e sabe cair no meio.

use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use async_trait::async_trait;
use chrono::Utc;
use pipedeck_core::{
    Commit, Config, Error, Position, Result,
    change::Totals,
    driver::{
        Delivery, Destination, DestinationPlan, Driver, Notice, NoticeSink, PipelineKey, RejectSink, RowReject,
        SourceContext, SourceEnd, SourcePlan, SourceReject, SourceUnit, TableChanges, Tuning,
    },
    model::{StreamSpec, SyncMode},
};
use pipedeck_postgres::Postgres;
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
};
use tokio_postgres::{Client, NoTls};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use crate::drift::listen;

/// Sobra para uma máquina ocupada. Um teste certo nunca espera tudo isso.
const PATIENCE: Duration = Duration::from_secs(120);

pub struct Lab {
    pub source: Client,
    pub target: Client,
    pub from: Config,
    pub to: Config,
    pub key: PipelineKey,
    pub streams: Vec<StreamSpec>,
    pub tuning: Tuning,
    pub options: Config,
    pub track_load: bool,
    /// As tabelas que já receberam linhas, como o motor conta depois de uma queda.
    pub written: Vec<String>,
    pub board: Board,
    /// O que o destino e a origem recusaram.
    pub refused: Arc<Mutex<Vec<RowReject>>>,
    pub source_rejects: Vec<SourceReject>,
    pub units: Vec<Seen>,
}

/// O que interessa de um passo que passou.
pub struct Seen {
    pub rows: usize,
    pub unset: bool,
    pub partial: bool,
    pub lag_at: bool,
}

/// `postgres://usuário:senha@host:porta/banco`, do ambiente. Sem ele, o teste sai com um aviso.
pub fn address() -> Option<tokio_postgres::Config> {
    let Ok(url) = std::env::var("PIPEDECK_TEST_POSTGRES") else {
        eprintln!("PIPEDECK_TEST_POSTGRES não está definida. O teste não rodou.");
        return None;
    };
    Some(url.parse().expect("PIPEDECK_TEST_POSTGRES precisa ser um endereço de Postgres"))
}

pub fn config(address: &tokio_postgres::Config, database: &str) -> Config {
    let tokio_postgres::config::Host::Tcp(host) = &address.get_hosts()[0] else { panic!("use TCP") };
    let password = String::from_utf8_lossy(address.get_password().unwrap_or_default()).into_owned();
    Config::from_values([
        ("host", host.clone()),
        ("port", address.get_ports()[0].to_string()),
        ("database", database.to_owned()),
        ("user", address.get_user().unwrap_or("postgres").to_owned()),
    ])
    .with_secret("password", password)
}

async fn open(address: &tokio_postgres::Config, database: &str) -> Client {
    let mut address = address.clone();
    let (client, connection) = address.dbname(database).connect(NoTls).await.expect("conecta");
    tokio::spawn(connection);
    client
}

pub fn stream(source: &str, target: &str, keys: &[&str]) -> StreamSpec {
    StreamSpec { source: source.into(), target: target.into(), keys: keys.iter().map(|k| (*k).to_owned()).collect() }
}

impl Lab {
    pub async fn new(name: &str, sql: &str, streams: &[StreamSpec]) -> Option<Self> {
        let address = address()?;
        let admin = open(&address, "postgres").await;
        let slot = format!("pipedeck_{name}");
        admin
            .batch_execute(&format!(
                "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = '{slot}'; \
                 SELECT pg_sleep(0.1); SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '{slot}'"
            ))
            .await
            .expect("limpa o slot");
        let (from, to) = (format!("pd_{name}_src"), format!("pd_{name}_dst"));
        for database in [&from, &to] {
            admin.batch_execute(&format!("DROP DATABASE IF EXISTS {database} WITH (FORCE)")).await.expect("apaga");
            admin.batch_execute(&format!("CREATE DATABASE {database}")).await.expect("cria");
        }
        let source = open(&address, &from).await;
        source.batch_execute(sql).await.expect("prepara a origem");
        Some(Self {
            source,
            target: open(&address, &to).await,
            from: config(&address, &from),
            to: config(&address, &to),
            key: PipelineKey { id: format!("id-{name}"), slug: name.replace('_', "-") },
            streams: streams.to_vec(),
            tuning: Tuning { rows: 500, bytes: 1 << 20, wait: Duration::from_millis(20) },
            options: Config::default(),
            track_load: false,
            written: Vec::new(),
            board: Board::default(),
            refused: Arc::default(),
            source_rejects: Vec::new(),
            units: Vec::new(),
        })
    }

    pub fn slot(&self) -> String {
        self.key.snake()
    }

    pub async fn destination(&self, epoch: i64) -> Box<dyn Destination> {
        let plan = DestinationPlan {
            pipeline: self.key.clone(),
            epoch,
            streams: self.streams.clone(),
            options: Config::default(),
            track_load: self.track_load,
            written: self.written.clone(),
        };
        Postgres.destination(&self.to, plan).await.expect("destino")
    }

    /// Assume o destino e liga a origem no ponto em que ele parou, como o motor faz depois de uma queda.
    pub async fn start(&self, mode: SyncMode, epoch: i64, fresh: bool) -> Result<Running> {
        let mut destination = self.destination(epoch).await;
        let last = destination.recover().await?;
        let from = last.as_ref().map(|c| c.position.clone()).filter(|_| !fresh);
        let load = last.as_ref().map_or(1, |c| c.load + i64::from(fresh));
        let plan = SourcePlan {
            pipeline: self.key.clone(),
            streams: self.streams.clone(),
            mode,
            options: self.options.clone(),
            load,
            tuning: self.tuning,
        };
        let mut source = Postgres.source(&self.from, plan).await?;
        source.notices(Arc::new(self.board.clone()));
        let (out, units) = mpsc::channel(4);
        let (acked, seen) = watch::channel(from.clone());
        let cancel = CancellationToken::new();
        let context = SourceContext { from, out, acked: seen, cancel: cancel.clone() };
        listen();
        let span = tracing::info_span!("pipeline", pipeline_id = %self.key.slug);
        let task = tokio::spawn(source.run(context).instrument(span));
        let seq = last.as_ref().map_or(0, |c| c.seq);
        let totals = last.map(|c| c.totals).unwrap_or_default();
        Ok(Running { destination, units, acked, cancel, task, epoch, load, seq, totals })
    }

    /// Entrega um passo e confirma. `Err` com o fim da origem quando ela acabou.
    pub async fn step(&mut self, running: &mut Running) -> Result<Option<SourceUnit>> {
        let wait = tokio::time::timeout(PATIENCE, running.units.recv());
        let Some(unit) = wait.await.expect("a origem ficou muda") else { return Ok(None) };
        self.deliver(running, &unit).await?;
        running.acked.send_replace(Some(unit.position.clone()));
        Ok(Some(unit))
    }

    pub async fn deliver(&mut self, running: &mut Running, unit: &SourceUnit) -> Result<()> {
        let mut tables: BTreeMap<String, TableChanges> = BTreeMap::new();
        for batch in &unit.batches {
            let spec = self.streams.iter().find(|s| s.source == *batch.stream).expect("objeto do pipeline");
            tables
                .entry(spec.target.clone())
                .or_insert_with(|| TableChanges {
                    target: spec.target.as_str().into(),
                    keys: spec.keys.clone(),
                    batches: vec![],
                })
                .batches
                .push(batch.clone());
        }
        let rows: usize = unit.batches.iter().map(|b| b.len()).sum();
        self.units.push(Seen {
            rows,
            unset: unit.batches.iter().any(|b| !b.unset.is_empty()),
            partial: unit.position.0.get("partial").is_some(),
            lag_at: unit.lag.at.is_some(),
        });
        self.source_rejects.extend(unit.rejects.iter().cloned());
        running.seq += 1;
        running.totals.read += (rows + unit.rejects.len()) as u64;
        running.totals.rejected += unit.rejects.len() as u64;
        running.totals.delivered += rows as u64;
        let commit = Commit {
            epoch: running.epoch,
            seq: running.seq,
            position: unit.position.clone(),
            totals: running.totals,
            load: running.load,
            at: Utc::now(),
        };
        let sink = Sink { commit: commit.clone(), rows: self.refused.clone() };
        let delivery = Delivery { commit, tables: tables.into_values().collect() };
        running.destination.write(delivery, &sink).await?;
        Ok(())
    }

    /// Entrega até a condição valer ou a origem acabar.
    pub async fn until(&mut self, running: &mut Running, mut done: impl AsyncFnMut(&Self) -> bool) {
        let end = Instant::now() + PATIENCE;
        while !done(self).await {
            assert!(Instant::now() < end, "a condição não valeu a tempo");
            match tokio::time::timeout(Duration::from_millis(200), running.units.recv()).await {
                Ok(Some(unit)) => {
                    self.deliver(running, &unit).await.expect("entrega");
                    running.acked.send_replace(Some(unit.position.clone()));
                }
                Ok(None) => panic!("a origem parou antes: {:?}", (&mut running.task).await),
                Err(_) => {}
            }
        }
    }

    /// Uma carga em batch, do começo ao fim.
    pub async fn load(&mut self, epoch: i64, fresh: bool) -> Result<Running> {
        let mut running = self.start(SyncMode::Batch, epoch, fresh).await?;
        while self.step(&mut running).await?.is_some() {}
        assert_eq!((&mut running.task).await.expect("tarefa")?, SourceEnd::Finished);
        Ok(running)
    }

    /// Informa se as duas consultas dão o mesmo resultado.
    pub async fn same(&self, source: &str, target: &str) -> bool {
        // A tabela do destino só existe depois da primeira linha.
        let Ok(target) = lines(&self.target, target).await else { return false };
        lines(&self.source, source).await.expect("origem") == target
    }

    pub async fn assert_same(&self, source: &str, target: &str) {
        let (a, b) =
            (lines(&self.source, source).await.expect("origem"), lines(&self.target, target).await.expect("destino"));
        for (a, b) in a.iter().zip(&b) {
            assert_eq!(a, b);
        }
        assert_eq!(a.len(), b.len(), "número de linhas");
    }

    pub async fn end(self) {
        Postgres.teardown(&self.from, &self.key).await.expect("limpa a origem");
        Postgres.teardown(&self.from, &self.key).await.expect("limpar de novo também serve");
        let databases = [self.from.get("database"), self.to.get("database")].map(|d| d.expect("banco").to_owned());
        drop((self.source, self.target));
        let admin = open(&address().expect("endereço"), "postgres").await;
        for database in databases {
            admin.batch_execute(&format!("DROP DATABASE {database} WITH (FORCE)")).await.expect("apaga");
        }
    }
}

pub async fn lines(client: &Client, sql: &str) -> Result<Vec<String>, tokio_postgres::Error> {
    let rows = client.query(&format!("SELECT q::text FROM ({sql}) q"), &[]).await?;
    rows.iter().map(|r| r.try_get(0)).collect()
}

pub async fn one<T: for<'a> tokio_postgres::types::FromSql<'a>>(client: &Client, sql: &str) -> T {
    client.query_one(sql, &[]).await.expect("consulta").get(0)
}

pub struct Running {
    pub destination: Box<dyn Destination>,
    pub units: mpsc::Receiver<SourceUnit>,
    pub acked: watch::Sender<Option<Position>>,
    pub cancel: CancellationToken,
    pub task: JoinHandle<Result<SourceEnd>>,
    pub epoch: i64,
    pub load: i64,
    pub seq: u64,
    pub totals: Totals,
}

impl Running {
    /// Para como um processo que morre: sem aviso e sem confirmar mais nada.
    pub fn crash(self) {
        self.task.abort();
    }
    pub async fn stop(mut self) {
        self.cancel.cancel();
        let end = tokio::time::timeout(Duration::from_secs(5), self.task).await.expect("parou em 5 s");
        assert_eq!(end.expect("tarefa").expect("sem erro"), SourceEnd::Cancelled);
        self.destination.close().await.expect("fecha");
    }
    /// Espera a origem parar com um erro.
    pub async fn failure(mut self) -> Error {
        let drain = async { while self.units.recv().await.is_some() {} };
        tokio::time::timeout(PATIENCE, drain).await.expect("parou");
        self.task.await.expect("tarefa").expect_err("esperava um erro")
    }
}

/// Os avisos gravados. Enquanto ele falha, nenhum fica.
#[derive(Clone, Default)]
pub struct Board {
    pub told: Arc<Mutex<Vec<Notice>>>,
    pub failing: Arc<AtomicBool>,
}

impl Board {
    pub fn all(&self) -> Vec<Notice> {
        self.told.lock().expect("trava").clone()
    }
}

#[async_trait]
impl NoticeSink for Board {
    async fn notice(&self, notice: Notice) -> Result<()> {
        if self.failing.load(Ordering::SeqCst) {
            return Err(Error::unavailable("O banco de estado não respondeu."));
        }
        self.told.lock().expect("trava").push(notice);
        Ok(())
    }
}

pub struct Sink {
    pub commit: Commit,
    pub rows: Arc<Mutex<Vec<RowReject>>>,
}

#[async_trait]
impl RejectSink for Sink {
    async fn reject(&self, rows: Vec<RowReject>) -> Result<Commit> {
        let mut commit = self.commit.clone();
        commit.totals.delivered -= rows.len() as u64;
        commit.totals.rejected += rows.len() as u64;
        self.rows.lock().expect("trava").extend(rows);
        Ok(commit)
    }
}
