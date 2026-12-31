//! Dois bancos descartáveis e um motor mínimo, que entrega passo a passo e sabe cair no meio.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use async_trait::async_trait;
use chrono::Utc;
use mysql_async::{Conn, Opts, OptsBuilder, Row, Value, prelude::Queryable};
use pipedeck_core::{
    Commit, Config, Error, Position, Result,
    change::Totals,
    driver::{
        Delivery, Destination, DestinationPlan, Driver, Notice, NoticeSink, PipelineKey, RejectSink, RowReject,
        SourceContext, SourceEnd, SourcePlan, SourceReject, SourceUnit, TableChanges, Tuning,
    },
    model::{StreamSpec, SyncMode},
};
use pipedeck_mysql::MySql;
use tokio::{
    sync::{RwLock, RwLockReadGuard, mpsc, watch},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;

/// Sobra para uma máquina ocupada. Um teste certo nunca espera tudo isso.
const PATIENCE: Duration = Duration::from_secs(45);
/// O binlog é do servidor inteiro. Quem apaga arquivos dele espera os outros testes.
pub static SERVER: RwLock<()> = RwLock::const_new(());

pub struct Lab {
    pub source: Conn,
    pub target: Conn,
    pub from: Config,
    pub to: Config,
    pub key: PipelineKey,
    pub streams: Vec<StreamSpec>,
    pub tuning: Tuning,
    pub options: Config,
    pub track_load: bool,
    /// Os destinos que já receberam linhas, como o Pipedeck lembra depois de uma queda.
    pub written: Vec<String>,
    /// O que o destino e a origem recusaram.
    pub refused: Arc<Mutex<Vec<RowReject>>>,
    pub source_rejects: Vec<SourceReject>,
    pub units: Vec<Seen>,
    /// O que a origem avisou, com as repetições.
    pub notices: Arc<Mutex<Vec<Notice>>>,
    shared: Option<RwLockReadGuard<'static, ()>>,
}

/// O que interessa de um passo que passou.
pub struct Seen {
    pub rows: usize,
    pub partial: bool,
    pub lag_at: bool,
    /// A cópia de todas as tabelas terminou.
    pub done: bool,
}

/// `mysql://usuário:senha@host:porta/banco`, do ambiente. Sem ele, o teste sai com um aviso.
pub fn address() -> Option<Opts> {
    let Ok(url) = std::env::var("PIPEDECK_TEST_MYSQL") else {
        eprintln!("PIPEDECK_TEST_MYSQL não está definida. O teste não rodou.");
        return None;
    };
    Some(Opts::from_url(&url).expect("PIPEDECK_TEST_MYSQL precisa ser um endereço de MySQL"))
}

pub fn config(address: &Opts, database: &str) -> Config {
    Config::from_values([
        ("host", address.ip_or_hostname().to_owned()),
        ("port", address.tcp_port().to_string()),
        ("database", database.to_owned()),
        ("user", address.user().unwrap_or("root").to_owned()),
    ])
    .with_secret("password", address.pass().unwrap_or_default())
}

pub async fn open(address: &Opts, database: Option<&str>) -> Conn {
    let options = OptsBuilder::from_opts(address.clone()).db_name(database).prefer_socket(false);
    let mut conn = Conn::new(options).await.expect("conecta");
    conn.query_drop("SET NAMES utf8mb4, time_zone = '+00:00', sql_mode = '', cte_max_recursion_depth = 10000000")
        .await
        .expect("sessão");
    conn
}

/// Roda cada comando do texto. Um comando termina em `;` no fim da linha.
pub async fn script(conn: &mut Conn, sql: &str) {
    for part in sql.split(";\n").map(|p| p.trim().trim_end_matches(';')).filter(|p| !p.is_empty()) {
        if let Err(e) = conn.query_drop(part).await {
            panic!("{e}\n{part}");
        }
    }
}

pub fn stream(source: &str, target: &str, keys: &[&str]) -> StreamSpec {
    StreamSpec { source: source.into(), target: target.into(), keys: keys.iter().map(|k| (*k).to_owned()).collect() }
}

impl Lab {
    pub async fn new(name: &str, sql: &str, streams: &[StreamSpec]) -> Option<Self> {
        let shared = SERVER.read().await;
        Some(Self { shared: Some(shared), ..Self::alone(name, sql, streams).await? })
    }

    /// Para quem já tem a trava do servidor.
    pub async fn alone(name: &str, sql: &str, streams: &[StreamSpec]) -> Option<Self> {
        let address = address()?;
        let mut admin = open(&address, None).await;
        let (from, to) = (format!("pd_{name}_src"), format!("pd_{name}_dst"));
        for database in [&from, &to] {
            admin.query_drop(format!("DROP DATABASE IF EXISTS {database}")).await.expect("apaga");
            admin.query_drop(format!("CREATE DATABASE {database}")).await.expect("cria");
        }
        let mut source = open(&address, Some(&from)).await;
        script(&mut source, sql).await;
        Some(Self {
            source,
            target: open(&address, Some(&to)).await,
            from: config(&address, &from),
            to: config(&address, &to),
            key: PipelineKey { id: format!("id-{name}"), slug: name.replace('_', "-") },
            streams: streams.to_vec(),
            tuning: Tuning { rows: 500, bytes: 1 << 20, wait: Duration::from_millis(20) },
            options: Config::default(),
            track_load: false,
            written: Vec::new(),
            refused: Arc::default(),
            source_rejects: Vec::new(),
            units: Vec::new(),
            notices: Arc::default(),
            shared: None,
        })
    }

    pub async fn on_source(&mut self, sql: &str) {
        script(&mut self.source, sql).await;
    }
    pub async fn on_target(&mut self, sql: &str) {
        script(&mut self.target, sql).await;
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
        MySql.destination(&self.to, plan).await.expect("destino")
    }

    /// Assume o destino e liga a origem no ponto em que ele parou, como o motor faz depois de uma queda.
    pub async fn start(&self, mode: SyncMode, epoch: i64, fresh: bool) -> Result<Running> {
        let mut destination = self.destination(epoch).await;
        let last = destination.recover().await?;
        self.attach(mode, epoch, fresh, destination, last).await
    }

    /// Liga só a origem. O destino já assumiu, ou assume depois.
    pub async fn attach(
        &self,
        mode: SyncMode,
        epoch: i64,
        fresh: bool,
        destination: Box<dyn Destination>,
        last: Option<Commit>,
    ) -> Result<Running> {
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
        let mut source = MySql.source(&self.from, plan).await?;
        source.notices(Arc::new(Ear(self.notices.clone())));
        let (out, units) = mpsc::channel(4);
        let (acked, seen) = watch::channel(from.clone());
        let cancel = CancellationToken::new();
        let context = SourceContext { from, out, acked: seen, cancel: cancel.clone() };
        let task = tokio::spawn(source.run(context));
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
            partial: unit.position.0.get("partial").is_some(),
            lag_at: unit.lag.at.is_some(),
            done: unit.position.0["tables"].as_object().is_some_and(|t| t.values().all(|t| t["done"] == true)),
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
    pub async fn until(&mut self, running: &mut Running, mut done: impl AsyncFnMut(&mut Self) -> bool) {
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
    pub async fn same(&mut self, source: &str, target: &str) -> bool {
        // A tabela do destino só existe depois da primeira linha.
        let Ok(target) = lines(&mut self.target, target).await else { return false };
        lines(&mut self.source, source).await.expect("origem") == target
    }

    pub async fn assert_same(&mut self, source: &str, target: &str) {
        let a = lines(&mut self.source, source).await.expect("origem");
        let b = lines(&mut self.target, target).await.expect("destino");
        for (a, b) in a.iter().zip(&b) {
            assert_eq!(a, b);
        }
        assert_eq!(a.len(), b.len(), "número de linhas");
    }

    pub async fn end(self) {
        let mut admin = open(&address().expect("endereço"), None).await;
        for database in [self.from.get("database"), self.to.get("database")].map(|d| d.expect("banco").to_owned()) {
            admin.query_drop(format!("DROP DATABASE {database}")).await.expect("apaga");
        }
        drop(self.shared);
    }
}

/// Cada linha em texto. A forma binária do protocolo não arredonda um `FLOAT`.
pub async fn lines(conn: &mut Conn, sql: &str) -> Result<Vec<String>, mysql_async::Error> {
    let rows: Vec<Row> = conn.exec(sql, ()).await?;
    let text = |v: Value| match v {
        Value::Bytes(b) => String::from_utf8(b).unwrap_or_else(|e| format!("{:02x?}", e.as_bytes())),
        other => format!("{other:?}"),
    };
    Ok(rows.into_iter().map(|r| r.unwrap().into_iter().map(text).collect::<Vec<_>>().join("|")).collect())
}

pub async fn one<T: mysql_async::prelude::FromValue + Send + 'static>(conn: &mut Conn, sql: &str) -> T {
    conn.exec_first::<T, _, _>(sql, ()).await.expect("consulta").expect("uma linha")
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

struct Ear(Arc<Mutex<Vec<Notice>>>);

#[async_trait]
impl NoticeSink for Ear {
    async fn notice(&self, notice: Notice) -> Result<()> {
        self.0.lock().expect("trava").push(notice);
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
