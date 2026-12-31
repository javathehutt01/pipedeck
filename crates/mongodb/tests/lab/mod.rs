//! Dois bancos descartáveis e um motor mínimo, que entrega passo a passo e sabe cair no meio.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use async_trait::async_trait;
use chrono::Utc;
use futures::TryStreamExt;
use mongodb::{
    Client, Collection, Database,
    bson::{Bson, Document, doc},
};
use pipedeck_core::{
    Commit, Config, Error, Position, Result,
    change::Totals,
    driver::{
        Delivery, Destination, DestinationPlan, Driver, Notice, NoticeSink, PipelineKey, RejectSink, RowReject,
        SourceContext, SourceEnd, SourcePlan, SourceReject, SourceUnit, TableChanges, Tuning,
    },
    model::{StreamSpec, SyncMode},
};
use pipedeck_mongodb::MongoDb;
use tokio::{
    sync::{RwLock, RwLockReadGuard, mpsc, watch},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;

/// Sobra para uma máquina ocupada. Um teste certo nunca espera tudo isso.
const PATIENCE: Duration = Duration::from_secs(20);
/// Uma falha provocada vale para o servidor inteiro. Quem provoca espera os outros testes.
pub static SERVER: RwLock<()> = RwLock::const_new(());

pub struct Lab {
    pub client: Client,
    pub source: Database,
    pub target: Database,
    pub from: Config,
    pub to: Config,
    pub key: PipelineKey,
    pub streams: Vec<StreamSpec>,
    pub tuning: Tuning,
    pub options: Config,
    pub to_options: Config,
    pub track_load: bool,
    /// Os destinos que esta carga já encheu, como o motor informa.
    pub written: Vec<String>,
    /// O que a origem avisou.
    pub notices: Arc<Mutex<Vec<Notice>>>,
    /// O que o destino e a origem recusaram.
    pub refused: Arc<Mutex<Vec<RowReject>>>,
    pub source_rejects: Vec<SourceReject>,
    /// Linhas de cada passo que passou.
    pub units: Vec<usize>,
    shared: Option<RwLockReadGuard<'static, ()>>,
}

/// O endereço do servidor de testes. Sem ele, o teste sai com um aviso.
pub fn address() -> Option<String> {
    let found = std::env::var("PIPEDECK_TEST_MONGODB").ok();
    if found.is_none() {
        eprintln!("PIPEDECK_TEST_MONGODB não está definida. O teste não rodou.");
    }
    found
}

/// O conector tem campos próprios para o usuário e a senha, e o endereço dos testes traz os dois.
pub fn config(address: &str, database: &str) -> Config {
    let (scheme, rest) = address.split_once("://").expect("PIPEDECK_TEST_MONGODB precisa ser um endereço de MongoDB");
    let Some((login, rest)) = rest.rsplit_once('@') else {
        return Config::from_values([("uri", address), ("database", database)]);
    };
    let (user, password) = login.split_once(':').expect("usuário:senha");
    Config::from_values([("uri", &*format!("{scheme}://{rest}")), ("database", database), ("user", user)])
        .with_secret("password", password)
}

pub fn stream(source: &str, target: &str, keys: &[&str]) -> StreamSpec {
    StreamSpec { source: source.into(), target: target.into(), keys: keys.iter().map(|k| (*k).to_owned()).collect() }
}

impl Lab {
    pub async fn new(name: &str, streams: &[StreamSpec]) -> Option<Self> {
        let shared = SERVER.read().await;
        Some(Self { shared: Some(shared), ..Self::at(&address()?, name, streams).await })
    }

    /// Para outro servidor, ou para quem já tem a trava.
    pub async fn at(address: &str, name: &str, streams: &[StreamSpec]) -> Self {
        let client = Client::with_uri_str(address).await.expect("conecta");
        let (from, to) = (format!("pd_{name}_src"), format!("pd_{name}_dst"));
        for database in [&from, &to] {
            client.database(database).drop().await.expect("apaga");
        }
        Self {
            source: client.database(&from),
            target: client.database(&to),
            client,
            from: config(address, &from),
            to: config(address, &to),
            key: PipelineKey { id: format!("id-{name}"), slug: name.replace('_', "-") },
            streams: streams.to_vec(),
            tuning: Tuning { rows: 500, bytes: 1 << 20, wait: Duration::from_millis(20) },
            options: Config::default(),
            to_options: Config::default(),
            track_load: false,
            written: Vec::new(),
            notices: Arc::default(),
            refused: Arc::default(),
            source_rejects: Vec::new(),
            units: Vec::new(),
            shared: None,
        }
    }

    pub fn from(&self, name: &str) -> Collection<Document> {
        self.source.collection(name)
    }
    pub fn to(&self, name: &str) -> Collection<Document> {
        self.target.collection(name)
    }

    pub async fn destination(&self, epoch: i64) -> Box<dyn Destination> {
        let plan = DestinationPlan {
            pipeline: self.key.clone(),
            epoch,
            streams: self.streams.clone(),
            options: self.to_options.clone(),
            track_load: self.track_load,
            written: self.written.clone(),
        };
        MongoDb.destination(&self.to, plan).await.expect("destino")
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
        let mut source = MongoDb.source(&self.from, plan).await?;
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

    /// Entrega um passo e confirma. `None` quando a origem acabou.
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
        self.units.push(rows);
        self.source_rejects.extend(unit.rejects.iter().cloned());
        running.seq += 1;
        running.totals.read += (rows + unit.rejects.len()) as u64;
        running.totals.rejected += unit.rejects.len() as u64;
        running.totals.delivered += rows as u64;
        let delivery = Delivery {
            commit: Commit {
                epoch: running.epoch,
                seq: running.seq,
                position: unit.position.clone(),
                totals: running.totals,
                load: running.load,
                at: Utc::now(),
            },
            tables: tables.into_values().collect(),
        };
        self.write(running.destination.as_mut(), delivery).await
    }

    pub async fn write(&self, destination: &mut dyn Destination, delivery: Delivery) -> Result<()> {
        let sink = Sink { commit: delivery.commit.clone(), rows: self.refused.clone() };
        destination.write(delivery, &sink).await.map(|_| ())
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

    /// Informa se os campos dados são iguais nos dois lados.
    pub async fn same(&self, name: &str, fields: &[&str]) -> bool {
        all(&self.from(name), fields).await == all(&self.to(name), fields).await
    }

    pub async fn assert_same(&self, name: &str, fields: &[&str]) {
        let (a, b) = (all(&self.from(name), fields).await, all(&self.to(name), fields).await);
        for (a, b) in a.iter().zip(&b) {
            assert_eq!(a, b);
        }
        assert_eq!(a.len(), b.len(), "número de documentos");
    }

    pub async fn end(self) {
        for database in [self.source, self.target] {
            database.drop().await.expect("apaga");
        }
        drop(self.shared);
    }
}

/// O conector grava todo inteiro com 64 bits.
fn wide(value: Option<&Bson>) -> Bson {
    match value {
        Some(Bson::Int32(n)) => Bson::Int64((*n).into()),
        other => other.cloned().unwrap_or(Bson::Null),
    }
}

/// Todos os documentos, na ordem do `_id`, com os campos dados e o `_id` em texto.
pub async fn all(coll: &Collection<Document>, fields: &[&str]) -> Vec<Document> {
    let docs: Vec<Document> = coll.find(doc! {}).await.expect("lê").try_collect().await.expect("lê");
    let id = |d: &Document| match d.get("_id") {
        Some(Bson::ObjectId(id)) => id.to_hex(),
        Some(Bson::String(id)) => id.clone(),
        other => format!("{other:?}").replace("Int32", "Int64"),
    };
    let mut kept: Vec<Document> = docs
        .iter()
        .map(|d| {
            let mut out = doc! { "_id": id(d) };
            out.extend(fields.iter().map(|f| ((*f).to_owned(), wide(d.get(f)))));
            out
        })
        .collect();
    kept.sort_by_key(|d| d.get_str("_id").expect("texto").to_owned());
    kept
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
        let drain = async {
            while let Some(unit) = self.units.recv().await {
                self.acked.send_replace(Some(unit.position));
            }
        };
        tokio::time::timeout(PATIENCE, drain).await.expect("parou");
        self.task.await.expect("tarefa").expect_err("esperava um erro")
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

struct Ear(Arc<Mutex<Vec<Notice>>>);

#[async_trait]
impl NoticeSink for Ear {
    async fn notice(&self, notice: Notice) -> Result<()> {
        self.0.lock().expect("trava").push(notice);
        Ok(())
    }
}
