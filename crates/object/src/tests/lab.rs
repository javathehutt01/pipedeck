//! Os mesmos testes na memória e em cada serviço que o ambiente informar, com um motor mínimo que sabe cair no meio.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use chrono::Utc;
use futures::TryStreamExt;
use object_store::{ObjectStoreExt, PutPayload, memory::InMemory, path::Path};
use pipedeck_core::{
    Commit, Config, Error, Position, Result,
    change::Totals,
    driver::{
        Delivery, Destination, DestinationPlan, PipelineKey, RejectSink, RowReject, Source, SourceContext, SourceEnd,
        SourcePlan, SourceReject, SourceUnit, TableChanges, Tuning,
    },
    json::encode_rows,
    model::{StreamSpec, SyncMode},
};
use serde_json::Value;
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;

use crate::{
    conn::{Flavor, Store},
    dest::FileDestination,
    source::FileSource,
};

pub const PATIENCE: Duration = Duration::from_secs(60);

pub struct Lab {
    pub store: Store,
    pub key: PipelineKey,
    pub streams: Vec<StreamSpec>,
    pub tuning: Tuning,
    pub options: Config,
    pub output: Config,
    pub refused: Arc<Mutex<Vec<RowReject>>>,
    pub written: Vec<String>,
}

/// `http://usuário:senha@host:porta/bucket`, a forma que `scripts/test-services.sh` escreve.
pub fn s3_config(url: &str) -> Config {
    let (scheme, rest) = url.split_once("://").expect("endereço");
    let (login, rest) = rest.rsplit_once('@').expect("usuário");
    let (host, bucket) = rest.split_once('/').expect("bucket");
    let (user, password) = login.split_once(':').expect("senha");
    let endpoint = format!("{scheme}://{host}");
    Config::from_values([("endpoint", endpoint.as_str()), ("bucket", bucket), ("access_key", user)])
        .with_secret("secret_key", password)
}

/// Os serviços à mão: a memória sempre, e os que têm um endereço no ambiente.
fn stores(name: &str) -> Vec<(&'static str, Store)> {
    let prefix = format!("{name}-{}", Utc::now().timestamp_micros());
    let mut stores = vec![("memória", Store::new(Arc::new(InMemory::new()), &prefix).expect("memória"))];
    let mut add = |label, variable: &str, flavor, config: fn(&str) -> Config| match std::env::var(variable) {
        Ok(url) => {
            let mut config = config(&url);
            config.values.insert("prefix".into(), prefix.clone());
            stores.push((label, Store::open(flavor, &config).expect(label)));
        }
        Err(_) => eprintln!("{variable} não está definida. O teste rodou só na memória."),
    };
    add("S3", "PIPEDECK_TEST_S3", Flavor::S3, s3_config);
    add("GCS", "PIPEDECK_TEST_GCS", Flavor::Gcs, |url| {
        let (endpoint, bucket) = url.rsplit_once('/').expect("bucket");
        // Um simulador não confere quem pede, e a credencial dele diz isso.
        let key = r#"{"private_key":"","private_key_id":"","client_email":"","disable_oauth":true}"#;
        Config::from_values([("endpoint", endpoint), ("bucket", bucket)]).with_secret("credentials", key)
    });
    // `http://conta@host:porta/contêiner`, com a chave pública do Azurite.
    add("Azure", "PIPEDECK_TEST_AZURE", Flavor::Azure, |url| {
        let (account, rest) = url.trim_start_matches("http://").split_once('@').expect("conta");
        let (host, container) = rest.split_once('/').expect("contêiner");
        let endpoint = format!("http://{host}/{account}");
        Config::from_values([("endpoint", endpoint.as_str()), ("account", account), ("container", container)])
            .with_secret(
                "key",
                "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==",
            )
    });
    stores
}

/// Roda o teste em cada serviço, um depois do outro, e limpa a pasta dele.
pub async fn each(name: &str, test: impl AsyncFn(&mut Lab)) {
    for (label, store) in stores(name) {
        eprintln!("== {label}");
        let mut lab = Lab {
            store,
            key: PipelineKey { id: name.into(), slug: name.into() },
            streams: vec![StreamSpec { source: "in".into(), target: "out".into(), keys: vec!["id".into()] }],
            tuning: Tuning { rows: 10, bytes: 1 << 20, wait: Duration::from_millis(20) },
            options: Config::from_values([("interval", "1")]),
            output: Config::default(),
            refused: Arc::default(),
            written: Vec::new(),
        };
        test(&mut lab).await;
        for path in lab.names(".").await {
            lab.remove(&path).await;
        }
    }
}

impl Lab {
    pub fn path(&self, name: &str) -> Path {
        self.store.at(name).expect("nome").expect("nome")
    }
    pub async fn put(&self, name: &str, bytes: impl Into<Vec<u8>>) {
        self.store.inner.put(&self.path(name), PutPayload::from(bytes.into())).await.expect("grava");
    }
    pub async fn remove(&self, name: &str) {
        self.store.inner.delete(&self.path(name)).await.expect("apaga");
    }
    /// Todos os arquivos de uma pasta, com o nome a partir da pasta do conector.
    pub async fn names(&self, folder: &str) -> Vec<String> {
        let root = self.store.at(folder).expect("pasta");
        let depth = self.store.root().map_or(0, |r| r.as_ref().len() + 1);
        let found: Vec<_> = self.store.inner.list(root.as_ref()).try_collect().await.expect("lista");
        let mut names: Vec<String> = found.into_iter().map(|m| m.location.as_ref()[depth..].to_owned()).collect();
        names.sort();
        names
    }

    pub fn source(&self, mode: SyncMode, from: Option<Position>, room: usize) -> Reading {
        let plan = SourcePlan {
            pipeline: self.key.clone(),
            streams: self.streams.clone(),
            mode,
            options: self.options.clone(),
            load: 1,
            tuning: self.tuning,
        };
        let source: Box<dyn Source> = Box::new(FileSource::new(self.store.clone(), plan).expect("origem"));
        let (out, units) = mpsc::channel(room);
        let (acked, seen) = watch::channel(from.clone());
        let cancel = CancellationToken::new();
        let task = tokio::spawn(source.run(SourceContext { from, out, acked: seen, cancel: cancel.clone() }));
        Reading { units, _acked: acked, cancel, task }
    }

    pub fn destination(&self, epoch: i64) -> FileDestination {
        self.try_destination(epoch).expect("destino")
    }

    pub fn try_destination(&self, epoch: i64) -> Result<FileDestination> {
        let plan = DestinationPlan {
            pipeline: self.key.clone(),
            epoch,
            streams: self.streams.clone(),
            options: self.output.clone(),
            track_load: false,
            written: self.written.clone(),
        };
        FileDestination::new(self.store.clone(), plan)
    }

    /// Assume o destino e liga a origem no ponto em que ele parou, como o motor faz depois de uma queda.
    pub async fn start(&self, epoch: i64) -> Result<Running> {
        let mut destination = self.destination(epoch);
        let last = destination.recover().await?;
        let reading = self.source(SyncMode::Batch, last.as_ref().map(|c| c.position.clone()), 4);
        let seq = last.as_ref().map_or(0, |c| c.seq);
        let totals = last.map(|c| c.totals).unwrap_or_default();
        Ok(Running { destination, reading, epoch, seq, totals })
    }

    /// Entrega um passo. `false`: a origem acabou.
    pub async fn step(&self, running: &mut Running) -> Result<bool> {
        let Some(unit) = running.reading.next().await else { return Ok(false) };
        self.deliver(running, &unit, false).await?;
        Ok(true)
    }

    /// `broken`: guardar uma recusa falha, e a entrega cai com os arquivos já gravados e sem confirmar.
    pub async fn deliver(&self, running: &mut Running, unit: &SourceUnit, broken: bool) -> Result<()> {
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
        let mut totals = running.totals;
        totals.read += (rows + unit.rejects.len()) as u64;
        totals.rejected += unit.rejects.len() as u64;
        totals.delivered += rows as u64;
        let commit = Commit {
            epoch: running.epoch,
            seq: running.seq + 1,
            position: unit.position.clone(),
            totals,
            load: 1,
            at: Utc::now(),
        };
        let sink = Sink { commit: commit.clone(), rows: self.refused.clone(), broken };
        running.destination.write(Delivery { commit, tables: tables.into_values().collect() }, &sink).await?;
        (running.seq, running.totals) = (running.seq + 1, totals);
        Ok(())
    }

    pub async fn load(&self, epoch: i64) -> Result<Running> {
        let mut running = self.start(epoch).await?;
        while self.step(&mut running).await? {}
        assert_eq!((&mut running.reading.task).await.expect("tarefa")?, SourceEnd::Finished);
        Ok(running)
    }

    /// As linhas de uma pasta, lidas por uma origem nova.
    pub async fn lines(&self, folder: &str) -> Vec<Value> {
        let lab = Self {
            store: self.store.clone(),
            key: self.key.clone(),
            streams: vec![StreamSpec { source: folder.into(), ..self.streams[0].clone() }],
            tuning: Tuning::default(),
            options: Config::default(),
            output: Config::default(),
            refused: Arc::default(),
            written: Vec::new(),
        };
        let (units, end) = lab.source(SyncMode::Batch, None, 4).all().await;
        end.expect("lê até o fim");
        lines(&units)
    }
}

/// Os números da coluna `id`, na ordem em que chegaram, seja ela número ou texto.
pub fn ids(lines: &[Value]) -> Vec<u64> {
    lines
        .iter()
        .map(|l| l["id"].as_u64().unwrap_or_else(|| l["id"].as_str().expect("id").parse().expect("id")))
        .collect()
}

pub fn lines(units: &[SourceUnit]) -> Vec<Value> {
    units.iter().flat_map(|u| &u.batches).flat_map(|b| encode_rows(&b.rows, 0..b.len()).expect("linhas")).collect()
}

pub struct Reading {
    pub units: mpsc::Receiver<SourceUnit>,
    _acked: watch::Sender<Option<Position>>,
    pub cancel: CancellationToken,
    pub task: JoinHandle<Result<SourceEnd>>,
}

impl Reading {
    pub async fn next(&mut self) -> Option<SourceUnit> {
        tokio::time::timeout(PATIENCE, self.units.recv()).await.expect("a origem ficou muda")
    }
    /// Todos os passos até a origem acabar.
    pub async fn all(mut self) -> (Vec<SourceUnit>, Result<SourceEnd>) {
        let mut units = Vec::new();
        while let Some(unit) = self.next().await {
            units.push(unit);
        }
        (units, self.task.await.expect("tarefa"))
    }
    pub async fn stop(self) {
        self.cancel.cancel();
        let end = tokio::time::timeout(Duration::from_secs(5), self.task).await.expect("parou em 5 s");
        assert_eq!(end.expect("tarefa").expect("sem erro"), SourceEnd::Cancelled);
    }
}

pub fn rejects(units: &[SourceUnit]) -> Vec<&SourceReject> {
    units.iter().flat_map(|u| &u.rejects).collect()
}

pub struct Running {
    pub destination: FileDestination,
    pub reading: Reading,
    pub epoch: i64,
    pub seq: u64,
    pub totals: Totals,
}

pub struct Sink {
    pub commit: Commit,
    pub rows: Arc<Mutex<Vec<RowReject>>>,
    pub broken: bool,
}

#[async_trait]
impl RejectSink for Sink {
    async fn reject(&self, rows: Vec<RowReject>) -> Result<Commit> {
        if self.broken {
            return Err(Error::unavailable("caiu no meio"));
        }
        let mut commit = self.commit.clone();
        commit.totals.delivered -= rows.len() as u64;
        commit.totals.rejected += rows.len() as u64;
        self.rows.lock().expect("trava").extend(rows);
        Ok(commit)
    }
}
