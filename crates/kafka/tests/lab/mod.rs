//! Um Kafka de verdade e um motor mínimo, que entrega passo a passo e sabe cair no meio.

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
use pipedeck_kafka::Kafka;
use rdkafka::{
    ClientConfig, Offset, TopicPartitionList,
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    consumer::{BaseConsumer, Consumer},
    error::{KafkaError, RDKafkaErrorCode},
    message::Message,
    producer::{BaseProducer, BaseRecord, Producer},
};
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;

/// Sobra para uma máquina ocupada. Um teste certo nunca espera tudo isso.
pub const PATIENCE: Duration = Duration::from_secs(90);

pub type Row = (Option<String>, Option<String>);

pub struct Lab {
    pub brokers: String,
    pub config: Config,
    pub key: PipelineKey,
    pub streams: Vec<StreamSpec>,
    pub tuning: Tuning,
    pub options: Config,
    pub output: Config,
    pub refused: Arc<Mutex<Vec<RowReject>>>,
    pub source_rejects: Vec<SourceReject>,
    /// O que o motor diz que esta carga já encheu.
    pub written: Vec<String>,
    pub board: Board,
    pub admin: AdminClient<DefaultClientContext>,
}

/// `endereço:porta`, do ambiente. Sem ele, o teste sai com um aviso.
pub fn address(variable: &str) -> Option<String> {
    let found = std::env::var(variable).ok();
    if found.is_none() {
        eprintln!("{variable} não está definida. O teste não rodou.");
    }
    found
}

pub fn text(value: &str) -> Option<String> {
    Some(value.to_owned())
}

impl Lab {
    /// Um tópico de entrada e um de saída, com nomes que não se repetem entre as execuções.
    pub async fn new(name: &str, partitions: i32, settings: &[(&str, &str)], keys: &[&str]) -> Option<Self> {
        let brokers = address("PIPEDECK_TEST_KAFKA")?;
        let slug = format!("{name}-{}-{}", std::process::id(), Utc::now().timestamp_millis());
        let admin: AdminClient<DefaultClientContext> =
            ClientConfig::new().set("bootstrap.servers", &brokers).create().expect("cliente");
        let lab = Self {
            config: Config::from_values([("brokers", brokers.clone())]),
            streams: vec![StreamSpec {
                source: format!("{slug}.in"),
                target: format!("{slug}.out"),
                keys: keys.iter().map(|k| (*k).to_owned()).collect(),
            }],
            key: PipelineKey { id: format!("id-{slug}"), slug },
            brokers,
            tuning: Tuning { rows: 50, bytes: 1 << 20, wait: Duration::from_millis(20) },
            options: Config::default(),
            output: Config::default(),
            refused: Arc::default(),
            source_rejects: Vec::new(),
            written: Vec::new(),
            board: Board::default(),
            admin,
        };
        lab.create(&lab.input(), partitions, settings).await;
        Some(lab)
    }

    pub fn input(&self) -> String {
        self.streams[0].source.clone()
    }
    pub fn target(&self) -> String {
        self.streams[0].target.clone()
    }
    pub fn commits(&self) -> String {
        format!("_pipedeck.{}.commits", self.key.slug)
    }

    pub async fn create(&self, topic: &str, partitions: i32, settings: &[(&str, &str)]) {
        let topic =
            settings.iter().fold(NewTopic::new(topic, partitions, TopicReplication::Fixed(1)), |t, (k, v)| t.set(k, v));
        for result in self.admin.create_topics([&topic], &AdminOptions::new()).await.expect("cria") {
            result.expect("cria");
        }
    }

    /// Manda mensagens. `None` na partição deixa a chave escolher.
    pub fn produce(&self, rows: impl IntoIterator<Item = (Option<i32>, Row)>) {
        self.produce_to(&self.input(), rows);
    }

    pub fn produce_to(&self, topic: &str, rows: impl IntoIterator<Item = (Option<i32>, Row)>) {
        let producer: BaseProducer = ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .set("message.max.bytes", "8000000")
            .create()
            .expect("produtor");
        send(&producer, topic, rows);
        producer.flush(PATIENCE).expect("chegou");
    }

    /// Apaga o começo de uma partição, como a retenção faz.
    pub async fn expire(&self, partition: i32, before: i64) {
        let mut list = TopicPartitionList::new();
        list.add_partition_offset(&self.input(), partition, Offset::Offset(before)).expect("partição");
        self.admin.delete_records(&list, &AdminOptions::new()).await.expect("apaga");
    }

    /// Uma transação de outro programa, que confirma ou desiste.
    pub fn transaction(&self, rows: impl IntoIterator<Item = (Option<i32>, Row)>, commit: bool) {
        let producer: BaseProducer = ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .set("transactional.id", format!("outro-{}", self.key.slug))
            .create()
            .expect("produtor");
        producer.init_transactions(PATIENCE).expect("assume");
        producer.begin_transaction().expect("abre");
        send(&producer, &self.input(), rows);
        producer.flush(PATIENCE).expect("chegou");
        if commit { producer.commit_transaction(PATIENCE) } else { producer.abort_transaction(PATIENCE) }
            .expect("fecha");
    }

    /// O tópico inteiro, como outro programa o vê, por partição e com o número de cada mensagem.
    pub fn read(&self, topic: &str) -> Vec<(i32, i64, Row)> {
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .set("group.id", "conferencia")
            .set("isolation.level", "read_committed")
            .set("enable.partition.eof", "true")
            .create()
            .expect("leitor");
        let metadata = consumer.fetch_metadata(Some(topic), PATIENCE).expect("tópico");
        let mut open = metadata.topics()[0].partitions().len();
        let mut list = TopicPartitionList::new();
        for p in metadata.topics()[0].partitions() {
            list.add_partition_offset(topic, p.id(), Offset::Beginning).expect("partição");
        }
        consumer.assign(&list).expect("lê");
        let mut found = Vec::new();
        let end = Instant::now() + PATIENCE;
        while open > 0 {
            assert!(Instant::now() < end, "o tópico não terminou");
            match consumer.poll(Duration::from_millis(200)) {
                Some(Ok(m)) => {
                    let text = |b: Option<&[u8]>| b.map(|b| String::from_utf8_lossy(b).into_owned());
                    found.push((m.partition(), m.offset(), (text(m.key()), text(m.payload()))));
                }
                Some(Err(KafkaError::PartitionEOF(_))) => open -= 1,
                // O cliente tenta de novo sozinho.
                Some(Err(KafkaError::MessageConsumption(
                    RDKafkaErrorCode::AllBrokersDown | RDKafkaErrorCode::BrokerTransportFailure,
                ))) => {}
                Some(Err(e)) => panic!("{e}"),
                None => {}
            }
        }
        found.sort();
        found
    }

    /// Só as mensagens, na ordem de cada partição.
    pub fn rows(&self, topic: &str) -> Vec<Row> {
        self.read(topic).into_iter().map(|r| r.2).collect()
    }

    pub async fn destination(&self, epoch: i64) -> Box<dyn Destination> {
        let plan = DestinationPlan {
            pipeline: self.key.clone(),
            epoch,
            streams: self.streams.clone(),
            options: self.output.clone(),
            track_load: false,
            written: self.written.clone(),
        };
        Kafka.destination(&self.config, plan).await.expect("destino")
    }

    pub async fn source(&self, mode: SyncMode, from: Option<Position>, room: usize) -> Result<Reading> {
        let plan = SourcePlan {
            pipeline: self.key.clone(),
            streams: self.streams.clone(),
            mode,
            options: self.options.clone(),
            load: 1,
            tuning: self.tuning,
        };
        let mut source = Kafka.source(&self.config, plan).await?;
        source.notices(Arc::new(self.board.clone()));
        let (out, units) = mpsc::channel(room);
        let (acked, seen) = watch::channel(from.clone());
        let cancel = CancellationToken::new();
        let task = tokio::spawn(source.run(SourceContext { from, out, acked: seen, cancel: cancel.clone() }));
        Ok(Reading { units, _acked: acked, cancel, task })
    }

    /// Assume o destino e liga a origem no ponto em que ele parou, como o motor faz depois de uma queda.
    pub async fn start(&self, mode: SyncMode, epoch: i64) -> Result<Running> {
        let mut destination = self.destination(epoch).await;
        let last = destination.recover().await?;
        let reading = self.source(mode, last.as_ref().map(|c| c.position.clone()), 4).await?;
        let seq = last.as_ref().map_or(0, |c| c.seq);
        let totals = last.map(|c| c.totals).unwrap_or_default();
        Ok(Running { destination, reading, epoch, seq, totals })
    }

    /// Entrega um passo. `false`: a origem acabou.
    pub async fn step(&mut self, running: &mut Running) -> Result<bool> {
        let wait = tokio::time::timeout(PATIENCE, running.reading.units.recv());
        let Some(unit) = wait.await.expect("a origem ficou muda") else { return Ok(false) };
        self.deliver(running, &unit, false).await?;
        Ok(true)
    }

    /// `broken`: guardar uma recusa falha, e a entrega cai com as linhas já no Kafka e a transação aberta.
    pub async fn deliver(&mut self, running: &mut Running, unit: &SourceUnit, broken: bool) -> Result<()> {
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
        self.source_rejects.extend(unit.rejects.iter().cloned());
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

    /// Entrega até a condição valer.
    pub async fn until(&mut self, running: &mut Running, mut done: impl FnMut(&Self) -> bool) {
        let end = Instant::now() + PATIENCE;
        while !done(self) {
            assert!(Instant::now() < end, "a condição não valeu a tempo");
            match tokio::time::timeout(Duration::from_millis(200), running.reading.units.recv()).await {
                Ok(Some(unit)) => self.deliver(running, &unit, false).await.expect("entrega"),
                Ok(None) => panic!("a origem parou antes: {:?}", (&mut running.reading.task).await),
                Err(_) => {}
            }
        }
    }

    /// Uma carga em batch, do ponto gravado até o fim.
    pub async fn load(&mut self, epoch: i64) -> Result<Running> {
        let mut running = self.start(SyncMode::Batch, epoch).await?;
        while self.step(&mut running).await? {}
        assert_eq!((&mut running.reading.task).await.expect("tarefa")?, SourceEnd::Finished);
        Ok(running)
    }

    pub async fn end_topic(&self, topic: &str) {
        self.admin.delete_topics(&[topic], &AdminOptions::new()).await.expect("apaga");
        // O nome só fica livre um instante depois.
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    pub async fn end(self) {
        let names = [self.input(), self.target(), self.commits()];
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        // O teste pode não ter criado todos.
        self.admin.delete_topics(&names, &AdminOptions::new()).await.expect("apaga");
    }
}

fn send(producer: &BaseProducer, topic: &str, rows: impl IntoIterator<Item = (Option<i32>, Row)>) {
    for (partition, (key, value)) in rows {
        let mut record: BaseRecord<'_, str, str> = BaseRecord::to(topic);
        (record.partition, record.key, record.payload) = (partition, key.as_deref(), value.as_deref());
        producer.send(record).map_err(|e| e.0).expect("envia");
        producer.poll(Duration::ZERO);
    }
}

pub struct Reading {
    pub units: mpsc::Receiver<SourceUnit>,
    _acked: watch::Sender<Option<Position>>,
    pub cancel: CancellationToken,
    pub task: JoinHandle<Result<SourceEnd>>,
}

impl Reading {
    /// Todos os passos até a origem acabar.
    pub async fn all(mut self) -> (Vec<SourceUnit>, Result<SourceEnd>) {
        let mut units = Vec::new();
        while let Some(unit) = tokio::time::timeout(PATIENCE, self.units.recv()).await.expect("a origem ficou muda") {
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

pub struct Running {
    pub destination: Box<dyn Destination>,
    pub reading: Reading,
    pub epoch: i64,
    pub seq: u64,
    pub totals: Totals,
}

impl Running {
    /// Fecha o destino de uma carga que terminou.
    pub async fn stop_destination(mut self) {
        self.destination.close().await.expect("fecha");
    }
    pub async fn stop(mut self) {
        self.reading.stop().await;
        self.destination.close().await.expect("fecha");
    }
}

/// Guarda os avisos da origem. `broken`: o estado não grava.
#[derive(Clone, Default)]
pub struct Board {
    pub notices: Arc<Mutex<Vec<Notice>>>,
    pub broken: Arc<AtomicBool>,
}

#[async_trait]
impl NoticeSink for Board {
    async fn notice(&self, notice: Notice) -> Result<()> {
        if self.broken.load(Ordering::Relaxed) {
            return Err(Error::unavailable("o estado caiu"));
        }
        self.notices.lock().expect("trava").push(notice);
        Ok(())
    }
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
