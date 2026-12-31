//! A gravação. Os dados e a posição entram na mesma transação do Kafka.
//!
//! Depois de qualquer falha, este objeto não tenta adivinhar o que ficou: ele larga o produtor, e o próximo `recover`
//! lê o tópico de controle. A transação que ficou aberta é desfeita pelo Kafka quando o novo produtor assume o nome.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use async_trait::async_trait;
use pipedeck_core::{
    Commit, Error, ErrorKind, Result,
    driver::{Delivery, Destination, DestinationPlan, Receipt, RejectSink, RowReject, TableChanges, vanished},
};
use rdkafka::{
    error::{KafkaError, KafkaResult, RDKafkaErrorCode},
    producer::{BaseProducer, BaseRecord, Producer},
};

use crate::{
    cluster::{QUICK, blame},
    commits::{self, Entry},
    conn::{Delivered, Settings, Watch},
    decode::Format,
    encode::{LARGEST, Limit, format, messages},
    position::Mark,
    problem::{from_code, is_fenced},
    topics::{self, Shape, Wanted},
};

/// O prazo de cada tentativa de um passo da transação.
const STEP: Duration = Duration::from_secs(20);
/// De quanto em quanto tempo conferir, durante a gravação, se os tópicos da saída ainda são os mesmos.
const RECHECK: Duration = Duration::from_secs(30);
/// O prazo de cada pergunta dessa conferência. O que não couber fica para a próxima.
const GLANCE: Duration = Duration::from_secs(3);
const WHAT: &str = "gravar";
/// Cada mensagem deste tópico substitui a anterior.
const COMMITS: [(&str, &str); 4] = [
    ("cleanup.policy", "compact"),
    ("segment.ms", "3600000"),
    ("min.cleanable.dirty.ratio", "0.1"),
    ("max.message.bytes", "8388608"),
];

pub struct KafkaDestination {
    settings: Settings,
    plan: DestinationPlan,
    shape: Shape,
    zstd: bool,
    commits: String,
    limits: HashMap<String, usize>,
    /// Vazio antes do primeiro `recover`, durante uma gravação e depois de uma falha.
    producer: Option<BaseProducer<Watch>>,
    seq: u64,
    /// Uma mensagem de cada tópico que recebeu linhas. A marca só anda depois de conferida, e por isso uma queda antes da
    /// conferência não esconde um tópico trocado.
    marks: BTreeMap<String, Mark>,
    /// A mensagem mais nova de cada tópico desde a última conferência.
    newest: BTreeMap<String, Mark>,
    checked: Instant,
    /// O último número que esta execução gravou em cada partição.
    ends: BTreeMap<String, BTreeMap<i32, i64>>,
    /// Os tópicos copiados sem mexer.
    plain: BTreeMap<String, Format>,
    /// Quem largou este objeto não espera mais a thread que grava.
    stop: Arc<AtomicBool>,
}

impl Drop for KafkaDestination {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(producer) = self.producer.take() {
            // Largar o produtor espera a rede. Sem um runtime, não há a quem atrasar.
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn_blocking(move || drop(producer));
            }
        }
    }
}

impl KafkaDestination {
    pub fn new(settings: Settings, plan: DestinationPlan) -> Result<Self> {
        let number = |name: &str, label: &str| -> Result<Option<i32>> {
            let Some(text) = plan.options.get(name) else { return Ok(None) };
            let good = text.parse::<i32>().ok().filter(|n| (1..=10_000).contains(n));
            good.map(Some)
                .ok_or_else(|| Error::invalid(format!("O campo {label} precisa ser um número a partir de 1.")))
        };
        let shape = Shape {
            partitions: number("partitions", "Partições")?.unwrap_or(3),
            copies: number("replication", "Cópias")?,
        };
        for stream in &plan.streams {
            topics::valid(&stream.target)?;
        }
        Ok(Self {
            zstd: plan.options.get_or("compression", "zstd") == "zstd",
            commits: commits::topic(&plan.pipeline),
            settings,
            plan,
            shape,
            limits: HashMap::new(),
            producer: None,
            seq: 0,
            marks: BTreeMap::new(),
            newest: BTreeMap::new(),
            checked: Instant::now(),
            ends: BTreeMap::new(),
            plain: BTreeMap::new(),
            stop: Arc::default(),
        })
    }

    /// Lê o tópico de controle e para se um worker mais novo já assumiu.
    async fn last(&self) -> Result<Option<Entry>> {
        let (settings, topic) = (self.settings.clone(), self.commits.clone());
        match blocking(move || commits::last(&settings, &topic)).await? {
            Some(e) if e.epoch > self.plan.epoch => Err(from_code(RDKafkaErrorCode::ProducerFenced, WHAT)),
            last => Ok(last),
        }
    }

    /// O erro de uma transação que caiu. Um nome tomado só é definitivo quando o dono novo já se anunciou.
    async fn failed(&self, f: Failure) -> Error {
        if !f.code.is_some_and(is_fenced) {
            return f.error;
        }
        match self.last().await {
            Err(e) if e.kind == ErrorKind::Fenced => e,
            _ => Error::unavailable("O Kafka encerrou a transação antes do fim. O Pipedeck retoma da última entrega."),
        }
    }

    fn open(&self) -> Result<BaseProducer<Watch>> {
        // Um lote com várias mensagens precisa caber no menor tópico. Uma mensagem maior que isso vai sozinha.
        let smallest = self.limits.values().min().copied().unwrap_or(1 << 20);
        self.settings.client(&[
            ("transactional.id", &commits::transactional_id(&self.plan.pipeline)),
            ("transaction.timeout.ms", "120000"),
            ("message.timeout.ms", "60000"),
            ("compression.type", if self.zstd { "zstd" } else { "none" }),
            ("batch.size", &(smallest / 10 * 9).clamp(1, 1_000_000).to_string()),
            ("message.max.bytes", &(LARGEST + (1 << 20)).to_string()),
            ("queue.buffering.max.kbytes", "131072"),
            ("queue.buffering.max.messages", "500000"),
            ("linger.ms", "10"),
            // A mesma chave cai na mesma partição que os programas em Java escolhem.
            ("partitioner", "murmur2_random"),
        ])
    }

    fn targets(&self) -> Vec<String> {
        self.plan.streams.iter().map(|s| s.target.clone()).collect()
    }

    /// Os tópicos de `names` que sumiram ou são outros com o mesmo nome.
    async fn gone(
        &self,
        names: BTreeSet<String>,
        marks: BTreeMap<String, Mark>,
        limit: Duration,
    ) -> Result<Vec<String>> {
        let settings = self.settings.clone();
        blocking(move || settings.gone(&names, &marks, limit)).await
    }

    /// Confere os tópicos que já receberam linhas, antes de criar qualquer um. Devolve se a última entrega ainda vale.
    async fn intact(&self) -> Result<bool> {
        let last = self.last().await?;
        let must = |t: &String| self.plan.written.contains(t) || self.ends.contains_key(t);
        let marks = last.map(|e| e.marks).unwrap_or_default();
        let names = self.targets().into_iter().filter(|t| must(t) || marks.contains_key(t)).collect();
        let gone = self.gone(names, marks, QUICK).await?;
        if let Some(topic) = gone.iter().find(|t| must(t)) {
            return Err(vanished(topic));
        }
        // Só uma carga anterior gravou nestes, ou uma entrega que o Pipedeck não chegou a conhecer.
        for topic in &gone {
            tracing::warn!(%topic, "um tópico da saída foi apagado, e as entregas dele não valem mais");
        }
        Ok(gone.is_empty())
    }

    /// Toma o nome do produtor e grava quem é o dono. `forget`: a última entrega não vale mais.
    async fn take_over(&mut self, forget: bool) -> Result<Option<Commit>> {
        self.producer = None;
        // Um worker velho não pode nem tomar o nome: isso derrubaria a transação do dono de verdade.
        self.last().await?;
        let producer = self.open()?;
        let ready = blocking(move || Ok(transaction(&producer, |p| p.init_transactions(STEP)).map(|()| producer)));
        let producer = match ready.await? {
            Ok(producer) => producer,
            Err(f) => return Err(self.failed(f).await),
        };
        // Só agora ninguém mais grava com este nome, e a última entrega não muda mais.
        let last = self.last().await?.filter(|e| !forget && e.commit.is_some());
        let entry = Entry { epoch: self.plan.epoch, ..last.unwrap_or_default() };
        let commit = entry.commit.clone();
        (self.marks, self.plain) = (entry.marks.clone(), entry.plain.clone());
        (self.newest, self.checked) = (BTreeMap::new(), Instant::now());
        let opened = blocking(move || Ok(transaction(&producer, Producer::begin_transaction).map(|()| producer)));
        match opened.await? {
            Ok(producer) => self.seal(producer, entry).await?,
            Err(f) => return Err(self.failed(f).await),
        }
        Ok(commit)
    }

    /// Grava a mensagem de controle e fecha a transação aberta.
    async fn seal(&mut self, producer: BaseProducer<Watch>, entry: Entry) -> Result<()> {
        let topic = self.commits.clone();
        let entry = entry.text()?;
        let stop = Arc::clone(&self.stop);
        let done = blocking(move || {
            let mut record: BaseRecord<'_, [u8], [u8]> = BaseRecord::to(&topic).partition(commits::PARTITION);
            (record.key, record.payload) = (Some(commits::KEY.as_bytes()), Some(entry.as_bytes()));
            let sealed = push(&producer, record, &stop)
                .and_then(|()| flush(&producer, &stop))
                .and_then(|()| transaction(&producer, |p| p.commit_transaction(STEP)));
            // O lugar desta mensagem não interessa: só o das linhas.
            producer.context().take_delivered();
            Ok(sealed.map(|()| producer))
        });
        match done.await? {
            Ok(producer) => {
                self.producer = Some(producer);
                Ok(())
            }
            Err(f) => Err(self.failed(f).await),
        }
    }

    /// De tempos em tempos, confere se os tópicos ainda são os mesmos. Sem resposta, a gravação segue e as marcas ficam.
    async fn recheck(&mut self) -> Result<()> {
        if self.marks.is_empty() || self.checked.elapsed() < RECHECK {
            return Ok(());
        }
        self.checked = Instant::now();
        match self.gone(self.marks.keys().cloned().collect(), self.marks.clone(), GLANCE).await {
            Ok(gone) => match gone.first() {
                Some(topic) => Err(vanished(topic)),
                None => {
                    self.marks.append(&mut self.newest);
                    Ok(())
                }
            },
            Err(e) if e.kind == ErrorKind::Unavailable => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// O erro de uma entrega que não chegou. "O tópico não existe" pode ser um tópico que já tinha linhas e sumiu.
    async fn undelivered(&self, f: Failure) -> Error {
        let error = self.failed(f).await;
        if error.kind != ErrorKind::NotFound {
            return error;
        }
        match self.gone(self.marks.keys().cloned().collect(), self.marks.clone(), QUICK).await {
            Ok(gone) => gone.first().map_or(error, |topic| vanished(topic)),
            Err(e) => e,
        }
    }

    /// O tópico em que os números voltaram. Em uma partição eles só sobem, então ele é outro com o mesmo nome.
    fn restarted<'a>(&self, delivered: &'a Delivered) -> Option<&'a String> {
        let back = |topic: &String, partition: &i32, first: i64| {
            self.ends.get(topic).and_then(|e| e.get(partition)).is_some_and(|end| first <= *end)
        };
        let mut found = delivered.iter().filter(|(t, spans)| spans.iter().any(|(p, s)| back(t, p, s.first)));
        found.next().map(|(topic, _)| topic)
    }
}

async fn blocking<T: Send + 'static>(run: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    pipedeck_core::blocking("a gravação no Kafka", run).await
}

/// Uma falha com o código do Kafka, que decide entre "outro assumiu" e "tente de novo".
struct Failure {
    code: Option<RDKafkaErrorCode>,
    error: Error,
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        Self { code: None, error }
    }
}

fn failure(producer: &BaseProducer<Watch>, e: &KafkaError) -> Failure {
    let own = match e {
        KafkaError::Transaction(t) => Some(t.code()),
        e => e.rdkafka_error_code(),
    };
    producer.poll(Duration::ZERO);
    // Depois de um erro fatal, as chamadas só dizem "estado inválido". O motivo está guardado no cliente.
    let fatal = producer.client().fatal_error().map(|f| f.0);
    let purged = |c: &RDKafkaErrorCode| matches!(c, RDKafkaErrorCode::PurgeQueue | RDKafkaErrorCode::PurgeInflight);
    let code = fatal.or(producer.context().take_undelivered().filter(|c| !purged(c))).or(own);
    let error = match code {
        Some(code) if fatal.is_some() || Some(code) != e.rdkafka_error_code() => from_code(code, WHAT),
        _ => blame(producer.context(), e, WHAT),
    };
    Failure { code, error }
}

fn stopped() -> Failure {
    Error::unavailable("A gravação foi interrompida.").into()
}

fn push(
    producer: &BaseProducer<Watch>,
    mut record: BaseRecord<'_, [u8], [u8]>,
    stop: &AtomicBool,
) -> Result<(), Failure> {
    loop {
        match producer.send(record) {
            Ok(()) => return Ok(()),
            // A fila esvazia, ou as mensagens vencem no prazo de entrega. O laço termina nos dois casos.
            Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), back)) => {
                producer.poll(Duration::from_millis(50));
                if stop.load(Ordering::Relaxed) {
                    return Err(stopped());
                }
                record = back;
            }
            Err((e, _)) => return Err(failure(producer, &e)),
        }
    }
}

/// Espera cada mensagem chegar. `message.timeout.ms` limita a espera.
fn flush(producer: &BaseProducer<Watch>, stop: &AtomicBool) -> Result<(), Failure> {
    loop {
        match producer.flush(Duration::from_millis(200)) {
            Ok(()) => break,
            Err(KafkaError::Flush(RDKafkaErrorCode::OperationTimedOut)) if !stop.load(Ordering::Relaxed) => {}
            Err(_) if stop.load(Ordering::Relaxed) => return Err(stopped()),
            Err(e) => return Err(failure(producer, &e)),
        }
    }
    match producer.context().take_undelivered() {
        Some(code) => Err(failure(producer, &KafkaError::MessageProduction(code))),
        None => Ok(()),
    }
}

/// Um passo da transação. Só repete quando o Kafka diz que repetir é seguro.
fn transaction(
    producer: &BaseProducer<Watch>,
    step: impl Fn(&BaseProducer<Watch>) -> KafkaResult<()>,
) -> Result<(), Failure> {
    let mut tries = 0;
    loop {
        match step(producer) {
            Ok(()) => return Ok(()),
            Err(KafkaError::Transaction(e)) if e.is_retriable() && tries < 2 => tries += 1,
            Err(e) => return Err(failure(producer, &e)),
        }
    }
}

/// Abre a transação e manda as linhas. Devolve os bytes e o que o tópico não aceita.
fn send(
    producer: &BaseProducer<Watch>,
    tables: &[TableChanges],
    limits: &[Limit],
    stop: &AtomicBool,
) -> Result<(u64, Vec<RowReject>), Failure> {
    transaction(producer, Producer::begin_transaction)?;
    let (mut bytes, mut refused) = (0, Vec::new());
    for (table, (changes, limit)) in tables.iter().zip(limits).enumerate() {
        for (at, batch) in changes.batches.iter().enumerate() {
            let mut broken = None;
            let sent = messages(batch, &changes.keys, *limit, |key, value| {
                bytes += (key.map_or(0, <[u8]>::len) + value.map_or(0, <[u8]>::len)) as u64;
                let mut record: BaseRecord<'_, [u8], [u8]> = BaseRecord::to(&changes.target);
                (record.key, record.payload) = (key, value);
                push(producer, record, stop).map_err(|f| {
                    let error = f.error.clone();
                    broken = Some(f);
                    error
                })
            });
            let rows = match (sent, broken) {
                (_, Some(f)) => return Err(f),
                (rows, None) => rows?,
            };
            refused.extend(rows.into_iter().map(|(row, reason)| RowReject { table, batch: at, row, reason }));
        }
    }
    flush(producer, stop)?;
    Ok((bytes, refused))
}

#[async_trait]
impl Destination for KafkaDestination {
    async fn recover(&mut self) -> Result<Option<Commit>> {
        self.producer = None;
        let (settings, shape, commits) = (self.settings.clone(), self.shape, self.commits.clone());
        blocking(move || {
            let shape = Shape { partitions: 1, ..shape };
            topics::ensure(&settings, &[Wanted { name: commits.clone(), shape, settings: &COMMITS }])?;
            topics::keeps_last(&settings, &commits)
        })
        .await?;
        if !self.intact().await? {
            // A falta fica gravada antes de o tópico voltar a existir. Uma queda no meio não a esconde.
            self.take_over(true).await?;
        }
        let (settings, targets) = (self.settings.clone(), self.targets());
        self.limits = blocking(move || {
            let wanted: Vec<Wanted> =
                targets.iter().map(|t| Wanted { name: t.clone(), shape, settings: &[] }).collect();
            topics::ensure(&settings, &wanted)?;
            topics::limits(&settings, &targets)
        })
        .await?;
        let commit = self.take_over(false).await?;
        self.seq = commit.as_ref().map_or(0, |c| c.seq);
        Ok(commit)
    }

    async fn write(&mut self, delivery: Delivery, rejects: &dyn RejectSink) -> Result<Receipt> {
        let Delivery { commit, tables } = delivery;
        if commit.seq <= self.seq {
            return Ok(Receipt::default());
        }
        let limits = tables
            .iter()
            .map(|t| match self.limits.get(&*t.target) {
                Some(bytes) => Ok(Limit { bytes: *bytes, zstd: self.zstd }),
                None => Err(Error::internal(format!("o tópico {} não está no plano", t.target))),
            })
            .collect::<Result<Vec<_>>>()?;
        self.recheck().await?;
        let mut plain = self.plain.clone();
        for (table, batch) in tables.iter().filter_map(|t| Some((t, t.batches.last()?))) {
            match format(&batch.rows) {
                Format::Json => _ = plain.remove(&*table.target),
                format => _ = plain.insert(table.target.to_string(), format),
            }
        }
        let producer = self.producer.take().ok_or_else(|| {
            Error::unavailable("A gravação no Kafka falhou antes, e precisa recomeçar da última entrega.")
        })?;
        let stop = Arc::clone(&self.stop);
        let sent = blocking(move || {
            Ok(send(&producer, &tables, &limits, &stop)
                .map(|done| (producer.context().take_delivered(), producer, done)))
        });
        let (delivered, producer, (bytes, refused)) = match sent.await? {
            Ok(sent) => sent,
            Err(f) => return Err(self.undelivered(f).await),
        };
        if let Some(topic) = self.restarted(&delivered) {
            let error = vanished(topic);
            // Aberta, a transação seguraria quem lê o tópico novo até o prazo dela.
            blocking(move || Ok(_ = producer.abort_transaction(STEP))).await?;
            return Err(error);
        }
        let seq = commit.seq;
        let commit = if refused.is_empty() { commit } else { rejects.reject(refused).await? };
        let newest = delivered.iter().filter_map(|(topic, spans)| {
            let (partition, span) = spans.iter().max_by_key(|(_, s)| s.at)?;
            Some((topic.clone(), Mark { partition: *partition, offset: span.last, at: span.at? }))
        });
        let newest: BTreeMap<String, Mark> = newest.collect();
        // A primeira marca de um tópico vale já. As outras esperam a conferência.
        let mut marks = newest.clone();
        marks.extend(self.marks.clone());
        let entry = Entry { epoch: self.plan.epoch, commit: Some(commit), marks: marks.clone(), plain: plain.clone() };
        self.seal(producer, entry).await?;
        (self.seq, self.marks, self.plain) = (seq, marks, plain);
        self.newest.extend(newest);
        for (topic, spans) in delivered {
            self.ends.entry(topic).or_default().extend(spans.into_iter().map(|(p, s)| (p, s.last)));
        }
        Ok(Receipt { bytes })
    }

    async fn close(&mut self) -> Result<()> {
        if let Some(producer) = self.producer.take() {
            blocking(move || {
                drop(producer);
                Ok(())
            })
            .await?;
        }
        Ok(())
    }
}
