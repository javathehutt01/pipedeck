//! A leitura. Uma thread fala com o cliente do Kafka, monta os lotes e espera quando o canal está cheio.
//!
//! O fim de uma partição não é "a última mensagem mais um": o Kafka também numera os marcadores de transação, e a
//! compactação deixa buracos. Quem sabe que chegou ao fim é o cliente, e ele conta isso nas estatísticas. Sem esse
//! aviso, um lote esperaria para sempre por um número que não existe.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
    time::{Duration, Instant},
};

use async_trait::async_trait;
use pipedeck_core::{
    Error, ErrorKind, Result,
    driver::{Notice, NoticeSink, Reading, Source, SourceContext, SourceEnd, SourceLag, SourcePlan, SourceUnit},
    model::SyncMode,
};
use rdkafka::{
    Offset, TopicPartitionList,
    consumer::{BaseConsumer, Consumer},
    error::RDKafkaErrorCode,
    message::Message,
};
use tokio::runtime::Handle;

use crate::{
    cluster::{Bounds, QUICK, Trouble, bounds, judge, partitions},
    conn::{Settings, Watch},
    decode::{Decoder, Raw},
    position::{Mark, Reached, TopicReached},
    problem::{explain, from_code},
};

/// De quanto em quanto tempo procurar partições novas.
const GROWTH: Duration = Duration::from_secs(30);
/// Quanto tempo o cliente tem para se recuperar sozinho de uma queda da rede.
const RECOVERY: Duration = Duration::from_secs(30);
/// Quanto a leitura tem para sair sozinha depois de um pedido para parar.
const LEAVE: Duration = Duration::from_secs(3);
/// O prazo para conferir as marcas no meio da leitura. O que não couber fica para a próxima volta.
const GLANCE: Duration = Duration::from_secs(3);
const WHAT: &str = "ler os tópicos";

pub struct KafkaSource {
    settings: Settings,
    decoder: Decoder,
    plan: SourcePlan,
    notices: Option<Arc<dyn NoticeSink>>,
}

impl KafkaSource {
    pub fn new(settings: Settings, plan: SourcePlan) -> Result<Self> {
        Ok(Self { settings, decoder: Decoder::new(&plan.options)?, plan, notices: None })
    }
}

#[async_trait]
impl Source for KafkaSource {
    fn notices(&mut self, sink: Arc<dyn NoticeSink>) {
        self.notices = Some(sink);
    }

    async fn run(self: Box<Self>, context: SourceContext) -> Result<SourceEnd> {
        let handle = Handle::current();
        let cancel = context.cancel.clone();
        let run = move || Reader::open(*self, context, handle)?.run();
        // Uma pergunta a um servidor mudo segura a thread até o prazo dela. Quem pediu para parar não espera: a thread só
        // lê, e termina sozinha.
        let late = async {
            cancel.cancelled().await;
            tokio::time::sleep(LEAVE).await;
        };
        tokio::select! {
            end = pipedeck_core::blocking("a leitura do Kafka", run) => end,
            () = late => Ok(SourceEnd::Cancelled),
        }
    }
}

/// Um fim de partição que o cliente avisou, à espera das mensagens que ainda estão na fila.
///
/// Só a conta diz que elas saíram. Uma volta de `poll` sem mensagem não serve de prova: ela também acontece quando o
/// prazo acaba logo depois de uma estatística, que passa na frente da fila.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Ending {
    offset: i64,
    queued: usize,
}

impl Ending {
    /// Junta um aviso novo com o que ainda espera. Fica o que termina antes: com a fila sempre cheia, trocar sempre pelo
    /// novo adiaria o fim para sempre. O que ficar de fora volta na próxima estatística.
    fn merge(old: Option<Self>, new: Self) -> Self {
        old.filter(|old| old.queued < new.queued).unwrap_or(new)
    }
}

struct Reader {
    source: KafkaSource,
    context: SourceContext,
    handle: Handle,
    consumer: BaseConsumer<Watch>,
    names: BTreeMap<String, Arc<str>>,
    keys: HashMap<String, Vec<String>>,
    reached: Reached,
    /// Tópicos que ainda não terminaram a cópia.
    copying: Vec<String>,
    /// O fim confirmado de cada partição, para medir o atraso.
    ends: HashMap<(String, i32), i64>,
    endings: HashMap<(String, i32), Ending>,
    pending: BTreeMap<String, Vec<Raw>>,
    rows: usize,
    bytes: usize,
    since: Option<Instant>,
    /// A posição andou sem mensagem.
    moved: bool,
    /// A mensagem mais nova de cada tópico desde a última conferência das marcas.
    newest: BTreeMap<String, Mark>,
}

impl Reader {
    fn open(source: KafkaSource, context: SourceContext, handle: Handle) -> Result<Self> {
        let consumer = source.settings.consumer(&source.plan.pipeline.slug, &[("statistics.interval.ms", "500")])?;
        let streams = &source.plan.streams;
        let mut this = Self {
            names: streams.iter().map(|s| (s.source.clone(), s.source.as_str().into())).collect(),
            keys: streams.iter().map(|s| (s.source.clone(), s.keys.clone())).collect(),
            source,
            context,
            handle,
            consumer,
            reached: Reached::default(),
            copying: Vec::new(),
            ends: HashMap::new(),
            endings: HashMap::new(),
            pending: BTreeMap::new(),
            rows: 0,
            bytes: 0,
            since: None,
            moved: false,
            newest: BTreeMap::new(),
        };
        this.place()?;
        Ok(this)
    }

    fn batch(&self) -> bool {
        self.source.plan.mode == SyncMode::Batch
    }

    /// Decide de onde ler cada partição e confere se o Kafka ainda tem esse ponto.
    fn place(&mut self) -> Result<()> {
        let saved = self.context.from.as_ref().map(Reached::read).transpose()?;
        let cluster = self.consumer.client().fetch_cluster_id(QUICK);
        let mut wanted = Vec::new();
        for name in self.names.keys() {
            wanted.extend(partitions(&self.consumer, name, QUICK)?.into_iter().map(|p| (name.clone(), p)));
        }
        let bounds = bounds(&self.consumer, &wanted, QUICK)?;
        let first = saved.is_none();
        let mut old = saved.unwrap_or_default();
        if let (Some(a), Some(b)) = (&old.cluster, &cluster)
            && a != b
        {
            return Err(Error::position_lost("Este endereço agora é de outro cluster do Kafka.")
                .with_fix("Volte o endereço antigo no conector, ou refaça a carga."));
        }
        self.reached.cluster = cluster.or(old.cluster);
        let latest = !self.batch() && self.source.plan.options.get_or("start", "earliest") == "latest";
        for name in self.names.keys() {
            let now: BTreeMap<i32, Bounds> =
                bounds.iter().filter(|((t, _), _)| t == name).map(|((_, p), b)| (*p, *b)).collect();
            let topic = match old.topics.remove(name) {
                Some(topic) => {
                    let new = |p: &i32| !self.batch() && !topic.next.contains_key(p);
                    for (partition, b) in now.iter().filter(|(p, _)| new(p)) {
                        self.expired(name, *partition, *b)?;
                    }
                    resume(name, topic, &now, self.batch())?
                }
                None => TopicReached {
                    next: now.iter().map(|(p, b)| (*p, if latest { b.high } else { b.low })).collect(),
                    until: now.iter().filter(|(_, b)| !latest && b.low < b.high).map(|(p, b)| (*p, b.high)).collect(),
                    ..Default::default()
                },
            };
            if !topic.until.is_empty() {
                self.copying.push(name.clone());
            }
            self.ends.extend(now.iter().map(|(p, b)| ((name.clone(), *p), b.high)));
            self.reached.topics.insert(name.clone(), topic);
        }
        // As marcas vêm depois da conta: um tópico que encolheu já tem uma resposta melhor.
        if !self.same_topics(QUICK)?.is_empty() {
            return Err(Error::unavailable("O Kafka não mostrou a tempo a última mensagem que o Pipedeck leu."));
        }
        let mut list = TopicPartitionList::new();
        for (name, topic) in &self.reached.topics {
            for (partition, next) in &topic.next {
                // Em um lote, uma partição que já terminou não precisa ser lida.
                if !self.batch() || topic.until.contains_key(partition) {
                    list.add_partition_offset(name, *partition, Offset::Offset(*next))
                        .map_err(|e| explain(&e, WHAT))?;
                }
            }
        }
        self.consumer.assign(&list).map_err(|e| explain(&e, WHAT))?;
        if first {
            // O começo precisa ficar gravado antes da primeira linha: depois de uma queda, o fim da carga é o mesmo.
            let empty =
                self.names.iter().filter(|(n, _)| !self.copying.contains(n)).map(|(_, n)| Arc::clone(n)).collect();
            self.send(Vec::new(), Vec::new(), empty)?;
        }
        Ok(())
    }

    fn stopped(&self) -> bool {
        self.context.cancel.is_cancelled() || self.context.out.is_closed()
    }

    fn run(mut self) -> Result<SourceEnd> {
        let tuning = self.source.plan.tuning;
        let mut grown = Instant::now();
        let mut trouble: Option<(Instant, RDKafkaErrorCode)> = None;
        loop {
            if self.stopped() {
                return Ok(SourceEnd::Cancelled);
            }
            if self.batch() && self.copying.is_empty() && self.rows == 0 && !self.moved {
                return Ok(SourceEnd::Finished);
            }
            let wait = self.since.map_or(tuning.wait, |s| tuning.wait.saturating_sub(s.elapsed()));
            let polled = match self.consumer.poll(wait.min(Duration::from_millis(100))) {
                Some(Ok(message)) => Some(Ok((message.topic().to_owned(), Raw::new(&message)))),
                Some(Err(e)) => Some(Err(e)),
                None => None,
            };
            match polled {
                Some(Ok((topic, raw))) => {
                    trouble = None;
                    for ending in self.endings.values_mut() {
                        ending.queued = ending.queued.saturating_sub(1);
                    }
                    self.take(&topic, raw);
                }
                Some(Err(e)) => match judge(&e, WHAT) {
                    Trouble::Fail(error) => return Err(error),
                    Trouble::Wait(code) => {
                        trouble.get_or_insert((Instant::now(), code));
                    }
                    Trouble::Ignore => {}
                },
                None => {}
            }
            if let Some((since, code)) = trouble
                && since.elapsed() > RECOVERY
            {
                self.probe(code)?;
                trouble = None;
            }
            self.endings();
            let copied = self.copied();
            let old = self.since.is_some_and(|s| s.elapsed() >= tuning.wait);
            if self.rows >= tuning.rows
                || self.bytes >= tuning.bytes
                || (self.rows > 0 && old)
                || !copied.is_empty()
                || (self.moved && self.rows == 0)
            {
                self.flush(copied)?;
            }
            if grown.elapsed() > GROWTH {
                self.renew_marks()?;
                if !self.batch() {
                    self.grow()?;
                }
                grown = Instant::now();
            }
        }
    }

    fn take(&mut self, name: &str, raw: Raw) {
        let Some(topic) = self.reached.topics.get_mut(name) else { return };
        let Some(next) = topic.next.get_mut(&raw.partition) else { return };
        let until = topic.until.get(&raw.partition).copied();
        // O que chegou depois do começo do lote fica para a próxima carga.
        let late = self.source.plan.mode == SyncMode::Batch && until.is_none_or(|u| raw.offset >= u);
        if raw.offset < *next || (late && until.is_none()) {
            return;
        }
        *next = if late { until.unwrap_or(*next) } else { raw.offset + 1 };
        let done = until.is_some_and(|u| *next >= u);
        if done {
            topic.until.remove(&raw.partition);
        }
        if done && self.source.plan.mode == SyncMode::Batch {
            release(&self.consumer, name, raw.partition);
        }
        if late {
            self.moved = true;
            return;
        }
        if let Some(mark) = Mark::of(&raw) {
            // A primeira marca vale já. As outras esperam a conferência: elas podem ser de um tópico trocado.
            topic.mark.get_or_insert(mark);
            self.newest.insert(name.to_owned(), mark);
        }
        self.rows += 1;
        self.bytes += raw.size();
        self.since.get_or_insert_with(Instant::now);
        match self.pending.get_mut(name) {
            Some(rows) => rows.push(raw),
            None => _ = self.pending.insert(name.to_owned(), vec![raw]),
        }
    }

    /// Anda até o fim que o cliente avisou, depois que as mensagens da fila saíram: o aviso passa na frente delas.
    fn endings(&mut self) {
        if let Some(stats) = self.consumer.context().take_stats() {
            for (name, stats) in stats.topics {
                let Some(topic) = self.reached.topics.get(&name) else { continue };
                for (partition, stats) in stats.partitions {
                    let Some(next) = topic.next.get(&partition) else { continue };
                    let key = (name.clone(), partition);
                    if stats.ls_offset >= 0 {
                        self.ends.insert(key.clone(), stats.ls_offset);
                    }
                    if stats.eof_offset > *next {
                        let new = Ending { offset: stats.eof_offset, queued: stats.fetchq_cnt };
                        let ending = Ending::merge(self.endings.get(&key).copied(), new);
                        self.endings.insert(key, ending);
                    }
                }
            }
        }
        let ready: Vec<(String, i32)> =
            self.endings.iter().filter(|(_, e)| e.queued == 0).map(|(k, _)| k.clone()).collect();
        for key in ready {
            let (Some(ending), Some(topic)) = (self.endings.remove(&key), self.reached.topics.get_mut(&key.0)) else {
                continue;
            };
            let until = topic.until.get(&key.1).copied();
            let limit = if self.source.plan.mode == SyncMode::Batch { until } else { None };
            let end = limit.map_or(ending.offset, |u| ending.offset.min(u));
            let Some(next) = topic.next.get_mut(&key.1).filter(|n| **n < end) else { continue };
            *next = end;
            self.moved = true;
            if until.is_some_and(|u| end >= u) {
                topic.until.remove(&key.1);
                if self.source.plan.mode == SyncMode::Batch {
                    release(&self.consumer, &key.0, key.1);
                }
            }
        }
    }

    fn copied(&mut self) -> Vec<Arc<str>> {
        let topics = &self.reached.topics;
        let done: Vec<Arc<str>> = self
            .copying
            .extract_if(.., |n| topics.get(n).is_none_or(|t| t.until.is_empty()))
            .filter_map(|n| self.names.get(&n).cloned())
            .collect();
        done
    }

    fn flush(&mut self, copied: Vec<Arc<str>>) -> Result<()> {
        let (mut batches, mut rejects) = (Vec::new(), Vec::new());
        for (name, raws) in std::mem::take(&mut self.pending) {
            let (Some(topic), Some(stream)) = (self.reached.topics.get_mut(&name), self.names.get(&name)) else {
                continue;
            };
            let keys = self.keys.get(&name).map_or(&[][..], Vec::as_slice);
            let decoded = self.source.decoder.decode(stream, keys, &raws, &mut topic.learned)?;
            batches.extend(decoded.batch);
            rejects.extend(decoded.rejects);
        }
        self.send(batches, rejects, copied)
    }

    fn send(
        &mut self,
        batches: Vec<pipedeck_core::ChangeBatch>,
        rejects: Vec<pipedeck_core::driver::SourceReject>,
        copied: Vec<Arc<str>>,
    ) -> Result<()> {
        let behind = self.reached.topics.iter().flat_map(|(name, t)| {
            t.next.iter().map(|(p, next)| {
                let limit = if self.batch() { t.until.get(p).copied().unwrap_or(*next) } else { i64::MAX };
                self.ends.get(&(name.clone(), *p)).map_or(0, |end| (*end).min(limit).saturating_sub(*next).max(0))
            })
        });
        let unit = SourceUnit {
            position: self.reached.write()?,
            bytes: self.bytes as u64,
            reading: if self.copying.is_empty() && copied.is_empty() { Reading::Follow } else { Reading::Copy },
            copied,
            lag: SourceLag {
                rows: Some(behind.sum::<i64>().unsigned_abs()),
                bytes: None,
                at: batches.iter().filter_map(|b| b.at).max(),
            },
            batches,
            rejects,
        };
        (self.rows, self.bytes, self.since, self.moved) = (0, 0, None, false);
        self.handle.block_on(async {
            tokio::select! {
                biased;
                () = self.context.cancel.cancelled() => {}
                // Um canal fechado é um pedido para parar, e o laço confere.
                _ = self.context.out.send(unit) => {}
            }
        });
        Ok(())
    }

    /// O cliente avisou um problema e nada mais chegou. Uma pergunta direta diz se a rede voltou.
    fn probe(&self, code: RDKafkaErrorCode) -> Result<()> {
        for name in self.names.keys() {
            match partitions(&self.consumer, name, Duration::from_secs(10)) {
                Ok(found) => self.same_partitions(name, &found)?,
                Err(e) if e.kind == ErrorKind::Unavailable => return Err(from_code(code, WHAT)),
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// Um tópico nunca perde partições. Com menos do que antes, ele é outro com o mesmo nome.
    fn same_partitions(&self, name: &str, found: &[i32]) -> Result<()> {
        let Some(topic) = self.reached.topics.get(name) else { return Ok(()) };
        // Em um lote, uma partição que já terminou não interessa mais.
        let mut used = topic.next.keys().filter(|p| !self.batch() || topic.until.contains_key(p));
        if used.any(|p| !found.contains(p)) { Err(fewer(name)) } else { Ok(()) }
    }

    /// Avisa quando uma partição nova já perdeu o começo. As mensagens saíram antes de o Pipedeck saber que ela existia, e
    /// nenhuma posição gravada as cobre. A leitura só passa por este ponto com o aviso gravado.
    fn expired(&self, name: &str, partition: i32, b: Bounds) -> Result<()> {
        if b.low == 0 {
            return Ok(());
        }
        tracing::warn!(
            topic = name,
            partition,
            low = b.low,
            "mensagens de uma partição nova venceram antes da leitura"
        );
        let Some(sink) = &self.source.notices else { return Ok(()) };
        self.handle.block_on(sink.notice(Notice {
            // O começo anda com a retenção, e não serve de código. Uma partição só é nova uma vez em cada carga.
            id: format!("kafka-nova-vencida:{}:{name}:{partition}", self.source.plan.load),
            message: format!(
                "O tópico {name} ganhou a partição {partition}, e o Kafka apagou as mensagens dela antes do número {} \
                 sem o Pipedeck ler. Elas não estão na saída.",
                b.low
            ),
            fix: "Se elas fazem falta, publique-as de novo. Para não repetir, aumente a retenção do tópico.".into(),
        }))
    }

    /// Confere se cada tópico ainda é o que o Pipedeck leu. Devolve os que não responderam a tempo.
    fn same_topics(&self, limit: Duration) -> Result<BTreeSet<String>> {
        let marks = self.reached.topics.iter().filter_map(|(name, t)| Some((name.clone(), t.mark?)));
        self.source.settings.compare(marks.collect(), limit)
    }

    /// O cliente segue um tópico apagado e criado de novo como se fosse o mesmo. A marca que vai na posição só anda depois
    /// de conferida, e por isso uma queda antes da conferência não esconde a troca.
    fn renew_marks(&mut self) -> Result<()> {
        let newest = std::mem::take(&mut self.newest);
        let marks = newest.keys().filter_map(|n| Some((n.clone(), self.reached.topics.get(n)?.mark?)));
        let open = match self.source.settings.compare(marks.collect(), GLANCE) {
            Err(e) if e.kind == ErrorKind::Unavailable => {
                self.newest = newest;
                return Ok(());
            }
            open => open?,
        };
        for (name, mark) in newest {
            if open.contains(&name) {
                self.newest.insert(name, mark);
            } else if let Some(topic) = self.reached.topics.get_mut(&name) {
                topic.mark = Some(mark);
            }
        }
        Ok(())
    }

    /// Uma partição nova entra do começo: todas as mensagens dela chegaram depois do início da leitura.
    fn grow(&mut self) -> Result<()> {
        let mut new = Vec::new();
        for name in self.names.keys() {
            match partitions(&self.consumer, name, Duration::from_secs(5)) {
                Ok(found) => {
                    self.same_partitions(name, &found)?;
                    let topic = &self.reached.topics[name];
                    new.extend(found.into_iter().filter(|p| !topic.next.contains_key(p)).map(|p| (name.clone(), p)));
                }
                Err(e) if e.kind == ErrorKind::Unavailable => return Ok(()),
                Err(e) => return Err(e),
            }
        }
        if new.is_empty() {
            return Ok(());
        }
        let bounds = match bounds(&self.consumer, &new, Duration::from_secs(5)) {
            Err(e) if e.kind == ErrorKind::Unavailable => return Ok(()),
            bounds => bounds?,
        };
        let mut list = TopicPartitionList::new();
        for ((name, partition), b) in bounds {
            tracing::info!(topic = %name, partition, "partição nova no tópico");
            self.expired(&name, partition, b)?;
            list.add_partition_offset(&name, partition, Offset::Offset(b.low)).map_err(|e| explain(&e, WHAT))?;
            if let Some(topic) = self.reached.topics.get_mut(&name) {
                topic.next.insert(partition, b.low);
            }
            self.moved = true;
        }
        self.consumer.incremental_assign(&list).map_err(|e| explain(&e, WHAT))
    }
}

/// Para de receber uma partição que já terminou.
fn release(consumer: &BaseConsumer<Watch>, topic: &str, partition: i32) {
    let mut list = TopicPartitionList::new();
    list.add_partition(topic, partition);
    if let Err(e) = consumer.incremental_unassign(&list) {
        // Só custa rede: `take` ignora o que chegar.
        tracing::debug!(error = %e, topic, partition, "a partição continua em leitura");
    }
}

fn fewer(name: &str) -> Error {
    Error::position_lost(format!("O tópico {name} tem menos partições do que antes. Ele foi apagado e criado de novo."))
        .with_fix("Refaça a carga.")
}

/// Confere uma posição gravada contra o que o Kafka tem agora.
fn resume(name: &str, mut topic: TopicReached, now: &BTreeMap<i32, Bounds>, batch: bool) -> Result<TopicReached> {
    let lost = |why: &str| {
        Err(Error::position_lost(format!("O tópico {name} {why}"))
            .with_fix("Refaça a carga. Para não repetir, aumente a retenção do tópico."))
    };
    for (partition, next) in &topic.next {
        if batch && !topic.until.contains_key(partition) {
            continue;
        }
        let Some(b) = now.get(partition) else {
            return Err(fewer(name));
        };
        if *next < b.low {
            return lost("já apagou mensagens que o Pipedeck ainda não tinha lido.");
        }
        if *next > b.high {
            return lost("tem menos mensagens do que antes. Ele foi apagado e criado de novo.");
        }
    }
    if !batch {
        for (partition, b) in now {
            topic.next.entry(*partition).or_insert(b.low);
        }
    }
    Ok(topic)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(next: i64, until: Option<i64>) -> TopicReached {
        TopicReached {
            next: [(0, next)].into(),
            until: until.map(|u| (0, u)).into_iter().collect(),
            ..Default::default()
        }
    }
    fn now(low: i64, high: i64) -> BTreeMap<i32, Bounds> {
        [(0, Bounds { low, high })].into()
    }

    #[test]
    fn ponto_que_saiu_do_topico_pede_carga_nova() {
        for (next, low, high) in [(5, 6, 9), (10, 0, 9)] {
            let error = resume("t", at(next, None), &now(low, high), false).expect_err("perdeu");
            assert_eq!(error.kind, ErrorKind::PositionLost);
        }
        assert!(resume("t", at(6, None), &now(6, 6), false).is_ok());
        assert!(resume("t", at(6, None), &BTreeMap::new(), false).is_err());
    }

    #[test]
    fn o_fim_da_particao_espera_as_mensagens_da_fila() {
        let ending = |offset, queued| Ending { offset, queued };
        assert_eq!(Ending::merge(None, ending(9, 5)), ending(9, 5));
        // A fila nunca esvazia, e o aviso antigo ainda termina.
        assert_eq!(Ending::merge(Some(ending(9, 2)), ending(12, 5)), ending(9, 2));
        // A conta antiga passou do certo, e a nova corrige.
        assert_eq!(Ending::merge(Some(ending(9, 2)), ending(9, 0)), ending(9, 0));
    }

    #[test]
    fn particao_nova_entra_do_comeco_so_no_continuo() {
        let mut two = now(0, 9);
        two.insert(1, Bounds { low: 3, high: 8 });
        assert_eq!(resume("t", at(6, None), &two, false).expect("retoma").next.get(&1), Some(&3));
        assert_eq!(resume("t", at(6, Some(9)), &two, true).expect("retoma").next.get(&1), None);
    }

    #[test]
    fn particao_que_o_lote_ja_terminou_pode_perder_mensagens() {
        assert!(resume("t", at(6, None), &now(8, 9), true).is_ok());
        assert!(resume("t", at(6, Some(9)), &now(8, 9), true).is_err());
    }
}
