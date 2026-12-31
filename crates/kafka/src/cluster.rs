//! O que o Kafka diz sobre os tópicos, e a leitura de um trecho com fim conhecido. Tudo aqui bloqueia a thread.

use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};

use pipedeck_core::{Error, ErrorKind, Result};
use rdkafka::{
    Offset, TopicPartitionList,
    consumer::{BaseConsumer, Consumer},
    error::{IsError, KafkaError, KafkaResult, RDKafkaErrorCode},
    message::{BorrowedMessage, Message},
};

use crate::{
    conn::{Settings, Watch},
    position::Mark,
    problem::{explain, from_code, is_cut, is_denied, is_lost, is_missing},
};

/// O prazo de uma pergunta ao Kafka.
pub const QUICK: Duration = Duration::from_secs(15);
/// Quanto esperar por uma mensagem que deveria existir.
const PATIENCE: Duration = Duration::from_secs(30);
/// Entre duas tentativas de conexão. O cliente espera cerca disto antes de tentar o endereço seguinte.
const PAUSE: Duration = Duration::from_millis(100);
/// Prefixo dos tópicos que o Pipedeck cria para si.
pub const OWN: &str = "_pipedeck.";

/// O começo e o fim do que se pode ler em uma partição.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bounds {
    pub low: i64,
    pub high: i64,
}

/// Repete uma pergunta enquanto só a conexão falha e o prazo deixa.
///
/// Um nome pode ter um endereço IPv6 e um IPv4, e só um deles atender. O cliente escolhe um por conexão e, para uma pergunta
/// que vai a um servidor certo, desiste na primeira recusa. A conexão seguinte usa o outro endereço. `ask` recebe o prazo que
/// resta, e `tell` monta o erro.
pub fn insist<T>(
    limit: Duration,
    mut ask: impl FnMut(Duration) -> KafkaResult<T>,
    tell: impl Fn(&KafkaError) -> Error,
) -> Result<T> {
    let end = Instant::now() + limit;
    loop {
        let e = match ask(end.saturating_duration_since(Instant::now())) {
            Ok(answer) => return Ok(answer),
            Err(e) => e,
        };
        let error = tell(&e);
        // Uma senha ou um certificado errado também derruba a conexão, e `tell` sabe disso.
        let passing =
            error.kind == ErrorKind::Unavailable && e.rdkafka_error_code().is_some_and(|c| is_cut(c) || is_missing(c));
        if !passing || Instant::now() + PAUSE >= end {
            return Err(error);
        }
        std::thread::sleep(PAUSE);
    }
}

/// Prefere o motivo que o cliente avisou por fora: a chamada só diz que o prazo acabou.
pub fn blame(watch: &Watch, e: &KafkaError, what: &str) -> Error {
    match (e.rdkafka_error_code(), watch.trouble()) {
        (Some(own), Some(code))
            if is_cut(own)
                || matches!(own, RDKafkaErrorCode::OperationTimedOut | RDKafkaErrorCode::RequestTimedOut) =>
        {
            from_code(code, what)
        }
        _ => explain(e, what),
    }
}

/// O mesmo que [`blame`], para um leitor. O cliente só entrega os avisos quando alguém o ouve, e quem só faz perguntas
/// nunca ouviu. Com partições em leitura, ouvir aqui jogaria mensagens fora, e o laço da leitura já ouve.
pub fn complain(consumer: &BaseConsumer<Watch>, e: &KafkaError, what: &str) -> Error {
    if consumer.assignment().is_ok_and(|a| a.count() == 0) {
        // Cada aviso pode vir depois de um registro de log, que também conta como uma volta vazia.
        for _ in 0..50 {
            _ = consumer.poll(Duration::from_millis(1));
        }
    }
    blame(consumer.context(), e, what)
}

/// As partições de um tópico. `NotFound` só quando o Kafka respondeu que ele não existe.
pub fn partitions(consumer: &BaseConsumer<Watch>, topic: &str, limit: Duration) -> Result<Vec<i32>> {
    let what = format!("procurar o tópico {topic}");
    let ask = |left| consumer.fetch_metadata(Some(topic), left);
    let metadata = insist(limit, ask, |e| complain(consumer, e, &what))?;
    let found = metadata.topics().iter().find(|t| t.name() == topic);
    let found = found.ok_or_else(|| Error::unavailable(format!("O Kafka não respondeu sobre o tópico {topic}.")))?;
    if let Some(code) = found.error().filter(IsError::is_error) {
        let code = RDKafkaErrorCode::from(code);
        if is_missing(code) {
            return Err(Error::not_found(format!("O tópico {topic} não existe.")).with_fix("Confira o nome do tópico."));
        }
        return Err(from_code(code, &what));
    }
    if found.partitions().is_empty() {
        return Err(Error::unavailable(format!("O tópico {topic} ainda não tem partições.")));
    }
    let mut ids: Vec<i32> = found.partitions().iter().map(|p| p.id()).collect();
    ids.sort_unstable();
    Ok(ids)
}

/// O começo e o fim de várias partições, em duas perguntas, cada uma com o prazo `limit`. O fim é o do que já está confirmado.
pub fn bounds(
    consumer: &BaseConsumer<Watch>,
    wanted: &[(String, i32)],
    limit: Duration,
) -> Result<BTreeMap<(String, i32), Bounds>> {
    const WHAT: &str = "ler os limites dos tópicos";
    if wanted.is_empty() {
        return Ok(BTreeMap::new());
    }
    let ask = |at: Offset| -> Result<BTreeMap<(String, i32), i64>> {
        let mut list = TopicPartitionList::with_capacity(wanted.len());
        for (topic, partition) in wanted {
            list.add_partition_offset(topic, *partition, at).map_err(|e| explain(&e, WHAT))?;
        }
        let ask = |left| {
            let answer = consumer.offsets_for_times(list.clone(), left)?;
            // Com vários servidores, a conexão de um deles pode cair sozinha.
            answer.elements().iter().try_for_each(|e| e.error())?;
            Ok(answer)
        };
        // As partições vieram de uma resposta do Kafka. Se uma delas "não existe" agora, ela muda de servidor ou o tópico
        // acabou de nascer. Se ele foi apagado, a próxima busca pelas partições diz.
        let unsure = |e: &KafkaError| match complain(consumer, e, WHAT) {
            error if error.kind == ErrorKind::NotFound => Error::unavailable(error.message),
            error => error,
        };
        let answer = insist(limit, ask, unsure)?;
        answer
            .elements()
            .iter()
            .map(|e| match e.offset() {
                Offset::Offset(at) => Ok(((e.topic().to_owned(), e.partition()), at)),
                _ => Err(Error::unavailable(format!("O Kafka não informou os limites do tópico {}.", e.topic()))),
            })
            .collect()
    };
    let (low, high) = (ask(Offset::Beginning)?, ask(Offset::End)?);
    low.into_iter()
        .map(|(key, low)| {
            let high =
                *high.get(&key).ok_or_else(|| Error::unavailable("O Kafka respondeu só uma parte dos limites."))?;
            Ok((key, Bounds { low, high: high.max(low) }))
        })
        .collect()
}

/// Os limites de todas as partições de um tópico.
pub fn topic_bounds(consumer: &BaseConsumer<Watch>, topic: &str) -> Result<BTreeMap<i32, Bounds>> {
    let wanted: Vec<_> = partitions(consumer, topic, QUICK)?.into_iter().map(|p| (topic.to_owned(), p)).collect();
    Ok(bounds(consumer, &wanted, QUICK)?.into_iter().map(|((_, p), b)| (p, b)).collect())
}

/// O que fazer com um erro que apareceu no meio da leitura.
pub enum Trouble {
    /// Não atrapalha: o cliente tenta de novo ou o assunto não é nosso.
    Ignore,
    /// Pode passar sozinho.
    Wait(RDKafkaErrorCode),
    Fail(Error),
}

pub fn judge(e: &KafkaError, what: &str) -> Trouble {
    use RDKafkaErrorCode as Code;
    match e.rdkafka_error_code() {
        // O grupo não é usado, e o usuário pode não ter permissão nele.
        Some(Code::GroupAuthorizationFailed | Code::WaitingForCoordinator | Code::CoordinatorNotAvailable) | None => {
            Trouble::Ignore
        }
        Some(code) if is_denied(code) || is_lost(code) || code == Code::SSL => Trouble::Fail(from_code(code, what)),
        Some(_) if matches!(e, KafkaError::MessageConsumptionFatal(_)) => Trouble::Fail(explain(e, what)),
        Some(code) => Trouble::Wait(code),
    }
}

/// O que a procura pelas mensagens marcadas respondeu.
#[derive(Debug, Default)]
struct Compared {
    /// Os tópicos que são outros com o mesmo nome.
    other: BTreeSet<String>,
    /// Os que não responderam a tempo.
    open: BTreeSet<String>,
}

impl Settings {
    /// Confere se cada tópico da entrada ainda é o que o Pipedeck leu. Falha com `PositionLost` quando um deles é outro
    /// com o mesmo nome, e devolve os que não responderam dentro de `limit`.
    pub fn compare(&self, marks: BTreeMap<String, Mark>, limit: Duration) -> Result<BTreeSet<String>> {
        let found = self.look(marks, limit)?;
        match found.other.first() {
            Some(topic) => Err(Error::position_lost(format!(
                "O tópico {topic} foi apagado e criado de novo desde a última leitura."
            ))
            .with_fix("Refaça a carga.")),
            None => Ok(found.open),
        }
    }

    /// Os tópicos de `names` que foram apagados, ou trocados por outros com o mesmo nome. Cada pergunta tem o prazo
    /// `limit`, e uma que fica sem resposta é um erro.
    pub fn gone(
        &self,
        names: &BTreeSet<String>,
        marks: &BTreeMap<String, Mark>,
        limit: Duration,
    ) -> Result<Vec<String>> {
        if names.is_empty() {
            return Ok(Vec::new());
        }
        // A transação aberta de outro programa esconderia o fim de verdade, e o tópico pareceria ter encolhido.
        let consumer = self.consumer("saida", &[("isolation.level", "read_uncommitted")])?;
        let (mut gone, mut left) = (BTreeSet::new(), BTreeMap::new());
        for name in names {
            let found = match partitions(&consumer, name, limit) {
                Err(e) if e.kind == ErrorKind::NotFound => None,
                found => Some(found?),
            };
            match (found, marks.get(name)) {
                (Some(found), Some(mark)) if found.contains(&mark.partition) => _ = left.insert(name.clone(), *mark),
                (Some(_), None) => {}
                _ => _ = gone.insert(name.clone()),
            }
        }
        let wanted: Vec<_> = left.iter().map(|(name, mark)| (name.clone(), mark.partition)).collect();
        for ((name, _), b) in bounds(&consumer, &wanted, limit)? {
            // A retenção sobe o começo e nunca baixa o fim.
            if left.get(&name).is_some_and(|mark| b.high <= mark.offset) {
                left.remove(&name);
                gone.insert(name);
            }
        }
        match self.look(left, limit) {
            Ok(found) if found.open.is_empty() => gone.extend(found.other),
            // Uma resposta certa sobre um tópico já basta.
            Ok(found) if !found.other.is_empty() || !gone.is_empty() => gone.extend(found.other),
            Ok(_) => {
                return Err(Error::unavailable("O Kafka não mostrou a tempo a última mensagem que o Pipedeck gravou."));
            }
            // Gravar não exige a permissão de ler. Sem ela, só o fim do tópico serve de prova.
            Err(e) if e.kind == ErrorKind::Denied => {
                tracing::warn!("sem permissão de leitura na saída, um tópico recriado com mais mensagens passa");
            }
            Err(e) => return Err(e),
        }
        Ok(gone.into_iter().collect())
    }

    /// Procura cada mensagem marcada.
    fn look(&self, mut open: BTreeMap<String, Mark>, limit: Duration) -> Result<Compared> {
        const WHAT: &str = "conferir os tópicos";
        let mut other = BTreeSet::new();
        if open.is_empty() {
            return Ok(Compared::default());
        }
        // Só a primeira mensagem de cada tópico interessa, e o resto do que vier custa rede. Um lugar que não existe mais
        // volta para o começo do tópico, e a resposta mostra isso.
        let consumer = self.consumer(
            "marcas",
            &[
                // A transação aberta de outro programa esconderia a marca. E uma mensagem desfeita no lugar dela também
                // prova que o tópico é outro.
                ("isolation.level", "read_uncommitted"),
                ("auto.offset.reset", "earliest"),
                ("enable.partition.eof", "true"),
                ("fetch.message.max.bytes", "65536"),
                ("queued.max.messages.kbytes", "1024"),
            ],
        )?;
        let mut list = TopicPartitionList::with_capacity(open.len());
        for (topic, mark) in &open {
            let at = Offset::Offset(mark.offset);
            list.add_partition_offset(topic, mark.partition, at).map_err(|e| explain(&e, WHAT))?;
        }
        consumer.assign(&list).map_err(|e| explain(&e, WHAT))?;
        let end = Instant::now() + limit;
        let mut ended: BTreeMap<i32, usize> = BTreeMap::new();
        while !open.is_empty() && Instant::now() < end {
            match consumer.poll(Duration::from_millis(100)) {
                Some(Ok(message)) => {
                    let Some(mark) = open.remove(message.topic()) else { continue };
                    let at = message.timestamp().to_millis().unwrap_or(mark.at);
                    if mark.denied_by(Mark { partition: mark.partition, offset: message.offset(), at }) {
                        other.insert(message.topic().to_owned());
                    }
                }
                // Não há mais nada depois da marca. O aviso só traz o número da partição, e vale quando todos os tópicos
                // que esperam por ela avisaram.
                Some(Err(KafkaError::PartitionEOF(partition))) => {
                    let ended = ended.entry(partition).or_default();
                    *ended += 1;
                    if *ended >= open.values().filter(|m| m.partition == partition).count() {
                        open.retain(|_, m| m.partition != partition);
                    }
                }
                Some(Err(e)) => {
                    if let Trouble::Fail(error) = judge(&e, WHAT) {
                        return Err(error);
                    }
                }
                None => {}
            }
        }
        Ok(Compared { other, open: open.into_keys().collect() })
    }
}

/// Lê um trecho de um tópico, até o fim de cada partição em `ranges`. `each` devolve falso para parar antes.
pub fn read_range(
    settings: &Settings,
    topic: &str,
    ranges: &BTreeMap<i32, Bounds>,
    mut each: impl FnMut(&BorrowedMessage<'_>) -> Result<bool>,
) -> Result<()> {
    let what = format!("ler o tópico {topic}");
    let mut open: BTreeSet<i32> = ranges.iter().filter(|(_, b)| b.low < b.high).map(|(p, _)| *p).collect();
    if open.is_empty() {
        return Ok(());
    }
    // Com um tópico só, o aviso de fim, que traz apenas o número da partição, não deixa dúvida. Ele resolve o fim de um
    // trecho que termina em um marcador de transação ou em um buraco da compactação.
    let consumer = settings.consumer("leitura", &[("enable.partition.eof", "true")])?;
    let mut list = TopicPartitionList::with_capacity(open.len());
    for p in &open {
        list.add_partition_offset(topic, *p, Offset::Offset(ranges[p].low)).map_err(|e| explain(&e, &what))?;
    }
    consumer.assign(&list).map_err(|e| explain(&e, &what))?;
    let mut heard = Instant::now();
    while !open.is_empty() {
        match consumer.poll(Duration::from_millis(100)) {
            Some(Ok(message)) => {
                heard = Instant::now();
                let (partition, end) = (message.partition(), ranges.get(&message.partition()).map_or(0, |b| b.high));
                if message.offset() < end && open.contains(&partition) && !each(&message)? {
                    return Ok(());
                }
                if message.offset() + 1 >= end {
                    open.remove(&partition);
                }
            }
            Some(Err(KafkaError::PartitionEOF(partition))) => {
                heard = Instant::now();
                open.remove(&partition);
            }
            Some(Err(e)) => {
                if let Trouble::Fail(error) = judge(&e, &what) {
                    return Err(error);
                }
            }
            None => {}
        }
        if heard.elapsed() > PATIENCE {
            let code = consumer.context().trouble().unwrap_or(RDKafkaErrorCode::OperationTimedOut);
            return Err(from_code(code, &what));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use rdkafka::mocking::MockCluster;

    use super::*;

    fn consumer(cluster: &MockCluster<'_, impl rdkafka::ClientContext>) -> BaseConsumer<Watch> {
        let brokers = cluster.bootstrap_servers();
        let settings =
            Settings::new(&pipedeck_core::Config::from_values([("brokers", brokers)])).expect("configuração");
        settings.consumer("x", &[]).expect("cliente")
    }

    /// Uma conexão recusada é o que acontece quando o nome leva ao endereço que não atende.
    #[test]
    fn conexao_recusada_e_tentada_de_novo_dentro_do_prazo() {
        let cluster = MockCluster::new(1).expect("servidor");
        cluster.create_topic("t", 1, 1).expect("tópico");
        let consumer = consumer(&cluster);
        let wanted = [("t".to_owned(), 0)];
        assert_eq!(bounds(&consumer, &wanted, QUICK).expect("no ar").len(), 1);
        cluster.broker_down(1).expect("cai");
        std::thread::scope(|scope| {
            let asking = scope.spawn(|| bounds(&consumer, &wanted, QUICK));
            std::thread::sleep(Duration::from_millis(1500));
            cluster.broker_up(1).expect("volta");
            let found = asking.join().expect("tarefa");
            assert_eq!(found.expect("a conexão seguinte atende").len(), 1);
        });
    }

    #[test]
    fn sem_nenhum_endereco_o_erro_sai_no_prazo() {
        let (limit, started, mut tries) = (Duration::from_secs(1), Instant::now(), 0);
        let cut = KafkaError::MetadataFetch(RDKafkaErrorCode::BrokerTransportFailure);
        let ask = |_| {
            tries += 1;
            Err::<(), _>(cut.clone())
        };
        let error = insist(limit, ask, |e| explain(e, "ler")).expect_err("fora do ar");
        assert_eq!(error.kind, ErrorKind::Unavailable);
        assert!(tries > 3 && started.elapsed() < limit + PAUSE);
        // Uma resposta do Kafka não muda com a repetição.
        let mut tries = 0;
        let ask = |_| {
            tries += 1;
            Err::<(), _>(KafkaError::MetadataFetch(RDKafkaErrorCode::TopicAuthorizationFailed))
        };
        assert_eq!(insist(limit, ask, |e| explain(e, "ler")).expect_err("não pode").kind, ErrorKind::Denied);
        assert_eq!(tries, 1);
    }
}
