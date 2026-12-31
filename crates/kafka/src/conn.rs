//! O endereço, a segurança e o que o cliente do Kafka avisa por fora das chamadas.

use std::{
    collections::{BTreeMap, HashMap},
    net::ToSocketAddrs,
    sync::{Mutex, PoisonError},
    time::{Duration, Instant},
};

use pipedeck_core::{Config, Error, Result, Secret, net};
use rdkafka::{
    ClientConfig, ClientContext,
    config::{FromClientConfigAndContext, RDKafkaLogLevel},
    consumer::{BaseConsumer, ConsumerContext},
    error::{KafkaError, RDKafkaErrorCode},
    message::Message,
    producer::{DeliveryResult, ProducerContext},
};
use serde::Deserialize;

use crate::problem::explain;

pub const SECURITY: [(&str, &str); 4] = [
    ("plaintext", "Nenhuma"),
    ("tls", "TLS"),
    ("sasl_tls", "TLS com usuário e senha"),
    ("sasl", "Usuário e senha, sem TLS"),
];
pub const MECHANISMS: [(&str, &str); 3] =
    [("SCRAM-SHA-512", "SCRAM-SHA-512"), ("SCRAM-SHA-256", "SCRAM-SHA-256"), ("PLAIN", "PLAIN")];

#[derive(Debug, Clone)]
pub struct Settings {
    pub brokers: Vec<(String, u16)>,
    pub tls: bool,
    pub sasl: Option<(String, String, Secret)>,
    ca: Option<String>,
}

/// Lê `endereço:porta`, também com um IPv6 entre colchetes.
fn broker(text: &str) -> Result<(String, u16)> {
    let wrong = || {
        // Quem cola `usuário:senha@endereço` não pode ver a senha em um erro, que também vai para o log.
        let shown = text.rsplit_once('@').map_or(text, |(_, host)| host);
        Error::invalid(format!("O servidor {shown} não é válido."))
            .with_fix("Use o formato endereço:porta, como kafka-1:9092.")
    };
    let (host, port) = text.rsplit_once(':').ok_or_else(wrong)?;
    let port: u16 = port.parse().map_err(|_| wrong())?;
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    let odd = |c: char| c.is_whitespace() || matches!(c, '/' | '@' | ',' | '[' | ']');
    if bare.is_empty() || bare.contains(odd) || (bare.contains(':') && bare == host) || port == 0 {
        return Err(wrong());
    }
    net::check_literal(host)?;
    Ok((host.to_owned(), port))
}

impl Settings {
    pub fn new(config: &Config) -> Result<Self> {
        let brokers = config
            .require("brokers", "Servidores")?
            .split(',')
            .map(str::trim)
            .filter(|b| !b.is_empty())
            .map(broker)
            .collect::<Result<Vec<_>>>()?;
        if brokers.is_empty() {
            return Err(Error::invalid("Preencha o campo Servidores."));
        }
        let security = config.get_or("security", SECURITY[0].0);
        let sasl = match security {
            "sasl_tls" | "sasl" => Some((
                config.get_or("mechanism", MECHANISMS[0].0).to_owned(),
                config.require("user", "Usuário")?.to_owned(),
                config.secret("password").cloned().ok_or_else(|| Error::invalid("Preencha o campo Senha."))?,
            )),
            _ => None,
        };
        let tls = matches!(security, "tls" | "sasl_tls");
        Ok(Self { brokers, tls, sasl, ca: config.get("ca").filter(|_| tls).map(str::to_owned) })
    }

    fn base(&self) -> ClientConfig {
        let mut config = ClientConfig::new();
        let list: Vec<String> = self.brokers.iter().map(|(h, p)| format!("{h}:{p}")).collect();
        let protocol = match (self.tls, self.sasl.is_some()) {
            (false, false) => "plaintext",
            (true, false) => "ssl",
            (false, true) => "sasl_plaintext",
            (true, true) => "sasl_ssl",
        };
        config
            .set("bootstrap.servers", list.join(","))
            .set("security.protocol", protocol)
            .set("client.id", "pipedeck")
            // Um nome errado não pode virar um tópico novo.
            .set("allow.auto.create.topics", "false")
            // Um servidor que some no meio aparece em segundos, e não em horas.
            .set("socket.keepalive.enable", "true")
            .set("reconnect.backoff.max.ms", "5000")
            .set_log_level(RDKafkaLogLevel::Warning);
        if let Some(ca) = &self.ca {
            config.set("ssl.ca.pem", ca);
        }
        if let Some((mechanism, user, password)) = &self.sasl {
            config.set("sasl.mechanism", mechanism).set("sasl.username", user).set("sasl.password", password.expose());
        }
        config
    }

    /// Um leitor que só vê transações confirmadas. As partições são escolhidas por nós: o nome do grupo só existe porque
    /// o cliente exige um, e nada é gravado nele. Sem inscrição em grupo não há prazo entre duas leituras, então o
    /// leitor pode esperar um destino lento sem perder o lugar.
    pub fn consumer(&self, name: &str, more: &[(&str, &str)]) -> Result<BaseConsumer<Watch>> {
        let mut config = self.base();
        config
            .set("group.id", format!("pipedeck-{name}"))
            .set("isolation.level", "read_committed")
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            // Um ponto que não existe mais é um erro, e nunca um salto.
            .set("auto.offset.reset", "error")
            .set("queued.max.messages.kbytes", "32768")
            .set("fetch.wait.max.ms", "200");
        for (key, value) in more {
            config.set(*key, *value);
        }
        self.create(&config)
    }

    pub fn client<T: FromClientConfigAndContext<Watch>>(&self, more: &[(&str, &str)]) -> Result<T> {
        let mut config = self.base();
        for (key, value) in more {
            config.set(*key, *value);
        }
        self.create(&config)
    }

    /// Confere os servidores e abre o cliente. Bloqueia: resolve nomes.
    ///
    /// O cliente do Kafka resolve os nomes de novo por conta própria, e também os que o cluster anuncia. Ele não deixa
    /// escolher o endereço. Um DNS que muda de resposta entre as duas vezes passa por esta conferência.
    fn create<T: FromClientConfigAndContext<Watch>>(&self, config: &ClientConfig) -> Result<T> {
        for (host, port) in &self.brokers {
            let bare = host.trim_start_matches('[').trim_end_matches(']');
            // Um nome sem resposta não para aqui: outro servidor da lista pode bastar.
            if let Ok(found) = (bare, *port).to_socket_addrs() {
                net::allowed(host, found)?;
            }
        }
        config.create_with_context(Watch::default()).map_err(|e| explain(&e, "preparar a conexão"))
    }
}

/// O que interessa das estatísticas do cliente, por tópico e partição.
#[derive(Debug, Default, Deserialize)]
pub struct Stats {
    #[serde(default)]
    pub topics: HashMap<String, TopicStats>,
}

#[derive(Debug, Default, Deserialize)]
pub struct TopicStats {
    #[serde(default)]
    pub partitions: HashMap<i32, PartitionStats>,
}

#[derive(Debug, Clone, Copy, Deserialize)]
pub struct PartitionStats {
    /// Quantas mensagens ainda esperam na fila do cliente, de todas as partições.
    pub fetchq_cnt: usize,
    /// O último fim que o cliente alcançou nesta partição. Negativo: nenhum.
    pub eof_offset: i64,
    /// O fim do que já está confirmado.
    pub ls_offset: i64,
}

/// Por quanto tempo um aviso explica uma falha. Um cliente vive por dias, e uma senha recusada enquanto o Kafka subia não
/// pode transformar uma queda de rede de amanhã em "senha errada", que para o pipeline de vez.
const RECENT: Duration = Duration::from_secs(60);

/// Os números que as mensagens entregues ganharam em uma partição.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span {
    pub first: i64,
    pub last: i64,
    /// A hora da última, em milissegundos desde 1970.
    pub at: Option<i64>,
}

/// As mensagens entregues, por tópico e partição.
pub type Delivered = BTreeMap<String, BTreeMap<i32, Span>>;

/// Guarda o que o cliente avisa fora das chamadas.
#[derive(Default)]
pub struct Watch {
    delivered: Mutex<Delivered>,
    trouble: Mutex<Option<(Instant, RDKafkaErrorCode)>>,
    undelivered: Mutex<Option<RDKafkaErrorCode>>,
    stats: Mutex<Option<Stats>>,
}

impl Watch {
    /// O motivo mais útil que apareceu há pouco. "Todos os servidores fora do ar" só repete outro que veio antes.
    pub fn trouble(&self) -> Option<RDKafkaErrorCode> {
        self.trouble_at(Instant::now())
    }
    fn trouble_at(&self, now: Instant) -> Option<RDKafkaErrorCode> {
        let trouble = *self.trouble.lock().unwrap_or_else(PoisonError::into_inner);
        trouble.filter(|(at, _)| now.saturating_duration_since(*at) < RECENT).map(|(_, code)| code)
    }
    pub fn take_stats(&self) -> Option<Stats> {
        self.stats.lock().unwrap_or_else(PoisonError::into_inner).take()
    }
    /// O que chegou desde a última chamada.
    pub fn take_delivered(&self) -> Delivered {
        std::mem::take(&mut *self.delivered.lock().unwrap_or_else(PoisonError::into_inner))
    }
    fn arrived(&self, topic: &str, partition: i32, offset: i64, at: Option<i64>) {
        let mut delivered = self.delivered.lock().unwrap_or_else(PoisonError::into_inner);
        if !delivered.contains_key(topic) {
            delivered.insert(topic.to_owned(), BTreeMap::new());
        }
        let Some(spans) = delivered.get_mut(topic) else { return };
        let span = spans.entry(partition).or_insert(Span { first: offset, last: offset, at });
        span.first = span.first.min(offset);
        if offset >= span.last {
            (span.last, span.at) = (offset, at);
        }
    }
    /// O primeiro motivo de uma mensagem não ter chegado.
    pub fn take_undelivered(&self) -> Option<RDKafkaErrorCode> {
        self.undelivered.lock().unwrap_or_else(PoisonError::into_inner).take()
    }
}

impl ClientContext for Watch {
    fn log(&self, _: RDKafkaLogLevel, facility: &str, message: &str) {
        tracing::debug!(facility, message, "cliente do Kafka");
    }

    fn error(&self, error: KafkaError, _: &str) {
        // O fim de uma partição também passa por aqui, e não é um problema.
        let Some(code) = error.rdkafka_error_code().filter(|c| *c != RDKafkaErrorCode::PartitionEOF) else { return };
        tracing::debug!(?code, "o cliente do Kafka avisou um problema");
        let mut trouble = self.trouble.lock().unwrap_or_else(PoisonError::into_inner);
        let weak = |c: RDKafkaErrorCode| {
            matches!(c, RDKafkaErrorCode::AllBrokersDown | RDKafkaErrorCode::BrokerTransportFailure)
        };
        let now = Instant::now();
        if trouble.is_none_or(|(at, old)| weak(old) || !weak(code) || now.saturating_duration_since(at) >= RECENT) {
            *trouble = Some((now, code));
        }
    }

    fn stats_raw(&self, text: &[u8]) {
        match serde_json::from_slice(text) {
            Ok(stats) => *self.stats.lock().unwrap_or_else(PoisonError::into_inner) = Some(stats),
            Err(e) => tracing::warn!(error = %e, "as estatísticas do cliente do Kafka mudaram de forma"),
        }
    }
}

impl ConsumerContext for Watch {}

impl ProducerContext for Watch {
    type DeliveryOpaque = ();
    fn delivery(&self, result: &DeliveryResult<'_>, (): ()) {
        match result {
            // Uma mensagem repetida que o Kafka já tinha chega sem número.
            Ok(m) if m.offset() >= 0 => {
                self.arrived(m.topic(), m.partition(), m.offset(), m.timestamp().to_millis().filter(|t| *t >= 0));
            }
            Ok(_) => {}
            Err((e, _)) => {
                // Depois da primeira falha, as outras mensagens caem com a transação e o motivo delas não diz nada.
                let code = e.rdkafka_error_code().unwrap_or(RDKafkaErrorCode::Fail);
                self.undelivered.lock().unwrap_or_else(PoisonError::into_inner).get_or_insert(code);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lista_de_servidores_e_lida_e_conferida() {
        let read = |text: &str| Settings::new(&Config::from_values([("brokers", text)]));
        assert_eq!(read("a:9092, b.c:1 ,").expect("lê").brokers, [("a".into(), 9092), ("b.c".into(), 1)]);
        assert_eq!(read("[::1]:9092").expect("lê").brokers, [("[::1]".into(), 9092)]);
        for text in ["a", "a:0", "a:x", ":9092", "http://a:9092", "u@a:9092", "::1:9092", ","] {
            assert!(read(text).is_err(), "{text}");
        }
    }

    #[test]
    fn servidor_de_metadados_nao_serve_de_broker() {
        let read = |text: &str| Settings::new(&Config::from_values([("brokers", text)]));
        for text in ["169.254.169.254:80", "a:9092,[::ffff:169.254.169.254]:80"] {
            assert!(read(text).expect_err(text).message.contains("169.254.169.254"));
        }
        // Um nome só mostra o endereço ao ser resolvido, logo antes de abrir o cliente.
        let mut settings = read("127.0.0.1:9").expect("vale");
        assert!(settings.consumer("x", &[]).is_ok());
        settings.brokers.push(("169.254.169.254".into(), 80));
        assert!(settings.consumer("x", &[]).is_err());
        assert!(settings.client::<rdkafka::producer::BaseProducer<Watch>>(&[]).is_err());
    }

    #[test]
    fn senha_nao_aparece() {
        let config =
            Config::from_values([("brokers", "a:1"), ("security", "sasl_tls"), ("user", "ana"), ("ca", "não é PEM")])
                .with_secret("password", "s3nh4");
        let settings = Settings::new(&config).expect("configuração");
        assert!(!format!("{settings:?}").contains("s3nh4"));
        let error = settings.consumer("x", &[]).map(|_| ()).expect_err("o certificado é ruim");
        assert!(!format!("{error:?}").contains("s3nh4"));
    }

    #[test]
    fn senha_colada_no_endereco_nao_aparece_no_erro() {
        let error = Settings::new(&Config::from_values([("brokers", "ana:s3nh4@kafka:9092")])).expect_err("não vale");
        assert!(!format!("{error:?}").contains("s3nh4") && error.message.contains("kafka:9092"), "{error:?}");
    }

    #[test]
    fn aviso_antigo_nao_explica_uma_falha_nova() {
        let watch = Watch::default();
        watch.error(KafkaError::Global(RDKafkaErrorCode::Authentication), "");
        watch.error(KafkaError::Global(RDKafkaErrorCode::AllBrokersDown), "");
        assert_eq!(watch.trouble(), Some(RDKafkaErrorCode::Authentication));
        assert_eq!(watch.trouble_at(Instant::now() + RECENT), None);
    }

    #[test]
    fn senha_so_e_exigida_quando_a_seguranca_pede() {
        let config = |s: &str| Config::from_values([("brokers", "a:1"), ("security", s), ("user", "ana")]);
        assert!(Settings::new(&config("tls")).is_ok());
        assert!(Settings::new(&config("sasl")).is_err());
    }
}
