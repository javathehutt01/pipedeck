//! O tipo de conector.

use std::{sync::Arc, time::Duration};

use arrow::array::RecordBatch;
use async_trait::async_trait;
use pipedeck_core::{
    ChangeBatch, Config, Error, Result,
    catalog::{Capabilities, Category, DriverSpec, Field, FieldKind},
    driver::{CheckScope, Destination, DestinationPlan, Driver, Source, SourcePlan},
    learn::Learner,
    model::{Check, ObjectInfo, Role},
};
use rdkafka::consumer::Consumer;
use tokio::sync::mpsc;

use crate::{
    check,
    cluster::{Bounds, OWN, QUICK, bounds, complain, insist, read_range, topic_bounds},
    conn::{MECHANISMS, SECURITY, Settings},
    decode::{Decoder, FORMATS, Raw},
    dest::KafkaDestination,
    keys,
    source::KafkaSource,
};

/// O maior número de tópicos na lista.
const LISTED: usize = 5000;
/// O prazo da contagem na lista. Um tópico apagado no meio dela não pode segurar a tela.
const ESTIMATE: Duration = Duration::from_secs(3);

/// Apache Kafka, e o que fala o mesmo protocolo com transações.
#[derive(Debug, Clone, Copy, Default)]
pub struct Kafka;

async fn blocking<T: Send + 'static>(run: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    pipedeck_core::blocking("a conversa com o Kafka", run).await
}

fn discover(settings: &Settings) -> Result<Vec<ObjectInfo>> {
    let consumer = settings.consumer("lista", &[])?;
    let ask = |left| consumer.fetch_metadata(None, left);
    let metadata = insist(QUICK, ask, |e| complain(&consumer, e, "listar os tópicos"))?;
    let mut topics: Vec<(String, Vec<i32>)> = metadata
        .topics()
        .iter()
        .filter(|t| !t.name().starts_with("__") && !t.name().starts_with(OWN))
        .map(|t| (t.name().to_owned(), t.partitions().iter().map(|p| p.id()).collect()))
        .collect();
    topics.sort();
    topics.truncate(LISTED);
    let wanted: Vec<_> = topics.iter().flat_map(|(t, ps)| ps.iter().map(|p| (t.clone(), *p))).collect();
    // A conta é só uma ajuda. Com partições demais, ou sem permissão em um dos tópicos, a lista sai sem ela.
    let sizes = if wanted.len() <= LISTED { bounds(&consumer, &wanted, ESTIMATE).ok() } else { None };
    Ok(topics
        .into_iter()
        .map(|(name, partitions)| {
            let rows = sizes.as_ref().map(|s| {
                let sizes = partitions.iter().filter_map(|p| s.get(&(name.clone(), *p)));
                sizes.map(|b| (b.high - b.low).unsigned_abs()).sum()
            });
            ObjectInfo { name, columns: Vec::new(), keys: Vec::new(), rows, bytes: None, note: None }
        })
        .collect())
}

/// As últimas mensagens, divididas entre as partições.
fn sample(settings: &Settings, options: &Config, topic: &str, limit: usize) -> Result<ChangeBatch> {
    let decoder = Decoder::new(options)?;
    let bounds = topic_bounds(&settings.consumer("amostra", &[])?, topic)?;
    let filled = bounds.values().filter(|b| b.low < b.high).count().max(1);
    let share = i64::try_from(limit.div_ceil(filled)).unwrap_or(i64::MAX);
    let ranges =
        bounds.iter().map(|(p, b)| (*p, Bounds { low: b.low.max(b.high.saturating_sub(share)), ..*b })).collect();
    let mut raws = Vec::new();
    read_range(settings, topic, &ranges, |message| {
        raws.push(Raw::new(message));
        Ok(raws.len() < limit)
    })?;
    let done = decoder.decode(&Arc::from(topic), &[], &raws, &mut Learner::default())?;
    match (done.batch, done.rejects.first()) {
        (Some(batch), _) => Ok(batch),
        (None, Some(reject)) => Err(Error::data(format!("Nenhuma mensagem da amostra serve. {}", reject.reason))
            .with_fix("Confira o formato das mensagens nas opções da entrada.")),
        (None, None) => {
            Ok(ChangeBatch::inserts(topic, RecordBatch::new_empty(Learner::default().inferred.schema()), topic))
        }
    }
}

#[async_trait]
impl Driver for Kafka {
    fn spec(&self) -> DriverSpec {
        let sasl = ["sasl_tls", "sasl"];
        DriverSpec {
            kind: "kafka".into(),
            label: "Apache Kafka".into(),
            category: Category::Streaming,
            roles: vec![Role::Source, Role::Destination],
            reads: "Lê os tópicos do começo ou do fim e segue as mensagens novas. Só vê transações confirmadas.".into(),
            writes: "Grava uma mensagem em JSON por linha, com dados e posição na mesma transação.".into(),
            source_guarantee: "Nenhuma mensagem se perde, e a ordem é a de cada partição. Os cabeçalhos não são lidos. Se o \
                               tópico apagar mensagens antes da leitura, o pipeline para e avisa."
                .into(),
            destination_guarantee: "Cada mudança entra exatamente uma vez para quem lê com read_committed. Uma exclusão \
                                    vira uma mensagem sem corpo."
                .into(),
            object_name: "tópico".into(),
            object_name_plural: "tópicos".into(),
            fields: vec![
                Field::text("brokers", "Servidores")
                    .required()
                    .placeholder("kafka-1:9092, kafka-2:9092")
                    .help("Endereço e porta. Separe com vírgula."),
                Field::select("security", "Segurança", &SECURITY).default(SECURITY[0].0).help(
                    "O que a porta do Kafka pede. Quem cuida do Kafka sabe.",
                ),
                Field::select("mechanism", "Mecanismo", &MECHANISMS).default(MECHANISMS[0].0).when("security", &sasl).help(
                    "Como o Kafka confere a senha. Precisa ser o mesmo que está ligado nele.",
                ),
                Field::text("user", "Usuário").required().when("security", &sasl),
                Field::secret("password", "Senha").required().when("security", &sasl),
                Field::new("ca", "Certificado da CA", FieldKind::Multiline)
                    .when("security", &["tls", "sasl_tls"])
                    .help("Vazio usa as autoridades públicas. Um Kafka com CA própria precisa do certificado."),
            ],
            source_options: vec![
                Field::select("format", "Formato das mensagens", &FORMATS).default(FORMATS[0].0).help(
                    "Em texto e em bytes, a mensagem vira duas colunas, key e value, e passa sem mudança.",
                ),
                Field::select("start", "Começar", &[("earliest", "Do começo do tópico"), ("latest", "Só mensagens novas")])
                    .default("earliest")
                    .help("Só vale no contínuo. O batch sempre lê tudo."),
                Field::toggle("metadata", "Trazer os dados do Kafka").advanced().help(
                    "Acrescenta kafka_topic, kafka_partition, kafka_offset e kafka_timestamp. No formato JSON, também \
                     kafka_key.",
                ),
            ],
            destination_options: vec![
                Field::select("compression", "Compressão", &[("zstd", "zstd"), ("none", "Nenhuma")]).default("zstd").help(
                    "Escolha Nenhuma se um programa antigo que lê o tópico não conhece zstd.",
                ),
                Field::number("partitions", "Partições").default("3").advanced().help(
                    "Em quantas partes o Kafka divide o tópico, para vários programas lerem ao mesmo tempo. A ordem só vale \
                     dentro de cada parte. Só vale para um tópico novo.",
                ),
                Field::number("replication", "Cópias")
                    .advanced()
                    .help(
                        "Em quantos servidores do Kafka cada mensagem fica guardada. Só vale para um tópico novo. Vazio usa \
                         uma por servidor, até três.",
                    ),
            ],
            capabilities: Capabilities {
                cdc: false,
                continuous: true,
                batch: true,
                reads_deletes: true,
                writes_deletes: true,
                transactional: true,
                mirror_deletes: false,
                verify: true,
            },
            source_setup: "Se o Kafka usa permissões, o usuário precisa de `Describe` e `Read` em cada tópico. O Pipedeck \
                           não usa grupo de consumo:\n\n```sh\nkafka-acls --bootstrap-server ... --add \\\n  \
                           --allow-principal User:pipedeck --operation Read --operation Describe --topic pedidos\n```\n\n\
                           A retenção do tópico precisa ser maior que o tempo em que o pipeline pode ficar parado."
                .into(),
            destination_setup: "Se o Kafka usa permissões, o usuário precisa gravar com transação e criar tópicos com o \
                                prefixo `_pipedeck.`:\n\n```sh\nkafka-acls --bootstrap-server ... --add \\\n  \
                                --allow-principal User:pipedeck --operation Write --operation Describe \\\n  \
                                --transactional-id pipedeck. --resource-pattern-type prefixed\nkafka-acls \
                                --bootstrap-server ... --add \\\n  --allow-principal User:pipedeck --operation Read \
                                --operation Write \\\n  --operation Describe --operation DescribeConfigs --operation \
                                Create \\\n  --topic _pipedeck. --resource-pattern-type prefixed\n```\n\nDê também \
                                `Write`, `Describe`, `DescribeConfigs` e `Create` nos tópicos da saída.\n\nO Pipedeck \
                                guarda a posição em `_pipedeck.<pipeline>.commits`. Não apague esse tópico."
                .into(),
        }
    }

    fn address_fields(&self) -> &'static [&'static str] {
        // Com outra CA ou com a senha em claro (PLAIN), a senha salva iria para outro servidor ou ficaria exposta.
        &["brokers", "security", "mechanism", "ca"]
    }

    fn place_fields(&self) -> &'static [&'static str] {
        &["brokers"]
    }

    fn expiry(&self) -> Option<&'static str> {
        Some(
            "Use tópicos com cleanup.policy=compact, que guardam a última mensagem de cada chave, ou desligue Refletir \
             exclusões.",
        )
    }

    fn validate(&self, role: Role, config: &Config) -> Vec<(String, String)> {
        let mut problems = pipedeck_core::driver::validate_fields(&self.spec(), role, config);
        if problems.is_empty()
            && let Err(e) = Settings::new(config)
        {
            // Os campos vazios já passaram: só sobra um endereço mal escrito.
            problems.push(("brokers".into(), e.message));
        }
        problems
    }

    async fn check(&self, role: Role, config: &Config, scope: &CheckScope) -> Vec<Check> {
        check::run(Settings::new(config), role, scope).await
    }

    async fn discover(&self, config: &Config) -> Result<Vec<ObjectInfo>> {
        let settings = Settings::new(config)?;
        blocking(move || discover(&settings)).await
    }

    async fn sample(&self, config: &Config, options: &Config, stream: &str, limit: usize) -> Result<ChangeBatch> {
        let (settings, options, topic) = (Settings::new(config)?, options.clone(), stream.to_owned());
        blocking(move || sample(&settings, &options, &topic, limit)).await
    }

    async fn source(&self, config: &Config, plan: SourcePlan) -> Result<Box<dyn Source>> {
        Ok(Box::new(KafkaSource::new(Settings::new(config)?, plan)?))
    }

    async fn destination(&self, config: &Config, plan: DestinationPlan) -> Result<Box<dyn Destination>> {
        Ok(Box::new(KafkaDestination::new(Settings::new(config)?, plan)?))
    }

    async fn scan_keys(
        &self,
        config: &Config,
        options: &Config,
        object: &str,
        keys: &[String],
        out: mpsc::Sender<RecordBatch>,
    ) -> Result<()> {
        let (settings, options) = (Settings::new(config)?, options.clone());
        let (topic, keys) = (object.to_owned(), keys.to_vec());
        blocking(move || keys::scan(&settings, &options, &topic, &keys, &out)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_origem_declara_que_perde_dados_pela_idade() {
        assert!(Kafka.expiry().is_some_and(|fix| fix.contains("cleanup.policy=compact")));
    }

    #[test]
    fn campos_validam_sem_rede() {
        let names = |c: &Config| Kafka.validate(Role::Source, c).into_iter().map(|p| p.0).collect::<Vec<_>>();
        assert!(names(&Config::from_values([("brokers", "a:9092")])).is_empty());
        assert_eq!(names(&Config::from_values([("brokers", "a")])), ["brokers"]);
        assert_eq!(names(&Config::from_values([("brokers", "a:1"), ("security", "sasl_tls")])), ["user", "password"]);
        assert_eq!(names(&Config::from_values([("brokers", "a:1"), ("security", "x")])), ["security"]);
    }
}
