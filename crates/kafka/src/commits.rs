//! O tópico de controle de um pipeline: quem é o dono e qual foi a última entrega.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use pipedeck_core::{Commit, Error, ErrorKind, Result, driver::PipelineKey};
use rdkafka::{Message, consumer::Consumer};
use serde::{Deserialize, Serialize};

use crate::{
    cluster::{Bounds, OWN, QUICK, complain, insist, partitions, read_range, topic_bounds},
    conn::Settings,
    decode::Format,
    position::Mark,
};

/// Quantas mensagens do fim bastam para achar a última, quase sempre.
const TAIL: i64 = 200;

/// Tudo fica nesta partição. Quem cuida do Kafka pode ter criado o tópico com mais de uma, e a chave escolheria outra.
pub const PARTITION: i32 = 0;

/// Toda mensagem do tópico tem a mesma chave: a compactação só precisa guardar a última.
pub const KEY: &str = "commit";

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    /// Quem assumiu o destino por último, mesmo que ainda não tenha entregado nada.
    pub epoch: i64,
    pub commit: Option<Commit>,
    /// Uma mensagem de cada tópico que recebeu linhas. Se o tópico sumir ou for outro, a última entrega não vale mais.
    #[serde(default)]
    pub marks: BTreeMap<String, Mark>,
    /// Os tópicos copiados sem mexer. Quem lê a chave deles não tem outro jeito de saber se ela era texto ou bytes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub plain: BTreeMap<String, Format>,
}

impl Entry {
    pub fn text(&self) -> Result<String> {
        serde_json::to_string(self).map_err(|e| Error::internal(format!("não foi possível gravar a posição: {e}")))
    }
}

pub fn topic(pipeline: &PipelineKey) -> String {
    format!("{OWN}{}.commits", pipeline.slug)
}

/// O nome que o Kafka usa para deixar um só worker gravar.
pub fn transactional_id(pipeline: &PipelineKey) -> String {
    format!("pipedeck.{}", pipeline.slug)
}

/// A última mensagem confirmada. O tópico já precisa existir: sem uma resposta certa, isto é um erro, e nunca "não houve
/// entrega". Quem assume o destino grava por cima do que esta função devolve. Bloqueia a thread.
pub fn last(settings: &Settings, topic: &str) -> Result<Option<Entry>> {
    let consumer = settings.consumer("controle", &[])?;
    let gone = || Error::unavailable(format!("O Kafka ainda não mostra o tópico de controle {topic}."));
    let bounds = topic_bounds(&consumer, topic).map_err(|e| if e.kind == ErrorKind::NotFound { gone() } else { e })?;
    drop(consumer);
    let Some(whole) = bounds.get(&PARTITION).copied() else { return Err(gone()) };
    let tail = Bounds { low: whole.low.max(whole.high - TAIL), ..whole };
    for range in [tail, whole] {
        let mut found = None;
        read_range(settings, topic, &[(PARTITION, range)].into(), |message| {
            if let Some(text) = message.payload() {
                found = Some(serde_json::from_slice::<Entry>(text).map_err(|_| {
                    Error::invalid(format!("O tópico {topic} tem uma mensagem que não é do Pipedeck."))
                        .with_fix("Este tópico é só do Pipedeck. Apague a mensagem estranha ou use outro pipeline.")
                })?);
            }
            Ok(true)
        })?;
        // O fim pode ter só marcadores de transação e buracos da compactação.
        if found.is_some() || range.low == whole.low {
            return Ok(found);
        }
    }
    Ok(None)
}

/// O formato em que um pipeline gravou em `target`, pelos tópicos de controle. Vale o de quem gravou por último. Bloqueia a
/// thread.
pub fn format_of(settings: &Settings, target: &str) -> Result<Option<Format>> {
    let consumer = settings.consumer("controle", &[])?;
    let ask = |left| consumer.fetch_metadata(None, left);
    let metadata = insist(QUICK, ask, |e| complain(&consumer, e, "listar os tópicos"))?;
    let mut found: Option<(DateTime<Utc>, Format)> = None;
    for topic in metadata.topics().iter().map(|t| t.name()) {
        if !topic.starts_with(OWN) || !topic.ends_with(".commits") {
            continue;
        }
        let entry = match last(settings, topic) {
            Ok(entry) => entry,
            // Este tópico pode ser de outra pessoa, e quem procura pode não ter permissão nele.
            Err(e) if matches!(e.kind, ErrorKind::Denied | ErrorKind::Invalid) => continue,
            // Ou alguém o apagou depois da lista.
            Err(e) => match partitions(&consumer, topic, QUICK) {
                Err(gone) if gone.kind == ErrorKind::NotFound => continue,
                _ => return Err(e),
            },
        };
        let Some(Entry { commit: Some(commit), marks, plain, .. }) = entry else { continue };
        if marks.contains_key(target) && found.is_none_or(|(at, _)| commit.at > at) {
            found = Some((commit.at, plain.get(target).copied().unwrap_or(Format::Json)));
        }
    }
    Ok(found.map(|(_, format)| format))
}

#[cfg(test)]
mod tests {
    use rdkafka::{
        mocking::MockCluster,
        types::{RDKafkaApiKey, RDKafkaRespErr},
    };

    use super::*;

    /// Um servidor que acabou de perder ou de ganhar a partição responde assim por um instante.
    #[test]
    fn duvida_sobre_o_topico_nao_apaga_a_ultima_entrega() {
        let cluster = MockCluster::new(1).expect("servidor");
        cluster.create_topic("c", 1, 1).expect("tópico");
        let config = pipedeck_core::Config::from_values([("brokers", cluster.bootstrap_servers())]);
        let settings = Settings::new(&config).expect("configuração");
        let unsure = [RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART; 400];
        cluster.request_errors(RDKafkaApiKey::ListOffsets, &unsure);
        let error = last(&settings, "c").expect_err("sem uma resposta certa, não dá para dizer que não houve entrega");
        assert_eq!(error.kind, ErrorKind::Unavailable);
        cluster.clear_request_errors(RDKafkaApiKey::ListOffsets);
        assert_eq!(last(&settings, "c").expect("o tópico está vazio"), None);
    }
}
