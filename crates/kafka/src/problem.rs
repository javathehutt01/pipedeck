//! Erros do Kafka em português, com conserto e sem valor de registro.

use pipedeck_core::{Error, ErrorKind};
use rdkafka::error::{KafkaError, RDKafkaErrorCode as Code};

/// Informa se outro produtor com o mesmo nome assumiu, ou se o Kafka encerrou a nossa transação por demora.
pub fn is_fenced(code: Code) -> bool {
    matches!(code, Code::ProducerFenced | Code::Fenced | Code::InvalidProducerEpoch | Code::InvalidProducerIdMapping)
}

/// Informa se o ponto pedido não existe mais na partição.
pub fn is_lost(code: Code) -> bool {
    matches!(code, Code::AutoOffsetReset | Code::OffsetOutOfRange | Code::LogTruncation)
}

pub fn is_denied(code: Code) -> bool {
    matches!(
        code,
        Code::Authentication
            | Code::SaslAuthenticationFailed
            | Code::UnsupportedSASLMechanism
            | Code::IllegalSASLState
            | Code::TopicAuthorizationFailed
            | Code::ClusterAuthorizationFailed
            | Code::TransactionalIdAuthorizationFailed
    )
}

/// Informa se só a conexão falhou. Outra tentativa pode chegar a outro endereço do mesmo nome.
pub fn is_cut(code: Code) -> bool {
    matches!(
        code,
        Code::BrokerTransportFailure
            | Code::AllBrokersDown
            | Code::DestroyBroker
            // Quem responde isto é o cliente, quando ainda não conhece o cluster ou acabou de perder a conexão.
            | Code::UnknownTopic
            | Code::UnknownPartition
    )
}

/// Informa se o Kafka respondeu que o tópico não existe.
pub fn is_missing(code: Code) -> bool {
    matches!(code, Code::UnknownTopicOrPartition | Code::UnknownTopicId)
}

/// Traduz um código. `what` completa a frase "ao ...".
pub fn from_code(code: Code, what: &str) -> Error {
    let build = |kind, text: String, fix: &str| Error::new(kind, text).with_fix(fix);
    match code {
        Code::Authentication | Code::SaslAuthenticationFailed | Code::IllegalSASLState => build(
            ErrorKind::Denied,
            "O Kafka recusou o usuário ou a senha.".into(),
            "Confira o usuário e o mecanismo, e digite a senha de novo.",
        ),
        Code::UnsupportedSASLMechanism => build(
            ErrorKind::Denied,
            "O Kafka não aceita este mecanismo de senha.".into(),
            "Escolha outro mecanismo no conector.",
        ),
        Code::SSL => build(
            ErrorKind::Invalid,
            format!("A conexão cifrada com o Kafka falhou ao {what}."),
            "Confira se esta porta usa TLS, se o certificado da autoridade é o certo e se o endereço está no certificado.",
        ),
        Code::TopicAuthorizationFailed => build(
            ErrorKind::Denied,
            format!("O usuário não tem permissão no tópico ao {what}."),
            "Dê a permissão com kafka-acls: Read e Describe para ler, Write, Describe e Create para gravar.",
        ),
        Code::ClusterAuthorizationFailed => build(
            ErrorKind::Denied,
            format!("O usuário não tem permissão no cluster ao {what}."),
            "Dê a permissão Create no cluster, ou crie os tópicos antes.",
        ),
        Code::TransactionalIdAuthorizationFailed => build(
            ErrorKind::Denied,
            "O usuário não pode gravar com transação.".into(),
            "Dê as permissões Write e Describe no transactional-id com o prefixo pipedeck.",
        ),
        c if is_missing(c) => build(
            ErrorKind::NotFound,
            format!("O Kafka respondeu que o tópico ou a partição não existe ao {what}."),
            "Confira o nome do tópico.",
        ),
        c if is_lost(c) => build(
            ErrorKind::PositionLost,
            format!("O Kafka não tem mais as mensagens de onde a leitura parou, ao {what}."),
            "Refaça a carga. Para não repetir, aumente a retenção do tópico.",
        ),
        c if is_fenced(c) => Error::fenced("Outro worker assumiu este pipeline. Nada mais foi gravado por este."),
        Code::MessageSizeTooLarge | Code::MessageBatchTooLarge => build(
            ErrorKind::Data,
            format!("Uma mensagem é maior do que o tópico aceita ao {what}."),
            "Aumente max.message.bytes no tópico.",
        ),
        Code::NotEnoughReplicas | Code::NotEnoughReplicasAfterAppend => build(
            ErrorKind::Unavailable,
            format!("O tópico tem menos cópias no ar do que o mínimo ao {what}."),
            "Confira se os servidores do Kafka estão no ar e o min.insync.replicas do tópico.",
        ),
        Code::InvalidReplicationFactor => build(
            ErrorKind::Invalid,
            "O Kafka não tem servidores para tantas cópias.".into(),
            "Diminua o número de cópias nas opções da saída.",
        ),
        Code::InvalidTopic => build(
            ErrorKind::Invalid,
            format!("O nome do tópico não é válido ao {what}."),
            "Use letras, números, ponto, _ e -.",
        ),
        Code::PolicyViolation => build(
            ErrorKind::Denied,
            format!("Uma regra do Kafka recusou o pedido ao {what}."),
            "Peça a quem cuida do Kafka para criar o tópico, e use o mesmo nome.",
        ),
        Code::Resolve => build(
            ErrorKind::Unavailable,
            "O nome de um servidor do Kafka não foi encontrado.".into(),
            "Confira o endereço e o DNS da rede onde o Pipedeck roda.",
        ),
        c => build(
            ErrorKind::Unavailable,
            format!("O Kafka não respondeu ao {what} ({c:?})."),
            "Confira a rede e se os servidores do Kafka estão no ar. O Pipedeck tenta de novo sozinho.",
        ),
    }
}

/// Traduz um erro do cliente. A mensagem de `ClientConfig` cita o valor do campo, que pode ser a senha, e não entra.
pub fn explain(e: &KafkaError, what: &str) -> Error {
    match e {
        KafkaError::ClientConfig(_, _, key, _) => {
            Error::invalid(format!("O campo {key} da conexão com o Kafka não é válido."))
                .with_fix("Confira o conector.")
        }
        KafkaError::ClientCreation(_) => Error::invalid("A configuração do Kafka não é válida.")
            .with_fix("Confira o endereço, a segurança e o certificado da autoridade."),
        e => match e.rdkafka_error_code() {
            Some(code) => from_code(code, what),
            None => Error::unavailable(format!("O cliente do Kafka falhou ao {what}.")),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cada_falha_tem_o_seu_tipo() {
        let kind = |code| from_code(code, "ler").kind;
        assert_eq!(kind(Code::BrokerTransportFailure), ErrorKind::Unavailable);
        assert_eq!(kind(Code::AllBrokersDown), ErrorKind::Unavailable);
        assert_eq!(kind(Code::OperationTimedOut), ErrorKind::Unavailable);
        assert_eq!(kind(Code::LeaderNotAvailable), ErrorKind::Unavailable);
        assert_eq!(kind(Code::UnknownTopicOrPartition), ErrorKind::NotFound);
        assert_eq!(kind(Code::UnknownPartition), ErrorKind::Unavailable);
        assert_eq!(kind(Code::AutoOffsetReset), ErrorKind::PositionLost);
        assert_eq!(kind(Code::ProducerFenced), ErrorKind::Fenced);
        assert_eq!(kind(Code::Authentication), ErrorKind::Denied);
    }
}
