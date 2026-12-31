//! Erros do MongoDB em português, com conserto e sem valor de registro.
//!
//! A mensagem do servidor cita o comando e o documento. Por isso ela nunca entra: só o código e nomes de índice.

use std::time::Duration;

use mongodb::error::{Error as Mongo, ErrorKind as Of, WriteFailure};
use pipedeck_core::{Error, ErrorKind, Result};
use tokio::time::timeout;

/// Prazo de um comando pequeno.
pub const QUICK: Duration = Duration::from_secs(60);

pub const DUPLICATE: i32 = 11000;

/// O código que o servidor devolveu, quando a resposta veio dele.
pub fn code(e: &Mongo) -> Option<i32> {
    match &*e.kind {
        Of::Command(e) => Some(e.code),
        Of::Write(WriteFailure::WriteError(e)) => Some(e.code),
        Of::Write(WriteFailure::WriteConcernError(e)) => Some(e.code),
        _ => None,
    }
}

/// Informa se o banco recusou o documento, e não o pedido. Só estes erros separam uma linha das outras.
pub fn is_data(code: i32) -> bool {
    matches!(
        code,
        DUPLICATE
            | 11001
            | 12582
            | 2
            | 14
            | 15
            | 17
            | 52
            | 53
            | 54
            | 56
            | 57
            | 121
            | 146
            | 10334
            | 17280
            | 17419
            | 17420
    )
}

/// O nome do índice em `... index: email_1 dup key: { email: "..." }`. O valor vem depois e fica de fora.
fn index(message: &str) -> Option<&str> {
    let (_, rest) = message.split_once("index: ")?;
    let (name, _) = rest.split_once(" dup key")?;
    // O servidor pode pôr a ordem de texto entre o nome e a chave.
    let name = name.split(" collation").next().unwrap_or(name).trim();
    (!name.is_empty() && !name.contains(['{', '"'])).then_some(name)
}

/// O motivo de uma recusa, sem o valor.
pub fn data_reason(code: i32, message: &str) -> String {
    match code {
        DUPLICATE | 11001 | 12582 => match index(message) {
            Some(index) => format!("Já existe outro documento com o mesmo valor (índice único {index})."),
            None => "Já existe outro documento com o mesmo valor em um índice único.".into(),
        },
        121 => "O documento não passa na regra de validação da coleção.".into(),
        52 | 56 | 57 => "O documento tem um nome de campo que o MongoDB não aceita.".into(),
        53 | 54 => "O valor da chave não serve de _id no MongoDB.".into(),
        15 => "O documento tem mais níveis do que o MongoDB guarda.".into(),
        17280 | 146 => "Um valor é grande demais para um índice da coleção.".into(),
        10334 | 17419 | 17420 => "O documento passa de 16 MB, o limite do MongoDB.".into(),
        code => format!("O MongoDB recusou o documento (código {code})."),
    }
}

/// O change stream não consegue mais continuar de onde parou.
fn is_lost(code: i32) -> bool {
    matches!(code, 136 | 222 | 260 | 280 | 286)
}

pub fn lost_log() -> Error {
    Error::new(ErrorKind::PositionLost, "O oplog do MongoDB não tem mais as mudanças de que este pipeline precisava.")
        .with_fix("Refaça a carga. Para não repetir, aumente o oplog:\ndb.adminCommand({replSetResizeOplog: 1, size: 51200, minRetentionHours: 72})")
}

/// Traduz o que o servidor disse. `what` completa a frase "ao ...": `ao gravar em pedidos`.
pub fn from_code(code: i32, message: &str, what: &str) -> Error {
    let build = |kind, text: String, fix: &str| Error::new(kind, text).with_fix(fix);
    match code {
        _ if is_lost(code) => lost_log(),
        18 | 8000 => build(
            ErrorKind::Denied,
            "O MongoDB recusou o usuário ou a senha.".into(),
            "Confira o usuário, o banco da autenticação e digite a senha de novo.",
        ),
        13 => build(
            ErrorKind::Denied,
            format!("Falta permissão ao {what}."),
            "Dê ao usuário o papel read no banco de entrada, ou readWrite no banco de saída, e teste de novo.",
        ),
        26 => build(ErrorKind::NotFound, format!("Uma coleção não existe ao {what}."), "Confira o nome da coleção."),
        73 => build(ErrorKind::Invalid, "O nome do banco ou da coleção não é válido.".into(), "Confira os nomes."),
        20 | 263 | 40573 => build(
            ErrorKind::Invalid,
            format!("O servidor não faz parte de um replica set, e isso é necessário ao {what}."),
            "Suba o servidor com --replSet e execute rs.initiate(). Um nó só basta.",
        ),
        166 => build(
            ErrorKind::Invalid,
            format!("O MongoDB não permite esta operação em uma visão, ao {what}."),
            "Use a coleção de onde a visão lê.",
        ),
        50 | 262 => build(
            ErrorKind::Unavailable,
            format!("O MongoDB passou do prazo ao {what}."),
            "O servidor pode estar ocupado. O Pipedeck tenta de novo sozinho.",
        ),
        43 => build(
            ErrorKind::Unavailable,
            format!("O MongoDB fechou a leitura ao {what}."),
            "O Pipedeck tenta de novo sozinho.",
        ),
        112 | 24 | 246 | 251 | 290 | 388 => build(
            ErrorKind::Unavailable,
            format!("O MongoDB desfez a transação ao {what} (código {code})."),
            "Outra gravação mexeu nos mesmos documentos, ou o servidor está sem memória. O Pipedeck tenta de novo sozinho.",
        ),
        6 | 7 | 89 | 91 | 189 | 9001 | 10107 | 11600 | 11602 | 13388 | 13435 | 13436 | 64 | 133 | 134 => build(
            ErrorKind::Unavailable,
            format!("O MongoDB está trocando de servidor principal ou saindo do ar (código {code})."),
            "O Pipedeck tenta de novo sozinho.",
        ),
        14031 => {
            build(ErrorKind::Unavailable, "O MongoDB está sem espaço em disco.".into(), "Libere espaço no servidor.")
        }
        59 => build(
            ErrorKind::Invalid,
            format!("Este servidor não conhece um comando necessário ao {what}."),
            "Use o MongoDB 6.0 ou mais novo.",
        ),
        // `BadValue` e parentes fora de uma gravação falam do pedido, e não de um documento.
        code if is_data(code) && !matches!(code, 2 | 14 | 17) => {
            Error::data(format!("{} Isso aconteceu ao {what}.", data_reason(code, message)))
        }
        code => build(
            ErrorKind::Unavailable,
            format!("O MongoDB devolveu o erro {code} ao {what}."),
            "Procure este código no log do servidor.",
        ),
    }
}

pub fn explain(e: &Mongo, what: &str) -> Error {
    if let Some(code) = code(e) {
        let message = match &*e.kind {
            Of::Command(e) => e.message.as_str(),
            Of::Write(WriteFailure::WriteError(e)) => e.message.as_str(),
            _ => "",
        };
        return from_code(code, message, what);
    }
    let again = "O Pipedeck tenta de novo sozinho.";
    match &*e.kind {
        Of::Authentication { .. } => from_code(18, "", what),
        // A mensagem descreve os servidores, e nunca um registro. A senha recusada também aparece por aqui.
        Of::ServerSelection { message, .. } if message.contains("Authentication") || message.contains("SCRAM") => {
            from_code(18, "", what)
        }
        Of::ServerSelection { message, .. } if message.contains("certificate") || message.contains("InvalidCertificate") => {
            Error::unavailable("O certificado do MongoDB não foi aceito.")
                .with_fix("Confira o endereço. Para uma CA própria, acrescente tlsCAFile=/caminho/ca.pem ao endereço.")
        }
        Of::ServerSelection { message, .. } if message.contains("ReplicaSetNoPrimary") => {
            Error::unavailable("Nenhum servidor principal do replica set respondeu.").with_fix(
                "Os nomes dos membros em rs.conf() precisam resolver na rede onde o Pipedeck roda. Com um túnel para um nó só, \
                 acrescente directConnection=true ao endereço.",
            )
        }
        Of::ServerSelection { .. } => Error::unavailable("Nenhum servidor do MongoDB respondeu neste endereço.")
            .with_fix("Confira o endereço, a porta, o TLS, o firewall e se o Pipedeck está na lista de acesso do MongoDB."),
        Of::DnsResolve { .. } => not_in_dns(),
        Of::InvalidTlsConfig { .. } => Error::invalid("As opções de TLS do endereço não são válidas.")
            .with_fix("Confira os caminhos de tlsCAFile e tlsCertificateKeyFile."),
        Of::InvalidArgument { .. } => Error::invalid("O endereço do MongoDB não é válido.")
            .with_fix("Use a forma mongodb://host:27017/?replicaSet=rs0 ou mongodb+srv://cluster.exemplo.net."),
        Of::SessionsNotSupported | Of::IncompatibleServer { .. } => {
            Error::invalid("A versão do servidor é antiga demais.").with_fix("Use o MongoDB 6.0 ou mais novo.")
        }
        Of::MissingResumeToken => lost_log(),
        Of::BsonDeserialization(_) | Of::BsonSerialization(_) | Of::InvalidResponse { .. } | Of::Internal { .. } => {
            Error::internal(format!("o MongoDB respondeu com outra forma ao {what}"))
        }
        _ => Error::unavailable(format!("A conexão com o MongoDB caiu ao {what}.")).with_fix(again),
    }
}

pub fn not_in_dns() -> Error {
    Error::unavailable("O endereço do MongoDB não foi encontrado no DNS.")
        .with_fix("Confira o nome. Com mongodb+srv, o domínio precisa do registro SRV.")
}

pub fn slow(limit: Duration, what: &str) -> Error {
    Error::unavailable(format!("O MongoDB não respondeu em {} s ao {what}.", limit.as_secs()))
        .with_fix("O servidor pode estar ocupado. O Pipedeck tenta de novo sozinho.")
}

/// Espera com prazo e traduz a falha.
pub async fn within<T>(
    limit: Duration,
    what: &str,
    work: impl Future<Output = mongodb::error::Result<T>>,
) -> Result<T> {
    timeout(limit, work).await.map_err(|_| slow(limit, what))?.map_err(|e| explain(&e, what))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn motivo_cita_o_indice_e_nunca_o_valor() {
        let message =
            r#"E11000 duplicate key error collection: loja.pessoas index: email_1 dup key: { email: "ana@x.com" }"#;
        let reason = data_reason(DUPLICATE, message);
        assert!(reason.contains("email_1") && !reason.contains("ana@x.com"), "{reason}");
        // Um valor que imita a mensagem não passa por nome de índice.
        let odd = r#"dup key: { a: "index: segredo" }"#;
        assert!(!data_reason(DUPLICATE, odd).contains("segredo"));
    }

    #[test]
    fn mensagem_do_servidor_nunca_entra() {
        for code in [2, 13, 26, 43, 50, 112, 121, 251, 280, 9999, DUPLICATE] {
            let error = from_code(code, "command { find: 'x', filter: { cpf: 'segredo' } }", "ler");
            assert!(!format!("{error:?}").contains("segredo"), "{code}");
            assert!(error.fix.is_some() || is_data(code), "{code}");
        }
    }

    #[test]
    fn posicao_que_saiu_do_oplog_pede_carga_nova() {
        assert_eq!(from_code(286, "", "seguir").kind, ErrorKind::PositionLost);
        assert_eq!(from_code(280, "", "seguir").kind, ErrorKind::PositionLost);
        assert_eq!(from_code(91, "", "seguir").kind, ErrorKind::Unavailable);
    }
}
