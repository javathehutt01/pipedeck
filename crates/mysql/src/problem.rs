//! Erros do MySQL em português, com conserto e sem valor de registro.

use std::{io, time::Duration};

use mysql_async::{DriverError, IoError, ServerError, TlsError};
use pipedeck_core::{Error, ErrorKind, Result};

type Sql<T> = std::result::Result<T, mysql_async::Error>;

/// O código que o servidor devolveu, quando a resposta veio dele.
pub fn code(e: &mysql_async::Error) -> Option<u16> {
    match e {
        mysql_async::Error::Server(ServerError { code, .. }) => Some(*code),
        _ => None,
    }
}

/// Informa se o banco recusou o dado, e não o pedido. Só estes erros separam uma linha das outras.
pub fn is_data(code: u16) -> bool {
    matches!(
        code,
        1048 | 1062
            | 1118
            | 1216
            | 1217
            | 1263
            | 1264
            | 1265
            | 1292
            | 1300
            | 1366
            | 1367
            | 1406
            | 1411
            | 1416
            | 1451
            | 1452
            | 1525
            | 1526
            | 1644
            | 1690
            | 1748
            | 3037
            | 3140
            | 3141
            | 3144
            | 3150
            | 3156
            | 3157
            | 3158
            | 3616
            | 3617
            | 3643
            | 3819
            | 3903
    )
}

/// Informa se vale repetir a transação inteira: conflito ou espera longa por uma trava.
pub fn is_conflict(code: u16) -> bool {
    matches!(code, 1205 | 1213 | 3572)
}

/// Informa se o servidor saiu do ar ou derrubou a conexão.
fn is_gone(code: u16) -> bool {
    matches!(code, 1040 | 1053 | 1077 | 1079 | 1152 | 1158 | 1159 | 1160 | 1161 | 1317 | 1836 | 1927 | 3169 | 4031)
}

/// O nome entre apóstrofos que segue `key`, `column` ou `constraint` na mensagem. Nunca é o valor: ele vem antes.
fn named(message: &str, word: &str) -> Option<String> {
    let rest = &message[message.rfind(&format!("{word} '"))? + word.len() + 2..];
    let name = &rest[..rest.find('\'')?];
    (!name.is_empty()).then(|| name.to_owned())
}

/// O motivo de uma recusa, sem o valor. A mensagem do banco cita o valor e por isso não entra.
pub fn data_reason(e: &ServerError) -> String {
    let column = named(&e.message, "column").map(|c| format!(" na coluna {c}")).unwrap_or_default();
    match e.code {
        1048 | 1263 => format!("Um valor obrigatório veio vazio{column}."),
        1062 => match named(&e.message, "key") {
            Some(key) => format!("Já existe outra linha com o mesmo valor (índice único {key})."),
            None => "Já existe outra linha com o mesmo valor em um índice único.".into(),
        },
        1118 => "A linha é maior do que o MySQL guarda.".into(),
        1264 | 1690 => format!("Um número não cabe no tipo da coluna{column}."),
        1292 | 1411 => format!("Uma data ou hora não é válida{column}."),
        1300 | 1366 | 1367 => format!("Um valor tem um caractere ou um formato que a coluna não guarda{column}."),
        1265 => format!("Um valor não cabe inteiro na coluna{column}."),
        1406 => format!("Um valor é maior que o limite da coluna{column}."),
        1416 | 3037 | 3616 | 3617 => format!("Um valor não é uma geometria válida{column}."),
        3643 => format!("A geometria usa outro sistema de coordenadas (SRID){column}."),
        1216 | 1452 => "A linha aponta para outra que não existe no destino (chave estrangeira).".into(),
        1217 | 1451 => "Outra linha do destino aponta para esta (chave estrangeira).".into(),
        1526 | 1748 => "Nenhuma partição da tabela aceita a linha.".into(),
        1644 => "Um gatilho da tabela recusou a linha.".into(),
        3140 | 3141 | 3144 | 3150 | 3156 | 3157 | 3158 | 3903 => {
            format!("Um valor não é um JSON que o MySQL aceita{column}.")
        }
        3819 => "A linha não passa em uma regra CHECK da tabela.".into(),
        code => format!("O MySQL recusou o valor{column} (código {code})."),
    }
}

/// Traduz o que o servidor disse. `what` completa a frase "ao ...": `ao gravar em loja.pedidos`.
pub fn from_server(e: &ServerError, what: &str) -> Error {
    let ServerError { code, message, .. } = e;
    if is_data(*code) {
        return Error::data(format!("{} Isso aconteceu ao {what}.", data_reason(e)));
    }
    let build = |kind, text: String, fix: &str| Error::new(kind, text).with_fix(fix);
    match *code {
        1045 | 1698 | 3118 => build(
            ErrorKind::Denied,
            "O MySQL recusou o usuário ou a senha.".into(),
            "Confira o usuário, o endereço de onde ele pode entrar e digite a senha de novo.",
        ),
        1130 => build(
            ErrorKind::Denied,
            "O MySQL não aceita conexões deste endereço.".into(),
            "Crie o usuário para o endereço do Pipedeck, como 'pipedeck'@'%'.",
        ),
        3159 => {
            build(ErrorKind::Invalid, "O MySQL só aceita conexões com TLS.".into(), "Mude o modo de TLS para required.")
        }
        1820 | 1862 => {
            build(ErrorKind::Denied, "A senha do usuário venceu.".into(), "Troque a senha no MySQL e no conector.")
        }
        1049 => build(ErrorKind::NotFound, "O banco não existe.".into(), "Confira o nome do banco."),
        1044 | 1142 | 1143 | 1227 | 1370 | 1410 | 3530 => build(
            ErrorKind::Denied,
            format!("Falta permissão ao {what}: {message}."),
            "Dê a permissão ao usuário do conector e teste a conexão de novo.",
        ),
        1146 | 1051 => build(
            ErrorKind::NotFound,
            format!("Uma tabela não existe ao {what}."),
            "Confira o nome. A tabela pode ter mudado de nome.",
        ),
        1054 => build(
            ErrorKind::Unavailable,
            format!("As colunas mudaram ao {what}: {message}."),
            "O Pipedeck lê a tabela de novo na próxima tentativa.",
        ),
        // Uma leitura estável não vê uma tabela que alguém refez depois de ela começar.
        1412 => build(
            ErrorKind::Unavailable,
            format!("A estrutura de uma tabela mudou ao {what}."),
            "O Pipedeck lê a tabela de novo na próxima tentativa.",
        ),
        1290 | 1792 | 1874 => build(
            ErrorKind::Invalid,
            format!("O servidor só aceita leitura ao {what}."),
            "Use o endereço do servidor principal, e não o de uma réplica.",
        ),
        1153 | 1301 => build(
            ErrorKind::Invalid,
            format!("Um pacote passou do limite do servidor ao {what}."),
            "Aumente max_allowed_packet no MySQL.",
        ),
        1021 | 1114 => {
            build(ErrorKind::Unavailable, "O disco do MySQL está cheio.".into(), "Libere espaço no servidor.")
        }
        1040 | 1203 | 1226 => build(
            ErrorKind::Unavailable,
            "O MySQL não tem conexão livre.".into(),
            "Aumente max_connections ou feche conexões sem uso.",
        ),
        3024 | 1969 => build(
            ErrorKind::Unavailable,
            format!("O MySQL cancelou o comando ao {what}, porque ele demorou."),
            "Confira se o servidor está sobrecarregado.",
        ),
        c if is_conflict(c) => build(
            ErrorKind::Unavailable,
            format!("Outra transação segurou os dados ao {what}."),
            "O Pipedeck tenta de novo sozinho. Se repetir, procure uma transação aberta há muito tempo.",
        ),
        c if is_gone(c) => dropped(what),
        _ => Error::internal(format!("O MySQL recusou o comando ao {what} (código {code}): {}.", unquoted(message))),
    }
}

/// A mensagem sem o que está entre aspas. O servidor cita ali um pedaço do comando, e com ele os valores de uma linha.
fn unquoted(message: &str) -> String {
    let Some(start) = message.find(['\'', '"']) else { return message.to_owned() };
    // O valor também pode ter aspas, então só o fim da última conta.
    let end = message.rfind(['\'', '"']).unwrap_or(start);
    format!("{}…{}", &message[..start], &message[end + 1..])
}

/// Traduz um erro do cliente. Uma conexão que cai nunca vira "não existe".
pub fn explain(e: &mysql_async::Error, what: &str) -> Error {
    match e {
        mysql_async::Error::Server(e) => from_server(e, what),
        mysql_async::Error::Io(IoError::Tls(e)) => tls_problem(e),
        mysql_async::Error::Io(IoError::Io(e)) => match io_tls(e) {
            Some(tls) => tls_reason(tls),
            None => dropped(what),
        },
        mysql_async::Error::Driver(DriverError::NoClientSslFlagFromServer) => {
            Error::invalid("O servidor não aceita TLS.")
                .with_fix("Ligue o TLS no MySQL ou mude o modo de TLS do conector.")
        }
        mysql_async::Error::Driver(DriverError::ConnectionClosed | DriverError::PoolDisconnected) => dropped(what),
        mysql_async::Error::Driver(DriverError::PacketTooLarge) => {
            Error::invalid(format!("Um pacote passou do limite do servidor ao {what}."))
                .with_fix("Aumente max_allowed_packet no MySQL.")
        }
        mysql_async::Error::Driver(DriverError::UnknownAuthPlugin { name }) => {
            Error::invalid(format!("O usuário usa a autenticação {name}, que o Pipedeck não conhece."))
                .with_fix("Use caching_sha2_password no usuário do conector.")
        }
        // Estes erros podem carregar o valor de uma linha, então o texto deles não entra.
        mysql_async::Error::Driver(_) => Error::internal(format!("falha no protocolo do MySQL ao {what}")),
        _ => Error::internal(format!("falha no cliente do MySQL ao {what}")),
    }
}

pub fn dropped(what: &str) -> Error {
    Error::unavailable(format!("A conexão com o MySQL caiu ao {what}."))
        .with_fix("Confira a rede e se o servidor reiniciou. O Pipedeck tenta de novo sozinho.")
}

/// Informa se o erro veio da conexão, e não de uma resposta do servidor.
pub fn lost_connection(e: &mysql_async::Error) -> bool {
    match e {
        mysql_async::Error::Server(e) => is_gone(e.code),
        mysql_async::Error::Io(_) => true,
        mysql_async::Error::Driver(e) => {
            matches!(e, DriverError::ConnectionClosed | DriverError::PoolDisconnected | DriverError::PacketOutOfOrder)
        }
        _ => false,
    }
}

fn io_tls(e: &io::Error) -> Option<&rustls::Error> {
    e.get_ref()?.downcast_ref::<rustls::Error>()
}

fn tls_problem(e: &TlsError) -> Error {
    match e {
        TlsError::Tls(e) => tls_reason(e),
        TlsError::InvalidDnsName(_) => {
            Error::invalid("O endereço não serve para o TLS.").with_fix("Use um nome ou um IP.")
        }
        TlsError::Pem(_) | TlsError::VerifierBuilderError(_) => bad_ca(),
    }
}

pub fn bad_ca() -> Error {
    Error::invalid("O certificado da CA não é válido.")
        .with_fix("Cole o arquivo PEM inteiro, com as linhas BEGIN CERTIFICATE e END CERTIFICATE.")
}

fn tls_reason(e: &rustls::Error) -> Error {
    use rustls::CertificateError as Bad;
    match e {
        rustls::Error::InvalidCertificate(bad) => match bad {
            Bad::UnknownIssuer => Error::invalid("O certificado do servidor vem de uma CA desconhecida.")
                .with_fix("Cole o certificado da CA no conector, ou use o modo required, que não confere."),
            Bad::NotValidForName | Bad::NotValidForNameContext { .. } => {
                Error::invalid("O certificado do servidor é de outro endereço.")
                    .with_fix("Use o nome que está no certificado, ou o modo required, que não confere.")
            }
            Bad::Expired | Bad::ExpiredContext { .. } => {
                Error::invalid("O certificado do servidor venceu.").with_fix("Renove o certificado no servidor.")
            }
            other => Error::invalid(format!("O certificado do servidor não é aceito: {other}."))
                .with_fix("Confira o certificado do servidor e a CA."),
        },
        other => Error::invalid(format!("O TLS com o servidor falhou: {other}."))
            .with_fix("Confira a versão de TLS que o servidor aceita. O Pipedeck usa TLS 1.2 ou 1.3."),
    }
}

/// Espera por uma resposta com prazo.
pub async fn within<T>(limit: Duration, what: &str, work: impl Future<Output = Sql<T>>) -> Result<T> {
    match tokio::time::timeout(limit, work).await {
        Ok(done) => done.map_err(|e| explain(&e, what)),
        Err(_) => Err(slow(limit, what)),
    }
}

pub fn slow(limit: Duration, what: &str) -> Error {
    Error::unavailable(format!("O MySQL passou de {} s ao {what}.", limit.as_secs()))
        .with_fix("Confira a carga do servidor e a rede entre ele e o Pipedeck.")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn said(code: u16, message: &str) -> ServerError {
        ServerError { code, message: message.into(), state: "HY000".into() }
    }

    #[test]
    fn valor_nao_aparece_no_motivo() {
        for (code, message) in [
            (1062, "Duplicate entry 'cpf-secreto' for key 'people.cpf'"),
            (1366, "Incorrect integer value: 'cpf-secreto' for column 'n' at row 1"),
            (1292, "Incorrect datetime value: 'cpf-secreto' for column 'at' at row 1"),
            (1690, "BIGINT value is out of range in 'cpf-secreto'"),
            (1644, "cpf-secreto"),
            (1064, "You have an error in your SQL syntax near '1,'it''s cpf-secreto',\"' at line 1"),
        ] {
            let e = from_server(&said(code, message), "gravar");
            assert_eq!(e.kind == ErrorKind::Data, code != 1064);
            assert!(!e.message.contains("cpf-secreto"), "{code}: {}", e.message);
        }
        let reason = data_reason(&said(1062, "Duplicate entry 'x for key 'y' for key 'people.cpf'"));
        assert!(reason.contains("people.cpf"));
        assert!(data_reason(&said(1406, "Data too long for column 'name' at row 3")).contains("na coluna name"));
    }

    #[test]
    fn cada_falha_tem_o_seu_tipo() {
        let kind = |code| from_server(&said(code, "x"), "ler").kind;
        assert_eq!(kind(1045), ErrorKind::Denied);
        assert_eq!(kind(1142), ErrorKind::Denied);
        assert_eq!(kind(1049), ErrorKind::NotFound);
        assert_eq!(kind(1053), ErrorKind::Unavailable);
        assert_eq!(kind(1213), ErrorKind::Unavailable);
        assert_eq!(kind(1290), ErrorKind::Invalid);
        assert_eq!(kind(1412), ErrorKind::Unavailable);
        assert_eq!(dropped("ler").kind, ErrorKind::Unavailable);
    }
}
