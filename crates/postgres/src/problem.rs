//! Erros do Postgres em português, com conserto e sem valor de registro.

use std::{error::Error as _, io, time::Duration};

use pipedeck_core::{Error, ErrorKind, Result};
use tokio_postgres::error::DbError;

/// O que o servidor disse, venha do cliente comum ou da conexão de replicação.
#[derive(Debug, Clone, Default)]
pub struct Said {
    pub code: String,
    pub message: String,
    pub column: Option<String>,
    pub constraint: Option<String>,
    /// O erro saiu de um `RAISE`, como o de um gatilho. A mensagem é da pessoa e pode citar um valor.
    pub raised: bool,
}

/// A função do Postgres que executa um `RAISE`.
pub const RAISE: &str = "exec_stmt_raise";

impl Said {
    /// Informa se o banco recusou a linha. Um gatilho pode usar qualquer código.
    pub fn refuses(&self) -> bool {
        is_data(&self.code) || self.raised && !is_conflict(&self.code)
    }
}

impl From<&DbError> for Said {
    fn from(e: &DbError) -> Self {
        Self {
            code: e.code().code().to_owned(),
            message: e.message().to_owned(),
            column: e.column().map(str::to_owned),
            constraint: e.constraint().map(str::to_owned),
            raised: e.routine() == Some(RAISE),
        }
    }
}

/// Informa se o banco recusou o dado, e não o pedido. Só estes erros separam uma linha das outras.
pub fn is_data(code: &str) -> bool {
    // 21000: duas linhas do mesmo comando com a mesma chave. 54000: linha ou chave grande demais. P0001: um gatilho.
    code.starts_with("22") || code.starts_with("23") || matches!(code, "21000" | "54000" | "P0001")
}

/// Informa se vale repetir a transação inteira: conflito, deadlock ou espera longa por uma trava.
pub fn is_conflict(code: &str) -> bool {
    matches!(code, "40001" | "40P01" | "55P03")
}

/// O motivo de uma recusa, sem o valor. A mensagem do banco cita o valor e por isso não entra.
pub fn data_reason(said: &Said) -> String {
    let column = said.column.as_deref().map(|c| format!(" na coluna {c}")).unwrap_or_default();
    let constraint = said.constraint.as_deref().unwrap_or("sem nome");
    match said.code.as_str() {
        "22001" => format!("Um texto é maior que o limite da coluna{column}."),
        "22003" => format!("Um número não cabe no tipo da coluna{column}."),
        "22007" | "22008" => format!("Uma data ou hora não é válida{column}."),
        "22P02" | "22P03" => format!("Um valor não está no formato do tipo da coluna{column}."),
        "22P05" | "22021" => format!("Um texto tem um caractere que o banco não guarda{column}."),
        "22030" | "22032" | "2203G" => format!("Um valor não é um JSON válido{column}."),
        "23502" => format!("Um valor obrigatório veio vazio{column}."),
        "23503" => format!("A linha aponta para outra que não existe no destino (chave estrangeira {constraint})."),
        "23505" => format!("Já existe outra linha com o mesmo valor (regra única {constraint})."),
        "23514" => format!("A linha não passa na regra {constraint} da tabela."),
        "23P01" => format!("A linha entra em conflito com outra (regra {constraint})."),
        "21000" => "Duas linhas da mesma entrega têm a mesma chave no destino.".into(),
        "54000" => "A linha ou a chave é maior do que o Postgres guarda.".into(),
        _ if said.raised => "Um gatilho da tabela recusou a linha.".into(),
        "P0001" => "Um gatilho da tabela recusou a linha.".into(),
        code => format!("O Postgres recusou o valor{column} (código {code})."),
    }
}

/// Traduz o que o servidor disse. `what` completa a frase "ao ...": `ao gravar em public.orders`.
pub fn from_server(said: &Said, what: &str) -> Error {
    let Said { code, message, .. } = said;
    // 22023 fala de um parâmetro do comando, e não de um valor de linha.
    if said.refuses() && (said.raised || code != "22023") {
        return Error::data(format!("{} Isso aconteceu ao {what}.", data_reason(said)));
    }
    let build = |kind, text: String, fix: &str| Error::new(kind, text).with_fix(fix);
    match code.as_str() {
        "28P01" => build(
            ErrorKind::Denied,
            "O Postgres recusou o usuário ou a senha.".into(),
            "Confira o usuário e digite a senha de novo.",
        ),
        "28000" => build(
            ErrorKind::Denied,
            format!("O Postgres não deixa este usuário entrar: {message}."),
            "Confira o usuário, o pg_hba.conf e se o servidor exige TLS.",
        ),
        "3D000" => build(ErrorKind::NotFound, format!("O banco não existe: {message}."), "Confira o nome do banco."),
        "42501" => build(
            ErrorKind::Denied,
            format!("Falta permissão ao {what}: {message}."),
            "Dê a permissão ao usuário do conector e teste a conexão de novo.",
        ),
        "42P01" | "3F000" => build(
            ErrorKind::NotFound,
            format!("Um objeto não existe ao {what}: {message}."),
            "Confira o nome. A tabela pode ter mudado de nome ou de esquema.",
        ),
        "42703" => build(
            ErrorKind::Unavailable,
            format!("As colunas mudaram ao {what}: {message}."),
            "O Pipedeck lê a tabela de novo na próxima tentativa.",
        ),
        "25006" => build(
            ErrorKind::Invalid,
            format!("O servidor só aceita leitura ao {what}."),
            "Use o endereço do servidor principal, e não o de uma réplica.",
        ),
        "53300" => build(
            ErrorKind::Unavailable,
            "O Postgres não tem conexão livre.".into(),
            "Aumente max_connections ou feche conexões sem uso.",
        ),
        "53100" => {
            build(ErrorKind::Unavailable, "O disco do Postgres está cheio.".into(), "Libere espaço no servidor.")
        }
        "57014" => build(
            ErrorKind::Unavailable,
            format!("O Postgres cancelou o comando ao {what}."),
            "Confira se o servidor está sobrecarregado ou se outra pessoa cancelou.",
        ),
        c if is_conflict(c) => build(
            ErrorKind::Unavailable,
            format!("Outra transação segurou os dados ao {what}."),
            "O Pipedeck tenta de novo sozinho. Se repetir, procure uma transação aberta há muito tempo.",
        ),
        c if c.starts_with("08") || c.starts_with("57P") || c.starts_with("53") || c.starts_with("58") => build(
            ErrorKind::Unavailable,
            format!("O Postgres não está disponível ao {what}: {message}."),
            "Confira se o servidor está no ar.",
        ),
        _ => Error::internal(format!("O Postgres recusou o comando ao {what} (código {code}): {message}.")),
    }
}

/// Traduz um erro do cliente. Uma conexão que cai nunca vira "não existe".
pub fn explain(e: &tokio_postgres::Error, what: &str) -> Error {
    if let Some(db) = e.as_db_error() {
        return from_server(&Said::from(db), what);
    }
    let io = e.source().and_then(|s| s.downcast_ref::<io::Error>());
    if e.is_closed() || io.is_some() {
        return dropped(what);
    }
    Error::internal(format!("falha no protocolo do Postgres ao {what}: {e}"))
}

pub fn dropped(what: &str) -> Error {
    Error::unavailable(format!("A conexão com o Postgres caiu ao {what}."))
        .with_fix("Confira a rede e se o servidor reiniciou. O Pipedeck tenta de novo sozinho.")
}

/// Informa se o erro veio da conexão, e não de uma resposta do servidor.
pub fn lost_connection(e: &tokio_postgres::Error) -> bool {
    match e.as_db_error() {
        Some(db) => db.code().code().starts_with("57P") || db.code().code().starts_with("08"),
        None => e.is_closed() || e.source().is_some_and(|s| s.is::<io::Error>()),
    }
}

/// Espera por uma resposta com prazo.
pub async fn within<T>(
    limit: Duration,
    what: &str,
    work: impl Future<Output = Result<T, tokio_postgres::Error>>,
) -> Result<T> {
    match tokio::time::timeout(limit, work).await {
        Ok(done) => done.map_err(|e| explain(&e, what)),
        Err(_) => Err(slow(limit, what)),
    }
}

pub fn slow(limit: Duration, what: &str) -> Error {
    Error::unavailable(format!("O Postgres passou de {} s ao {what}.", limit.as_secs()))
        .with_fix("Confira a carga do servidor e a rede entre ele e o Pipedeck.")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn said(code: &str, message: &str) -> Said {
        Said { code: code.into(), message: message.into(), ..Said::default() }
    }

    #[test]
    fn valor_nao_aparece_no_motivo() {
        for code in ["22P02", "22001", "23505", "22999", "P0001"] {
            let e = from_server(&said(code, "invalid input syntax: \"cpf-secreto\""), "gravar");
            assert_eq!(e.kind, ErrorKind::Data);
            assert!(!e.message.contains("cpf-secreto"), "{code}");
        }
    }

    #[test]
    fn cada_falha_tem_o_seu_tipo() {
        let kind = |code| from_server(&said(code, "x"), "ler").kind;
        assert_eq!(kind("28P01"), ErrorKind::Denied);
        assert_eq!(kind("42501"), ErrorKind::Denied);
        assert_eq!(kind("3D000"), ErrorKind::NotFound);
        assert_eq!(kind("57P01"), ErrorKind::Unavailable);
        assert_eq!(kind("40P01"), ErrorKind::Unavailable);
        assert_eq!(kind("53300"), ErrorKind::Unavailable);
        assert_eq!(dropped("ler").kind, ErrorKind::Unavailable);
    }
}
