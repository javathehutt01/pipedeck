//! O que o servidor é e como ele escreve o binlog.

use std::collections::HashMap;

use pipedeck_core::{Error, Result};

use crate::{
    conn::{Flavor, QUICK, Session},
    problem::within,
};

#[derive(Debug, Clone, Default)]
pub struct Server {
    values: HashMap<String, String>,
}

/// Um arquivo do binlog e o tamanho dele.
pub type LogFile = (String, u64);

const NAMES: [&str; 16] = [
    "version",
    "server_uuid",
    "log_bin",
    "binlog_format",
    "binlog_row_image",
    "binlog_row_metadata",
    "binlog_expire_logs_seconds",
    "expire_logs_days",
    "gtid_mode",
    "lower_case_table_names",
    "read_only",
    "super_read_only",
    "max_allowed_packet",
    "character_set_server",
    "log_replica_updates",
    "log_slave_updates",
];

impl Server {
    pub async fn read(session: &mut Session) -> Result<Self> {
        let names: Vec<String> = NAMES.iter().map(|n| format!("'{n}'")).collect();
        let sql = format!("SHOW GLOBAL VARIABLES WHERE Variable_name IN ({})", names.join(", "));
        let rows: Vec<(String, String)> = session.plain("ler a configuração do servidor", &sql).await?;
        let values = rows.into_iter().map(|(n, v)| (n.to_ascii_lowercase(), v)).collect();
        Ok(Self { values })
    }

    pub fn get(&self, name: &str) -> &str {
        self.values.get(name).map_or("", String::as_str)
    }
    fn is(&self, name: &str, value: &str) -> bool {
        self.get(name).eq_ignore_ascii_case(value)
    }
    pub fn uuid(&self) -> &str {
        self.get("server_uuid")
    }
    pub fn maria(&self) -> bool {
        self.get("version").to_ascii_lowercase().contains("mariadb")
    }
    /// Todas as transações têm um número. Nos modos de transição, algumas não têm.
    pub fn gtid(&self) -> bool {
        self.is("gtid_mode", "ON")
    }
    pub fn logs(&self) -> bool {
        self.is("log_bin", "ON") || self.is("log_bin", "1")
    }
    pub fn row_format(&self) -> bool {
        self.is("binlog_format", "ROW")
    }
    pub fn full_rows(&self) -> bool {
        self.is("binlog_row_image", "FULL")
    }
    /// O binlog traz o nome das colunas.
    pub fn full_metadata(&self) -> bool {
        self.is("binlog_row_metadata", "FULL")
    }
    /// O servidor não separa maiúscula de minúscula em nome de tabela.
    pub fn folds(&self) -> bool {
        !matches!(self.get("lower_case_table_names"), "" | "0")
    }
    pub fn read_only(&self) -> bool {
        self.is("super_read_only", "ON") || self.is("read_only", "ON")
    }
    /// Por quanto tempo o binlog fica no servidor, em segundos. `None`: sem prazo.
    pub fn retention(&self) -> Option<u64> {
        let seconds = self.get("binlog_expire_logs_seconds").parse().unwrap_or(0);
        let days: u64 = self.get("expire_logs_days").parse().unwrap_or(0);
        [seconds, days * 86_400].into_iter().find(|v| *v > 0)
    }

    /// O que falta para o contínuo, na ordem em que a pessoa resolveria.
    pub fn follow_problems(&self, flavor: Flavor) -> Vec<(&'static str, String, String)> {
        let mut problems = Vec::new();
        let set = |name: &str, value: &str| match flavor {
            Flavor::MySql => format!("Execute, e repita no arquivo de configuração:\nSET GLOBAL {name} = '{value}';"),
            Flavor::CloudSql => format!("Ligue a flag {name} com o valor {value} na instância."),
        };
        if self.maria() {
            let fix = "Use o modo batch, que funciona, ou um servidor MySQL.".to_owned();
            problems.push((LOG, "Este servidor é um MariaDB, que escreve o binlog de outra forma.".to_owned(), fix));
            return problems;
        }
        if !self.logs() || self.uuid().is_empty() {
            let fix = match flavor {
                Flavor::MySql => {
                    "Ponha estas linhas na configuração e reinicie o servidor:\nlog_bin = binlog\nserver_id = 1"
                }
                Flavor::CloudSql => {
                    "Ligue os backups automáticos e a recuperação pontual na instância. Isso liga o binlog."
                }
            };
            problems.push((LOG, "O binlog está desligado.".to_owned(), fix.to_owned()));
        }
        if !self.row_format() {
            let message = format!("binlog_format está em {}, e o log não traz as linhas.", self.get("binlog_format"));
            problems.push((FORMAT, message, set("binlog_format", "ROW")));
        }
        if !self.full_rows() {
            let message =
                format!("binlog_row_image está em {}, e falta parte de cada linha.", self.get("binlog_row_image"));
            problems.push((IMAGE, message, set("binlog_row_image", "FULL")));
        }
        problems
    }

    pub fn ready_to_follow(&self, flavor: Flavor) -> Result<()> {
        match self.follow_problems(flavor).into_iter().next() {
            Some((_, message, fix)) => Err(Error::invalid(message).with_fix(fix)),
            None => Ok(()),
        }
    }
}

/// Quanto do que muda nas tabelas o servidor escreve no binlog.
#[derive(Debug, PartialEq, Eq)]
pub enum Covers {
    All,
    /// As linhas entram. Um comando como `ALTER TABLE` segue o banco de onde a pessoa o deu, e o filtro pode tirar ele.
    Rows,
    /// Falta uma parte, com o motivo e o conserto.
    Missing(String, String),
}

/// O que o binlog deste servidor traz. `databases` são os bancos das tabelas.
pub async fn covers(session: &mut Session, server: &Server, databases: &[&str]) -> Result<Covers> {
    const WHAT: &str = "ler os filtros do binlog";
    let status: Vec<mysql_async::Row> =
        session.plain(WHAT, log_status(session)).await.map_err(|e| grant(e, &session.user))?;
    let list = |at: usize| status.first().and_then(|r| r.get_opt::<String, _>(at)?.ok()).unwrap_or_default();
    let known = filtered(&list(2), &list(3), databases, server.folds());
    if matches!(known, Covers::Missing(..)) {
        return Ok(known);
    }
    if !(server.is("log_replica_updates", "OFF") || server.is("log_slave_updates", "OFF")) {
        return Ok(known);
    }
    let sql = if session.version >= (8, 0, 22) { "SHOW REPLICA STATUS" } else { "SHOW SLAVE STATUS" };
    let replica: Vec<mysql_async::Row> = session.plain(WHAT, sql).await.map_err(|e| grant(e, &session.user))?;
    if replica.is_empty() {
        return Ok(known);
    }
    Ok(Covers::Missing(
        "Este servidor é uma réplica, e não escreve no binlog o que recebe do principal.".into(),
        "Use o endereço do servidor principal, ou ligue log_replica_updates nesta réplica e reinicie.".into(),
    ))
}

/// O que os filtros `binlog_do_db` e `binlog_ignore_db` deixam entrar.
fn filtered(only: &str, never: &str, databases: &[&str], folds: bool) -> Covers {
    match databases.iter().find(|d| !logged(only, never, d, folds)) {
        Some(database) => Covers::Missing(
            format!("O servidor não escreve as mudanças do banco {database} no binlog."),
            "Tire o banco de binlog_ignore_db, ou acrescente ele em binlog_do_db, e reinicie o servidor.".into(),
        ),
        None if only.is_empty() && never.is_empty() => Covers::All,
        None => Covers::Rows,
    }
}

/// Com uma lista do que entra, o servidor nem olha a do que fica de fora.
fn logged(only: &str, never: &str, database: &str, folds: bool) -> bool {
    let has = |list: &str| {
        list.split(',').any(|d| if folds { d.to_lowercase() == database.to_lowercase() } else { d == database })
    };
    if only.is_empty() { !has(never) } else { has(only) }
}

fn log_status(session: &Session) -> &'static str {
    if session.version >= (8, 2, 0) { "SHOW BINARY LOG STATUS" } else { "SHOW MASTER STATUS" }
}

pub const LOG: &str = "Binlog";
pub const FORMAT: &str = "Formato do binlog";
pub const IMAGE: &str = "Linhas inteiras no binlog";

/// O fim do binlog agora: o arquivo, o byte e as transações executadas.
pub async fn log_end(session: &mut Session) -> Result<(String, u64)> {
    const WHAT: &str = "ler a posição do binlog";
    let sql = log_status(session);
    let row = within(QUICK, WHAT, async {
        use mysql_async::prelude::Queryable;
        session.conn.query_first::<mysql_async::Row, _>(sql).await
    })
    .await
    .map_err(|e| grant(e, &session.user))?;
    let read = |mut row: mysql_async::Row| Some((row.take_opt(0)?.ok()?, row.take_opt(1)?.ok()?));
    row.and_then(read)
        .ok_or_else(|| Error::invalid("O binlog está desligado.").with_fix("Ligue log_bin e reinicie o servidor."))
}

/// Os arquivos que o servidor ainda tem, do mais antigo para o mais novo.
pub async fn log_files(session: &mut Session) -> Result<Vec<LogFile>> {
    const WHAT: &str = "listar os arquivos do binlog";
    use mysql_async::prelude::Queryable;
    let rows: Vec<mysql_async::Row> =
        within(QUICK, WHAT, session.conn.query("SHOW BINARY LOGS")).await.map_err(|e| grant(e, &session.user))?;
    let read = |mut row: mysql_async::Row| Some((row.take_opt(0)?.ok()?, row.take_opt(1)?.ok()?));
    rows.into_iter().map(read).collect::<Option<_>>().ok_or_else(|| crate::conn::odd(WHAT))
}

fn grant(e: Error, user: &str) -> Error {
    if e.kind == pipedeck_core::ErrorKind::Denied { e.with_fix(replication_grant(user)) } else { e }
}

pub fn replication_grant(user: &str) -> String {
    format!("Execute:\nGRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '{user}'@'%';")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn server(values: &[(&str, &str)]) -> Server {
        let mut server = Server::default();
        for (name, value) in
            [("log_bin", "ON"), ("server_uuid", "u"), ("binlog_format", "ROW"), ("binlog_row_image", "FULL")]
        {
            server.values.insert(name.into(), value.into());
        }
        server.values.extend(values.iter().map(|(n, v)| ((*n).to_owned(), (*v).to_owned())));
        server
    }

    #[test]
    fn cada_falta_do_continuo_tem_um_conserto() {
        assert!(server(&[]).ready_to_follow(Flavor::MySql).is_ok());
        let names = |s: Server| s.follow_problems(Flavor::CloudSql).into_iter().map(|p| p.0).collect::<Vec<_>>();
        assert_eq!(
            names(server(&[("log_bin", "OFF"), ("binlog_format", "MIXED"), ("binlog_row_image", "MINIMAL")])),
            [LOG, FORMAT, IMAGE]
        );
        assert_eq!(names(server(&[("version", "11.4.2-MariaDB")])), [LOG]);
    }

    #[test]
    fn filtro_do_binlog_segue_a_regra_do_servidor() {
        assert!(logged("", "", "loja", false));
        assert!(!logged("", "teste,loja", "loja", false));
        assert!(logged("loja", "loja", "loja", false), "a lista do que entra vale sozinha");
        assert!(!logged("Loja", "", "loja", false));
        assert!(logged("Loja", "", "loja", true));
        assert_eq!(filtered("", "", &["loja"], false), Covers::All);
        assert_eq!(filtered("loja", "", &["loja"], false), Covers::Rows, "um comando dado de outro banco não entra");
        assert_eq!(filtered("", "teste", &["loja"], false), Covers::Rows);
        assert!(matches!(filtered("", "teste", &["loja", "teste"], false), Covers::Missing(..)));
    }

    #[test]
    fn prazo_do_binlog_vem_da_opcao_que_existe() {
        assert_eq!(server(&[("binlog_expire_logs_seconds", "2592000")]).retention(), Some(2_592_000));
        assert_eq!(server(&[("expire_logs_days", "7")]).retention(), Some(604_800));
        assert_eq!(server(&[("binlog_expire_logs_seconds", "0")]).retention(), None);
    }
}
