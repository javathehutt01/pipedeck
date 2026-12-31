//! O teste de conexão: cada requisito é um item, na ordem em que a pessoa resolveria, com o comando do conserto.
//!
//! O MySQL confere a permissão antes de procurar a tabela. Por isso, um comando em uma tabela que não existe diz se a
//! permissão existe e não muda nada no banco.

use mysql_async::prelude::Queryable;
use pipedeck_core::{
    Error, ErrorKind, Result,
    driver::CheckScope,
    model::{Check, Role, SyncMode},
};

use crate::{
    conn::{Flavor, Session, Settings, Side},
    dest::{COMMITS, grant_write},
    names::{TableName, ident},
    problem::{code, explain},
    server::{Covers, FORMAT, IMAGE, LOG, Server, covers, log_end, replication_grant},
    source::reload_grant,
    tables::{self, Table},
    types::Reading,
};

const CONNECTION: &str = "Conexão";
const READ: &str = "Leitura das tabelas";
const REPLICATION: &str = "Permissão de replicação";
const COVERS: &str = "Mudanças deste banco no binlog";
const START: &str = "Começo da cópia no binlog";
const METADATA: &str = "Nomes das colunas no binlog";
const RETENTION: &str = "Tempo que o binlog fica guardado";
const IDENTITY: &str = "Identidade das linhas";
const PRIMARY: &str = "Servidor principal";
const WRITE: &str = "Criação de tabelas";
const TEMPORARY: &str = "Tabelas temporárias";
const EXISTING: &str = "Gravação nas tabelas que existem";
const UNIQUE: &str = "Índices únicos no destino";

/// Menos que isto não cobre um fim de semana parado.
const SAFE_RETENTION: u64 = 3 * 86_400;

pub async fn run(settings: Result<Settings>, role: Role, scope: &CheckScope) -> Vec<Check> {
    let mut checks = Vec::new();
    let opened = async {
        let settings = settings?;
        let side = if role == Role::Source { Side::Source } else { Side::Destination };
        let mut session = settings.connect(side).await?;
        let server = Server::read(&mut session).await?;
        Ok::<_, Error>((settings, session, server))
    };
    let names: &[&str] = match (role, scope.mode) {
        (Role::Destination, _) => &[PRIMARY, WRITE, TEMPORARY, EXISTING, UNIQUE],
        (Role::Source, Some(SyncMode::Batch)) => &[READ],
        (Role::Source, _) => &[READ, LOG, FORMAT, IMAGE, REPLICATION, COVERS, START, METADATA, RETENTION, IDENTITY],
    };
    let (settings, session, server) = match opened.await {
        Ok(opened) => opened,
        Err(e) => {
            checks.push(failed(CONNECTION, &e));
            checks.extend(names.iter().map(|n| Check::skipped(*n)));
            return checks;
        }
    };
    let product = if server.maria() { "MariaDB" } else { "MySQL" };
    checks.push(Check::ok(CONNECTION, format!("{product} {}, no banco {}.", server.get("version"), settings.database)));
    let mut test = Test { settings: &settings, session, server, scope, checks };
    let done = match role {
        Role::Source => test.source().await,
        Role::Destination => test.destination().await,
    };
    let Test { mut checks, session, .. } = test;
    if let Err(e) = done {
        // A resposta parou no meio: o item da vez falhou e os outros não rodaram.
        let mut rest = names.iter().filter(|n| !checks.iter().any(|c| c.name == **n)).copied().collect::<Vec<_>>();
        if rest.is_empty() {
            rest.push(CONNECTION);
        }
        checks.push(failed(rest[0], &e));
        checks.extend(rest[1..].iter().map(|n| Check::skipped(*n)));
    }
    session.close().await;
    checks
}

fn failed(name: &str, e: &Error) -> Check {
    Check::failed(name, e.message.clone(), e.fix.clone().unwrap_or_else(|| "Tente de novo.".into()))
}

struct Test<'a> {
    settings: &'a Settings,
    session: Session,
    server: Server,
    scope: &'a CheckScope,
    checks: Vec<Check>,
}

impl Test<'_> {
    fn ok(&mut self, name: &str, message: impl Into<String>) {
        self.checks.push(Check::ok(name, message));
    }
    fn fail(&mut self, name: &str, message: impl Into<String>, fix: impl Into<String>) {
        self.checks.push(Check::failed(name, message, fix));
    }
    fn warn(&mut self, name: &str, message: impl Into<String>, fix: impl Into<String>) {
        self.checks.push(Check::warning(name, message, fix));
    }
    /// O que só o contínuo precisa. Sem um modo escolhido, falta não impede o batch.
    fn lacks(&mut self, name: &str, message: impl Into<String>, fix: impl Into<String>) {
        if self.scope.mode == Some(SyncMode::Continuous) {
            self.fail(name, message, fix);
        } else {
            self.warn(name, format!("{} Isso só impede o modo contínuo.", message.into()), fix);
        }
    }

    /// Informa se o usuário tem a permissão que `sql` pede. O comando cita uma tabela que não existe, ou não muda nada.
    async fn allowed(&mut self, name: &str, sql: &str) -> Result<bool> {
        match self.session.run(name, sql).await {
            Ok(()) => Ok(true),
            Err(e) if e.kind == ErrorKind::NotFound => Ok(true),
            Err(e) if e.kind == ErrorKind::Denied => Ok(false),
            Err(e) => Err(e),
        }
    }

    async fn source(&mut self) -> Result<()> {
        let tables = self.read().await?;
        if self.scope.mode == Some(SyncMode::Batch) {
            return Ok(());
        }
        let problems = self.server.follow_problems(self.settings.flavor);
        let good = [
            (LOG, "O binlog está ligado."),
            (FORMAT, "O binlog traz as linhas."),
            (IMAGE, "Cada mudança traz a linha inteira."),
        ];
        for (name, message) in good {
            match problems.iter().find(|p| p.0 == name) {
                Some((_, message, fix)) => self.lacks(name, message, fix),
                None if self.server.maria() => self.checks.push(Check::skipped(name)),
                None => self.ok(name, message),
            }
        }
        if self.server.maria() || !self.server.logs() {
            self.checks.extend([REPLICATION, COVERS, START, METADATA, RETENTION].map(Check::skipped));
            self.identity(&tables);
            return Ok(());
        }
        let list = if self.session.version >= (8, 0, 22) { "SHOW REPLICAS" } else { "SHOW SLAVE HOSTS" };
        let position = match log_end(&mut self.session).await {
            Err(e) if e.kind == ErrorKind::Denied => false,
            done => done.map(|_| true)?,
        };
        if position && self.allowed(REPLICATION, list).await? {
            self.ok(REPLICATION, "O usuário pode ler o binlog.");
        } else {
            let fix = replication_grant(&self.settings.user);
            self.lacks(REPLICATION, "O usuário não pode ler o binlog.", fix);
        }
        if position {
            let mut databases: Vec<&str> = tables.iter().map(|t| t.name.database.as_str()).collect();
            if databases.is_empty() {
                databases.push(&self.settings.database);
            }
            match covers(&mut self.session, &self.server, &databases).await? {
                Covers::Missing(message, fix) => self.lacks(COVERS, message, fix),
                Covers::Rows => self.warn(
                    COVERS,
                    "O binlog tem um filtro de bancos. Um ALTER, TRUNCATE ou DROP TABLE dado a partir de um banco fora do filtro não chega ao Pipedeck.",
                    "Antes desses comandos, execute USE com o banco da tabela. Ou tire binlog_do_db e binlog_ignore_db da configuração e reinicie o servidor.",
                ),
                Covers::All => self.ok(COVERS, "O servidor escreve no binlog as mudanças deste banco."),
            }
        } else {
            self.checks.push(Check::skipped(COVERS));
        }
        self.start().await?;
        if self.server.full_metadata() {
            self.ok(METADATA, "O binlog traz os nomes das colunas.");
        } else {
            let fix = match self.settings.flavor {
                Flavor::MySql => {
                    "Execute, e repita no arquivo de configuração:\nSET GLOBAL binlog_row_metadata = 'FULL';"
                }
                Flavor::CloudSql => "Ligue a flag binlog_row_metadata com o valor FULL na instância.",
            };
            let message =
                "O binlog não traz os nomes das colunas. Um ALTER TABLE com o pipeline parado pode pedir outra carga.";
            self.warn(METADATA, message, fix);
        }
        self.retention();
        self.identity(&tables);
        Ok(())
    }

    /// As tabelas do pipeline, ou todas, quando ninguém escolheu ainda.
    async fn read(&mut self) -> Result<Vec<Table>> {
        if self.scope.objects.is_empty() {
            let found = tables::discover(&mut self.session, &self.settings.database).await?;
            if found.is_empty() {
                let fix = format!(
                    "Confira o nome do banco. Se ele tem tabelas, execute:\nGRANT SELECT ON {}.* TO '{}'@'%';",
                    ident(&self.settings.database),
                    self.settings.user
                );
                self.warn(READ, "O usuário não vê nenhuma tabela neste banco.", fix);
            } else {
                self.ok(READ, format!("O usuário vê {} tabelas.", found.len()));
            }
            return Ok(found);
        }
        let names = self.names()?;
        let (found, missing) = tables::search(&mut self.session, &names, Reading::default()).await?;
        if let Some(name) = missing.first() {
            let fix = format!(
                "Confira o nome. Se ele está certo, execute:\n{}",
                tables::grant_read(name, &self.settings.user)
            );
            self.fail(READ, format!("A tabela {name} não existe, ou o usuário não pode ver ela."), fix);
            return Ok(found);
        }
        for table in &found {
            if let Err(e) = tables::readable(&mut self.session, table).await {
                self.checks.push(failed(READ, &e));
                return Ok(found);
            }
        }
        self.ok(READ, format!("O usuário pode ler as {} tabelas do pipeline.", found.len()));
        Ok(found)
    }

    fn names(&self) -> Result<Vec<TableName>> {
        self.scope.objects.iter().map(|o| TableName::parse(o, &self.settings.database)).collect()
    }

    /// Como a cópia e o binlog se encontram sem perder uma transação que está confirmando.
    async fn start(&mut self) -> Result<()> {
        if self.server.gtid() {
            self.ok(START, "O servidor numera as transações (GTID), e a cópia não depende de outra permissão.");
            return Ok(());
        }
        // Zera só os contadores desta sessão, e pede a mesma permissão que trocar o arquivo do binlog.
        if self.allowed(START, "FLUSH LOCAL STATUS").await? {
            self.ok(START, "O usuário pode começar um arquivo novo de binlog, e a cópia não trava as tabelas.");
            return Ok(());
        }
        let sql = format!("LOCK TABLES {} READ", TableName::new(&self.settings.database, "_pipedeck_none").sql());
        let locks = match self.session.conn.query_drop(sql).await {
            Ok(()) => true,
            // O servidor confere a permissão no banco antes da permissão na tabela.
            Err(e) if code(&e).is_some() => code(&e) != Some(1044),
            Err(e) => return Err(explain(&e, START)),
        };
        let fix = reload_grant(&self.settings.user);
        if locks {
            let message = "A cópia vai travar as tabelas por um instante. O banco pode desfazer uma transação de quem grava nelas.";
            self.warn(START, message, fix);
        } else {
            self.lacks(START, "O usuário não pode marcar o começo da cópia no binlog.", fix);
        }
        Ok(())
    }

    fn retention(&mut self) {
        let fix = match self.settings.flavor {
            Flavor::MySql => {
                "Execute, e repita no arquivo de configuração:\nSET GLOBAL binlog_expire_logs_seconds = 604800;"
            }
            Flavor::CloudSql => "Aumente os dias de retenção do log na recuperação pontual da instância.",
        };
        match self.server.retention() {
            None => self.ok(RETENTION, "O servidor não apaga o binlog sozinho. Acompanhe o disco."),
            Some(seconds) => {
                let hours = seconds / 3_600;
                let message = format!(
                    "O binlog fica {hours} h no servidor. Um pipeline parado por mais tempo que isso precisa de outra carga."
                );
                if seconds < SAFE_RETENTION { self.warn(RETENTION, message, fix) } else { self.ok(RETENTION, message) }
            }
        }
    }

    fn identity(&mut self, tables: &[Table]) {
        let problems: Vec<(String, String)> = tables.iter().filter_map(Table::continuous_problem).collect();
        if let Some((message, fix)) = problems.first().cloned() {
            let message = match problems.len() - 1 {
                0 => message,
                more => format!("{message} Há mais {more} assim."),
            };
            // Ninguém escolheu estas tabelas ainda, então a falta não impede nada.
            return if self.scope.objects.is_empty() {
                self.warn(IDENTITY, message, fix)
            } else {
                self.lacks(IDENTITY, message, fix)
            };
        }
        if let Some(table) = tables.iter().find(|t| t.cascades) {
            let message = format!(
                "Uma chave estrangeira apaga ou altera linhas de {} em cascata, e o binlog não mostra isso.",
                table.name
            );
            let fix = "Troque a cascata por um comando do seu sistema, ou recarregue a tabela de tempos em tempos.";
            return self.warn(IDENTITY, message, fix);
        }
        match tables.iter().find(|t| t.key().is_empty()) {
            Some(table) => self.warn(
                IDENTITY,
                format!("{} não tem chave primária. Uma alteração vira uma linha nova no destino.", table.name),
                "Crie uma chave primária, ou escolha as colunas que identificam a linha no pipeline.",
            ),
            None => self.ok(IDENTITY, "Toda linha alterada ou excluída pode ser identificada."),
        }
    }

    async fn destination(&mut self) -> Result<()> {
        if self.server.read_only() {
            self.fail(
                PRIMARY,
                "Este servidor só aceita leitura.",
                "Use o endereço do servidor principal, e não o de uma réplica.",
            );
        } else {
            self.ok(PRIMARY, "O servidor aceita gravação.");
        }
        let targets = self.names()?;
        let (found, missing) = tables::search(&mut self.session, &targets, Reading::default()).await?;
        let control = TableName::new(&self.settings.database, COMMITS);
        let ready = tables::search(&mut self.session, &[control], Reading::default()).await?.1.is_empty();
        let mut databases: Vec<&str> =
            targets.iter().map(|t| t.database.as_str()).chain([self.settings.database.as_str()]).collect();
        databases.sort_unstable();
        databases.dedup();
        let mut closed = None;
        for database in databases {
            let none = TableName::new(database, "_pipedeck_none").sql();
            for sql in [
                format!("CREATE TABLE {} LIKE {none}", TableName::new(database, "_pipedeck_check").sql()),
                format!("ALTER TABLE {none} ADD COLUMN x INT"),
                format!("INSERT INTO {none} VALUES (1)"),
                format!("UPDATE {none} SET x = 1"),
                format!("DELETE FROM {none}"),
            ] {
                if closed.is_none() && !self.allowed(WRITE, &sql).await? {
                    closed = Some(database.to_owned());
                }
            }
        }
        match closed {
            None => self.ok(WRITE, "O usuário pode criar e gravar tabelas."),
            Some(database) => {
                let message = format!("O usuário não pode criar ou gravar tabelas em {database}.");
                let fix = grant_write(&database, &self.settings.user);
                // Quem já tem tudo criado não precisa da permissão no banco inteiro.
                if !targets.is_empty() && missing.is_empty() && ready {
                    self.warn(WRITE, format!("{message} As tabelas de hoje já existem."), fix);
                } else {
                    self.fail(WRITE, message, fix);
                }
            }
        }
        let probe = TableName::new(&self.settings.database, "_pipedeck_check").sql();
        if self.allowed(TEMPORARY, &format!("CREATE TEMPORARY TABLE {probe} (x INT)")).await? {
            self.session.run(TEMPORARY, &format!("DROP TEMPORARY TABLE {probe}")).await?;
            self.ok(TEMPORARY, "O usuário pode criar tabelas temporárias.");
        } else {
            let fix = format!(
                "Execute:\nGRANT CREATE TEMPORARY TABLES ON {}.* TO '{}'@'%';",
                ident(&self.settings.database),
                self.settings.user
            );
            self.fail(TEMPORARY, "O usuário não pode criar tabelas temporárias, e a gravação passa por elas.", fix);
        }
        self.existing(&found).await
    }

    async fn existing(&mut self, tables: &[Table]) -> Result<()> {
        if tables.is_empty() {
            self.ok(EXISTING, "Nenhuma tabela do pipeline existe ainda. O Pipedeck cria cada uma.");
            self.checks.push(Check::skipped(UNIQUE));
            return Ok(());
        }
        let mut problem = None;
        for table in tables {
            let name = table.name.sql();
            if !table.transactional {
                problem = Some((
                    format!("{} usa {}, que não tem transação.", table.name, table.engine),
                    format!("Execute:\nALTER TABLE {name} ENGINE = InnoDB;"),
                ));
                break;
            }
            // `EXPLAIN` pede as mesmas permissões e não roda o comando.
            let column = table.columns.first().map(|c| ident(&c.name)).unwrap_or_default();
            for sql in [
                format!("EXPLAIN INSERT INTO {name} SELECT * FROM {name}"),
                format!("EXPLAIN UPDATE {name} SET {column} = {column}"),
                format!("EXPLAIN DELETE FROM {name}"),
            ] {
                if problem.is_none() && !self.allowed(EXISTING, &sql).await? {
                    problem = Some((
                        format!("O usuário não pode gravar em {}.", table.name),
                        format!(
                            "Execute:\nGRANT SELECT, INSERT, UPDATE, DELETE, ALTER ON {name} TO '{}'@'%';",
                            self.settings.user
                        ),
                    ));
                }
            }
        }
        match problem {
            Some((message, fix)) => self.fail(EXISTING, message, fix),
            None => self.ok(EXISTING, "O usuário pode gravar nas tabelas que já existem."),
        }
        match tables.iter().find(|t| t.unique.len() > 1) {
            Some(table) => {
                let names: Vec<&str> = table.unique[1..].iter().map(|u| u.name.as_str()).collect();
                self.warn(
                    UNIQUE,
                    format!(
                        "{} tem mais de um índice único ({}). Duas linhas que trocam de valor entre si podem ser recusadas.",
                        table.name,
                        names.join(", ")
                    ),
                    "Tire do destino os índices únicos que não são a chave. A origem já garante a regra.",
                );
            }
            None => self.ok(UNIQUE, "A chave é o único índice único de cada tabela."),
        }
        Ok(())
    }
}
