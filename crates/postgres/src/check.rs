//! O teste de conexão: cada requisito é um item, na ordem em que a pessoa resolveria, com o comando do conserto.

use pipedeck_core::{
    Error, Result,
    driver::CheckScope,
    model::{Check, Role, SyncMode},
};

use crate::{
    conn::{Flavor, Session, Settings, Side},
    dest::COMMITS,
    names::{TableName, ident},
    problem::explain,
    slot::{Server, publication_example, wal_level_fix},
    source::readable,
    tables::{self, Table},
    types::TypeCache,
};

const CONNECTION: &str = "Conexão";
const READ: &str = "Leitura das tabelas";
const KEYS: &str = "Chave das tabelas";
const PRIMARY: &str = "Servidor principal";
const WAL: &str = "Log para replicação";
const REPLICATION: &str = "Permissão de replicação";
const SLOTS: &str = "Slots livres";
const SENDERS: &str = "Conexões de replicação livres";
const RETENTION: &str = "Limite do log guardado";
const IDENTITY: &str = "Identidade das linhas";
const PUBLICATION: &str = "Permissão de publicar";
const WRITE: &str = "Criação de tabelas";
const TEMPORARY: &str = "Tabelas temporárias";
const EXISTING: &str = "Gravação nas tabelas que existem";

pub async fn run(settings: Result<Settings>, role: Role, schema: &str, scope: &CheckScope) -> Vec<Check> {
    let mut checks = Vec::new();
    let opened = async {
        let settings = settings?;
        let side = if role == Role::Source { Side::Source } else { Side::Destination };
        let session = settings.connect(side).await?;
        let version: String = session.value("ler a versão", "SELECT current_setting('server_version')", &[]).await?;
        let sql = "SELECT COALESCE((SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()), true)";
        let tls =
            if session.value::<bool>("conferir o TLS", sql, &[]).await? { "" } else { " A conexão está sem TLS." };
        Ok::<_, Error>((settings, session, version, tls))
    };
    let names: &[&str] = match (role, scope.mode) {
        (Role::Destination, _) => &[PRIMARY, WRITE, TEMPORARY, EXISTING],
        (Role::Source, Some(SyncMode::Batch)) => &[READ, KEYS, PRIMARY],
        (Role::Source, _) => &[READ, KEYS, PRIMARY, WAL, REPLICATION, SLOTS, SENDERS, RETENTION, IDENTITY, PUBLICATION],
    };
    let (settings, session, version, tls) = match opened.await {
        Ok(opened) => opened,
        Err(e) => {
            checks.push(failed(CONNECTION, &e));
            checks.extend(names.iter().map(|n| Check::skipped(*n)));
            return checks;
        }
    };
    checks.push(Check::ok(CONNECTION, format!("PostgreSQL {version}, no banco {}.{tls}", settings.database)));
    let mut test = Test { settings: &settings, session: &session, scope, checks };
    let done = match role {
        Role::Source => test.source().await,
        Role::Destination => test.destination(schema).await,
    };
    let mut checks = test.checks;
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
    session: &'a Session,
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

    async fn source(&mut self) -> Result<()> {
        let tables = self.read().await?;
        self.keys(&tables);
        let server = Server::read(self.session).await?;
        if self.scope.mode == Some(SyncMode::Batch) {
            return self.replica_for_batch(&server).await;
        }
        let user = ident(&self.settings.user);
        if server.version < 130_000 {
            self.lacks(PRIMARY, "O contínuo precisa do PostgreSQL 13 ou mais novo.", "Atualize o servidor.");
        } else if server.standby {
            self.lacks(PRIMARY, "Este servidor é uma réplica de leitura.", "Use o endereço do servidor principal.");
        } else {
            self.ok(PRIMARY, "Este é o servidor principal.");
        }
        if server.wal_level == "logical" {
            self.ok(WAL, "wal_level está em logical.");
        } else {
            let message = format!("wal_level está em {}.", server.wal_level);
            self.lacks(WAL, message, wal_level_fix(self.settings.flavor));
        }
        let sql = "SELECT rolreplication OR rolsuper OR EXISTS (SELECT 1 FROM pg_roles r \
                   WHERE r.rolname = 'rds_replication' AND pg_has_role(current_user, r.oid, 'MEMBER')) \
                   FROM pg_roles WHERE rolname = current_user";
        if self.session.value(REPLICATION, sql, &[]).await? {
            self.ok(REPLICATION, "O usuário pode replicar.");
        } else {
            let fix = format!(
                "Execute:\nALTER ROLE {user} WITH REPLICATION;\nNo Amazon RDS:\nGRANT rds_replication TO {user};"
            );
            self.lacks(REPLICATION, "O usuário não pode replicar.", fix);
        }
        self.room(SLOTS, "max_replication_slots", "pg_replication_slots", "slot_name LIKE 'pipedeck\\_%'").await?;
        self.room(SENDERS, "max_wal_senders", "pg_stat_replication", "application_name LIKE 'pipedeck%'").await?;
        self.retention().await?;
        self.identity(&tables);
        self.publish(&tables, &user).await
    }

    /// As tabelas do pipeline, ou todas, quando ninguém escolheu ainda.
    async fn read(&mut self) -> Result<Vec<Table>> {
        let types = TypeCache::default();
        if self.scope.objects.is_empty() {
            let found = tables::discover(self.session, &types).await?;
            let open = found.iter().filter(|t| t.readable).count();
            match (open, found.len()) {
                (_, 0) => self.warn(READ, "O banco não tem nenhuma tabela.", "Confira o nome do banco."),
                (0, _) => self.fail(
                    READ,
                    "O usuário não pode ler nenhuma tabela.",
                    format!(
                        "Execute, com o seu esquema:\nGRANT USAGE ON SCHEMA public TO {0};\nGRANT SELECT ON ALL TABLES IN SCHEMA public TO {0};",
                        ident(&self.settings.user)
                    ),
                ),
                (open, all) => self.ok(READ, format!("O usuário pode ler {open} de {all} tabelas.")),
            }
            return Ok(found.into_iter().filter(|t| t.readable).collect());
        }
        let names = self.scope.objects.iter().map(|o| TableName::parse(o, "public")).collect::<Result<Vec<_>>>()?;
        let (found, missing) = tables::search(self.session, &types, &names).await?;
        if let Some(name) = missing.first() {
            self.fail(READ, format!("A tabela {name} não existe."), "Confira o nome, ou tire a tabela do pipeline.");
        } else if let Some(e) = found.iter().find_map(|t| readable(t).err()) {
            let user = ident(&self.settings.user);
            self.fail(READ, e.message, e.fix.unwrap_or_default().replace("<usuário>", &user));
        } else {
            self.ok(READ, format!("O usuário pode ler as {} tabelas do pipeline.", found.len()));
        }
        Ok(found)
    }

    fn keys(&mut self, tables: &[Table]) {
        let without: Vec<&Table> = tables.iter().filter(|t| t.key().is_empty()).collect();
        let Some(first) = without.first() else {
            return self.ok(KEYS, "Toda tabela tem uma chave, e uma cópia interrompida continua de onde parou.");
        };
        let which = match without.len() - 1 {
            0 => format!("A tabela {} não tem chave primária.", first.name),
            more => format!("A tabela {} e mais {more} não têm chave primária.", first.name),
        };
        self.warn(
            KEYS,
            format!("{which} Se a cópia cair no meio, ela recomeça do início, e o destino pode receber linhas repetidas."),
            "Crie uma chave primária. Se não puder, escolha no pipeline colunas que não se repetem: a linha relida substitui a anterior.",
        );
    }

    async fn replica_for_batch(&mut self, server: &Server) -> Result<()> {
        if !server.standby {
            self.ok(PRIMARY, "Este é o servidor principal.");
            return Ok(());
        }
        let feedback: String =
            self.session.value(PRIMARY, "SELECT current_setting('hot_standby_feedback')", &[]).await?;
        if feedback == "on" {
            self.ok(PRIMARY, "Este servidor é uma réplica de leitura, e o batch aceita.");
        } else {
            self.warn(
                PRIMARY,
                "Esta réplica pode cancelar uma cópia longa.",
                "Execute na réplica:\nALTER SYSTEM SET hot_standby_feedback = on;\nSELECT pg_reload_conf();",
            );
        }
        Ok(())
    }

    async fn room(&mut self, name: &'static str, setting: &str, view: &str, ours: &str) -> Result<()> {
        let sql =
            format!("SELECT current_setting('{setting}')::int8 - count(*), count(*) FILTER (WHERE {ours}) FROM {view}");
        let rows = self.session.rows(name, &sql, &[]).await?;
        let read = |at| rows.first().map_or(Ok(0_i64), |r| r.try_get(at)).map_err(|e| explain(&e, name));
        let (free, ours) = (read(0)?, read(1)?);
        let fix = format!("Aumente {setting} e reinicie o servidor, ou apague um slot sem uso.");
        if free > 0 {
            self.ok(name, format!("{free} livres."));
        } else if ours > 0 {
            self.warn(name, format!("Nada livre. O Pipedeck já usa {ours}, e um pipeline novo não teria lugar."), fix);
        } else {
            self.lacks(name, "Nada livre.", fix);
        }
        Ok(())
    }

    async fn retention(&mut self) -> Result<()> {
        let sql = "SELECT current_setting('max_slot_wal_keep_size', true)";
        let limit: Option<String> = self.session.value(RETENTION, sql, &[]).await?;
        match limit.as_deref() {
            None | Some("-1") => self.warn(
                RETENTION,
                "O log que um pipeline parado segura não tem limite, e o disco da origem pode encher.",
                match self.settings.flavor {
                    Flavor::Postgres => {
                        "Escolha um valor que o disco suporta e execute:\nALTER SYSTEM SET max_slot_wal_keep_size = '50GB';\nSELECT pg_reload_conf();"
                    }
                    Flavor::CloudSql => "Ligue a flag max_slot_wal_keep_size com um valor que o disco suporta.",
                },
            ),
            Some(limit) => self.ok(
                RETENTION,
                format!("O servidor guarda até {limit}. Um pipeline parado por mais tempo que isso precisa de outra carga."),
            ),
        }
        Ok(())
    }

    fn identity(&mut self, tables: &[Table]) {
        let problems: Vec<(String, String)> = tables.iter().filter_map(Table::continuous_problem).collect();
        let Some((message, fix)) = problems.first().cloned() else {
            return self.ok(IDENTITY, "Toda linha alterada ou excluída pode ser identificada.");
        };
        let message = match problems.len() - 1 {
            0 => message,
            more => format!("{message} Há mais {more} assim."),
        };
        // Ninguém escolheu estas tabelas ainda, então a falta não impede nada.
        if self.scope.objects.is_empty() {
            self.warn(IDENTITY, message, fix)
        } else {
            self.lacks(IDENTITY, message, fix)
        }
    }

    async fn publish(&mut self, tables: &[Table], user: &str) -> Result<()> {
        let sql = "SELECT has_database_privilege(current_database(), 'CREATE')";
        let create: bool = self.session.value(PUBLICATION, sql, &[]).await?;
        let other = tables.iter().find(|t| !t.owned);
        if create && other.is_none() {
            self.ok(PUBLICATION, "O usuário pode criar a publicação.");
            return Ok(());
        }
        let names: Vec<String> = tables.iter().take(20).map(|t| t.name.sql()).collect();
        let list =
            if self.scope.objects.is_empty() || names.is_empty() { "<tabelas>".into() } else { names.join(", ") };
        let message = match other {
            Some(table) if create => format!("O usuário não é dono de {}, e não pode publicar a tabela.", table.name),
            _ => "O usuário não pode criar uma publicação neste banco.".to_owned(),
        };
        // A pessoa pode ter criado a publicação antes, e o teste não sabe o nome do pipeline.
        self.warn(
            PUBLICATION,
            message,
            format!(
                "Peça ao dono das tabelas para criar a publicação antes, com o nome curto do pipeline e _ no lugar de -:\n{}\n\
                 Ou dê a permissão:\nGRANT CREATE ON DATABASE {} TO {user};",
                publication_example("pipedeck_<pipeline>", &list),
                ident(&self.settings.database)
            ),
        );
        Ok(())
    }

    async fn destination(&mut self, schema: &str) -> Result<()> {
        let user = ident(&self.settings.user);
        let server = Server::read(self.session).await?;
        if server.standby {
            self.fail(
                PRIMARY,
                "Este servidor é uma réplica e só aceita leitura.",
                "Use o endereço do servidor principal.",
            );
        } else {
            self.ok(PRIMARY, "O servidor aceita gravação.");
        }
        let targets = self.scope.objects.iter().map(|o| TableName::parse(o, schema)).collect::<Result<Vec<_>>>()?;
        let mut schemas: Vec<&str> = targets.iter().map(|t| t.schema.as_str()).chain([schema]).collect();
        schemas.sort_unstable();
        schemas.dedup();
        let sql = "SELECT s, to_regnamespace(quote_ident(s)) IS NOT NULL, \
                   CASE WHEN to_regnamespace(quote_ident(s)) IS NOT NULL THEN has_schema_privilege(s, 'CREATE') AND has_schema_privilege(s, 'USAGE') END, \
                   has_database_privilege(current_database(), 'CREATE') FROM unnest($1::text[]) s";
        let rows = self.session.rows(WRITE, sql, &[&schemas]).await?;
        let mut problem = None;
        for row in &rows {
            let read = || -> Result<(String, bool, Option<bool>, bool), tokio_postgres::Error> {
                Ok((row.try_get(0)?, row.try_get(1)?, row.try_get(2)?, row.try_get(3)?))
            };
            let (name, exists, can, make) = read().map_err(|e| explain(&e, WRITE))?;
            let quoted = ident(&name);
            if !exists && !make {
                problem = Some((
                    format!("O esquema {name} não existe, e o usuário não pode criar."),
                    format!("Execute:\nCREATE SCHEMA {quoted} AUTHORIZATION {user};"),
                ));
            } else if exists && can != Some(true) {
                problem = Some((
                    format!("O usuário não pode criar tabelas em {name}."),
                    format!("Execute:\nGRANT USAGE, CREATE ON SCHEMA {quoted} TO {user};"),
                ));
            }
        }
        // A tabela de controle também mora no esquema. Quem já tem tudo criado não precisa da permissão.
        let control = TableName::new(schema, COMMITS);
        let types = TypeCache::default();
        let (found, missing) = tables::search(self.session, &types, &targets).await?;
        let (_, no_control) = tables::search(self.session, &types, &[control]).await?;
        match problem {
            None => self.ok(WRITE, "O usuário pode criar as tabelas."),
            Some((message, fix)) if !targets.is_empty() && missing.is_empty() && no_control.is_empty() => {
                self.warn(WRITE, format!("{message} As tabelas de hoje já existem."), fix);
            }
            Some((message, fix)) => self.fail(WRITE, message, fix),
        }
        let sql = "SELECT has_database_privilege(current_database(), 'TEMPORARY')";
        if self.session.value(TEMPORARY, sql, &[]).await? {
            self.ok(TEMPORARY, "O usuário pode criar tabelas temporárias.");
        } else {
            let fix = format!("Execute:\nGRANT TEMPORARY ON DATABASE {} TO {user};", ident(&self.settings.database));
            self.fail(TEMPORARY, "O usuário não pode criar tabelas temporárias, e a gravação passa por elas.", fix);
        }
        self.existing(&found, &user).await
    }

    async fn existing(&mut self, tables: &[Table], user: &str) -> Result<()> {
        if tables.is_empty() {
            self.ok(EXISTING, "Nenhuma tabela do pipeline existe ainda. O Pipedeck cria cada uma.");
            return Ok(());
        }
        let oids: Vec<u32> = tables.iter().map(|t| t.oid).collect();
        let sql = "SELECT o FROM unnest($1::oid[]) o WHERE NOT (has_table_privilege(o, 'SELECT') \
                   AND has_table_privilege(o, 'INSERT') AND has_table_privilege(o, 'UPDATE') AND has_table_privilege(o, 'DELETE'))";
        let rows = self.session.rows(EXISTING, sql, &[&oids]).await?;
        let closed: Option<u32> = rows.first().map(|r| r.try_get(0)).transpose().map_err(|e| explain(&e, EXISTING))?;
        if let Some(table) = tables.iter().find(|t| Some(t.oid) == closed) {
            self.fail(
                EXISTING,
                format!("O usuário não pode gravar em {}.", table.name),
                format!("Execute:\nGRANT SELECT, INSERT, UPDATE, DELETE ON {} TO {user};", table.name.sql()),
            );
        } else if let Some(table) = tables.iter().find(|t| !t.owned) {
            self.warn(
                EXISTING,
                format!("O usuário não é dono de {}. Uma coluna nova na origem vai parar o pipeline.", table.name),
                format!("Execute:\nALTER TABLE {} OWNER TO {user};", table.name.sql()),
            );
        } else {
            self.ok(EXISTING, "O usuário pode gravar nas tabelas que já existem.");
        }
        Ok(())
    }
}
