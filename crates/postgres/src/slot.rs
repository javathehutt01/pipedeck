//! A publicação e o slot que o contínuo cria na origem.

use std::time::Duration;

use pipedeck_core::{Error, Result};
use tokio::time::{Instant, sleep};

use crate::{
    conn::{Flavor, Session, Settings},
    names::{Lsn, TableName, ident},
    problem::{Said, explain, from_server},
    tables::Table,
    wire::Wire,
};

/// A criação do slot espera as transações abertas na origem.
const CREATE: Duration = Duration::from_secs(120);
/// Quanto esperar para a conexão antiga soltar o slot.
const RELEASE: Duration = Duration::from_secs(30);

/// O que o servidor é.
pub struct Server {
    pub version: i32,
    pub standby: bool,
    pub wal_level: String,
    pub sender_timeout: Duration,
}

impl Server {
    pub async fn read(session: &Session) -> Result<Self> {
        const WHAT: &str = "ler a configuração do servidor";
        let sql = "SELECT current_setting('server_version_num')::int4, pg_is_in_recovery(), current_setting('wal_level'), \
                   (SELECT setting::int8 FROM pg_settings WHERE name = 'wal_sender_timeout')";
        let row = session.rows(WHAT, sql, &[]).await?.pop().ok_or_else(|| Error::internal("sem resposta"))?;
        let read = || -> Result<Self, tokio_postgres::Error> {
            let timeout: Option<i64> = row.try_get(3)?;
            Ok(Self {
                version: row.try_get(0)?,
                standby: row.try_get(1)?,
                wal_level: row.try_get(2)?,
                sender_timeout: Duration::from_millis(timeout.and_then(|t| u64::try_from(t).ok()).unwrap_or(0)),
            })
        };
        read().map_err(|e| explain(&e, WHAT))
    }

    /// Para antes de criar qualquer coisa em um servidor que não serve para o contínuo.
    pub fn ready_to_follow(&self, flavor: Flavor) -> Result<()> {
        if self.version < 130_000 {
            return Err(Error::invalid("O contínuo precisa do PostgreSQL 13 ou mais novo.")
                .with_fix("Atualize o servidor, ou use o modo batch."));
        }
        if self.standby {
            return Err(Error::invalid("Este servidor é uma réplica de leitura.")
                .with_fix("Use o endereço do servidor principal no contínuo. O batch aceita uma réplica."));
        }
        if self.wal_level != "logical" {
            return Err(Error::invalid(format!("O wal_level do servidor está em {}.", self.wal_level))
                .with_fix(wal_level_fix(flavor)));
        }
        Ok(())
    }
}

pub fn wal_level_fix(flavor: Flavor) -> &'static str {
    match flavor {
        Flavor::Postgres => {
            "Execute e reinicie o Postgres:\nALTER SYSTEM SET wal_level = 'logical';\n\
             No Amazon RDS, use rds.logical_replication = 1 no grupo de parâmetros."
        }
        Flavor::CloudSql => "Ligue a flag cloudsql.logical_decoding na instância. Ela reinicia o banco.",
    }
}

/// Garante que a publicação tem todas as tabelas e manda tudo delas. Devolve `true` quando algo mudou.
pub async fn ensure_publication(session: &Session, name: &str, tables: &[&Table]) -> Result<bool> {
    const WHAT: &str = "preparar a publicação";
    let list = |tables: &[&Table]| {
        // A raiz de uma tabela particionada publica as partições. Com herança antiga, cada tabela é uma.
        let names: Vec<String> =
            tables.iter().map(|t| format!("{}{}", if t.partitioned { "" } else { "ONLY " }, t.name.sql())).collect();
        names.join(", ")
    };
    let options = "publish = 'insert, update, delete, truncate', publish_via_partition_root = true";
    let create = format!("CREATE PUBLICATION {} FOR TABLE {} WITH ({options});", ident(name), list(tables));
    let found = session
        .rows(
            WHAT,
            "SELECT p.puballtables, p.pubinsert AND p.pubupdate AND p.pubdelete AND p.pubtruncate AND p.pubviaroot, \
             pg_has_role(p.pubowner, 'USAGE'), \
             COALESCE((SELECT array_agg(r.prrelid) FROM pg_publication_rel r WHERE r.prpubid = p.oid), '{}'), \
             EXISTS (SELECT 1 FROM pg_publication_rel r WHERE r.prpubid = p.oid AND \
               COALESCE(to_jsonb(r)->>'prqual', to_jsonb(r)->>'prattrs') IS NOT NULL), \
             COALESCE((SELECT array_agg(c.oid) FROM pg_publication_tables t JOIN pg_namespace n ON n.nspname = t.schemaname \
               JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = t.tablename WHERE t.pubname = p.pubname), '{}') \
             FROM pg_publication p WHERE p.pubname = $1",
            &[&name],
        )
        .await?;
    let Some(row) = found.first() else {
        run_ddl(session, &create, &create).await?;
        return Ok(true);
    };
    type Found = (bool, bool, bool, Vec<u32>, bool, Vec<u32>);
    let read = || -> Result<Found, tokio_postgres::Error> {
        Ok((row.try_get(0)?, row.try_get(1)?, row.try_get(2)?, row.try_get(3)?, row.try_get(4)?, row.try_get(5)?))
    };
    let (every, complete, owned, direct, partial, published) = read().map_err(|e| explain(&e, WHAT))?;
    if partial {
        // Uma linha que sai do filtro chega como exclusão, e uma coluna fora da lista ficaria vazia sem aviso.
        return Err(Error::invalid(format!("A publicação {name} filtra linhas ou colunas."))
            .with_fix(format!("Crie a publicação de novo, sem filtro:\nDROP PUBLICATION {};\n{create}", ident(name))));
    }
    let covers = tables.iter().all(|t| published.contains(&t.oid));
    let exact = every || (covers && direct.len() == tables.len());
    if complete && covers && (exact || !owned) {
        return Ok(false);
    }
    let mut sql = format!("ALTER PUBLICATION {} SET ({options});", ident(name));
    if !every {
        sql.push_str(&format!("\nALTER PUBLICATION {} SET TABLE {};", ident(name), list(tables)));
    }
    run_ddl(session, &sql, &sql).await?;
    Ok(true)
}

/// Uma tabela que o log precisa trazer inteira.
#[derive(Debug, Clone)]
pub struct Link {
    pub table: TableName,
    pub oid: u32,
    /// O número da tabela dentro da publicação.
    pub number: u32,
}

/// O número de cada tabela na publicação. Zero: as mudanças dela não chegam, porque ela saiu da publicação, porque a
/// publicação não manda tudo, ou porque o nome agora é de outra tabela.
pub async fn links(session: &Session, name: &str, tables: &[(TableName, u32)]) -> Result<Vec<u32>> {
    const WHAT: &str = "conferir a publicação";
    let oids: Vec<u32> = tables.iter().map(|t| t.1).collect();
    let schemas: Vec<&str> = tables.iter().map(|t| t.0.schema.as_str()).collect();
    let names: Vec<&str> = tables.iter().map(|t| t.0.name.as_str()).collect();
    let sql = "SELECT COALESCE(CASE \
          WHEN EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
            WHERE n.nspname = w.schema AND c.relname = w.name AND c.oid <> w.oid) THEN NULL \
          WHEN NOT (p.pubinsert AND p.pubupdate AND p.pubdelete AND p.pubtruncate AND p.pubviaroot) THEN NULL \
          ELSE COALESCE((SELECT r.oid FROM pg_publication_rel r WHERE r.prpubid = p.oid AND r.prrelid = w.oid), \
            (SELECT p.oid FROM pg_publication_tables t JOIN pg_namespace n ON n.nspname = t.schemaname \
              JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = t.tablename \
              WHERE t.pubname = p.pubname AND c.oid = w.oid LIMIT 1)) END, 0::oid) \
        FROM unnest($2::oid[], $3::text[], $4::text[]) WITH ORDINALITY w(oid, schema, name, at) \
        LEFT JOIN pg_publication p ON p.pubname = $1 ORDER BY w.at";
    let rows = session.rows(WHAT, sql, &[&name, &oids, &schemas, &names]).await?;
    rows.iter().map(|r| r.try_get(0)).collect::<Result<_, _>>().map_err(|e| explain(&e, WHAT))
}

/// A primeira tabela que não está mais na publicação como estava.
pub async fn broken(session: &Session, name: &str, expected: &[Link]) -> Result<Option<Error>> {
    let tables: Vec<_> = expected.iter().map(|l| (l.table.clone(), l.oid)).collect();
    let now = links(session, name, &tables).await?;
    let gone = expected.iter().zip(now).find(|(l, now)| l.number != *now);
    Ok(gone.map(|(link, _)| {
        Error::position_lost(format!(
            "A tabela {} saiu da publicação {name} ou foi criada de novo, e o log não tem todas as mudanças dela.",
            link.table
        ))
        .with_fix(STALE)
    }))
}

/// O contínuo grava por cima e não sabe o que sumiu da origem sem passar pelo log.
pub const STALE: &str =
    "Refaça a carga. Ela não apaga o que saiu da origem: se isso importa, esvazie a tabela no destino antes.";

async fn run_ddl(session: &Session, sql: &str, shown: &str) -> Result<()> {
    session.run("preparar a publicação", sql).await.map_err(|e| {
        if e.kind == pipedeck_core::ErrorKind::Denied {
            return e.with_fix(format!("Peça ao dono das tabelas para executar:\n{shown}"));
        }
        e
    })
}

/// Espera terminar toda transação que já gravava quando a publicação mudou. O que ela gravou antes da mudança não
/// aparece na replicação, então precisa aparecer no snapshot da cópia.
pub async fn settle(session: &Session) -> Result<()> {
    const WHAT: &str = "esperar as transações abertas";
    let mark: String = session.value(WHAT, "SELECT pg_current_xact_id()::text", &[]).await?;
    let end = Instant::now() + CREATE;
    while !session
        .value::<bool>(WHAT, "SELECT pg_snapshot_xmin(pg_current_snapshot()) > $1::text::xid8", &[&mark])
        .await?
    {
        if Instant::now() > end {
            return Err(old_transaction());
        }
        sleep(Duration::from_millis(250)).await;
    }
    Ok(())
}

fn old_transaction() -> Error {
    Error::unavailable("Uma transação aberta há muito tempo na origem impede o começo da leitura.").with_fix(
        "Encerre a transação. Para achar:\nSELECT pid, usename, xact_start, state FROM pg_stat_activity \
         WHERE backend_xid IS NOT NULL ORDER BY xact_start;",
    )
}

pub struct Created {
    pub start: Lsn,
    pub snapshot: String,
}

/// Cria o slot. O snapshot vale enquanto `wire` ficar aberto e parado, e mostra o banco no ponto exato do slot.
pub async fn create(wire: &mut Wire, name: &str, version: i32) -> Result<Created> {
    let options = match version {
        // O slot acompanha a troca para uma réplica.
        170_000.. => "(SNAPSHOT 'export', FAILOVER true)",
        150_000.. => "(SNAPSHOT 'export')",
        _ => "EXPORT_SNAPSHOT",
    };
    let sql = format!("CREATE_REPLICATION_SLOT {} LOGICAL pgoutput {options}", ident(name));
    let made = tokio::time::timeout(CREATE, wire.query(&sql, "criar o slot de replicação"));
    let rows = made.await.map_err(|_| old_transaction())?.map_err(|e| match e.message.as_str() {
        m if m.contains("max_replication_slots") || m.contains("replication slots are in use") => {
            Error::invalid("O servidor não tem slot de replicação livre.")
                .with_fix("Aumente max_replication_slots, ou apague um slot sem uso com pg_drop_replication_slot.")
        }
        _ => e,
    })?;
    let cell = |at: usize| rows.first().and_then(|r| r.get(at).cloned().flatten());
    let (Some(start), Some(snapshot)) = (cell(1), cell(2)) else {
        return Err(Error::internal("o Postgres criou o slot e não disse onde ele começa"));
    };
    Ok(Created { start: start.parse()?, snapshot })
}

pub struct Slot {
    /// `reserved`, `extended`, `unreserved` ou `lost`.
    pub status: Option<String>,
    pub confirmed: Option<Lsn>,
}

pub async fn find(session: &Session, name: &str) -> Result<Option<Slot>> {
    const WHAT: &str = "ler o slot de replicação";
    let sql = "SELECT wal_status, confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1";
    let rows = session.rows(WHAT, sql, &[&name]).await?;
    let Some(row) = rows.first() else { return Ok(None) };
    let confirmed: Option<String> = row.try_get(1).map_err(|e| explain(&e, WHAT))?;
    Ok(Some(Slot {
        status: row.try_get(0).map_err(|e| explain(&e, WHAT))?,
        confirmed: confirmed.map(|t| t.parse()).transpose()?,
    }))
}

/// Encerra a conexão que segura o slot. Só este pipeline usa o nome, e quem chegou por último é o dono.
pub async fn release(session: &Session, name: &str) -> Result<()> {
    let sql = "SELECT count(pg_terminate_backend(active_pid)) FROM pg_replication_slots \
               WHERE slot_name = $1 AND active_pid IS NOT NULL";
    session.value::<i64>("soltar o slot de replicação", sql, &[&name]).await.map(|_| ())
}

/// Apaga o slot. Não existir também serve.
pub async fn drop_slot(session: &Session, name: &str) -> Result<()> {
    const WHAT: &str = "apagar o slot de replicação";
    let end = Instant::now() + RELEASE;
    loop {
        release(session, name).await?;
        let sql = "SELECT count(pg_drop_replication_slot(slot_name)) FROM pg_replication_slots WHERE slot_name = $1";
        let done = tokio::time::timeout(RELEASE, session.client.query_one(sql, &[&name])).await;
        let error = match done {
            Ok(Ok(_)) => return Ok(()),
            Ok(Err(e)) => e,
            Err(_) => return Err(crate::problem::slow(RELEASE, WHAT)),
        };
        match error.as_db_error().map(Said::from) {
            // Outra pessoa apagou entre a consulta e o comando.
            Some(said) if said.code == "42704" => return Ok(()),
            Some(said) if said.code == "55006" && Instant::now() < end => sleep(Duration::from_millis(200)).await,
            Some(said) => return Err(from_server(&said, WHAT)),
            None => return Err(explain(&error, WHAT)),
        }
    }
}

/// Entra no slot para receber as mudanças, e tira de lá uma conexão antiga que ainda não caiu.
pub async fn follow(settings: &Settings, session: &Session, name: &str, from: Lsn) -> Result<Wire> {
    let end = Instant::now() + RELEASE;
    let mut wire = Wire::open(settings).await?;
    loop {
        match wire.start(name, from, name).await {
            Ok(()) => return Ok(wire),
            Err(said) if said.code == "55006" && Instant::now() < end => {
                release(session, name).await?;
                sleep(Duration::from_millis(200)).await;
            }
            Err(said) if said.code == "42704" => return Err(gone()),
            Err(said) => return Err(crate::wire::replication_problem(&said)),
        }
    }
}

pub fn gone() -> Error {
    Error::position_lost("O slot de replicação deste pipeline não existe mais na origem.")
        .with_fix("Refaça a carga. O Pipedeck cria o slot de novo.")
}

pub fn drop_publication_sql(name: &str) -> String {
    format!("DROP PUBLICATION IF EXISTS {};", ident(name))
}

/// O comando que a pessoa roda quando o Pipedeck não chega mais à origem.
pub fn drop_slot_sql(name: &str) -> String {
    format!(
        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = {};",
        crate::names::literal(name)
    )
}

pub async fn drop_publication(session: &Session, name: &str) -> Result<()> {
    const WHAT: &str = "apagar a publicação";
    // Uma réplica recusa o comando mesmo quando não há o que apagar.
    if !session.value::<bool>(WHAT, "SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1)", &[&name]).await?
    {
        return Ok(());
    }
    session.run(WHAT, &drop_publication_sql(name)).await
}

/// O comando que a pessoa roda quando o conector não pode criar a publicação.
pub fn publication_example(name: &str, tables: &str) -> String {
    format!("CREATE PUBLICATION {name} FOR TABLE {tables} WITH (publish_via_partition_root = true);")
}
