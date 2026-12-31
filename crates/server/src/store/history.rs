//! O que passou: atividade, log, auditoria e medidas. Só cresce, e a limpeza apaga em pedaços pequenos.

use chrono::{DateTime, TimeDelta, Utc};
use pipedeck_core::{
    Result,
    api::{AuditEntry, Change, Page},
    driver::Notice,
    model::{Event, Level, LogLine, Reference, Sample},
};
use sqlx::{AnyConnection, any::AnyRow};

use super::{PAGE, number_cursor, page};
use crate::db::{Db, Get, Lock, clean, db_error, now_ms, time, to_json, word};

/// Um evento novo.
#[derive(Debug, Clone)]
pub struct NewEvent {
    pub level: Level,
    pub message: String,
    pub pipeline: Option<Reference>,
    pub connector: Option<Reference>,
    pub actor: Option<String>,
}

impl NewEvent {
    pub fn new(level: Level, message: impl Into<String>) -> Self {
        Self { level, message: message.into(), pipeline: None, connector: None, actor: None }
    }
    #[must_use]
    pub fn pipeline(mut self, id: &str, name: &str) -> Self {
        self.pipeline = Some(Reference { id: id.into(), name: name.into() });
        self
    }
    #[must_use]
    pub fn connector(mut self, id: &str, name: &str) -> Self {
        self.connector = Some(Reference { id: id.into(), name: name.into() });
        self
    }
    #[must_use]
    pub fn actor(mut self, name: &str) -> Self {
        self.actor = Some(name.into());
        self
    }
}

pub async fn add_event(connection: &mut AnyConnection, event: &NewEvent) -> Result<()> {
    let (pipeline, connector) = (event.pipeline.as_ref(), event.connector.as_ref());
    sqlx::query(
        "INSERT INTO events (at, level, message, pipeline_id, pipeline_name, connector_id, connector_name, actor)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
    )
    .bind(now_ms())
    .bind(word(&event.level))
    .bind(clean(&event.message))
    .bind(pipeline.map(|r| r.id.clone()))
    .bind(pipeline.map(|r| r.name.clone()))
    .bind(connector.map(|r| r.id.clone()))
    .bind(connector.map(|r| r.name.clone()))
    .bind(event.actor.clone())
    .execute(connection)
    .await
    .map_err(db_error)?;
    Ok(())
}

/// Um aviso da origem. Quem chama segura a posse do pipeline na mesma transação, e por isso dois iguais não entram juntos.
pub async fn add_notice(connection: &mut AnyConnection, pipeline: &str, notice: &Notice) -> Result<()> {
    sqlx::query(
        "INSERT INTO events (at, level, message, pipeline_id, pipeline_name, notice)
         SELECT $1, $2, $3, p.id, p.name, $4 FROM pipelines p WHERE p.id = $5
         AND NOT EXISTS (SELECT 1 FROM events e WHERE e.pipeline_id = p.id AND e.notice = $4)",
    )
    .bind(now_ms())
    .bind(word(&Level::Warning))
    .bind(clean(&format!("{} {}", notice.message, notice.fix)))
    .bind(clean(&notice.id))
    .bind(pipeline)
    .execute(connection)
    .await
    .map_err(db_error)?;
    Ok(())
}

const EVENT: &str = "SELECT id, at, level, message, pipeline_id, pipeline_name, connector_id, connector_name, actor \
     FROM events ";

fn reference(row: &AnyRow, id: &str, name: &str) -> Result<Option<Reference>> {
    Ok(row.opt_text(id)?.zip(row.opt_text(name)?).map(|(id, name)| Reference { id, name }))
}

fn event(row: &AnyRow) -> Result<Event> {
    Ok(Event {
        id: row.int("id")?,
        at: row.time("at")?,
        level: row.word("level")?,
        message: row.text("message")?,
        pipeline: reference(row, "pipeline_id", "pipeline_name")?,
        connector: reference(row, "connector_id", "connector_name")?,
        actor: row.opt_text("actor")?,
    })
}

/// Os filtros de uma lista. Um texto vazio não filtra.
#[derive(Debug, Clone, Default)]
pub struct EventFilter {
    pub cursor: Option<String>,
    pub pipeline: String,
    pub connector: String,
    pub level: String,
}

pub async fn events(db: &Db, filter: &EventFilter) -> Result<Page<Event>> {
    // A condição entra só quando o filtro existe. Assim, o banco usa o índice de cada filtro.
    let mut text = format!("{EVENT} WHERE id < $1");
    let given: Vec<&String> =
        [(&filter.pipeline, "pipeline_id"), (&filter.connector, "connector_id"), (&filter.level, "level")]
            .into_iter()
            .filter(|(value, _)| !value.is_empty())
            .enumerate()
            .map(|(i, (value, column))| {
                text.push_str(&format!(" AND {column} = ${}", i + 2));
                value
            })
            .collect();
    text.push_str(&format!(" ORDER BY id DESC LIMIT {}", PAGE + 1));
    let mut query = sqlx::query(sqlx::AssertSqlSafe(text)).bind(number_cursor(filter.cursor.as_deref())?);
    for value in given {
        query = query.bind(value.clone());
    }
    let rows = query.fetch_all(db.read()).await.map_err(db_error)?;
    Ok(page(rows.iter().map(event).collect::<Result<_>>()?, |e| e.id.to_string()))
}

/// Os eventos com número maior que `after`, do mais antigo para o mais novo.
pub async fn events_after(db: &Db, after: i64) -> Result<Vec<Event>> {
    sqlx::query(sqlx::AssertSqlSafe(format!("{EVENT} WHERE id > $1 ORDER BY id LIMIT 500")))
        .bind(after)
        .fetch_all(db.read())
        .await
        .map_err(db_error)?
        .iter()
        .map(event)
        .collect()
}

pub async fn last_event(db: &Db) -> Result<i64> {
    let row = sqlx::query("SELECT COALESCE(MAX(id), 0) AS id FROM events").fetch_one(db.read()).await;
    row.map_err(db_error)?.int("id")
}

#[derive(Debug, Clone)]
pub struct NewLog {
    pub pipeline: String,
    pub at: DateTime<Utc>,
    pub level: Level,
    pub message: String,
}

pub async fn add_logs(db: &Db, lines: &[NewLog]) -> Result<()> {
    let mut tx = db.begin().await?;
    for line in lines {
        sqlx::query("INSERT INTO logs (pipeline_id, at, level, message) VALUES ($1, $2, $3, $4)")
            .bind(line.pipeline.as_str())
            .bind(line.at.timestamp_millis())
            .bind(word(&line.level))
            .bind(clean(&line.message))
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
    }
    tx.commit().await.map_err(db_error)
}

pub async fn logs(db: &Db, pipeline: &str, cursor: Option<&str>) -> Result<Page<LogLine>> {
    let rows = sqlx::query(
        "SELECT id, at, level, message FROM logs WHERE pipeline_id = $1 AND id < $2 ORDER BY id DESC LIMIT $3",
    )
    .bind(pipeline)
    .bind(number_cursor(cursor)?)
    .bind(PAGE + 1)
    .fetch_all(db.read())
    .await
    .map_err(db_error)?;
    let lines = rows
        .iter()
        .map(|r| {
            let line = LogLine { at: r.time("at")?, level: r.word("level")?, message: r.text("message")? };
            Ok((r.int("id")?, line))
        })
        .collect::<Result<Vec<_>>>()?;
    let page = page(lines, |(id, _)| id.to_string());
    Ok(Page { items: page.items.into_iter().map(|(_, line)| line).collect(), next: page.next })
}

/// Uma linha da auditoria.
#[derive(Debug, Clone)]
pub struct NewAudit {
    pub actor: String,
    pub token: Option<String>,
    pub address: String,
    pub action: &'static str,
    pub message: String,
    pub target: Option<Reference>,
    pub changes: Vec<Change>,
}

pub async fn add_audit(connection: &mut AnyConnection, entry: &NewAudit) -> Result<()> {
    let target = entry.target.as_ref();
    sqlx::query(
        "INSERT INTO audit (at, actor, token, action, message, target_id, target_name, changes, address)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
    )
    .bind(now_ms())
    .bind(clean(&entry.actor))
    .bind(entry.token.clone())
    .bind(entry.action)
    .bind(clean(&entry.message))
    .bind(target.map(|r| r.id.clone()))
    .bind(target.map(|r| clean(&r.name)))
    .bind(to_json(&entry.changes)?)
    .bind(entry.address.as_str())
    .execute(connection)
    .await
    .map_err(db_error)?;
    Ok(())
}

pub async fn audit(db: &Db, cursor: Option<&str>, actor: &str, action: &str) -> Result<Page<AuditEntry>> {
    let rows = sqlx::query(
        "SELECT id, at, actor, token, action, message, target_id, target_name, changes, address FROM audit
         WHERE id < $1 AND ($2 = '' OR actor = $2) AND ($3 = '' OR action = $3 OR action LIKE $3 || '.%')
         ORDER BY id DESC LIMIT $4",
    )
    .bind(number_cursor(cursor)?)
    .bind(actor)
    .bind(action)
    .bind(PAGE + 1)
    .fetch_all(db.read())
    .await
    .map_err(db_error)?;
    let entries = rows
        .iter()
        .map(|r| {
            Ok(AuditEntry {
                id: r.int("id")?,
                at: r.time("at")?,
                actor: r.text("actor")?,
                token: r.opt_text("token")?,
                action: r.text("action")?,
                message: r.text("message")?,
                target: reference(r, "target_id", "target_name")?,
                changes: r.json("changes")?,
                address: r.text("address")?,
            })
        })
        .collect::<Result<_>>()?;
    Ok(page(entries, |e| e.id.to_string()))
}

// ---------------------------------------------------------------- medidas

const SECOND: i64 = 1_000;
const MINUTE: i64 = 60 * SECOND;
const HOUR: i64 = 60 * MINUTE;
/// A largura da medida que o worker grava.
pub const RAW: i64 = 5 * SECOND;
/// Um pipeline em que nada muda grava uma medida só a cada tanto.
pub const QUIET: i64 = MINUTE;
/// Por quanto tempo uma medida fica fina antes de virar uma de um minuto, e depois uma de uma hora.
const KEEP_RAW: i64 = 2 * HOUR;
const KEEP_MINUTES: i64 = 49 * HOUR;

/// O que passou em uma janela. São totais: a taxa sai na leitura, e juntar janelas é somar.
#[derive(Debug, Clone, Copy, Default)]
pub struct Window {
    pub read: f64,
    pub delivered: f64,
    pub rejected: f64,
    pub read_bytes: f64,
    pub written_bytes: f64,
    pub lag_seconds: Option<f64>,
}

const ADD: &str = "ON CONFLICT (pipeline_id, width, at) DO UPDATE SET read = samples.read + excluded.read, \
     delivered = samples.delivered + excluded.delivered, rejected = samples.rejected + excluded.rejected, \
     read_bytes = samples.read_bytes + excluded.read_bytes, \
     written_bytes = samples.written_bytes + excluded.written_bytes, \
     lag_seconds = COALESCE(excluded.lag_seconds, samples.lag_seconds)";

pub async fn add_sample(connection: &mut AnyConnection, pipeline: &str, window: &Window) -> Result<()> {
    let at = up(now_ms(), RAW);
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO samples (pipeline_id, width, at, read, delivered, rejected, read_bytes, written_bytes, lag_seconds)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) {ADD}"
    )))
    .bind(pipeline)
    .bind(RAW)
    .bind(at)
    .bind(window.read)
    .bind(window.delivered)
    .bind(window.rejected)
    .bind(window.read_bytes)
    .bind(window.written_bytes)
    .bind(window.lag_seconds)
    .execute(connection)
    .await
    .map_err(db_error)?;
    Ok(())
}

/// O fim da janela em que `at` cai.
fn up(at: i64, width: i64) -> i64 {
    (at + width - 1).div_euclid(width) * width
}

/// Os períodos da tela e a largura de cada ponto. Nenhum passa de 300 pontos.
pub fn range(name: &str) -> Option<(i64, i64)> {
    Some(match name {
        "15m" => (15 * MINUTE, RAW),
        "1h" => (HOUR, 15 * SECOND),
        "6h" => (6 * HOUR, 2 * MINUTE),
        "24h" => (24 * HOUR, 5 * MINUTE),
        "7d" => (7 * 24 * HOUR, HOUR),
        "30d" => (30 * 24 * HOUR, 3 * HOUR),
        _ => return None,
    })
}

/// A vazão de um pipeline, ou a soma de todos. Uma janela sem medida é zero: nada passou nela.
pub async fn samples(db: &Db, pipeline: Option<&str>, span: i64, bucket: i64) -> Result<Vec<Sample>> {
    let now = now_ms();
    let last = up(now, bucket);
    let first = last - span + bucket;
    let sql = format!(
        "SELECT ((at + $1 - 1) / $1) * $1 AS bucket, SUM(read) AS read, SUM(delivered) AS delivered,
                SUM(rejected) AS rejected, SUM(read_bytes) AS read_bytes, SUM(written_bytes) AS written_bytes,
                MAX(lag_seconds) AS lag_seconds
         FROM samples WHERE at > $2 {} GROUP BY 1",
        if pipeline.is_some() { "AND pipeline_id = $3" } else { "" }
    );
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(bucket).bind(first - bucket);
    if let Some(id) = pipeline {
        query = query.bind(id.to_owned());
    }
    let mut found = std::collections::HashMap::new();
    for r in query.fetch_all(db.read()).await.map_err(db_error)? {
        let window = Window {
            read: r.real("read")?,
            delivered: r.real("delivered")?,
            rejected: r.real("rejected")?,
            read_bytes: r.real("read_bytes")?,
            written_bytes: r.real("written_bytes")?,
            lag_seconds: r.opt_real("lag_seconds")?,
        };
        found.insert(r.int("bucket")?, window);
    }
    // O último atraso medido e até quando ele vale: um pipeline quieto não o repete a cada janela.
    let mut lag: (Option<f64>, i64) = (None, 0);
    Ok((0..span / bucket)
        .map(|i| {
            let at = first + i * bucket;
            let mut w = found.get(&at).copied().unwrap_or_default();
            if w.lag_seconds.is_some() {
                lag = (w.lag_seconds, at + QUIET + RAW);
            } else if at < lag.1 {
                w.lag_seconds = lag.0;
            }
            // A última janela ainda não acabou. A taxa dela vale pelo tempo que passou.
            let width = if at > now { (now - (at - bucket)).max(RAW) } else { bucket };
            let rate = |total: f64| total * SECOND as f64 / width as f64;
            Sample {
                at: time(at.min(now)),
                read: rate(w.read),
                delivered: rate(w.delivered),
                rejected: rate(w.rejected),
                read_bytes: rate(w.read_bytes),
                written_bytes: rate(w.written_bytes),
                lag_seconds: w.lag_seconds,
            }
        })
        .collect())
}

/// Quantos registros todos os pipelines entregaram desde `since`.
pub async fn delivered_since(db: &Db, since: DateTime<Utc>) -> Result<u64> {
    let row =
        sqlx::query("SELECT CAST(COALESCE(SUM(delivered), 0) AS DOUBLE PRECISION) AS n FROM samples WHERE at > $1")
            .bind(since.timestamp_millis())
            .fetch_one(db.read())
            .await
            .map_err(db_error)?;
    Ok(row.real("n")?.max(0.0) as u64)
}

/// Junta medidas velhas em janelas maiores. Cada passo cobre um trecho curto, em uma transação: uma queda no meio não
/// conta nada duas vezes.
pub async fn compact_samples(db: &Db) -> Result<()> {
    let now = now_ms();
    for (from, to, keep, step) in [(RAW, MINUTE, KEEP_RAW, HOUR), (MINUTE, HOUR, KEEP_MINUTES, 24 * HOUR)] {
        let limit = (now - keep).div_euclid(to) * to;
        loop {
            let row = sqlx::query("SELECT MIN(at) AS at FROM samples WHERE width = $1 AND at <= $2")
                .bind(from)
                .bind(limit)
                .fetch_one(db.read())
                .await
                .map_err(db_error)?;
            let Some(oldest) = row.opt_int("at")? else { break };
            let end = (up(oldest, to) + step).min(limit);
            let mut tx = db.begin().await?;
            // Duas réplicas que somam o mesmo trecho ao mesmo tempo contam tudo duas vezes.
            db.serialize(&mut tx, Lock::Samples).await?;
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO samples (pipeline_id, width, at, read, delivered, rejected, read_bytes, written_bytes, \
                                      lag_seconds)
                 SELECT pipeline_id, $1, ((at + $1 - 1) / $1) * $1, SUM(read), SUM(delivered), SUM(rejected),
                        SUM(read_bytes), SUM(written_bytes), MAX(lag_seconds)
                 FROM samples WHERE width = $2 AND at <= $3 GROUP BY 1, 2, 3 {ADD}"
            )))
            .bind(to)
            .bind(from)
            .bind(end)
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
            sqlx::query("DELETE FROM samples WHERE width = $1 AND at <= $2")
                .bind(from)
                .bind(end)
                .execute(&mut *tx)
                .await
                .map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
        }
    }
    Ok(())
}

/// O que a limpeza apaga, com a condição de cada tabela. `$1` é a hora de corte.
const EXPIRED: &[(&str, &str, &str)] = &[
    ("events", "id", "at < $1"),
    ("logs", "id", "at < $1"),
    // A última de cada pipeline fica: ela diz quando a próxima verificação automática vence.
    (
        "verifications",
        "id",
        "ended_at < $1 AND EXISTS (SELECT 1 FROM verifications n WHERE n.pipeline_id = verifications.pipeline_id
           AND (n.started_at > verifications.started_at
                OR (n.started_at = verifications.started_at AND n.id > verifications.id)))",
    ),
    ("dead_letters", "id", "decided_at < $1 AND state IN ('resent', 'discarded', 'superseded')"),
];

/// Apaga mil linhas por vez, para nenhuma escrita esperar muito.
async fn expire(db: &Db, table: &str, key: &str, condition: &str, cutoff: i64) -> Result<()> {
    let text = format!("DELETE FROM {table} WHERE {key} IN (SELECT {key} FROM {table} WHERE {condition} LIMIT 1000)");
    loop {
        let done = sqlx::query(sqlx::AssertSqlSafe(text.clone())).bind(cutoff).execute(db.write()).await;
        if done.map_err(db_error)?.rows_affected() == 0 {
            return Ok(());
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// Apaga o histórico mais velho que `days` e a auditoria mais velha que `audit_days`.
pub async fn sweep(db: &Db, days: u32, audit_days: u32) -> Result<()> {
    let before = |days: u32| (Utc::now() - TimeDelta::days(i64::from(days.max(1)))).timestamp_millis();
    let cutoff = before(days);
    for (table, key, condition) in EXPIRED {
        expire(db, table, key, condition, cutoff).await?;
    }
    expire(db, "audit", "id", "at < $1", before(audit_days)).await?;
    sqlx::query("DELETE FROM samples WHERE width = $1 AND at < $2")
        .bind(HOUR)
        .bind(cutoff)
        .execute(db.write())
        .await
        .map_err(db_error)?;
    // As 50 últimas cargas ficam, mesmo velhas.
    sqlx::query(
        "DELETE FROM loads WHERE ended_at < $1
         AND number <= (SELECT MAX(l.number) FROM loads l WHERE l.pipeline_id = loads.pipeline_id) - 50",
    )
    .bind(cutoff)
    .execute(db.write())
    .await
    .map_err(db_error)?;
    // A posse de uma verificação só serve enquanto ela está aberta. A de um pipeline fica, porque o epoch não volta.
    sqlx::query(
        "DELETE FROM leases WHERE name LIKE 'verification:%'
         AND NOT EXISTS (SELECT 1 FROM verifications v WHERE v.ended_at IS NULL AND 'verification:' || v.id = leases.name)",
    )
    .execute(db.write())
    .await
    .map_err(db_error)?;
    sqlx::query("DELETE FROM sessions WHERE expires_at < $1")
        .bind(now_ms())
        .execute(db.write())
        .await
        .map_err(db_error)?;
    Ok(())
}
