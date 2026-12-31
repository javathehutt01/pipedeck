//! Pipelines, a situação deles, as cargas, a fila de erros e as verificações.
//!
//! A situação que a tela vê junta o que o worker gravou com o que só o banco sabe: a posse, a última carga, a fila de
//! erros e o próximo horário. [`present`] faz a junção em um lugar só.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use pipedeck_core::{
    Commit, Error, Result,
    api::{DeadLetterPage, LiveStatus, ReasonCount},
    model::{
        ConnectorBrief, DeadLetter, DeadLetterState, Load, LoadState, LoadTrigger, Phase, Pipeline, PipelineSpec,
        PipelineStatus, Rates, RecordPair, StreamVerification, SyncMode, Totals, Verification, VerificationState,
        VerificationSummary, Want,
    },
};
use sqlx::{AnyConnection, any::AnyRow};

use super::{
    PAGE,
    compat::{self, Columns},
    connectors::Saved,
    connectors::name_key,
    page,
};
use crate::db::{Db, Get, clean, db_error, is_duplicate, now_ms, to_json, word};

/// Um pipeline com o que a API não mostra.
pub struct Row {
    pub pipeline: Pipeline,
    pub deleting: bool,
    /// Um worker tem a posse agora.
    pub owned: bool,
    /// Um worker já abriu a origem. Antes disso, não há nada para limpar nela.
    pub ran: bool,
    /// Esta versão não entende o pipeline. Ele não roda, e a situação mostra este erro.
    pub unreadable: Option<Error>,
}

const PIPELINE: &str = "SELECT p.id, p.slug, p.name, p.spec, p.mode, p.want, p.revision, p.deleting, p.next_run, p.created_by,
       p.created_at, p.updated_at, s.status, s.applied_revision, a.id AS source_id, a.name AS source_name, a.kind AS source_kind,
       b.id AS destination_id, b.name AS destination_name, b.kind AS destination_kind,
       CASE WHEN l.holder IS NOT NULL AND l.expires_at > {now} THEN 1 ELSE 0 END AS owned, w.name AS worker,
       (SELECT COUNT(*) FROM workers k WHERE k.draining = 0 AND k.heartbeat_at > {now} - 10000) AS workers,
       (SELECT COUNT(*) FROM dead_letters d WHERE d.pipeline_id = p.id AND d.visible = 1
          AND d.state IN ('waiting', 'resending')) AS dead_letters,
       o.number, o.cause, o.state AS load_state, o.started_at, o.ended_at, o.read, o.delivered, o.rejected, o.removed,
       o.message, o.can_confirm, v.id AS verification_id, v.state AS verification_state, v.missing, v.extra,
       COALESCE(v.ended_at, v.started_at) AS verification_at
     FROM pipelines p
     JOIN statuses s ON s.pipeline_id = p.id
     JOIN connectors a ON a.id = p.source_id
     JOIN connectors b ON b.id = p.destination_id
     LEFT JOIN leases l ON l.name = 'pipeline:' || p.id
     LEFT JOIN workers w ON w.id = l.holder
     LEFT JOIN loads o ON o.pipeline_id = p.id
       AND o.number = (SELECT MAX(m.number) FROM loads m WHERE m.pipeline_id = p.id)
     LEFT JOIN verifications v ON v.id =
       (SELECT x.id FROM verifications x WHERE x.pipeline_id = p.id ORDER BY x.started_at DESC, x.id DESC LIMIT 1) ";

fn load(r: &AnyRow, state: &str) -> Result<Load> {
    Ok(Load {
        number: r.int("number")?,
        trigger: r.word("cause")?,
        started_at: r.opt_time("started_at")?,
        ended_at: r.opt_time("ended_at")?,
        state: r.word(state)?,
        read: r.uint("read")?,
        delivered: r.uint("delivered")?,
        rejected: r.uint("rejected")?,
        removed: r.opt_int("removed")?.map(|n| u64::try_from(n).unwrap_or(0)),
        message: r.text("message")?,
        can_confirm: r.int("can_confirm")? != 0,
    })
}

fn row(r: &AnyRow) -> Result<Row> {
    let brief = |id: &str, name: &str, kind: &str| {
        Ok::<_, Error>(ConnectorBrief { id: r.text(id)?, name: r.text(name)?, kind: r.text(kind)? })
    };
    let (spec, mut unreadable) = spec(r, "source_id", "destination_id")?;
    // Uma palavra que outra versão gravou nas colunas também não derruba a lista.
    let mut strange = |what: Error| _ = unreadable.get_or_insert(what);
    let want: Want = r.word("want").inspect_err(|e| strange(e.clone())).unwrap_or_default();
    let deleting = r.int("deleting")? != 0;
    let owned = r.int("owned")? != 0;
    let mut status = compat::read_status(&r.text("status")?);
    let last = r.opt_int("number")?.map(|_| load(r, "load_state")).transpose();
    status.load = last.inspect_err(|e| strange(e.clone())).unwrap_or_default();
    status.dead_letters = r.uint("dead_letters")?;
    status.next_run = if want == Want::Running { r.opt_time("next_run")? } else { None };
    status.worker = r.opt_text("worker")?.filter(|_| owned);
    status.last_verification = match r.opt_text("verification_id")? {
        None => None,
        Some(id) => Some(VerificationSummary {
            id,
            state: r.word("verification_state").unwrap_or(VerificationState::Failed),
            missing: r.uint("missing")?,
            extra: r.uint("extra")?,
            at: r.time("verification_at")?,
        }),
    };
    present(&mut status, want, deleting, owned, r.int("workers")? > 0);
    if let Some(e) = unreadable.as_ref().filter(|_| !owned && !deleting) {
        (status.phase, status.message, status.error) = (Phase::Failed, e.message.clone(), Some(e.kind));
        status.fix = e.fix.clone();
        (status.retry_at, status.next_run) = (None, None);
    }
    Ok(Row {
        pipeline: Pipeline {
            id: r.text("id")?,
            slug: r.text("slug")?,
            spec,
            want,
            deleting,
            revision: r.int("revision")?,
            source: brief("source_id", "source_name", "source_kind")?,
            destination: brief("destination_id", "destination_name", "destination_kind")?,
            status,
            created_at: r.time("created_at")?,
            updated_at: r.time("updated_at")?,
            created_by: r.text("created_by")?,
        },
        deleting,
        owned,
        ran: r.int("applied_revision")? > 0,
        unreadable,
    })
}

/// A especificação de uma linha com as colunas `name`, `spec` e `mode`, e o que esta versão não entende nela.
fn spec(r: &AnyRow, source: &str, destination: &str) -> Result<(PipelineSpec, Option<Error>)> {
    let (name, source_id, destination_id) = (r.text("name")?, r.text(source)?, r.text(destination)?);
    let columns = || Columns { name, source_id, destination_id, mode: r.word("mode").ok() };
    Ok(compat::read_spec(&r.text("spec")?, columns))
}

/// Ajusta a situação gravada ao que vale agora. O worker grava o que ele faz; quem diz se ele ainda manda é a posse.
pub fn present(status: &mut PipelineStatus, want: Want, deleting: bool, owned: bool, workers: bool) {
    fn say(status: &mut PipelineStatus, phase: Phase, message: &str) {
        status.phase = phase;
        status.message = message.into();
        status.error = None;
        status.fix = None;
        status.retry_at = None;
    }
    let pending = status.load.as_ref().is_some_and(|l| l.state == LoadState::Running);
    match (want, status.phase) {
        _ if deleting => {
            // A limpeza da origem grava a própria mensagem quando algo a impede.
            if status.phase != Phase::Stopping || status.message.is_empty() {
                say(status, Phase::Stopping, "Para e limpa a origem antes de sumir.");
            }
        }
        (Want::Stopped, Phase::Stopped | Phase::Failed) => {}
        (Want::Stopped, _) if owned => say(status, Phase::Stopping, "Termina a entrega em andamento e para."),
        (Want::Stopped, _) => say(status, Phase::Stopped, "Parado a pedido. A posição está guardada."),
        (Want::Running, Phase::Failed) => {}
        (Want::Running, Phase::Idle) if !pending => {}
        (Want::Running, _) if owned => {}
        (Want::Running, _) => {
            if workers {
                say(status, Phase::Queued, "Espera um worker com vaga.");
            } else {
                say(status, Phase::Queued, "Nenhum worker está em execução.");
                status.fix = Some("Inicie um processo com pipedeck worker.".into());
            }
        }
    }
    if !owned {
        status.rates = Rates::default();
        if !matches!(status.phase, Phase::Failed) {
            status.parts = Default::default();
        }
    }
}

pub fn live(p: &Pipeline) -> LiveStatus {
    LiveStatus {
        id: p.id.clone(),
        revision: p.revision,
        want: p.want,
        phase: p.status.phase,
        message: p.status.message.clone(),
        rates: p.status.rates,
        lag: p.status.lag,
        delivered: p.status.totals.delivered,
        dead_letters: p.status.dead_letters,
    }
}

pub async fn list(db: &Db) -> Result<Vec<Row>> {
    let text = db.sql(&format!("{PIPELINE} ORDER BY p.name_key"));
    sqlx::query(text).fetch_all(db.read()).await.map_err(db_error)?.iter().map(row).collect()
}

pub async fn find(db: &Db, connection: &mut AnyConnection, id: &str) -> Result<Row> {
    let text = db.sql(&format!("{PIPELINE} WHERE p.id = $1"));
    let found = sqlx::query(text).bind(id).fetch_optional(connection).await.map_err(db_error)?;
    row(&found.ok_or_else(|| Error::not_found("Este pipeline não existe."))?)
}

pub async fn get(db: &Db, id: &str) -> Result<Row> {
    find(db, &mut *db.read().acquire().await.map_err(db_error)?, id).await
}

/// O apelido de um pipeline: as letras do nome e um final ao acaso. O destino guarda a posição com este nome, e um
/// pipeline novo com o nome de um antigo não pode herdar a posição dele.
pub fn new_slug(name: &str) -> String {
    let mut slug = String::new();
    for c in name.to_lowercase().chars() {
        let c = match c {
            'á' | 'à' | 'â' | 'ã' | 'ä' => 'a',
            'é' | 'è' | 'ê' | 'ë' => 'e',
            'í' | 'ì' | 'î' | 'ï' => 'i',
            'ó' | 'ò' | 'ô' | 'õ' | 'ö' => 'o',
            'ú' | 'ù' | 'û' | 'ü' => 'u',
            'ç' => 'c',
            'ñ' => 'n',
            c => c,
        };
        if c.is_ascii_alphanumeric() {
            slug.push(c);
        } else if !slug.is_empty() && !slug.ends_with('-') {
            slug.push('-');
        }
        if slug.len() == 32 {
            break;
        }
    }
    const LETTERS: &[u8; 36] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    let tail: String = (0..6).map(|_| LETTERS[rand::random_range(0..LETTERS.len())] as char).collect();
    let base = slug.trim_matches('-');
    if base.is_empty() { format!("p-{tail}") } else { format!("{base}-{tail}") }
}

/// Um pipeline novo, ainda sem gravar.
pub struct NewPipeline<'a> {
    pub id: &'a str,
    pub slug: &'a str,
    pub spec: &'a PipelineSpec,
    pub want: Want,
    pub next_run: Option<DateTime<Utc>>,
    pub created_by: &'a str,
}

pub async fn insert(connection: &mut AnyConnection, p: &NewPipeline<'_>) -> Result<Saved> {
    let now = now_ms();
    let done = sqlx::query(
        "INSERT INTO pipelines (id, slug, name, name_key, spec, mode, verify_hours, want, revision, source_id,
                                destination_id, deleting, next_run, created_by, created_at, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 1, $9, $10, 0, $11, $12, $13, $13)",
    )
    .bind(p.id)
    .bind(p.slug)
    .bind(p.spec.name.as_str())
    .bind(name_key(&p.spec.name))
    .bind(to_json(p.spec)?)
    .bind(word(&p.spec.sync.mode))
    .bind(i64::from(p.spec.verify_every_hours))
    .bind(word(&p.want))
    .bind(p.spec.source_id.as_str())
    .bind(p.spec.destination_id.as_str())
    .bind(p.next_run.map(|t| t.timestamp_millis()))
    .bind(p.created_by)
    .bind(now)
    .execute(&mut *connection)
    .await;
    match done {
        Err(e) if is_duplicate(&e) => return Ok(Saved::NameTaken),
        other => other.map_err(db_error)?,
    };
    let status = PipelineStatus { message: "Ainda não começou.".into(), ..PipelineStatus::default() };
    sqlx::query(
        "INSERT INTO statuses (pipeline_id, phase, status, applied_revision, changed_at) VALUES ($1, $2, $3, 0, $4)",
    )
    .bind(p.id)
    .bind(word(&status.phase))
    .bind(to_json(&status)?)
    .bind(now)
    .execute(connection)
    .await
    .map_err(db_error)?;
    Ok(Saved::Done)
}

/// Grava a especificação nova. A revisão sobe. Um horário que já venceu fica: a carga dele ainda não abriu.
pub async fn update(
    connection: &mut AnyConnection,
    id: &str,
    spec: &PipelineSpec,
    next_run: Option<DateTime<Utc>>,
) -> Result<Saved> {
    let done = sqlx::query(
        "UPDATE pipelines SET name = $2, name_key = $3, spec = $4, mode = $5, verify_hours = $6, source_id = $7,
                destination_id = $8, revision = revision + 1, updated_at = $10,
                next_run = CASE WHEN CAST($9 AS BIGINT) IS NOT NULL AND mode = 'batch' AND next_run <= $10
                                THEN next_run ELSE $9 END
         WHERE id = $1",
    )
    .bind(id)
    .bind(spec.name.as_str())
    .bind(name_key(&spec.name))
    .bind(to_json(spec)?)
    .bind(word(&spec.sync.mode))
    .bind(i64::from(spec.verify_every_hours))
    .bind(spec.source_id.as_str())
    .bind(spec.destination_id.as_str())
    .bind(next_run.map(|t| t.timestamp_millis()))
    .bind(now_ms())
    .execute(connection)
    .await;
    match done {
        Ok(_) => Ok(Saved::Done),
        Err(e) if is_duplicate(&e) => Ok(Saved::NameTaken),
        Err(e) => Err(db_error(e)),
    }
}

pub async fn set_want(
    connection: &mut AnyConnection,
    id: &str,
    want: Want,
    next_run: Option<DateTime<Utc>>,
) -> Result<()> {
    sqlx::query("UPDATE pipelines SET want = $2, next_run = $3, updated_at = $4 WHERE id = $1")
        .bind(id)
        .bind(word(&want))
        .bind(next_run.map(|t| t.timestamp_millis()))
        .bind(now_ms())
        .execute(connection)
        .await
        .map_err(db_error)?;
    Ok(())
}

/// O horário que venceu e que a agenda ainda não atendeu.
pub async fn overdue(connection: &mut AnyConnection, id: &str) -> Result<Option<DateTime<Utc>>> {
    let row = sqlx::query("SELECT next_run FROM pipelines WHERE id = $1 AND next_run <= $2")
        .bind(id)
        .bind(now_ms())
        .fetch_optional(connection)
        .await
        .map_err(db_error)?;
    Ok(row.map(|r| r.opt_time("next_run")).transpose()?.flatten())
}

pub async fn mark_deleting(connection: &mut AnyConnection, id: &str) -> Result<()> {
    sqlx::query("UPDATE pipelines SET deleting = 1, want = 'stopped', next_run = NULL, updated_at = $2 WHERE id = $1")
        .bind(id)
        .bind(now_ms())
        .execute(connection)
        .await
        .map_err(db_error)?;
    Ok(())
}

pub async fn delete(connection: &mut AnyConnection, id: &str) -> Result<()> {
    for text in [
        "DELETE FROM pipelines WHERE id = $1",
        "DELETE FROM logs WHERE pipeline_id = $1",
        "DELETE FROM leases WHERE name = 'pipeline:' || $1",
    ] {
        sqlx::query(text).bind(id).execute(&mut *connection).await.map_err(db_error)?;
    }
    Ok(())
}

/// Grava a situação como ela é. Quem chama já conferiu a posse na mesma transação, ou sabe que ninguém a tem.
pub async fn save_status(
    connection: &mut AnyConnection,
    id: &str,
    status: &PipelineStatus,
    applied_revision: Option<i64>,
) -> Result<()> {
    sqlx::query(
        "UPDATE statuses SET phase = $2, status = $3, changed_at = $4,
                applied_revision = COALESCE($5, applied_revision) WHERE pipeline_id = $1",
    )
    .bind(id)
    .bind(word(&status.phase))
    .bind(clean(&to_json(status)?))
    .bind(now_ms())
    .bind(applied_revision)
    .execute(connection)
    .await
    .map_err(db_error)?;
    Ok(())
}

/// Tranca a situação até o fim da transação. Quem grava uma falha e quem conserta a causa dela passam por aqui, e um dos
/// dois sempre vê o que o outro fez.
pub async fn lock_status(connection: &mut AnyConnection, id: &str) -> Result<()> {
    sqlx::query("UPDATE statuses SET phase = phase WHERE pipeline_id = $1")
        .bind(id)
        .execute(connection)
        .await
        .map_err(db_error)?;
    Ok(())
}

pub async fn stored_status(connection: &mut AnyConnection, id: &str) -> Result<PipelineStatus> {
    let row = sqlx::query("SELECT status FROM statuses WHERE pipeline_id = $1").bind(id).fetch_one(connection).await;
    Ok(compat::read_status(&row.map_err(db_error)?.text("status")?))
}

/// Tira o erro e as tentativas antigas, para o supervisor tentar de novo agora.
pub async fn retry_now(connection: &mut AnyConnection, id: &str) -> Result<()> {
    let mut status = stored_status(connection, id).await?;
    status.phase = Phase::Queued;
    status.message = "Espera um worker com vaga.".into();
    (status.error, status.fix, status.retry_at, status.attempts) = (None, None, None, 0);
    status.since = Some(Utc::now());
    save_status(connection, id, &status, None).await
}

/// Os pipelines cuja situação pode ter mudado desde `since`.
pub async fn changed(db: &Db, since: i64) -> Result<Vec<LiveStatus>> {
    let text = db.sql(&format!("{PIPELINE} WHERE s.changed_at >= $1 OR p.updated_at >= $1"));
    let rows = sqlx::query(text).bind(since).fetch_all(db.read()).await.map_err(db_error)?;
    rows.iter().map(|r| row(r).map(|r| live(&r.pipeline))).collect()
}

// ---------------------------------------------------------------- registros recentes

pub async fn save_records(connection: &mut AnyConnection, id: &str, records: &[&RecordPair]) -> Result<()> {
    sqlx::query(
        "INSERT INTO recent_records (pipeline_id, records, at) VALUES ($1, $2, $3)
         ON CONFLICT (pipeline_id) DO UPDATE SET records = excluded.records, at = excluded.at",
    )
    .bind(id)
    .bind(to_json(&records)?)
    .bind(now_ms())
    .execute(connection)
    .await
    .map_err(db_error)?;
    Ok(())
}

pub async fn records(db: &Db, id: &str) -> Result<Vec<RecordPair>> {
    let row = sqlx::query("SELECT records FROM recent_records WHERE pipeline_id = $1")
        .bind(id)
        .fetch_optional(db.read())
        .await
        .map_err(db_error)?;
    row.map_or_else(|| Ok(Vec::new()), |r| r.json("records"))
}

// ---------------------------------------------------------------- cargas

const LOAD: &str = "SELECT number, cause, state, started_at, ended_at, read, delivered, rejected, removed, message, \
     can_confirm FROM loads ";

pub async fn loads(db: &Db, id: &str) -> Result<Vec<Load>> {
    sqlx::query(sqlx::AssertSqlSafe(format!("{LOAD} WHERE pipeline_id = $1 ORDER BY number DESC LIMIT 50")))
        .bind(id)
        .fetch_all(db.read())
        .await
        .map_err(db_error)?
        .iter()
        .map(|r| load(r, "state"))
        .collect()
}

pub async fn last_load(connection: &mut AnyConnection, id: &str) -> Result<Option<Load>> {
    sqlx::query(sqlx::AssertSqlSafe(format!("{LOAD} WHERE pipeline_id = $1 ORDER BY number DESC LIMIT 1")))
        .bind(id)
        .fetch_optional(connection)
        .await
        .map_err(db_error)?
        .map(|r| load(&r, "state"))
        .transpose()
}

/// Pede uma carga. Ela começa quando um worker a pega. O número só cresce.
pub async fn open_load(
    connection: &mut AnyConnection,
    id: &str,
    trigger: LoadTrigger,
    confirm_sweep: bool,
) -> Result<i64> {
    let row = sqlx::query(
        "INSERT INTO loads (pipeline_id, number, cause, state, created_at, read, delivered, rejected, message,
                            confirm_sweep)
         SELECT $1, COALESCE(MAX(number), 0) + 1, $2, 'running', $3, 0, 0, 0, '', $4 FROM loads WHERE pipeline_id = $1
         RETURNING number",
    )
    .bind(id)
    .bind(word(&trigger))
    .bind(now_ms())
    .bind(i64::from(confirm_sweep))
    .fetch_one(connection)
    .await
    .map_err(db_error)?;
    row.int("number")
}

/// Abre de novo uma carga que falhou, com as contas, a configuração e a confirmação que ela já tinha.
pub async fn reopen_load(connection: &mut AnyConnection, id: &str, number: i64) -> Result<bool> {
    let done = sqlx::query(
        "UPDATE loads SET state = 'running', ended_at = NULL, removed = NULL, message = '', can_confirm = 0
         WHERE pipeline_id = $1 AND number = $2 AND state = 'failed'",
    )
    .bind(id)
    .bind(number)
    .execute(connection)
    .await
    .map_err(db_error)?;
    Ok(done.rows_affected() > 0)
}

/// Fecha a carga aberta, se há uma. Devolve se fechou.
pub async fn close_load(
    connection: &mut AnyConnection,
    id: &str,
    state: LoadState,
    removed: Option<u64>,
    message: &str,
) -> Result<bool> {
    let Some(open) = open_load_of(connection, id).await? else { return Ok(false) };
    end_load(connection, id, open.number, state, removed, message, false).await
}

/// Fecha uma carga, se ela ainda está aberta. O worker usa o número: a pessoa pode ter aberto outra enquanto a dele
/// terminava.
pub async fn end_load(
    connection: &mut AnyConnection,
    id: &str,
    number: i64,
    state: LoadState,
    removed: Option<u64>,
    message: &str,
    can_confirm: bool,
) -> Result<bool> {
    let done = sqlx::query(
        "UPDATE loads SET state = $3, ended_at = $4, removed = $5, message = $6, can_confirm = $7
         WHERE pipeline_id = $1 AND number = $2 AND ended_at IS NULL",
    )
    .bind(id)
    .bind(number)
    .bind(word(&state))
    .bind(now_ms())
    .bind(removed.map(crate::db::signed))
    .bind(clean(message))
    .bind(i64::from(can_confirm))
    .execute(connection)
    .await
    .map_err(db_error)?;
    Ok(done.rows_affected() > 0)
}

/// A carga aberta, como o worker precisa dela.
#[derive(Debug, Clone)]
pub struct OpenLoad {
    pub number: i64,
    pub confirm_sweep: bool,
    /// As contas do pipeline quando ela começou. Vazio: nenhum worker a pegou ainda.
    pub base: Option<Totals>,
    /// Duas configurações gravaram esta carga. Ver [`begin_load`].
    pub mixed: bool,
}

/// O que fica no lugar da configuração de uma carga que passou por mais de uma. Não volta atrás.
const MIXED: &str = "mixed";

pub async fn open_load_of(connection: &mut AnyConnection, id: &str) -> Result<Option<OpenLoad>> {
    sqlx::query(
        "SELECT number, confirm_sweep, base, written_with FROM loads WHERE pipeline_id = $1 AND ended_at IS NULL",
    )
    .bind(id)
    .fetch_optional(connection)
    .await
    .map_err(db_error)?
    .map(|r| {
        Ok(OpenLoad {
            number: r.int("number")?,
            confirm_sweep: r.int("confirm_sweep")? != 0,
            base: r.opt_text("base")?.map(|t| crate::db::from_json(&t)).transpose()?,
            mixed: r.opt_text("written_with")?.as_deref() == Some(MIXED),
        })
    })
    .transpose()
}

/// Anota o começo da carga e as contas daquele momento. Só a primeira vez vale: depois de uma queda, a carga continua.
///
/// `written_with` resume a configuração desta execução. Verdadeiro: outra configuração já gravou parte da carga, e o
/// destino pode ter linhas sem a marca dela. A limpeza no fim apagaria essas linhas.
pub async fn begin_load(
    connection: &mut AnyConnection,
    id: &str,
    number: i64,
    base: &Totals,
    written_with: &str,
) -> Result<bool> {
    // Uma carga que começou em uma versão sem esta coluna não diz com o que gravou, e conta como misturada.
    sqlx::query(
        "UPDATE loads SET written_with = CASE WHEN base IS NULL THEN $3 ELSE $4 END
         WHERE pipeline_id = $1 AND number = $2 AND COALESCE(written_with, '') <> $3",
    )
    .bind(id)
    .bind(number)
    .bind(written_with)
    .bind(MIXED)
    .execute(&mut *connection)
    .await
    .map_err(db_error)?;
    sqlx::query("UPDATE loads SET started_at = $3, base = $4 WHERE pipeline_id = $1 AND number = $2 AND base IS NULL")
        .bind(id)
        .bind(number)
        .bind(now_ms())
        .bind(to_json(base)?)
        .execute(&mut *connection)
        .await
        .map_err(db_error)?;
    let row = sqlx::query("SELECT written_with FROM loads WHERE pipeline_id = $1 AND number = $2")
        .bind(id)
        .bind(number)
        .fetch_optional(connection)
        .await
        .map_err(db_error)?;
    Ok(row.map(|r| r.opt_text("written_with")).transpose()?.flatten().as_deref() == Some(MIXED))
}

/// A carga de `commit` é de antes de o banco de estado voltar no tempo. A posição sozinha não diz: uma entrega à frente é o
/// normal depois de uma queda.
pub async fn behind(connection: &mut AnyConnection, id: &str, commit: &Commit, known: Option<i64>) -> Result<bool> {
    if known == Some(commit.load) {
        return Ok(false);
    }
    let row = sqlx::query(
        "SELECT number, started_at, ended_at FROM loads WHERE pipeline_id = $1 ORDER BY number DESC LIMIT 1",
    )
    .bind(id)
    .fetch_optional(connection)
    .await
    .map_err(db_error)?;
    let Some(last) = row else { return Ok(false) };
    let number = last.int("number")?;
    let open = last.opt_int("ended_at")?.is_none();
    // Uma entrega desta carga não pode ser mais velha que o começo dela. O começo e a entrega vêm do relógio do worker.
    let older = last.opt_int("started_at")?.is_some_and(|began| commit.at.timestamp_millis() < began);
    Ok(commit.load > number || (open && commit.load == number && older))
}

/// O banco de estado voltou no tempo, e `commit`, que veio do destino, está adiante dele. Ajusta o que depende da posição:
/// o número da carga nunca se repete no destino, e uma carga nova nunca se passa por uma que o destino já tem.
///
/// `known` é a carga da posição que estava gravada.
pub async fn catch_up(connection: &mut AnyConnection, id: &str, commit: &Commit, known: Option<i64>) -> Result<()> {
    let row = sqlx::query("SELECT mode FROM pipelines WHERE id = $1").bind(id).fetch_one(&mut *connection).await;
    let continuous = row.map_err(db_error)?.word::<SyncMode>("mode")? == SyncMode::Continuous;
    let last = last_load(connection, id).await?.map_or(0, |l| l.number);
    match open_load_of(connection, id).await? {
        // A posição gravada já era desta carga, e um contínuo só recarrega quando alguém pede: o destino continua ela.
        Some(open) if continuous && known == Some(open.number) => {
            if commit.load > open.number {
                sqlx::query("UPDATE loads SET number = $3 WHERE pipeline_id = $1 AND number = $2")
                    .bind(id)
                    .bind(open.number)
                    .bind(commit.load)
                    .execute(&mut *connection)
                    .await
                    .map_err(db_error)?;
            }
        }
        // O batch parou no meio desta carga, e o destino está nela.
        Some(open) if known == Some(open.number) && commit.load == open.number => {}
        // Com o mesmo número, o motor acharia que a carga pedida é a que o destino já terminou, e não leria nada.
        Some(open) if commit.load >= open.number => {
            sqlx::query(
                "UPDATE loads SET number = $3, base = NULL, started_at = NULL, written_with = NULL, read = 0,
                        delivered = 0, rejected = 0
                 WHERE pipeline_id = $1 AND number = $2",
            )
            .bind(id)
            .bind(open.number)
            .bind(commit.load + 1)
            .execute(&mut *connection)
            .await
            .map_err(db_error)?;
        }
        Some(_) => {}
        // Um contínuo segue a última carga. Sem a do destino aqui, ele copiaria tudo de novo.
        None if continuous && last < commit.load => {
            sqlx::query(
                "INSERT INTO loads (pipeline_id, number, cause, state, created_at, started_at, base, read, delivered,
                                    rejected, message, confirm_sweep)
                 VALUES ($1, $2, $3, 'running', $4, $4, $5, 0, 0, 0, '', 0)",
            )
            .bind(id)
            .bind(commit.load)
            .bind(word(&LoadTrigger::Start))
            .bind(now_ms())
            .bind(to_json(&commit.totals)?)
            .execute(&mut *connection)
            .await
            .map_err(db_error)?;
        }
        None => {}
    }
    // O destino pode já ter uma versão mais nova destas linhas, e aqui não há como saber. Uma pessoa decide de novo.
    sqlx::query(
        "UPDATE dead_letters SET state = 'waiting', decided_at = NULL, decided_by = NULL
         WHERE pipeline_id = $1 AND state = 'resending'",
    )
    .bind(id)
    .execute(connection)
    .await
    .map_err(db_error)?;
    Ok(())
}

/// Atualiza as contas de uma carga aberta: o que o pipeline somou desde `base`.
pub async fn count_load(
    connection: &mut AnyConnection,
    id: &str,
    number: i64,
    base: &Totals,
    now: &Totals,
) -> Result<()> {
    let since = |a: u64, b: u64| crate::db::signed(a.saturating_sub(b));
    sqlx::query(
        "UPDATE loads SET read = $3, delivered = $4, rejected = $5
         WHERE pipeline_id = $1 AND number = $2 AND ended_at IS NULL",
    )
    .bind(id)
    .bind(number)
    .bind(since(now.read, base.read))
    .bind(since(now.delivered, base.delivered))
    .bind(since(now.rejected, base.rejected))
    .execute(connection)
    .await
    .map_err(db_error)?;
    Ok(())
}

// ---------------------------------------------------------------- agenda

/// Um pipeline com o horário vencido.
pub struct Due {
    pub id: String,
    pub spec: PipelineSpec,
    /// O horário que venceu, como está gravado.
    pub slot: i64,
}

/// O horário de um pipeline que esta versão não entende continua vencido, para a versão certa atender. Ele não pode tomar
/// a vez dos outros, e por isso a consulta não tem limite.
pub async fn due_schedules(db: &Db) -> Result<Vec<Due>> {
    sqlx::query(
        "SELECT id, name, spec, mode, source_id, destination_id, next_run FROM pipelines
         WHERE next_run IS NOT NULL AND next_run <= $1 AND want = 'running' AND deleting = 0 AND mode = 'batch'
         ORDER BY next_run, id",
    )
    .bind(now_ms())
    .fetch_all(db.read())
    .await
    .map_err(db_error)?
    .iter()
    .filter_map(|r| {
        let due = |spec| Ok(Due { id: r.text("id")?, spec, slot: r.int("next_run")? });
        match spec(r, "source_id", "destination_id") {
            Ok((_, Some(_))) => None,
            Ok((spec, None)) => Some(due(spec)),
            Err(e) => Some(Err(e)),
        }
    })
    .collect()
}

/// Troca o próximo horário, se ele ainda é `slot`. Falso: alguém já cuidou deste horário.
pub async fn take_slot(
    connection: &mut AnyConnection,
    id: &str,
    slot: i64,
    next: Option<DateTime<Utc>>,
) -> Result<bool> {
    let done = sqlx::query(
        "UPDATE pipelines SET next_run = $3 WHERE id = $1 AND next_run = $2 AND want = 'running' AND deleting = 0",
    )
    .bind(id)
    .bind(slot)
    .bind(next.map(|t| t.timestamp_millis()))
    .execute(connection)
    .await
    .map_err(db_error)?;
    Ok(done.rows_affected() > 0)
}

/// Uma página dos pipelines que já entregaram algo e passaram do intervalo sem verificação, depois do id `after`.
pub async fn due_verifications(db: &Db, after: &str) -> Result<Vec<String>> {
    sqlx::query(
        "SELECT p.id FROM pipelines p JOIN statuses s ON s.pipeline_id = p.id JOIN commits c ON c.pipeline_id = p.id
         WHERE p.verify_hours > 0 AND p.want = 'running' AND p.deleting = 0 AND s.phase IN ('running', 'idle')
           AND COALESCE((SELECT MAX(v.started_at) FROM verifications v WHERE v.pipeline_id = p.id), p.created_at)
               + p.verify_hours * 3600000 <= $1
           AND p.id > $2
         ORDER BY p.id LIMIT 100",
    )
    .bind(now_ms())
    .bind(after)
    .fetch_all(db.read())
    .await
    .map_err(db_error)?
    .iter()
    .map(|r| r.text("id"))
    .collect()
}

/// Os pipelines que alguém mandou apagar e que nenhum worker executa.
pub async fn deleting(db: &Db) -> Result<Vec<Row>> {
    let text = db.sql(&format!(
        "{PIPELINE} WHERE p.deleting = 1 AND (l.holder IS NULL OR l.expires_at <= {{now}}) ORDER BY p.updated_at"
    ));
    sqlx::query(text).fetch_all(db.read()).await.map_err(db_error)?.iter().map(row).collect()
}

// ---------------------------------------------------------------- fila de erros

fn dead_letter(r: &AnyRow, content: bool) -> Result<DeadLetter> {
    Ok(DeadLetter {
        id: r.text("id")?,
        stream: r.text("stream")?,
        op: r.word("op")?,
        record: if content { Some(r.json("record")?) } else { None },
        reason: r.text("reason")?,
        rejected_by: r.word("rejected_by")?,
        step_id: r.opt_text("step_id")?,
        state: r.word("state")?,
        origin: r.text("origin")?,
        at: r.time("at")?,
        decided_at: r.opt_time("decided_at")?,
        decided_by: r.opt_text("decided_by")?,
    })
}

/// Uma página da fila de erros. Sem `content`, o registro nem sai do banco.
pub async fn dead_letters(
    db: &Db,
    id: &str,
    state: Option<&str>,
    cursor: Option<&str>,
    content: bool,
) -> Result<DeadLetterPage> {
    let record = if content { "record" } else { "'' AS record" };
    let filter = if state.is_some() { "AND state = $3" } else { "" };
    let mut query = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT id, stream, op, {record}, reason, rejected_by, step_id, state, origin, at, decided_at, decided_by
         FROM dead_letters WHERE pipeline_id = $1 AND visible = 1 AND id < $2 {filter} ORDER BY id DESC LIMIT {}",
        PAGE + 1
    )))
    .bind(id)
    // O maior texto possível para um UUID.
    .bind(cursor.filter(|c| !c.is_empty()).unwrap_or("g").to_owned());
    if let Some(state) = state {
        query = query.bind(state.to_owned());
    }
    let items = query.fetch_all(db.read()).await.map_err(db_error)?;
    let items = page(items.iter().map(|r| dead_letter(r, content)).collect::<Result<_>>()?, |d| d.id.clone());
    let reasons = sqlx::query(
        "SELECT reason, COUNT(*) AS n FROM dead_letters
         WHERE pipeline_id = $1 AND visible = 1 AND state IN ('waiting', 'resending')
         GROUP BY reason ORDER BY COUNT(*) DESC, reason",
    )
    .bind(id)
    .fetch_all(db.read())
    .await
    .map_err(db_error)?
    .iter()
    .map(|r| Ok(ReasonCount { reason: r.text("reason")?, count: r.uint("n")? }))
    .collect::<Result<Vec<_>>>()?;
    Ok(DeadLetterPage {
        items: items.items,
        next: items.next,
        waiting: reasons.iter().map(|r| r.count).sum(),
        reasons: reasons.into_iter().take(10).collect(),
    })
}

pub async fn dead_letter_by_id(connection: &mut AnyConnection, pipeline: &str, id: &str) -> Result<DeadLetter> {
    let row = sqlx::query(
        "SELECT id, stream, op, record, reason, rejected_by, step_id, state, origin, at, decided_at, decided_by
         FROM dead_letters WHERE pipeline_id = $1 AND id = $2 AND visible = 1",
    )
    .bind(pipeline)
    .bind(id)
    .fetch_optional(connection)
    .await
    .map_err(db_error)?;
    dead_letter(&row.ok_or_else(|| Error::not_found("Este registro não está na fila de erros."))?, true)
}

/// O que uma decisão mudou na fila de erros.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Decided {
    /// Os que a pessoa escolheu.
    pub chosen: u64,
    /// Os mais antigos da mesma linha que foram junto, porque só eles têm o valor de uma coluna.
    pub along: u64,
}

/// Quais dos que esperam uma decisão muda.
#[derive(Debug, Clone, Copy)]
pub enum Which<'a> {
    Ids(&'a [String]),
    All,
    /// Todos até este, que é o mais novo que a pessoa viu.
    Until(&'a str),
}

/// Muda os que esperam. Só quem espera pode mudar: um reenvio que já está com o worker não volta atrás.
pub async fn decide(
    connection: &mut AnyConnection,
    pipeline: &str,
    which: Which<'_>,
    state: &str,
    actor: &str,
) -> Result<Decided> {
    let ids = match which {
        Which::Ids(ids) => ids,
        Which::All => {
            let done = sqlx::query(DECIDE).bind(pipeline).bind(state).bind(now_ms()).bind(actor);
            let done = done.execute(connection).await.map_err(db_error)?;
            return Ok(Decided { chosen: done.rows_affected(), along: 0 });
        }
        Which::Until(newest) => {
            // O id vem do relógio do worker, e outro worker pode ter o relógio atrasado. O número da entrega não volta
            // atrás: um registro que chegou depois não entra na decisão, mesmo com um id menor.
            let until = format!(
                "{DECIDE} AND id <= $5 AND seq <= (SELECT s.seq FROM dead_letters s WHERE s.pipeline_id = $1 AND s.id = $5)"
            );
            let done = sqlx::query(sqlx::AssertSqlSafe(until)).bind(pipeline).bind(state).bind(now_ms()).bind(actor);
            let done = done.bind(newest).execute(connection).await.map_err(db_error)?;
            return Ok(Decided { chosen: done.rows_affected(), along: 0 });
        }
    };
    let mut done = Decided { chosen: decide_each(connection, pipeline, ids, state, actor).await?, along: 0 };
    if state == word(&DeadLetterState::Resending) {
        for ids in ids.chunks(500) {
            let older = lacking(connection, pipeline, DeadLetterState::Waiting, Side::Newer, ids).await?;
            let older = older.into_iter().map(|(_, older)| older).collect::<Vec<_>>();
            done.along += decide_each(connection, pipeline, &older, state, actor).await?;
        }
    }
    Ok(done)
}

const DECIDE: &str = "UPDATE dead_letters SET state = $2, decided_at = $3, decided_by = $4
     WHERE pipeline_id = $1 AND visible = 1 AND state = 'waiting'";

async fn decide_each(
    connection: &mut AnyConnection,
    pipeline: &str,
    ids: &[String],
    state: &str,
    actor: &str,
) -> Result<u64> {
    let mut changed = 0;
    for id in ids {
        changed += sqlx::query(sqlx::AssertSqlSafe(format!("{DECIDE} AND id = $5")))
            .bind(pipeline)
            .bind(state)
            .bind(now_ms())
            .bind(actor)
            .bind(id.as_str())
            .execute(&mut *connection)
            .await
            .map_err(db_error)?
            .rows_affected();
    }
    Ok(changed)
}

/// De que lado do par estão os ids que [`lacking`] recebe.
#[derive(Clone, Copy)]
pub enum Side {
    Newer,
    Older,
}

/// Os pares (mais novo, mais antigo) da mesma linha em que só o mais antigo tem uma coluna. O mais novo espera um reenvio,
/// e o mais antigo está em `older`. A origem pode mandar uma mudança sem uma coluna grande que
/// não mudou. Reenviar só essa mudança superaria o mais antigo da mesma chave, que pode ser o único com o valor da coluna.
/// O reenvio sai na ordem das entregas, e por isso o mais novo ainda vence.
pub async fn lacking(
    connection: &mut AnyConnection,
    pipeline: &str,
    older: DeadLetterState,
    side: Side,
    ids: &[String],
) -> Result<Vec<(String, String)>> {
    let list = (3..ids.len() + 3).map(|n| format!("${n}")).collect::<Vec<_>>().join(", ");
    let given = match side {
        Side::Newer => "n",
        Side::Older => "o",
    };
    let mut query = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT n.id AS newer_id, o.id AS older_id, n.record AS newer, o.record AS older FROM dead_letters n JOIN dead_letters o
           ON o.pipeline_id = n.pipeline_id AND o.stream = n.stream AND o.key_hash = n.key_hash
              AND (o.seq < n.seq OR (o.seq = n.seq AND o.id < n.id))
         WHERE n.pipeline_id = $1 AND n.state = 'resending' AND n.op <> 'delete'
           AND n.visible = 1 AND o.visible = 1 AND o.state = $2 AND {given}.id IN ({list})"
    )))
    .bind(pipeline)
    .bind(word(&older));
    for id in ids {
        query = query.bind(id.as_str());
    }
    let mut found = Vec::new();
    for r in query.fetch_all(connection).await.map_err(db_error)? {
        let (newer, older): (serde_json::Value, serde_json::Value) = (r.json("newer")?, r.json("older")?);
        let (Some(newer), Some(older)) = (newer.as_object(), older.as_object()) else { continue };
        if older.keys().any(|column| !newer.contains_key(column)) {
            found.push((r.text("newer_id")?, r.text("older_id")?));
        }
    }
    Ok(found)
}

pub async fn fix_record(connection: &mut AnyConnection, id: &str, record: &serde_json::Value) -> Result<()> {
    sqlx::query("UPDATE dead_letters SET record = $2 WHERE id = $1 AND state = 'waiting'")
        .bind(id)
        .bind(to_json(record)?)
        .execute(connection)
        .await
        .map_err(db_error)?;
    Ok(())
}

// ---------------------------------------------------------------- verificações

fn verification(r: &AnyRow) -> Result<Verification> {
    Ok(Verification {
        id: r.text("id")?,
        state: r.word("state")?,
        started_at: r.time("started_at")?,
        ended_at: r.opt_time("ended_at")?,
        started_by: r.text("started_by")?,
        streams: r.json("streams")?,
        message: r.text("message")?,
    })
}

pub async fn verifications(db: &Db, pipeline: &str) -> Result<Vec<Verification>> {
    sqlx::query(
        "SELECT id, state, started_at, ended_at, started_by, streams, message FROM verifications
         WHERE pipeline_id = $1 ORDER BY started_at DESC, id DESC LIMIT 50",
    )
    .bind(pipeline)
    .fetch_all(db.read())
    .await
    .map_err(db_error)?
    .iter()
    .map(verification)
    .collect()
}

/// Pede uma verificação. Devolve falso quando uma já está em andamento.
pub async fn open_verification(connection: &mut AnyConnection, pipeline: &str, actor: &str) -> Result<bool> {
    let done = sqlx::query(
        "INSERT INTO verifications (id, pipeline_id, state, started_at, started_by, streams, missing, extra, message)
         VALUES ($1, $2, 'running', $3, $4, '[]', 0, 0, '')
         ON CONFLICT (pipeline_id) WHERE ended_at IS NULL DO NOTHING",
    )
    .bind(uuid::Uuid::now_v7().to_string())
    .bind(pipeline)
    .bind(now_ms())
    .bind(actor)
    .execute(connection)
    .await
    .map_err(db_error)?;
    Ok(done.rows_affected() > 0)
}

/// Verificações pedidas que ninguém executa agora, como `(id, pipeline)`.
pub async fn open_verifications(db: &Db) -> Result<Vec<(String, String)>> {
    sqlx::query(db.sql(
        "SELECT v.id, v.pipeline_id FROM verifications v LEFT JOIN leases l ON l.name = 'verification:' || v.id
         WHERE v.ended_at IS NULL AND (l.holder IS NULL OR l.expires_at <= {now}) ORDER BY v.started_at LIMIT 20",
    ))
    .fetch_all(db.read())
    .await
    .map_err(db_error)?
    .iter()
    .map(|r| Ok((r.text("id")?, r.text("pipeline_id")?)))
    .collect()
}

pub async fn close_verification(
    connection: &mut AnyConnection,
    id: &str,
    state: VerificationState,
    streams: &[StreamVerification],
    message: &str,
) -> Result<()> {
    let sum = |f: fn(&StreamVerification) -> u64| crate::db::signed(streams.iter().map(f).sum());
    sqlx::query(
        "UPDATE verifications SET state = $2, ended_at = $3, streams = $4, missing = $5, extra = $6, message = $7
         WHERE id = $1 AND ended_at IS NULL",
    )
    .bind(id)
    .bind(word(&state))
    .bind(now_ms())
    .bind(clean(&to_json(&streams)?))
    .bind(sum(|s| s.missing))
    .bind(sum(|s| s.extra))
    .bind(clean(message))
    .execute(connection)
    .await
    .map_err(db_error)?;
    Ok(())
}

// ---------------------------------------------------------------- limpezas

/// Uma origem que o pipeline deixou de usar e que ainda pode ter algo dele, como um slot.
#[derive(Debug, Clone)]
pub struct Cleanup {
    pub id: i64,
    pub pipeline_id: String,
    pub slug: String,
    pub connector_id: String,
    pub attempts: i64,
}

/// Anota que a origem `connector` ficou para trás. Um batch não deixa nada nela, e quem nunca rodou também não: uma
/// limpeza sem motivo prenderia um conector que não responde mais.
pub async fn add_cleanup(
    connection: &mut AnyConnection,
    pipeline: &Pipeline,
    connector: &str,
    revision: i64,
) -> Result<()> {
    if pipeline.spec.sync.mode == SyncMode::Batch {
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO cleanups (pipeline_id, slug, connector_id, revision, attempts, next_at, message)
         SELECT $1, $2, $3, $4, 0, $5, '' FROM statuses WHERE pipeline_id = $1 AND applied_revision > 0",
    )
    .bind(pipeline.id.as_str())
    .bind(pipeline.slug.as_str())
    .bind(connector)
    .bind(revision)
    .bind(now_ms())
    .execute(connection)
    .await
    .map_err(db_error)?;
    Ok(())
}

/// Tira da fila as limpezas de um pipeline e devolve os conectores delas, da mais antiga para a mais nova.
pub async fn drop_cleanups(connection: &mut AnyConnection, pipeline: &str) -> Result<Vec<String>> {
    let rows = sqlx::query("SELECT connector_id FROM cleanups WHERE pipeline_id = $1 ORDER BY id")
        .bind(pipeline)
        .fetch_all(&mut *connection)
        .await
        .map_err(db_error)?;
    sqlx::query("DELETE FROM cleanups WHERE pipeline_id = $1")
        .bind(pipeline)
        .execute(connection)
        .await
        .map_err(db_error)?;
    rows.iter().map(|r| r.text("connector_id")).collect()
}

/// Tira da fila as limpezas que esperam o conector e devolve de quem elas eram, como `(id, apelido)`.
pub async fn drop_cleanups_at(connection: &mut AnyConnection, connector: &str) -> Result<Vec<(String, String)>> {
    let rows = sqlx::query("SELECT DISTINCT pipeline_id, slug FROM cleanups WHERE connector_id = $1 ORDER BY slug")
        .bind(connector)
        .fetch_all(&mut *connection)
        .await
        .map_err(db_error)?;
    sqlx::query("DELETE FROM cleanups WHERE connector_id = $1")
        .bind(connector)
        .execute(connection)
        .await
        .map_err(db_error)?;
    rows.iter().map(|r| Ok((r.text("pipeline_id")?, r.text("slug")?))).collect()
}

pub async fn has_cleanup(connection: &mut AnyConnection, pipeline: &str) -> Result<bool> {
    let row = sqlx::query("SELECT COUNT(*) AS n FROM cleanups WHERE pipeline_id = $1")
        .bind(pipeline)
        .fetch_one(connection)
        .await
        .map_err(db_error)?;
    Ok(row.int("n")? > 0)
}

/// As limpezas que já podem rodar: ninguém executa o pipeline, ou o worker já está em uma revisão que não usa a origem.
pub async fn due_cleanups(db: &Db) -> Result<Vec<Cleanup>> {
    sqlx::query(db.sql(
        "SELECT c.id, c.pipeline_id, c.slug, c.connector_id, c.attempts FROM cleanups c
         LEFT JOIN statuses s ON s.pipeline_id = c.pipeline_id
         LEFT JOIN leases l ON l.name = 'pipeline:' || c.pipeline_id
         WHERE c.next_at <= $1 AND (l.holder IS NULL OR l.expires_at <= {now} OR s.applied_revision >= c.revision)
         ORDER BY c.id LIMIT 20",
    ))
    .bind(now_ms())
    .fetch_all(db.read())
    .await
    .map_err(db_error)?
    .iter()
    .map(|r| {
        Ok(Cleanup {
            id: r.int("id")?,
            pipeline_id: r.text("pipeline_id")?,
            slug: r.text("slug")?,
            connector_id: r.text("connector_id")?,
            attempts: r.int("attempts")?,
        })
    })
    .collect()
}

pub async fn finish_cleanup(connection: &mut AnyConnection, id: i64) -> Result<()> {
    sqlx::query("DELETE FROM cleanups WHERE id = $1").bind(id).execute(connection).await.map_err(db_error)?;
    Ok(())
}

pub async fn postpone_cleanup(connection: &mut AnyConnection, id: i64, next_at: i64, message: &str) -> Result<()> {
    sqlx::query("UPDATE cleanups SET attempts = attempts + 1, next_at = $2, message = $3 WHERE id = $1")
        .bind(id)
        .bind(next_at)
        .bind(clean(message))
        .execute(connection)
        .await
        .map_err(db_error)?;
    Ok(())
}

// ---------------------------------------------------------------- distribuição

/// Os pipelines que deveriam rodar e não têm dono, na ordem em que foram pedidos.
pub async fn waiting(db: &Db) -> Result<Vec<String>> {
    sqlx::query(db.sql(
        "SELECT p.id, p.name, p.spec, p.mode, p.source_id, p.destination_id
         FROM pipelines p JOIN statuses s ON s.pipeline_id = p.id
         LEFT JOIN leases l ON l.name = 'pipeline:' || p.id
         WHERE p.want = 'running' AND p.deleting = 0 AND s.phase <> 'failed'
           AND (l.holder IS NULL OR l.expires_at <= {now})
           AND (p.mode = 'continuous'
                OR EXISTS (SELECT 1 FROM loads o WHERE o.pipeline_id = p.id AND o.ended_at IS NULL))
         ORDER BY p.updated_at, p.id",
    ))
    .fetch_all(db.read())
    .await
    .map_err(db_error)?
    .iter()
    // Quem não entende o pipeline o deixa para um worker da versão certa.
    .filter_map(|r| match spec(r, "source_id", "destination_id") {
        Ok((_, Some(_))) => None,
        Ok((_, None)) => Some(r.text("id")),
        Err(e) => Some(Err(e)),
    })
    .collect()
}

/// O que a pessoa quer agora de um pipeline que este worker executa.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Desired {
    pub stop: bool,
    pub revision: i64,
    /// Sobe quando a entrada ou a saída muda.
    pub connectors: (i64, i64),
    /// A carga aberta.
    pub load: Option<i64>,
}

const DESIRED: &str = "SELECT p.id, p.revision, p.want, p.deleting, a.config_revision AS source,
       b.config_revision AS destination,
       (SELECT o.number FROM loads o WHERE o.pipeline_id = p.id AND o.ended_at IS NULL) AS load_number
     FROM pipelines p JOIN connectors a ON a.id = p.source_id JOIN connectors b ON b.id = p.destination_id ";

fn wanted(r: &AnyRow) -> Result<Desired> {
    Ok(Desired {
        stop: r.word::<Want>("want")? == Want::Stopped || r.int("deleting")? != 0,
        revision: r.int("revision")?,
        connectors: (r.int("source")?, r.int("destination")?),
        load: r.opt_int("load_number")?,
    })
}

pub async fn desired(db: &Db, holder: &str) -> Result<Vec<(String, Desired)>> {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "{DESIRED} JOIN leases l ON l.name = 'pipeline:' || p.id WHERE l.holder = $1"
    )))
    .bind(holder)
    .fetch_all(db.read())
    .await
    .map_err(db_error)?
    .iter()
    .map(|r| Ok((r.text("id")?, wanted(r)?)))
    .collect()
}

/// Os pipelines com um reenvio pedido que o motor ainda não respondeu.
pub async fn resending(db: &Db) -> Result<HashSet<String>> {
    let rows = sqlx::query("SELECT DISTINCT pipeline_id FROM dead_letters WHERE state = 'resending'")
        .fetch_all(db.read())
        .await
        .map_err(db_error)?;
    rows.iter().map(|r| r.text("pipeline_id")).collect()
}

/// O mesmo, de um pipeline só e na transação que vai gravar.
pub async fn desired_of(connection: &mut AnyConnection, id: &str) -> Result<Option<Desired>> {
    sqlx::query(sqlx::AssertSqlSafe(format!("{DESIRED} WHERE p.id = $1")))
        .bind(id)
        .fetch_optional(connection)
        .await
        .map_err(db_error)?
        .map(|r| wanted(&r))
        .transpose()
}

/// Outros pipelines que gravam no mesmo conector de saída, com a especificação deles.
pub async fn writing_to(connection: &mut AnyConnection, except: Option<&str>) -> Result<Vec<(String, PipelineSpec)>> {
    sqlx::query("SELECT id, name, spec, mode, source_id, destination_id FROM pipelines WHERE id <> $1 AND deleting = 0")
        .bind(except.unwrap_or_default())
        .fetch_all(connection)
        .await
        .map_err(db_error)?
        .iter()
        .map(|r| Ok((r.text("id")?, spec(r, "source_id", "destination_id")?.0)))
        .collect()
}

/// Uma carga aberta muda de verdade a leitura de um pipeline em `batch`, ou recomeça a de um contínuo.
pub fn needs_load(spec: &PipelineSpec, last: Option<&Load>) -> bool {
    match (spec.sync.mode, last) {
        (SyncMode::Continuous, None) => true,
        (SyncMode::Continuous, Some(_)) => false,
        (SyncMode::Batch, None) => !spec.sync.wait_first,
        (SyncMode::Batch, Some(l)) => matches!(l.state, LoadState::Failed | LoadState::Cancelled),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seen(phase: Phase, want: Want, owned: bool, load: Option<LoadState>) -> Phase {
        let mut status = PipelineStatus {
            phase,
            load: load.map(|state| Load { state, ..Load::default() }),
            ..PipelineStatus::default()
        };
        present(&mut status, want, false, owned, true);
        status.phase
    }

    #[test]
    fn a_situacao_segue_a_posse() {
        // O worker caiu: a última situação dele não vale mais.
        assert_eq!(seen(Phase::Running, Want::Running, false, None), Phase::Queued);
        assert_eq!(seen(Phase::Running, Want::Running, true, None), Phase::Running);
        assert_eq!(seen(Phase::Running, Want::Stopped, true, None), Phase::Stopping);
        assert_eq!(seen(Phase::Running, Want::Stopped, false, None), Phase::Stopped);
        assert_eq!(seen(Phase::Failed, Want::Running, false, None), Phase::Failed);
        assert_eq!(seen(Phase::Idle, Want::Running, false, Some(LoadState::Done)), Phase::Idle);
        assert_eq!(seen(Phase::Idle, Want::Running, false, Some(LoadState::Running)), Phase::Queued);
    }

    #[test]
    fn o_apelido_vale_para_um_slot_e_nao_se_repete() {
        let slug = new_slug("Pedidos → São João (2ª via) com um nome comprido demais");
        assert!(slug.len() <= 40 && slug.starts_with("pedidos-sao-joao-2"), "{slug}");
        assert!(slug.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-'));
        assert_ne!(new_slug("Pedidos"), new_slug("Pedidos"));
        assert!(new_slug("日本").starts_with("p-"));
    }
}
