//! Catálogo, visão geral, medidas, atividade e a prévia da agenda.

use axum::extract::State;
use chrono::{DateTime, Local, TimeDelta, TimeZone, Utc};
use pipedeck_core::{
    api::{Attention, ConnectorCounts, Overview, PipelineCounts},
    catalog::Catalog,
    model::{
        AccessRole, Connector, ConnectorState, Level, Phase, Pipeline, Rates, Role, SyncMode, VerificationState, Want,
        WorkerState,
    },
};

use super::{ApiError, Caller, Query, Reply, Shared, ok};
use crate::{
    schedule::Schedule,
    store::{accounts, connectors, history, pipelines, workers},
};

pub(super) async fn catalog(State(app): State<Shared>) -> Reply {
    ok(&Catalog {
        drivers: app.drivers.specs(),
        steps: pipedeck_engine::steps(),
        templates: pipedeck_engine::templates(),
        functions: pipedeck_engine::functions(),
    })
}

pub(super) fn range(query: &Query) -> Result<(i64, i64), ApiError> {
    let name = query.get("range").map_or("1h", String::as_str);
    history::range(name).ok_or_else(|| ApiError::field("range", "Use 15m, 1h, 6h, 24h, 7d ou 30d."))
}

pub(super) async fn samples(State(app): State<Shared>, query: Query) -> Reply {
    let (span, bucket) = range(&query)?;
    ok(&history::samples(&app.db, None, span, bucket).await?)
}

pub(super) async fn events(State(app): State<Shared>, query: Query) -> Reply {
    let text = |name: &str| query.get(name).cloned().unwrap_or_default();
    let filter = history::EventFilter {
        cursor: query.get("cursor").cloned(),
        pipeline: text("pipeline"),
        connector: text("connector"),
        level: text("level"),
    };
    ok(&history::events(&app.db, &filter).await?)
}

pub(super) async fn schedule(query: Query) -> Reply {
    let schedule =
        Schedule::parse(query.get("cron").map_or("", String::as_str), query.get("timezone").map(String::as_str))?;
    ok(&schedule.preview(Utc::now(), 5))
}

/// A meia-noite de hoje no relógio do servidor.
fn midnight() -> DateTime<Utc> {
    let today = Local::now().date_naive().and_hms_opt(0, 0, 0).unwrap_or_default();
    Local.from_local_datetime(&today).earliest().map_or_else(|| Utc::now() - TimeDelta::hours(24), |t| t.to_utc())
}

pub(super) async fn overview(State(app): State<Shared>, caller: Caller) -> Reply {
    let db = &app.db;
    let rows = pipelines::list(db).await?;
    let connectors = connectors::list(&mut *db.read().acquire().await?).await?;
    let workers = workers::list(db).await?;
    let online = workers.iter().filter(|w| w.state == WorkerState::Online).count();
    let pending = if caller.who.role == AccessRole::Admin {
        accounts::count_pending(&mut *db.read().acquire().await?).await?
    } else {
        0
    };
    let all: Vec<&Pipeline> = rows.iter().filter(|r| !r.deleting).map(|r| &r.pipeline).collect();
    let mut counts = PipelineCounts { total: size(all.len()), ..PipelineCounts::default() };
    let mut rates = Rates::default();
    for p in &all {
        *match p.status.phase {
            Phase::Copying | Phase::Running => &mut counts.running,
            Phase::Idle => &mut counts.idle,
            Phase::Stopped | Phase::Stopping => &mut counts.stopped,
            Phase::Failed => &mut counts.failed,
            Phase::Queued | Phase::Starting | Phase::Retrying => &mut counts.starting,
        } += 1;
        rates.read += p.status.rates.read;
        rates.delivered += p.status.rates.delivered;
        rates.read_bytes += p.status.rates.read_bytes;
        rates.written_bytes += p.status.rates.written_bytes;
    }
    let side = |role: Role| {
        let of: Vec<&Connector> = connectors.iter().filter(|c| c.role == role).collect();
        ConnectorCounts {
            total: size(of.len()),
            failing: size(of.iter().filter(|c| c.status.state == ConnectorState::Failed).count()),
            unused: size(of.iter().filter(|c| c.pipelines.is_empty()).count()),
        }
    };
    let recent = history::events(db, &history::EventFilter::default()).await?;
    ok(&Overview {
        pipelines: counts,
        sources: side(Role::Source),
        destinations: side(Role::Destination),
        rates,
        delivered_today: history::delivered_since(db, midnight()).await?,
        dead_letters: all.iter().map(|p| p.status.dead_letters).sum(),
        workers_online: size(online),
        attention: attention(&app, &all, &connectors, online, pending),
        recent: recent.items.into_iter().take(20).collect(),
    })
}

fn size(n: usize) -> u32 {
    u32::try_from(n).unwrap_or(u32::MAX)
}

/// O que pede uma ação, do mais grave para o menos.
fn attention(
    app: &Shared,
    pipelines: &[&Pipeline],
    connectors: &[Connector],
    workers: usize,
    pending: i64,
) -> Vec<Attention> {
    let mut list = Vec::new();
    let mut add = |level, title: String, message: String, fix: Option<String>, link: String| {
        list.push(Attention { level, title, message, fix, link });
    };
    let waiting = pipelines.iter().filter(|p| p.status.phase == Phase::Queued).count();
    if workers == 0 && waiting > 0 {
        add(
            Level::Error,
            "Nenhum worker está em execução".into(),
            format!("Pipelines à espera de um worker: {waiting}."),
            Some("Inicie um processo com pipedeck worker.".into()),
            "/workers".into(),
        );
    }
    for p in pipelines {
        let (name, link) = (&p.spec.name, format!("/pipelines/{}", p.id));
        match p.status.phase {
            Phase::Failed => {
                add(
                    Level::Error,
                    format!("{name} parou"),
                    p.status.message.clone(),
                    p.status.fix.clone(),
                    link.clone(),
                );
            }
            Phase::Retrying if p.status.attempts >= 3 => add(
                Level::Warning,
                format!("{name} tenta de novo"),
                p.status.message.clone(),
                p.status.fix.clone(),
                link.clone(),
            ),
            // Um contínuo parado segura o log na origem, e o disco dela pode encher.
            Phase::Stopped
                if p.spec.sync.mode == SyncMode::Continuous
                    && p.want == Want::Stopped
                    && p.status.first_delivery_at.is_some()
                    && p.status.since.is_some_and(|t| Utc::now() - t > TimeDelta::days(1))
                    && app.drivers.get(&p.source.kind).is_ok_and(|(spec, _)| spec.capabilities.cdc) =>
            {
                add(
                    Level::Warning,
                    format!("{name} está parado há mais de um dia"),
                    "A origem guarda o log até ele voltar, e o disco dela pode encher.".into(),
                    Some("Inicie o pipeline ou apague, se ele não serve mais.".into()),
                    link.clone(),
                );
            }
            _ => {}
        }
        if p.status.dead_letters > 0 {
            add(
                Level::Warning,
                format!("{name} tem registros na fila de erros"),
                format!("À espera de uma decisão: {}.", p.status.dead_letters),
                Some("Conserte e reenvie, ou descarte.".into()),
                format!("{link}/errors"),
            );
        }
        if let Some(v) = p.status.last_verification.as_ref().filter(|v| v.state == VerificationState::Mismatch) {
            add(
                Level::Warning,
                format!("{name} tem diferença entre a origem e o destino"),
                format!("Faltam {} e sobram {}.", v.missing, v.extra),
                Some("Veja as chaves na aba Verificação.".into()),
                format!("{link}/verification"),
            );
        }
    }
    for c in connectors.iter().filter(|c| c.status.state == ConnectorState::Failed) {
        add(
            Level::Warning,
            format!("O conector {} falhou no último teste", c.name),
            c.status.message.clone(),
            c.status.checks.iter().find_map(|check| check.fix.clone()),
            format!("/connectors/{}", c.id),
        );
    }
    if pending > 0 {
        add(
            Level::Info,
            "Há pedidos de conta".into(),
            format!("À espera de um admin: {pending}."),
            Some("Aprove ou recuse em Pessoas e perfis.".into()),
            "/users".into(),
        );
    }
    list.sort_by_key(|a| match a.level {
        Level::Error => 0,
        Level::Warning => 1,
        _ => 2,
    });
    list
}
