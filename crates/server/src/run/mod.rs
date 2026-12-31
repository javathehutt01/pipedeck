//! O supervisor: quem executa o quê, e o que fazer quando algo falha.
//!
//! * [`worker`] pega pipelines sem dono e executa cada um em [`runner`].
//! * [`leader`] cuida da agenda, das verificações automáticas e das limpezas. Só uma réplica comanda por vez.
//!
//! As funções daqui mudam o que a pessoa quer. Elas rodam dentro da transação da API, e um worker percebe em até 1 s.

pub mod leader;
pub mod runner;
pub mod worker;

use std::sync::Arc;

use chrono::Utc;
use futures::future::BoxFuture;
use pipedeck_core::{
    Config, Result,
    api::{ForcedDelete, SourceLeftovers},
    driver::PipelineKey,
    model::{
        Connector, LoadState, LoadTrigger, Phase, PipelineSpec, PipelineStatus, Reference, StreamVerification,
        SyncMode, Want,
    },
};
use pipedeck_engine::{RunEnd, RunReport, RunRequest, VerifyRequest};
use sqlx::AnyConnection;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::{
    Drivers,
    db::{Db, Tx},
    schedule,
    store::{
        connectors,
        pipelines::{self as store, Row},
    },
};

type Run =
    dyn Fn(RunRequest, watch::Sender<RunReport>, CancellationToken) -> BoxFuture<'static, Result<RunEnd>> + Send + Sync;
type Verify =
    dyn Fn(VerifyRequest, CancellationToken) -> BoxFuture<'static, Result<Vec<StreamVerification>>> + Send + Sync;

/// O motor, visto do supervisor. Os testes do supervisor trocam este por um que falha quando eles pedem.
#[derive(Clone)]
pub struct Engine {
    pub run: Arc<Run>,
    pub verify: Arc<Verify>,
}

/// O motor de verdade.
pub fn engine() -> Engine {
    Engine {
        run: Arc::new(|request, report, cancel| Box::pin(pipedeck_engine::run(request, report, cancel))),
        verify: Arc::new(|request, cancel| Box::pin(pipedeck_engine::verify(request, cancel))),
    }
}

/// Um `batch` sem carga aberta espera o horário ou um pedido.
pub(crate) fn idle_message(spec: &PipelineSpec) -> String {
    let text = spec.sync.schedule.as_deref().filter(|e| !e.trim().is_empty());
    match text.map(|e| schedule::Schedule::parse(e, spec.sync.timezone.as_deref())) {
        Some(Ok(schedule)) => format!("Espera a próxima carga. {}.", schedule.text()),
        _ => "Espera alguém pedir uma carga.".into(),
    }
}

/// Deixa o pipeline pronto para um worker pegar e tira a falha antiga.
pub async fn start(tx: &mut Tx, id: &str, spec: &PipelineSpec) -> Result<()> {
    let last = store::last_load(tx, id).await?;
    let mut open = last.as_ref().is_some_and(|l| l.state == LoadState::Running);
    if !open && store::needs_load(spec, last.as_ref()) {
        let trigger = if last.is_none() { LoadTrigger::Start } else { LoadTrigger::Person };
        store::open_load(tx, id, trigger, false).await?;
        open = true;
    }
    if !open
        && spec.sync.mode == SyncMode::Continuous
        && let Some(failed) = last.as_ref().filter(|l| l.state == LoadState::Failed)
    {
        // A posição parecia perdida, e a pessoa pode ter consertado o endereço. O motor continua a mesma carga, e sem ela
        // aberta ninguém saberia como a cópia e a limpeza terminaram.
        open = store::reopen_load(tx, id, failed.number).await?;
    }
    store::retry_now(tx, id).await?;
    if spec.sync.mode == SyncMode::Batch && !open {
        idle(tx, id, spec).await?;
    }
    let mut next = schedule::next_run(spec, Utc::now(), open)?;
    if next.is_some() && !open {
        // O horário venceu, e a agenda ainda não abriu a carga dele.
        next = store::overdue(tx, id).await?.or(next);
    }
    store::set_want(tx, id, Want::Running, next).await
}

async fn idle(connection: &mut AnyConnection, id: &str, spec: &PipelineSpec) -> Result<()> {
    let mut status = store::stored_status(connection, id).await?;
    status.phase = Phase::Idle;
    status.message = idle_message(spec);
    store::save_status(connection, id, &status, None).await
}

/// Para. Um `batch` abandona a carga; um contínuo continua de onde parou quando voltar.
pub async fn stop(tx: &mut Tx, id: &str, spec: &PipelineSpec, owned: bool) -> Result<()> {
    if spec.sync.mode == SyncMode::Batch {
        store::close_load(tx, id, LoadState::Cancelled, None, "Alguém parou o pipeline.").await?;
    }
    store::set_want(tx, id, Want::Stopped, None).await?;
    if !owned {
        let mut status: PipelineStatus = store::stored_status(tx, id).await?;
        stopped(&mut status);
        store::save_status(tx, id, &status, None).await?;
    }
    Ok(())
}

pub(crate) fn stopped(status: &mut PipelineStatus) {
    *status = PipelineStatus {
        phase: Phase::Stopped,
        message: "Parado a pedido. A posição está guardada.".into(),
        since: Some(Utc::now()),
        updated_at: Some(Utc::now()),
        error: None,
        fix: None,
        retry_at: None,
        attempts: 0,
        worker: None,
        parts: Default::default(),
        rates: Default::default(),
        ..std::mem::take(status)
    };
}

/// Depois de uma mudança em um pipeline que deveria rodar. Quem já roda não perde a situação.
pub async fn resume(tx: &mut Tx, id: &str, spec: &PipelineSpec, failed: bool) -> Result<()> {
    let waits = store::open_load_of(tx, id).await?.is_none()
        // Um batch que virou contínuo antes da primeira carga ainda não tem o número dela.
        && (spec.sync.mode == SyncMode::Batch || store::last_load(tx, id).await?.is_none());
    if failed || waits {
        start(tx, id, spec).await?;
    }
    Ok(())
}

/// Depois de um conserto no conector: um pipeline que parou por causa dele tenta de novo.
pub async fn retry_failed(tx: &mut Tx, db: &Db, id: &str) -> Result<()> {
    // O worker pode estar gravando agora a falha que este conserto resolve. A leitura espera por ele.
    store::lock_status(tx, id).await?;
    let row = store::find(db, tx, id).await?;
    if row.unreadable.is_some() {
        return Ok(());
    }
    let p = &row.pipeline;
    if p.want == Want::Running && p.status.phase == Phase::Failed && !row.deleting {
        start(tx, id, &p.spec).await?;
    }
    Ok(())
}

/// Apaga o pipeline sem esperar a origem e devolve o que pode ter ficado nela. Quem chama já trancou a posse: um worker
/// que ainda executa o pipeline perde a posse e não grava mais nada.
pub async fn force_delete(tx: &mut Tx, drivers: &Drivers, row: &Row) -> Result<ForcedDelete> {
    let p = &row.pipeline;
    let key = PipelineKey { id: p.id.clone(), slug: p.slug.clone() };
    let mut sources = Vec::new();
    if row.ran && p.spec.sync.mode == SyncMode::Continuous {
        sources.push(p.spec.source_id.clone());
    }
    for old in store::drop_cleanups(tx, &p.id).await? {
        if !sources.contains(&old) {
            sources.push(old);
        }
    }
    let mut leftovers = Vec::new();
    for id in sources {
        let found = connectors::find(tx, &id).await?;
        // Os segredos não entram: a chave mestra pode ser o que se perdeu.
        let items = drivers.driver(&found.kind)?.leftovers(&Config::from_values(found.config), &key);
        let connector = Reference { id: found.id, name: found.name };
        if !items.is_empty() {
            leftovers.push(SourceLeftovers { connector, items });
        }
    }
    store::delete(tx, &p.id).await?;
    Ok(ForcedDelete { leftovers })
}

/// Desiste das limpezas que prendem um conector e devolve o que pode ter ficado nele. Os pipelines delas já trocaram de
/// origem ou já sumiram, e por isso nada mais apagaria estes itens.
pub async fn force_cleanups(tx: &mut Tx, drivers: &Drivers, connector: &Connector) -> Result<ForcedDelete> {
    let driver = drivers.driver(&connector.kind)?;
    let config = Config::from_values(connector.config.clone());
    let mut items = Vec::new();
    for (id, slug) in store::drop_cleanups_at(tx, &connector.id).await? {
        items.extend(driver.leftovers(&config, &PipelineKey { id, slug }));
    }
    let connector = Reference { id: connector.id.clone(), name: connector.name.clone() };
    let leftovers = if items.is_empty() { Vec::new() } else { vec![SourceLeftovers { connector, items }] };
    Ok(ForcedDelete { leftovers })
}
