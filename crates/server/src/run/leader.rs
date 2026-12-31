//! O trabalho de uma réplica só: agenda, verificações automáticas, limpezas e retenção.
//!
//! Quem comanda tem a posse [`lease::LEADER`]. A agenda confere a posse e o horário na mesma transação que abre a carga,
//! e por isso duas réplicas que se acham no comando ao mesmo tempo ainda abrem uma carga só.

use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use chrono::Utc;
use futures::{StreamExt, stream};
use pipedeck_core::{
    Error, ErrorKind, Result,
    driver::PipelineKey,
    model::{Level, LoadTrigger, Phase, SyncMode},
};
use tokio_util::sync::CancellationToken;

use crate::{
    App, checks,
    db::{Db, db_error, now_ms},
    lease::{self, Holdings, Keeper, Lease},
    schedule,
    store::{
        connectors,
        history::{self, NewEvent},
        pipelines::{self as store, Cleanup, Due, Row},
        settings, workers,
    },
};

/// Quanto a origem tem para apagar o que é de um pipeline.
const TEARDOWN: Duration = Duration::from_secs(30);
/// A maior espera entre duas tentativas de limpar uma origem.
const CLEANUP_MAX: Duration = Duration::from_secs(600);

/// De quanto em quanto tempo procurar verificações automáticas vencidas. O intervalo delas é de horas.
const VERIFY_EVERY: Duration = Duration::from_secs(30);

/// Tenta comandar até o processo parar.
pub async fn run(app: Arc<App>, stop: CancellationToken) -> Result<()> {
    let holder = format!("server:{}", uuid::Uuid::now_v7());
    let holdings = Holdings::default();
    let timings = app.options.timings;
    let nothing: lease::Beat = Box::new(|_: &Db| Box::pin(async { Ok(()) }));
    let keeper = Keeper::start(&app.db, &holder, holdings.clone(), timings.lease, timings.renew, nothing)?;
    let mut tick = tokio::time::interval(timings.poll);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            () = stop.cancelled() => break,
            _ = tick.tick() => {}
        }
        let lease = match holdings.claim(&app.db, lease::LEADER, &holder, timings.lease).await {
            Ok(Some(lease)) => lease,
            Ok(None) => continue,
            Err(e) => {
                tracing::warn!(error = %e, "não foi possível disputar o comando");
                continue;
            }
        };
        tracing::info!("esta réplica comanda a agenda");
        let leader = Leader { app: app.clone(), holder: holder.clone(), holdings: holdings.clone(), lease };
        tokio::select! {
            () = stop.cancelled() => {}
            () = leader.lease.lost() => tracing::warn!("esta réplica perdeu o comando da agenda"),
            ((), (), ()) = async { tokio::join!(leader.schedules(), leader.cleanups(), leader.upkeep()) } => {}
        }
        if stop.is_cancelled() {
            leader.lease.release(&app.db).await;
            break;
        }
    }
    keeper.stop().await;
    Ok(())
}

struct Leader {
    app: Arc<App>,
    holder: String,
    holdings: Holdings,
    lease: Lease,
}

fn report(what: &str, result: Result<()>) {
    if let Err(e) = result {
        tracing::warn!(error = %e, "{what}");
    }
}

impl Leader {
    async fn schedules(&self) {
        let mut tick = tokio::time::interval(self.app.options.timings.poll);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut verify_at = Instant::now();
        loop {
            tick.tick().await;
            match store::due_schedules(&self.app.db).await {
                Ok(due) => {
                    for due in due {
                        report("a agenda não conseguiu abrir uma carga", self.open(&due).await);
                    }
                }
                Err(e) => tracing::warn!(error = %e, "não foi possível ler a agenda"),
            }
            if verify_at <= Instant::now() {
                report("não foi possível pedir uma verificação", self.verifications().await);
                verify_at = Instant::now() + VERIFY_EVERY;
            }
        }
    }

    /// Abre a carga de um horário vencido. Horários perdidos viram uma carga só.
    async fn open(&self, due: &Due) -> Result<()> {
        let db = &self.app.db;
        let (next, problem) = match schedule::next_run(&due.spec, Utc::now(), true) {
            Ok(next) => (next, None),
            Err(e) => (None, Some(e.message)),
        };
        let mut tx = db.begin().await?;
        lease::fence(db, &mut tx, &self.lease.name, self.lease.epoch).await?;
        lease::hold(db, &mut tx, &lease::pipeline(&due.id)).await?;
        if !store::take_slot(&mut tx, &due.id, due.slot, next).await? {
            return Ok(());
        }
        let event = if store::open_load_of(&mut tx, &due.id).await?.is_some() {
            Some(NewEvent::new(Level::Warning, "A carga anterior ainda não terminou. O Pipedeck pulou este horário."))
        } else {
            store::open_load(&mut tx, &due.id, LoadTrigger::Schedule, false).await?;
            // A carga anterior pode ter falhado. O horário novo é uma nova chance.
            store::retry_now(&mut tx, &due.id).await?;
            None
        };
        let problem = problem.map(|p| NewEvent::new(Level::Error, format!("O agendamento parou: {p}")));
        for event in event.into_iter().chain(problem) {
            history::add_event(&mut tx, &event.pipeline(&due.id, &due.spec.name)).await?;
        }
        tx.commit().await.map_err(db_error)
    }

    async fn verifications(&self) -> Result<()> {
        // Os que não podem ser verificados continuam vencidos. Sem as páginas, eles tomariam a vez dos outros.
        let mut after = String::new();
        loop {
            let ids = store::due_verifications(&self.app.db, &after).await?;
            let Some(last) = ids.last() else { return Ok(()) };
            after.clone_from(last);
            for id in ids {
                let row = match store::get(&self.app.db, &id).await {
                    // Alguém apagou o pipeline agora há pouco.
                    Err(e) if e.kind == ErrorKind::NotFound => continue,
                    other => other?,
                };
                if row.unreadable.is_some() || checks::cannot_verify(&self.app.drivers, &row.pipeline).is_some() {
                    continue;
                }
                let mut tx = self.app.db.begin().await?;
                lease::fence(&self.app.db, &mut tx, &self.lease.name, self.lease.epoch).await?;
                store::open_verification(&mut tx, &id, "Pipedeck").await?;
                tx.commit().await.map_err(db_error)?;
            }
        }
    }

    async fn cleanups(&self) {
        let mut tick = tokio::time::interval(self.app.options.timings.poll);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // As tentativas de apagar cada pipeline e quando tentar de novo.
        let mut tries: HashMap<String, (u32, Instant)> = HashMap::new();
        loop {
            tick.tick().await;
            match store::deleting(&self.app.db).await {
                Ok(rows) => {
                    tries.retain(|id, _| rows.iter().any(|r| r.pipeline.id == *id));
                    let now = Instant::now();
                    let due = rows.into_iter().filter(|r| tries.get(&r.pipeline.id).is_none_or(|(_, at)| *at <= now));
                    let due: Vec<(Row, bool)> =
                        due.map(|r| (!tries.contains_key(&r.pipeline.id), r)).map(|(first, r)| (r, first)).collect();
                    let results: Vec<(String, Result<()>)> = stream::iter(due)
                        .map(|(row, first)| async move {
                            let result = self.delete(&row, first).await;
                            (row.pipeline.id, result)
                        })
                        .buffer_unordered(4)
                        .collect()
                        .await;
                    for (id, result) in results {
                        if let Err(e) = result {
                            let n = tries.get(&id).map_or(1, |(n, _)| n + 1);
                            tracing::warn!(pipeline_id = %id, error = %e, "o pipeline ainda não pôde ser apagado");
                            tries.insert(id, (n, Instant::now() + self.wait(n)));
                        }
                    }
                }
                Err(e) => tracing::warn!(error = %e, "não foi possível ler o que apagar"),
            }
            match store::due_cleanups(&self.app.db).await {
                Ok(due) => {
                    stream::iter(due)
                        .for_each_concurrent(4, |c| async move {
                            report("não foi possível gravar uma limpeza", self.clean(&c).await);
                        })
                        .await;
                }
                Err(e) => tracing::warn!(error = %e, "não foi possível ler as limpezas"),
            }
        }
    }

    fn wait(&self, tries: u32) -> Duration {
        self.app.options.timings.backoff.saturating_mul(1 << tries.min(12)).min(CLEANUP_MAX)
    }

    async fn teardown(&self, connector: &str, id: &str, slug: &str) -> Result<()> {
        let ready = {
            let mut connection = self.app.db.read().acquire().await.map_err(db_error)?;
            connectors::ready(&mut connection, &self.app.vault, connector).await?
        };
        let driver = self.app.drivers.driver(&ready.connector.kind)?;
        let key = PipelineKey { id: id.to_owned(), slug: slug.to_owned() };
        tokio::time::timeout(TEARDOWN, driver.teardown(&ready.config, &key))
            .await
            .unwrap_or_else(|_| Err(Error::unavailable("A origem não respondeu a tempo.")))
    }

    /// Limpa a origem e apaga o pipeline. A posse impede que um worker volte a criar o que esta limpeza apagou.
    async fn delete(&self, row: &Row, first: bool) -> Result<()> {
        let (db, p) = (&self.app.db, &row.pipeline);
        let name = lease::pipeline(&p.id);
        let Some(lease) = self.holdings.claim(db, &name, &self.holder, self.app.options.timings.lease).await? else {
            return Ok(());
        };
        // Um batch não deixa nada na origem. Um que já foi contínuo tem a própria limpeza na fila.
        // Um pipeline que nunca abriu a origem também não deixa nada, e a origem dele pode nem existir.
        let cleaned = if p.spec.sync.mode == SyncMode::Batch || !row.ran {
            Ok(())
        } else {
            tokio::select! {
                result = self.teardown(&p.source.id, &p.id, &p.slug) => result,
                () = lease.lost() => Err(Error::unavailable("O Pipedeck perdeu a vez de limpar a origem.")),
            }
        };
        let saved = async {
            let mut tx = db.begin().await?;
            lease::fence(db, &mut tx, &lease.name, lease.epoch).await?;
            match &cleaned {
                Ok(()) => {
                    store::delete(&mut tx, &p.id).await?;
                    let event = NewEvent::new(Level::Info, "O pipeline foi apagado, e a origem está limpa.");
                    history::add_event(&mut tx, &event.pipeline(&p.id, &p.spec.name)).await?;
                }
                Err(e) => {
                    let mut status = store::stored_status(&mut tx, &p.id).await?;
                    status.phase = Phase::Stopping;
                    status.message = format!("A origem ainda não foi limpa: {}", e.message);
                    status.fix =
                        Some("Confira se a origem responde. O Pipedeck tenta de novo sozinho até conseguir.".into());
                    status.error = Some(e.kind);
                    store::save_status(&mut tx, &p.id, &status, None).await?;
                    if first {
                        let event = NewEvent::new(Level::Warning, status.message);
                        history::add_event(&mut tx, &event.pipeline(&p.id, &p.spec.name)).await?;
                    }
                }
            }
            tx.commit().await.map_err(db_error)
        };
        let saved = saved.await;
        lease.release(db).await;
        saved.and(cleaned)
    }

    /// Limpa uma origem que um pipeline deixou de usar.
    async fn clean(&self, c: &Cleanup) -> Result<()> {
        let result = self.teardown(&c.connector_id, &c.pipeline_id, &c.slug).await;
        let mut tx = self.app.db.begin().await?;
        lease::fence(&self.app.db, &mut tx, &self.lease.name, self.lease.epoch).await?;
        match result {
            Ok(()) => store::finish_cleanup(&mut tx, c.id).await?,
            Err(e) => {
                tracing::warn!(pipeline_id = %c.pipeline_id, error = %e, "a origem antiga ainda não foi limpa");
                let tries = u32::try_from(c.attempts).unwrap_or(u32::MAX).saturating_add(1);
                let wait = i64::try_from(self.wait(tries).as_millis()).unwrap_or(i64::MAX);
                store::postpone_cleanup(&mut tx, c.id, now_ms().saturating_add(wait), &e.message).await?;
                if c.attempts == 0 {
                    let connector = connectors::find(&mut tx, &c.connector_id).await?;
                    let event = NewEvent::new(
                        Level::Warning,
                        format!(
                            "O Pipedeck ainda não limpou a origem que um pipeline deixou de usar: {} Ele tenta de novo sozinho.",
                            e.message
                        ),
                    );
                    history::add_event(&mut tx, &event.connector(&connector.id, &connector.name)).await?;
                }
            }
        }
        tx.commit().await.map_err(db_error)
    }

    /// Junta as medidas antigas e apaga o que passou da retenção.
    async fn upkeep(&self) {
        let mut tick = tokio::time::interval(Duration::from_secs(60));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut minutes = (0..10u32).cycle();
        loop {
            tick.tick().await;
            let db = &self.app.db;
            report("não foi possível juntar as medidas", history::compact_samples(db).await);
            if minutes.next() != Some(0) {
                continue;
            }
            let swept = async {
                let mut connection = db.read().acquire().await.map_err(db_error)?;
                let settings = settings::load(&mut connection).await?;
                drop(connection);
                history::sweep(db, settings.retention_days, settings.audit_days).await
            };
            report("não foi possível apagar o que passou da retenção", swept.await);
            report("não foi possível esquecer workers antigos", workers::forget_lost(db).await);
        }
    }
}
