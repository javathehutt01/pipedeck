//! Os processos que executam pipelines.

use std::{collections::HashMap, time::Duration};

use pipedeck_core::{
    Result,
    model::{Reference, Worker, WorkerState},
};

use crate::db::{Db, Get, db_error};

/// Sem sinal por este tempo, o worker está perdido.
pub const LOST_AFTER: Duration = Duration::from_secs(10);

/// O que um worker diz de si a cada sinal.
#[derive(Debug, Clone)]
pub struct Beat {
    pub id: String,
    pub name: String,
    pub version: String,
    pub draining: bool,
    pub started_at: i64,
    pub cpu_percent: f64,
    pub memory_bytes: i64,
    pub cores: i64,
    pub capacity: i64,
}

pub async fn beat(db: &Db, beat: &Beat) -> Result<()> {
    sqlx::query(db.sql(
        "INSERT INTO workers (id, name, version, draining, started_at, heartbeat_at, cpu_percent, memory_bytes, cores,
                              capacity)
         VALUES ($1, $2, $3, $4, $5, {now}, $6, $7, $8, $9)
         ON CONFLICT (id) DO UPDATE SET draining = excluded.draining, heartbeat_at = excluded.heartbeat_at,
           cpu_percent = excluded.cpu_percent, memory_bytes = excluded.memory_bytes, capacity = excluded.capacity",
    ))
    .bind(beat.id.as_str())
    .bind(beat.name.as_str())
    .bind(beat.version.as_str())
    .bind(i64::from(beat.draining))
    .bind(beat.started_at)
    .bind(beat.cpu_percent)
    .bind(beat.memory_bytes)
    .bind(beat.cores)
    .bind(beat.capacity)
    .execute(db.write())
    .await
    .map_err(db_error)?;
    Ok(())
}

pub async fn remove(db: &Db, id: &str) -> Result<()> {
    sqlx::query("DELETE FROM workers WHERE id = $1").bind(id).execute(db.write()).await.map_err(db_error)?;
    Ok(())
}

/// Esquece quem não dá sinal há uma hora.
pub async fn forget_lost(db: &Db) -> Result<()> {
    sqlx::query(db.sql("DELETE FROM workers WHERE heartbeat_at < {now} - 3600000"))
        .execute(db.write())
        .await
        .map_err(db_error)?;
    Ok(())
}

pub async fn list(db: &Db) -> Result<Vec<Worker>> {
    let mut held: HashMap<String, Vec<Reference>> = HashMap::new();
    for r in sqlx::query(db.sql(
        "SELECT l.holder, p.id, p.name FROM pipelines p JOIN leases l ON l.name = 'pipeline:' || p.id
         WHERE l.holder IS NOT NULL AND l.expires_at > {now} ORDER BY p.name",
    ))
    .fetch_all(db.read())
    .await
    .map_err(db_error)?
    {
        held.entry(r.text("holder")?).or_default().push(Reference { id: r.text("id")?, name: r.text("name")? });
    }
    sqlx::query(db.sql(
        "SELECT id, name, version, draining, started_at, heartbeat_at, {now} - heartbeat_at AS silence, cpu_percent,
                memory_bytes, cores, capacity
         FROM workers ORDER BY name, started_at",
    ))
    .fetch_all(db.read())
    .await
    .map_err(db_error)?
    .iter()
    .map(|r| {
        let id = r.text("id")?;
        let state = if r.int("silence")? > LOST_AFTER.as_millis() as i64 {
            WorkerState::Lost
        } else if r.int("draining")? != 0 {
            WorkerState::Draining
        } else {
            WorkerState::Online
        };
        Ok(Worker {
            name: r.text("name")?,
            version: r.text("version")?,
            state,
            started_at: r.time("started_at")?,
            heartbeat_at: r.time("heartbeat_at")?,
            cpu_percent: r.real("cpu_percent")?,
            memory_bytes: r.uint("memory_bytes")?,
            cores: u32::try_from(r.int("cores")?).unwrap_or(0),
            capacity: u32::try_from(r.int("capacity")?).unwrap_or(0),
            pipelines: held.remove(&id).unwrap_or_default(),
            id,
        })
    })
    .collect()
}

/// As vagas livres de um worker que aceita trabalho.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Slots {
    pub id: String,
    pub free: i64,
}

pub async fn free_slots(db: &Db) -> Result<Vec<Slots>> {
    sqlx::query(db.sql(
        "SELECT w.id, w.capacity - (SELECT COUNT(*) FROM leases l WHERE l.holder = w.id AND l.expires_at > {now}
                                    AND l.name LIKE 'pipeline:%') AS free
         FROM workers w WHERE w.draining = 0 AND w.heartbeat_at > {now} - $1",
    ))
    .bind(LOST_AFTER.as_millis() as i64)
    .fetch_all(db.read())
    .await
    .map_err(db_error)?
    .iter()
    .map(|r| Ok(Slots { id: r.text("id")?, free: r.int("free")? }))
    .collect()
}
