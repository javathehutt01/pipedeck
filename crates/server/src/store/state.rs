//! O [`StateStore`] do motor sobre o banco de estado.
//!
//! Toda escrita começa por [`lease::fence`], na mesma transação. As chamadas podem se repetir: o motor tenta de novo
//! quando não sabe se a resposta se perdeu.

use std::{
    collections::{BTreeMap, HashSet},
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use pipedeck_core::{
    Commit, Error, Position, Result,
    driver::Notice,
    model::DeadLetterState,
    state::{DeadLetterChanges, Rejection, Replay, StateStore},
};
use sqlx::{AnyConnection, AssertSqlSafe};

use crate::{
    db::{Db, Get, Tx, clean, db_error, from_json, now_ms, signed, to_json, word},
    lease,
    store::{
        history,
        pipelines::{self, Side},
    },
};

/// O prazo de uma chamada. O Postgres já limita o comando; este limite vale quando a rede some sem avisar.
const DEADLINE: Duration = Duration::from_secs(40);
/// Linhas por comando ao guardar recusados. O SQLite aceita 32.766 parâmetros.
const CHUNK: usize = 200;
const COLUMNS: usize = 15;
/// Chaves por comando ao superar recusados.
const KEYS: usize = 500;

#[derive(Clone)]
pub struct State {
    db: Db,
    /// Falso: o worker sabe que ninguém pediu reenvio. O motor pergunta a cada 2 s, e com muitos pipelines quietos quase
    /// toda pergunta ao banco seria por nada.
    resends: Arc<AtomicBool>,
}

async fn within<T>(work: impl Future<Output = Result<T>> + Send) -> Result<T> {
    tokio::time::timeout(DEADLINE, work)
        .await
        .unwrap_or_else(|_| Err(Error::unavailable("O banco de estado não respondeu a tempo.")))
}

/// Por que um reenvio voltou para a fila sem ir ao destino.
const HELD_BACK: &str = "Espera o registro mais antigo da mesma linha, que o destino recusou de novo.";

pub async fn commit_of(connection: &mut AnyConnection, pipeline: &str) -> Result<Option<Commit>> {
    sqlx::query("SELECT epoch, seq, position, totals, load_number, at FROM commits WHERE pipeline_id = $1")
        .bind(pipeline)
        .fetch_optional(connection)
        .await
        .map_err(db_error)?
        .map(|r| {
            Ok(Commit {
                epoch: r.int("epoch")?,
                seq: r.uint("seq")?,
                position: Position(from_json(&r.text("position")?)?),
                totals: r.json("totals")?,
                load: r.int("load_number")?,
                at: r.time("at")?,
            })
        })
        .transpose()
}

/// Um reenvio recusado leva de volta para a fila os mais novos da mesma linha que dependem dele, e os que dependem deles.
async fn hold_back(tx: &mut Tx, pipeline: &str, refused: Vec<String>) -> Result<()> {
    let mut older = refused;
    while !older.is_empty() {
        let mut held = Vec::new();
        for ids in older.chunks(KEYS) {
            let pairs = pipelines::lacking(tx, pipeline, DeadLetterState::Waiting, Side::Older, ids).await?;
            for (newer, _) in pairs {
                let done = sqlx::query(
                    "UPDATE dead_letters SET state = 'waiting', reason = $3, decided_at = NULL, decided_by = NULL
                     WHERE id = $1 AND pipeline_id = $2 AND state = 'resending'",
                )
                .bind(newer.as_str())
                .bind(pipeline)
                .bind(HELD_BACK)
                .execute(&mut **tx)
                .await
                .map_err(db_error)?;
                if done.rows_affected() > 0 {
                    held.push(newer);
                }
            }
        }
        older = held;
    }
    Ok(())
}

impl State {
    /// Pergunta sempre ao banco.
    pub fn new(db: Db) -> Self {
        Self::hinted(db, Arc::new(AtomicBool::new(true)))
    }

    /// Só procura reenvios enquanto `resends` é verdadeiro.
    pub fn hinted(db: Db, resends: Arc<AtomicBool>) -> Self {
        Self { db, resends }
    }

    async fn begin(&self, pipeline: &str, epoch: i64) -> Result<Tx> {
        let mut tx = self.db.begin().await?;
        lease::fence(&self.db, &mut tx, &lease::pipeline(pipeline), epoch).await?;
        Ok(tx)
    }

    async fn insert_rejections(tx: &mut Tx, pipeline: &str, seq: u64, chunk: &[Rejection]) -> Result<()> {
        let mut text = String::from(
            "INSERT INTO dead_letters (id, pipeline_id, seq, visible, stream, op, record, key_hash, reason, \
             rejected_by, step_id, origin, state, at, decided_at) VALUES ",
        );
        for i in 0..chunk.len() {
            let first = i * COLUMNS;
            let marks: Vec<String> = (first + 1..=first + COLUMNS).map(|n| format!("${n}")).collect();
            text.push_str(if i == 0 { "(" } else { ", (" });
            text.push_str(&marks.join(", "));
            text.push(')');
        }
        let mut query = sqlx::query(AssertSqlSafe(text));
        for r in chunk {
            query = query
                .bind(uuid::Uuid::now_v7().to_string())
                .bind(pipeline.to_owned())
                .bind(signed(seq))
                .bind(0_i64)
                .bind(clean(&r.stream))
                .bind(word(&r.op))
                .bind(to_json(&r.record)?)
                .bind(r.key_hash)
                .bind(clean(&r.reason))
                .bind(word(&r.rejected_by))
                .bind(r.step_id.clone())
                .bind(clean(&r.origin))
                .bind(word(&if r.superseded { DeadLetterState::Superseded } else { DeadLetterState::Waiting }))
                .bind(r.at.timestamp_millis())
                .bind(r.superseded.then(|| r.at.timestamp_millis()));
        }
        query.execute(&mut **tx).await.map_err(db_error)?;
        Ok(())
    }
}

#[async_trait]
impl StateStore for State {
    async fn load_commit(&self, pipeline: &str) -> Result<Option<Commit>> {
        within(async { commit_of(&mut *self.db.read().acquire().await.map_err(db_error)?, pipeline).await }).await
    }

    async fn save_commit(&self, pipeline: &str, commit: &Commit, changes: &DeadLetterChanges) -> Result<()> {
        within(async {
            let mut tx = self.begin(pipeline, commit.epoch).await?;
            let (saved, load) = sqlx::query("SELECT seq, load_number FROM commits WHERE pipeline_id = $1")
                .bind(pipeline)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_error)?
                .map(|r| Ok::<_, Error>((r.uint("seq")?, r.int("load_number")?)))
                .transpose()?
                .unzip();
            if saved.is_some_and(|seq| seq > commit.seq) {
                return Err(Error::internal("Uma entrega chegou fora de ordem ao estado, e nada foi gravado."));
            }
            sqlx::query(
                "INSERT INTO commits (pipeline_id, epoch, seq, position, totals, load_number, at)
                 VALUES ($1, $2, $3, $4, $5, $6, $7)
                 ON CONFLICT (pipeline_id) DO UPDATE SET epoch = excluded.epoch, seq = excluded.seq,
                   position = excluded.position, totals = excluded.totals, load_number = excluded.load_number,
                   at = excluded.at",
            )
            .bind(pipeline)
            .bind(commit.epoch)
            .bind(signed(commit.seq))
            .bind(to_json(&commit.position)?)
            .bind(to_json(&commit.totals)?)
            .bind(commit.load)
            .bind(commit.at.timestamp_millis())
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
            if saved == Some(commit.seq) {
                // A mesma entrega de novo: a resposta se perdeu. A fila já mudou naquela transação, e uma decisão que a
                // pessoa tomou depois não pode voltar atrás.
                return tx.commit().await.map_err(db_error);
            }
            // O motor só tem uma entrega no ar. Um destino mais adiante viu entregas que este banco não viu.
            if commit.seq > saved.unwrap_or(0) + 1 || pipelines::behind(&mut tx, pipeline, commit, load).await? {
                pipelines::catch_up(&mut tx, pipeline, commit, load).await?;
                tx.commit().await.map_err(db_error)?;
                // Quem pediu esta execução leu o estado antigo. A próxima lê o novo.
                return Err(Error::unavailable(
                    "O banco de estado estava atrás do destino, como depois de restaurar uma cópia. O Pipedeck continua \
                     da posição do destino.",
                ));
            }
            let now = now_ms();
            sqlx::query("UPDATE dead_letters SET visible = 1 WHERE pipeline_id = $1 AND visible = 0 AND seq = $2")
                .bind(pipeline)
                .bind(signed(commit.seq))
                .execute(&mut *tx)
                .await
                .map_err(db_error)?;
            let mut accepted = Vec::new();
            for id in &changes.resent {
                let row = sqlx::query(
                    "UPDATE dead_letters SET state = 'resent'
                     WHERE id = $1 AND pipeline_id = $2 AND state = 'resending' RETURNING stream, key_hash, seq",
                )
                .bind(id.as_str())
                .bind(pipeline)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_error)?;
                if let Some(row) = row
                    && let Some(key) = row.opt_int("key_hash")?
                {
                    accepted.push((id, row.text("stream")?, key, row.int("seq")?));
                }
            }
            // O destino já tem uma versão mais nova destas linhas. Um reenvio posterior da velha voltaria no tempo.
            for (id, stream, key, seq) in accepted {
                sqlx::query(
                    "UPDATE dead_letters SET state = 'superseded', decided_at = $4
                     WHERE pipeline_id = $1 AND stream = $2 AND key_hash = $3 AND visible = 1
                       AND state IN ('waiting', 'resending') AND (seq < $5 OR (seq = $5 AND id < $6))",
                )
                .bind(pipeline)
                .bind(stream)
                .bind(key)
                .bind(now)
                .bind(seq)
                .bind(id.as_str())
                .execute(&mut *tx)
                .await
                .map_err(db_error)?;
            }
            for (id, reason) in &changes.refused {
                sqlx::query(
                    "UPDATE dead_letters SET state = 'waiting', reason = $3, decided_at = NULL, decided_by = NULL
                     WHERE id = $1 AND pipeline_id = $2 AND state = 'resending'",
                )
                .bind(id.as_str())
                .bind(pipeline)
                .bind(clean(reason))
                .execute(&mut *tx)
                .await
                .map_err(db_error)?;
            }
            let refused = changes.refused.iter().map(|(id, _)| id.clone()).collect();
            hold_back(&mut tx, pipeline, refused).await?;
            let mut superseded: BTreeMap<&str, Vec<i64>> = BTreeMap::new();
            for (stream, key) in &changes.superseded {
                superseded.entry(stream).or_default().push(*key);
            }
            for (stream, keys) in superseded {
                for keys in keys.chunks(KEYS) {
                    let list = (5..keys.len() + 5).map(|n| format!("${n}")).collect::<Vec<_>>().join(", ");
                    let mut query = sqlx::query(AssertSqlSafe(format!(
                        "UPDATE dead_letters SET state = 'superseded', decided_at = $3
                         WHERE pipeline_id = $1 AND stream = $2 AND visible = 1
                           AND state IN ('waiting', 'resending') AND seq < $4 AND key_hash IN ({list})"
                    )))
                    .bind(pipeline)
                    .bind(stream)
                    .bind(now)
                    .bind(signed(commit.seq));
                    for key in keys {
                        query = query.bind(*key);
                    }
                    query.execute(&mut *tx).await.map_err(db_error)?;
                }
            }
            tx.commit().await.map_err(db_error)
        })
        .await
    }

    async fn stage_rejections(&self, pipeline: &str, epoch: i64, seq: u64, rejections: Vec<Rejection>) -> Result<()> {
        if rejections.is_empty() {
            return Ok(());
        }
        within(async {
            let mut tx = self.begin(pipeline, epoch).await?;
            for chunk in rejections.chunks(CHUNK) {
                Self::insert_rejections(&mut tx, pipeline, seq, chunk).await?;
            }
            tx.commit().await.map_err(db_error)
        })
        .await
    }

    async fn discard_staged(&self, pipeline: &str, epoch: i64, after: u64) -> Result<()> {
        within(async {
            let mut tx = self.begin(pipeline, epoch).await?;
            sqlx::query("DELETE FROM dead_letters WHERE pipeline_id = $1 AND visible = 0 AND seq > $2")
                .bind(pipeline)
                .bind(signed(after))
                .execute(&mut *tx)
                .await
                .map_err(db_error)?;
            // O destino gravou esta entrega, e a queda veio antes do `save_commit`. Os recusados dela valem.
            sqlx::query("UPDATE dead_letters SET visible = 1 WHERE pipeline_id = $1 AND visible = 0 AND seq <= $2")
                .bind(pipeline)
                .bind(signed(after))
                .execute(&mut *tx)
                .await
                .map_err(db_error)?;
            tx.commit().await.map_err(db_error)
        })
        .await
    }

    async fn waiting_keys(&self, pipeline: &str) -> Result<Vec<(String, i64)>> {
        within(async {
            sqlx::query(
                "SELECT DISTINCT stream, key_hash FROM dead_letters
                 WHERE pipeline_id = $1 AND visible = 1 AND state IN ('waiting', 'resending') AND key_hash IS NOT NULL",
            )
            .bind(pipeline)
            .fetch_all(self.db.read())
            .await
            .map_err(db_error)?
            .iter()
            .map(|r| Ok((r.text("stream")?, r.int("key_hash")?)))
            .collect()
        })
        .await
    }

    async fn waiting_dead_letters(&self, pipeline: &str) -> Result<u64> {
        within(async {
            sqlx::query(
                "SELECT COUNT(*) AS n FROM dead_letters
                 WHERE pipeline_id = $1 AND visible = 1 AND state IN ('waiting', 'resending')",
            )
            .bind(pipeline)
            .fetch_one(self.db.read())
            .await
            .map_err(db_error)?
            .uint("n")
        })
        .await
    }

    async fn take_replays(&self, pipeline: &str, limit: usize) -> Result<Vec<Replay>> {
        if !self.resends.load(Ordering::Relaxed) {
            return Ok(Vec::new());
        }
        within(async {
            let mut connection = self.db.read().acquire().await.map_err(db_error)?;
            let rows = sqlx::query(
                "SELECT id, stream, op, record FROM dead_letters
                 WHERE pipeline_id = $1 AND visible = 1 AND state = 'resending' ORDER BY seq, id LIMIT $2",
            )
            .bind(pipeline)
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&mut *connection)
            .await
            .map_err(db_error)?;
            let mut replays = rows
                .iter()
                .map(|r| {
                    Ok(Replay {
                        id: r.text("id")?,
                        stream: r.text("stream")?,
                        op: r.word("op")?,
                        record: r.json("record")?,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            // Um reenvio sem uma coluna que um mais antigo da mesma linha tem espera a resposta dele. Aceito primeiro, ele
            // superaria o único com o valor da coluna. O mais antigo de todos nunca espera, e a fila sempre anda.
            let ids: Vec<String> = replays.iter().map(|r| r.id.clone()).collect();
            for ids in ids.chunks(KEYS) {
                let pairs =
                    pipelines::lacking(&mut connection, pipeline, DeadLetterState::Resending, Side::Newer, ids).await?;
                let held: HashSet<String> = pairs.into_iter().map(|(newer, _)| newer).collect();
                replays.retain(|r| !held.contains(&r.id));
            }
            Ok(replays)
        })
        .await
    }

    async fn notice(&self, pipeline: &str, epoch: i64, notice: &Notice) -> Result<()> {
        within(async {
            let mut tx = self.begin(pipeline, epoch).await?;
            history::add_notice(&mut tx, pipeline, notice).await?;
            tx.commit().await.map_err(db_error)
        })
        .await
    }

    async fn load_memory(&self, pipeline: &str) -> Result<Option<(u64, Bytes)>> {
        within(async {
            sqlx::query("SELECT seq, memory FROM memories WHERE pipeline_id = $1")
                .bind(pipeline)
                .fetch_optional(self.db.read())
                .await
                .map_err(db_error)?
                .map(|r| Ok((r.uint("seq")?, Bytes::from(r.bytes("memory")?))))
                .transpose()
        })
        .await
    }

    async fn save_memory(&self, pipeline: &str, epoch: i64, seq: u64, memory: Bytes) -> Result<()> {
        within(async {
            let mut tx = self.begin(pipeline, epoch).await?;
            sqlx::query(
                "INSERT INTO memories (pipeline_id, seq, memory) VALUES ($1, $2, $3)
                 ON CONFLICT (pipeline_id) DO UPDATE SET seq = excluded.seq, memory = excluded.memory",
            )
            .bind(pipeline)
            .bind(signed(seq))
            .bind(memory.to_vec())
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
            tx.commit().await.map_err(db_error)
        })
        .await
    }
}
