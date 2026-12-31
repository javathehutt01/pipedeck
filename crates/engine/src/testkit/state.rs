use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use async_trait::async_trait;
use bytes::Bytes;
use pipedeck_core::{
    Commit, Error, Result,
    driver::Notice,
    model::DeadLetterState,
    state::{DeadLetterChanges, Rejection, Replay, StateStore},
};

use super::faults::{Faults, Point};

/// Um registro da fila de erros.
#[derive(Debug, Clone)]
pub struct StoredRejection {
    pub id: String,
    pub seq: u64,
    pub state: DeadLetterState,
    pub rejection: Rejection,
}

#[derive(Default)]
struct Pipeline {
    epoch: i64,
    commit: Option<Commit>,
    /// Recusados de uma entrega ainda não confirmada.
    staged: Vec<(u64, Rejection)>,
    letters: Vec<StoredRejection>,
    memory: Option<(u64, Bytes)>,
    notices: Vec<Notice>,
}

/// O estado do Pipedeck em memória. Clonar olha o mesmo estado.
#[derive(Clone, Default)]
pub struct MemoryState {
    pipelines: Arc<Mutex<HashMap<String, Pipeline>>>,
    faults: Faults,
}

impl MemoryState {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn faults(&self) -> &Faults {
        &self.faults
    }
    fn lock(&self) -> MutexGuard<'_, HashMap<String, Pipeline>> {
        self.pipelines.lock().unwrap_or_else(PoisonError::into_inner)
    }
    fn with<T>(&self, pipeline: &str, f: impl FnOnce(&mut Pipeline) -> T) -> T {
        f(self.lock().entry(pipeline.to_owned()).or_default())
    }
    fn fenced<T>(&self, pipeline: &str, epoch: i64, f: impl FnOnce(&mut Pipeline) -> T) -> Result<T> {
        self.with(pipeline, |p| {
            if epoch < p.epoch {
                return Err(Error::fenced("Outro worker assumiu este pipeline."));
            }
            p.epoch = epoch;
            Ok(f(p))
        })
    }

    /// Outro worker assume o pipeline. Quem tiver um número menor não grava mais nada.
    pub fn take_over(&self, pipeline: &str, epoch: i64) {
        self.with(pipeline, |p| p.epoch = p.epoch.max(epoch));
    }
    pub fn commit(&self, pipeline: &str) -> Option<Commit> {
        self.with(pipeline, |p| p.commit.clone())
    }
    /// A fila de erros inteira, com os já resolvidos.
    pub fn dead_letters(&self, pipeline: &str) -> Vec<StoredRejection> {
        self.with(pipeline, |p| p.letters.clone())
    }
    /// Recusados guardados e ainda invisíveis.
    pub fn staged(&self, pipeline: &str) -> usize {
        self.with(pipeline, |p| p.staged.len())
    }
    pub fn memory(&self, pipeline: &str) -> Option<(u64, Bytes)> {
        self.with(pipeline, |p| p.memory.clone())
    }

    /// Os avisos da origem, na ordem em que chegaram.
    pub fn notices(&self, pipeline: &str) -> Vec<Notice> {
        self.with(pipeline, |p| p.notices.clone())
    }

    /// A pessoa pede o reenvio, com o registro consertado ou como ele estava.
    pub fn resend(&self, pipeline: &str, id: &str, record: Option<serde_json::Value>) {
        self.with(pipeline, |p| {
            for letter in p.letters.iter_mut().filter(|l| l.id == id && l.state == DeadLetterState::Waiting) {
                letter.state = DeadLetterState::Resending;
                if let Some(record) = &record {
                    letter.rejection.record = record.clone();
                }
            }
        });
    }
}

fn open(letter: &StoredRejection) -> bool {
    matches!(letter.state, DeadLetterState::Waiting | DeadLetterState::Resending)
}

#[async_trait]
impl StateStore for MemoryState {
    async fn load_commit(&self, pipeline: &str) -> Result<Option<Commit>> {
        self.faults.hit(Point::LoadCommit).await?;
        Ok(self.commit(pipeline))
    }

    async fn save_commit(&self, pipeline: &str, commit: &Commit, changes: &DeadLetterChanges) -> Result<()> {
        self.faults.hit(Point::BeforeSaveCommit).await?;
        self.fenced(pipeline, commit.epoch, |p| {
            p.commit = Some(commit.clone());
            for letter in p.letters.iter_mut().filter(|l| open(l) && l.seq < commit.seq) {
                let key = letter.rejection.key_hash.map(|h| (letter.rejection.stream.clone(), h));
                if changes.resent.contains(&letter.id) {
                    letter.state = DeadLetterState::Resent;
                } else if let Some((_, reason)) = changes.refused.iter().find(|(id, _)| *id == letter.id) {
                    letter.state = DeadLetterState::Waiting;
                    letter.rejection.reason.clone_from(reason);
                }
                if open(letter) && key.is_some_and(|k| changes.superseded.contains(&k)) {
                    letter.state = DeadLetterState::Superseded;
                }
            }
            // A fila já está em ordem de chegada: o que vem antes de um reenvio aceito é mais antigo que ele.
            for id in &changes.resent {
                let Some(at) = p.letters.iter().position(|l| l.id == *id) else { continue };
                let (older, sent) = p.letters.split_at_mut(at);
                let same = |l: &&mut StoredRejection| {
                    l.rejection.stream == sent[0].rejection.stream
                        && l.rejection.key_hash.is_some()
                        && l.rejection.key_hash == sent[0].rejection.key_hash
                };
                for letter in older.iter_mut().filter(|l| open(l)).filter(same) {
                    letter.state = DeadLetterState::Superseded;
                }
            }
            let (ready, staged) = std::mem::take(&mut p.staged).into_iter().partition(|(seq, _)| *seq <= commit.seq);
            p.staged = staged;
            for (seq, rejection) in Vec::from_iter::<Vec<(u64, Rejection)>>(ready) {
                let state = if rejection.superseded { DeadLetterState::Superseded } else { DeadLetterState::Waiting };
                p.letters.push(StoredRejection { id: format!("dl-{}", p.letters.len() + 1), seq, state, rejection });
            }
        })?;
        self.faults.hit(Point::AfterSaveCommit).await
    }

    async fn stage_rejections(&self, pipeline: &str, epoch: i64, seq: u64, rejections: Vec<Rejection>) -> Result<()> {
        self.faults.hit(Point::BeforeStage).await?;
        self.fenced(pipeline, epoch, |p| p.staged.extend(rejections.into_iter().map(|r| (seq, r))))?;
        self.faults.hit(Point::AfterStage).await
    }

    async fn discard_staged(&self, pipeline: &str, epoch: i64, after: u64) -> Result<()> {
        self.fenced(pipeline, epoch, |p| p.staged.retain(|(seq, _)| *seq <= after))
    }

    async fn waiting_keys(&self, pipeline: &str) -> Result<Vec<(String, i64)>> {
        let key = |l: &StoredRejection| l.rejection.key_hash.map(|h| (l.rejection.stream.clone(), h));
        Ok(self.with(pipeline, |p| p.letters.iter().filter(|l| open(l)).filter_map(key).collect()))
    }

    async fn waiting_dead_letters(&self, pipeline: &str) -> Result<u64> {
        Ok(self.with(pipeline, |p| p.letters.iter().filter(|l| l.state == DeadLetterState::Waiting).count() as u64))
    }

    async fn take_replays(&self, pipeline: &str, limit: usize) -> Result<Vec<Replay>> {
        self.faults.hit(Point::TakeReplays).await?;
        let replay = |l: &StoredRejection| Replay {
            id: l.id.clone(),
            stream: l.rejection.stream.clone(),
            op: l.rejection.op,
            record: l.rejection.record.clone(),
        };
        let sending = |l: &&StoredRejection| l.state == DeadLetterState::Resending;
        Ok(self.with(pipeline, |p| p.letters.iter().filter(sending).take(limit).map(replay).collect()))
    }

    async fn notice(&self, pipeline: &str, epoch: i64, notice: &Notice) -> Result<()> {
        self.faults.hit(Point::Notice).await?;
        self.fenced(pipeline, epoch, |p| {
            if p.notices.iter().all(|n| n.id != notice.id) {
                p.notices.push(notice.clone());
            }
        })
    }

    async fn load_memory(&self, pipeline: &str) -> Result<Option<(u64, Bytes)>> {
        Ok(self.memory(pipeline))
    }

    async fn save_memory(&self, pipeline: &str, epoch: i64, seq: u64, memory: Bytes) -> Result<()> {
        self.faults.hit(Point::SaveMemory).await?;
        self.fenced(pipeline, epoch, |p| p.memory = Some((seq, memory)))
    }
}
