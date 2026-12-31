//! O que o motor precisa guardar fora da memória. O servidor implementa sobre SQLite ou Postgres.

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};

use crate::{
    Commit, Result,
    driver::Notice,
    model::{Op, RejectedBy},
};

/// Um registro recusado, como o motor o entrega.
#[derive(Debug, Clone)]
pub struct Rejection {
    pub stream: String,
    pub op: Op,
    /// A linha como saiu da origem, por [`crate::json::encode_row`].
    pub record: serde_json::Value,
    /// Hash da chave de origem. Quando a mesma chave é entregue depois, o registro recusado fica superado.
    pub key_hash: Option<i64>,
    pub reason: String,
    pub rejected_by: RejectedBy,
    pub step_id: Option<String>,
    pub origin: String,
    pub at: DateTime<Utc>,
    /// Uma versão mais nova da mesma chave passou na mesma entrega. O registro entra na fila já como superado.
    pub superseded: bool,
}

/// Um registro que a pessoa mandou reenviar.
#[derive(Debug, Clone)]
pub struct Replay {
    pub id: String,
    pub stream: String,
    pub op: Op,
    pub record: serde_json::Value,
}

/// O que mudou na fila de erros junto com uma entrega.
#[derive(Debug, Clone, Default)]
pub struct DeadLetterChanges {
    /// Reenvios que o destino aceitou. Um reenvio aceito supera os recusados mais antigos do mesmo objeto e da mesma
    /// chave, à espera ou em reenvio: mais antigo é o de `seq` menor e, no mesmo `seq`, o que foi guardado antes. Quem
    /// implementa o estado faz isso na mesma transação, porque só ele sabe a ordem da fila.
    pub resent: Vec<String>,
    /// Chaves entregues agora: os recusados que esperam com esta chave ficam superados. Vale para os que já estavam na
    /// fila antes desta entrega, à espera ou em reenvio. Os recusados de `commit.seq` trazem a própria marca em
    /// [`Rejection::superseded`] e não mudam por causa desta lista.
    pub superseded: Vec<(String, i64)>,
    /// Reenvios recusados de novo, como `(id, motivo)`. Eles voltam a esperar, com o motivo novo, e não contam outra vez.
    pub refused: Vec<(String, String)>,
}

/// Toda chamada leva o `epoch`. Se outro worker assumiu o pipeline, a chamada falha com `ErrorKind::Fenced` e não
/// grava nada.
#[async_trait]
pub trait StateStore: Send + Sync {
    /// A última entrega confirmada. Vazio: o pipeline começa do zero.
    async fn load_commit(&self, pipeline: &str) -> Result<Option<Commit>>;

    /// Confirma a entrega: posição, contas e fila de erros em uma transação. Os recusados de `commit.seq` passam a valer.
    async fn save_commit(&self, pipeline: &str, commit: &Commit, changes: &DeadLetterChanges) -> Result<()>;

    /// Guarda os recusados da entrega `seq` antes de o destino confirmar. Eles só aparecem para a pessoa depois do
    /// `save_commit` com o mesmo número. Chamar de novo com o mesmo `seq` acrescenta. A lista vem na ordem da origem, e a
    /// fila guarda essa ordem.
    async fn stage_rejections(&self, pipeline: &str, epoch: i64, seq: u64, rejections: Vec<Rejection>) -> Result<()>;

    /// Apaga os recusados de entregas que não se confirmaram, com número maior que `after`. O motor chama ao começar, e
    /// também antes de guardar de novo, em ordem, a lista de uma entrega em que o destino recusou linhas.
    async fn discard_staged(&self, pipeline: &str, epoch: i64, after: u64) -> Result<()>;

    /// Chaves com registros à espera na fila de erros ou em reenvio, como `(objeto, hash)`.
    async fn waiting_keys(&self, pipeline: &str) -> Result<Vec<(String, i64)>>;

    /// Quantos registros esperam uma decisão.
    async fn waiting_dead_letters(&self, pipeline: &str) -> Result<u64>;

    /// Os próximos reenvios que a pessoa pediu, do mais antigo para o mais novo, por `seq` e pela ordem em que
    /// foram guardados. Um reenvio continua nesta lista até um
    /// `save_commit` dizer o que houve com ele, porque o worker pode cair no meio.
    async fn take_replays(&self, pipeline: &str, limit: usize) -> Result<Vec<Replay>>;

    /// Grava um aviso da origem na Atividade do pipeline. Um aviso com o mesmo [`Notice::id`] entra uma vez só.
    async fn notice(&self, pipeline: &str, epoch: i64, notice: &Notice) -> Result<()>;

    /// A memória da deduplicação e o `seq` a que ela corresponde.
    async fn load_memory(&self, pipeline: &str) -> Result<Option<(u64, Bytes)>>;
    async fn save_memory(&self, pipeline: &str, epoch: i64, seq: u64, memory: Bytes) -> Result<()>;
}
