//! O que atravessa um pipeline: lotes colunares de mudanças, com a posição de onde vieram.
//!
//! # Convenção de tipos
//!
//! Toda origem entrega e todo destino aceita estes tipos do Arrow. Um tipo fora da lista vira `Utf8`, com o tipo
//! lógico em [`LOGICAL_TYPE`] nos metadados do campo.
//!
//! | Dado | Arrow | [`LOGICAL_TYPE`] |
//! |---|---|---|
//! | sim ou não | `Boolean` | |
//! | inteiro | `Int16`, `Int32`, `Int64`; `UInt64` só para `BIGINT UNSIGNED` | |
//! | ponto flutuante | `Float32`, `Float64` | |
//! | decimal até 38 dígitos | `Decimal128(p, s)` | |
//! | decimal até 76 dígitos | `Decimal256(p, s)` | |
//! | decimal sem precisão ou maior | `Utf8` | `decimal` |
//! | texto | `Utf8` | |
//! | bytes | `Binary` | |
//! | data | `Date32` | |
//! | hora | `Time64(Microsecond)` | |
//! | data e hora sem fuso | `Timestamp(Microsecond, None)` | |
//! | data e hora com fuso | `Timestamp(Microsecond, Some("UTC"))` | |
//! | JSON, lista, documento | `Utf8` | `json` |
//! | UUID | `Utf8` | `uuid` |
//!
//! Um valor nunca muda para caber: o que não cabe no tipo é recusado com motivo.

use std::sync::Arc;

use arrow::{
    array::{Array, ArrayRef, RecordBatch, UInt8Array, UInt32Array},
    compute::take_record_batch,
    datatypes::SchemaRef,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use ts_rs::TS;

use crate::{Error, Result};

/// Chave de metadado de um campo: o tipo lógico quando o tipo do Arrow não basta (`json`, `uuid`, `decimal`).
pub const LOGICAL_TYPE: &str = "pipedeck.type";
/// Chave de metadado de um campo: o tipo exato na origem, como `postgres:varchar(20)`.
pub const NATIVE_TYPE: &str = "pipedeck.native";
/// Prefixo das colunas e tabelas que o Pipedeck cria. Uma coluna da pessoa com este prefixo é recusada.
pub const RESERVED_PREFIX: &str = "_pipedeck_";
/// Coluna do destino com o número da carga que gravou a linha. Só existe com a opção de refletir exclusões.
pub const LOAD_COLUMN: &str = "_pipedeck_load";

/// O que aconteceu com a linha na origem.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum Op {
    /// Linha nova, ou linha lida por uma cópia.
    Insert = 0,
    Update = 1,
    /// A linha saiu. Só as colunas da chave têm valor garantido.
    Delete = 2,
}

impl Op {
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            0 => Ok(Self::Insert),
            1 => Ok(Self::Update),
            2 => Ok(Self::Delete),
            _ => Err(Error::internal(format!("operação desconhecida no lote: {v}"))),
        }
    }
}

/// O ponto da origem até onde um pipeline leu. Só o conector que criou sabe ler o conteúdo.
///
/// A posição é cumulativa: retomar dela entrega tudo o que vem depois e nada do que já passou.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Position(pub serde_json::Value);

impl Position {
    pub fn encode<T: Serialize>(value: &T) -> Result<Self> {
        serde_json::to_value(value)
            .map(Self)
            .map_err(|e| Error::internal(format!("não foi possível gravar a posição da origem: {e}")))
    }
    pub fn decode<T: serde::de::DeserializeOwned>(&self) -> Result<T> {
        T::deserialize(&self.0).map_err(|e| {
            Error::position_lost(format!("a posição gravada da origem não é válida: {e}")).with_fix("Refaça a carga.")
        })
    }
}

/// Linhas de um objeto da origem, em ordem, com o mesmo esquema.
#[derive(Debug, Clone)]
pub struct ChangeBatch {
    /// Nome do objeto na origem, igual ao de `StreamSpec::source`.
    pub stream: Arc<str>,
    /// Só as colunas de dados. O número de linhas é o mesmo de `ops`.
    pub rows: RecordBatch,
    /// [`Op`] de cada linha.
    pub ops: UInt8Array,
    /// Hora da mudança na origem, quando ela informa.
    pub at: Option<DateTime<Utc>>,
    /// De onde as linhas vieram, para gente ler: um LSN, um arquivo do binlog, uma partição, um caminho.
    pub origin: Arc<str>,
    /// Colunas que a origem não mandou nesta mudança e que por isso não estão em `rows`. Acontece com valores
    /// grandes que não mudaram no Postgres. O destino mantém o que já tem nessas colunas.
    pub unset: Arc<[String]>,
}

impl ChangeBatch {
    /// Um lote só de linhas novas, como o de uma cópia.
    pub fn inserts(stream: impl Into<Arc<str>>, rows: RecordBatch, origin: impl Into<Arc<str>>) -> Self {
        let ops = UInt8Array::from(vec![Op::Insert as u8; rows.num_rows()]);
        Self { stream: stream.into(), rows, ops, at: None, origin: origin.into(), unset: Arc::from([]) }
    }

    pub fn new(
        stream: impl Into<Arc<str>>,
        rows: RecordBatch,
        ops: UInt8Array,
        origin: impl Into<Arc<str>>,
    ) -> Result<Self> {
        if rows.num_rows() != ops.len() || ops.null_count() > 0 {
            return Err(Error::internal("um lote precisa de uma operação por linha"));
        }
        Ok(Self { stream: stream.into(), rows, ops, at: None, origin: origin.into(), unset: Arc::from([]) })
    }

    pub fn schema(&self) -> SchemaRef {
        self.rows.schema()
    }
    pub fn len(&self) -> usize {
        self.rows.num_rows()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Memória das colunas. Serve para medir vazão e para limitar um lote.
    pub fn bytes(&self) -> usize {
        self.rows.get_array_memory_size()
    }
    pub fn op(&self, row: usize) -> Result<Op> {
        Op::from_u8(self.ops.value(row))
    }
    pub fn column(&self, name: &str) -> Option<&ArrayRef> {
        self.rows.column_by_name(name)
    }

    /// Fica só com as linhas pedidas, na ordem pedida.
    pub fn take(&self, rows: &UInt32Array) -> Result<Self> {
        let ops = arrow::compute::take(&self.ops, rows, None)?;
        let ops = ops.as_any().downcast_ref::<UInt8Array>().cloned();
        Ok(Self {
            rows: take_record_batch(&self.rows, rows)?,
            ops: ops.ok_or_else(|| Error::internal("a coluna de operações mudou de tipo"))?,
            ..self.clone()
        })
    }
}

/// Contas de um pipeline desde o início. A conta sempre fecha:
/// `read = delivered + filtered + duplicated + rejected`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct Totals {
    #[ts(type = "number")]
    pub read: u64,
    #[ts(type = "number")]
    pub delivered: u64,
    #[ts(type = "number")]
    pub filtered: u64,
    #[ts(type = "number")]
    pub duplicated: u64,
    #[ts(type = "number")]
    pub rejected: u64,
    /// Registros da fila de erros que a pessoa reenviou e o destino aceitou. Eles já contam em `rejected`.
    #[ts(type = "number")]
    pub resent: u64,
    #[ts(type = "number")]
    pub read_bytes: u64,
    #[ts(type = "number")]
    pub written_bytes: u64,
}

impl Totals {
    /// A diferença do balanço. Fora de zero, o pipeline para.
    pub fn imbalance(&self) -> i128 {
        i128::from(self.read)
            - i128::from(self.delivered)
            - i128::from(self.filtered)
            - i128::from(self.duplicated)
            - i128::from(self.rejected)
    }
}

/// O que fica gravado depois de cada entrega. Posição e contas andam juntas, e por isso a conta fecha depois de uma queda.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Commit {
    /// Quem gravou. Sobe a cada vez que um worker assume o pipeline.
    pub epoch: i64,
    /// Número da entrega. Sobe de um em um e nunca volta.
    pub seq: u64,
    pub position: Position,
    pub totals: Totals,
    /// Número da carga em andamento ou da última.
    pub load: i64,
    pub at: DateTime<Utc>,
}
