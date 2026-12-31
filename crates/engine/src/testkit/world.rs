use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use arrow::datatypes::SchemaRef;
use chrono::{DateTime, Utc};
use pipedeck_core::{
    Commit, Config, Error, Op, Result,
    driver::{Notice, Tuning},
    model::ColumnInfo,
};
use serde_json::Value;

/// Decide se o destino recusa uma linha, e por quê.
pub(super) type RejectRule = Arc<dyn Fn(&str, &Value) -> Option<String> + Send + Sync>;

pub(super) struct Table {
    pub schema: SchemaRef,
    pub keys: Vec<String>,
    /// Pela chave em texto. Sem chave, por ordem de chegada.
    pub rows: BTreeMap<String, Value>,
    next: u64,
}

impl Table {
    pub fn new(schema: SchemaRef, keys: Vec<String>) -> Self {
        Self { schema, keys, rows: BTreeMap::new(), next: 0 }
    }

    pub fn id(&self, row: &Value) -> Result<String> {
        let mut parts = Vec::with_capacity(self.keys.len());
        for key in &self.keys {
            match row.get(key) {
                None | Some(Value::Null) => return Err(Error::data(format!("A chave {key} está vazia."))),
                Some(v) => parts.push(v),
            }
        }
        serde_json::to_string(&parts).map_err(|e| Error::internal(e.to_string()))
    }

    /// Aplica uma mudança. Só as colunas presentes em `row` mudam.
    pub fn apply(&mut self, op: Op, row: Value) -> Result<()> {
        if self.keys.is_empty() {
            if op == Op::Delete {
                return Err(Error::internal("uma exclusão sem chave chegou ao destino"));
            }
            self.rows.insert(format!("{:020}", self.next), row);
            self.next += 1;
            return Ok(());
        }
        let id = self.id(&row)?;
        if op == Op::Delete {
            self.rows.remove(&id);
            return Ok(());
        }
        match (self.rows.get_mut(&id), row) {
            (Some(Value::Object(old)), Value::Object(new)) => old.extend(new),
            (_, row) => _ = self.rows.insert(id, row),
        }
        Ok(())
    }

    pub fn columns(&self) -> Vec<ColumnInfo> {
        pipedeck_core::json::columns(&self.schema)
    }
}

/// Uma linha do log de mudanças.
#[derive(Clone)]
pub(super) struct Entry {
    pub table: Arc<str>,
    pub op: Op,
    pub row: Value,
    pub unset: Vec<String>,
    pub at: DateTime<Utc>,
}

#[derive(Default)]
pub(super) struct World {
    pub tables: BTreeMap<String, Table>,
    pub log: Vec<Entry>,
    /// Os acontecimentos que não cabem no log, com quantas mudanças vieram antes de cada um.
    pub notices: Vec<(usize, Notice)>,
    /// Uma posição mais antiga que esta se perdeu.
    pub log_start: usize,
    pub commits: HashMap<String, Commit>,
    pub epochs: HashMap<String, i64>,
    /// Até onde a origem pôde liberar o log, por pipeline.
    pub released: HashMap<String, usize>,
    pub reject: Option<RejectRule>,
    pub tuning: Option<Tuning>,
    /// O destino não guarda a posição, como um que não tem transação.
    pub plain: bool,
    /// A origem apaga dados pela idade.
    pub expires: bool,
    pub deliveries: Vec<u64>,
    pub torn_down: Vec<String>,
    /// As opções de cada leitura de chaves, por objeto.
    pub scans: Vec<(String, Config)>,
}
