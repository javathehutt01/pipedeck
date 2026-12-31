//! O que o Pipedeck guarda. Cada módulo cuida de um grupo de tabelas; as regras de quem pode o quê ficam na API.

pub mod accounts;
pub mod compat;
pub mod connectors;
pub mod history;
pub mod pipelines;
pub mod settings;
pub mod state;
pub mod workers;

use pipedeck_core::{Error, Result};

/// Itens por página nas listas longas.
pub const PAGE: i64 = 50;

/// Lê o cursor de uma lista ordenada por número. Sem cursor, começa do mais novo.
pub fn number_cursor(cursor: Option<&str>) -> Result<i64> {
    match cursor.filter(|c| !c.is_empty()) {
        None => Ok(i64::MAX),
        Some(c) => c.parse().map_err(|_| Error::invalid("O cursor da lista não vale. Comece a lista de novo.")),
    }
}

/// Corta a linha que sobra e devolve o cursor da próxima página. A consulta pede `PAGE + 1` linhas.
pub fn page<T>(mut items: Vec<T>, cursor: impl Fn(&T) -> String) -> pipedeck_core::api::Page<T> {
    let more = items.len() > PAGE as usize;
    items.truncate(PAGE as usize);
    let next = items.last().filter(|_| more).map(cursor);
    pipedeck_core::api::Page { items, next }
}
