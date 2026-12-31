//! O que muda na origem sem o log contar, em texto para a pessoa. A leitura segue, e o destino fica diferente.

use std::{fmt::Display, sync::Arc};

use pipedeck_core::{
    Result,
    driver::{Notice, NoticeSink},
};

use crate::names::{Lsn, TableName};

/// Quantas partições a mensagem cita pelo nome.
const NAMED: usize = 3;
const RELOAD: &str = "Refaça a carga para igualar.";

pub type Sink = Option<Arc<dyn NoticeSink>>;

/// Volta quando o aviso está gravado. Sem quem ouça, só o log fica sabendo.
pub async fn tell(sink: &Sink, notice: Notice) -> Result<()> {
    match sink {
        Some(sink) => sink.notice(notice).await,
        None => Ok(()),
    }
}

/// Partições que saíram ou foram esvaziadas ao mesmo tempo: o nome de cada uma e o código do que houve com ela.
pub type Parts = Vec<(String, String)>;

fn listed(parts: &Parts) -> String {
    let names: Vec<&str> = parts.iter().take(NAMED).map(|p| p.0.as_str()).collect();
    let more = if parts.len() > NAMED { format!(" e mais {}", parts.len() - NAMED) } else { String::new() };
    format!("{}{more}", names.join(", "))
}

fn id(what: &str, oid: u32, parts: &Parts) -> String {
    format!("{what}:{oid}:{}", parts.iter().map(|p| p.1.as_str()).collect::<Vec<_>>().join(","))
}

/// `copies`: uma carga nova copia tudo, e só assim a limpeza do destino pode rodar.
fn leftover(copies: bool) -> String {
    let how = if copies { "ligue Refletir exclusões e refaça a carga" } else { "apague-as nele" };
    format!("Se elas precisam sair do destino, {how}.")
}

pub fn left(table: &TableName, oid: u32, parts: &Parts, copies: bool) -> Notice {
    let message = match parts.as_slice() {
        [(name, _)] => {
            format!("A partição {name} saiu de {table} (DETACH ou DROP). As linhas dela continuam no destino.")
        }
        _ => format!(
            "{} partições saíram de {table} (DETACH ou DROP): {}. As linhas delas continuam no destino.",
            parts.len(),
            listed(parts)
        ),
    };
    Notice { id: id("detach", oid, parts), message, fix: leftover(copies) }
}

pub fn emptied(table: &TableName, oid: u32, parts: &Parts, copies: bool) -> Notice {
    let message = match parts.as_slice() {
        [(name, _)] => format!(
            "Alguém esvaziou a partição {name} de {table} com TRUNCATE. As linhas antigas dela continuam no destino."
        ),
        _ => format!(
            "Alguém esvaziou {} partições de {table} com TRUNCATE: {}. As linhas antigas delas continuam no destino.",
            parts.len(),
            listed(parts)
        ),
    };
    Notice { id: id("truncate", oid, parts), message, fix: leftover(copies) }
}

/// `at` é a transação em que a mudança apareceu. Depois de uma queda, ela volta a mesma.
pub fn defaulted(table: &TableName, oid: u32, column: &str, at: Lsn) -> Notice {
    Notice {
        id: format!("default:{oid}:{at}:{column}"),
        message: format!(
            "A coluna nova {column} de {table} tem um valor padrão. As linhas antigas do destino ficaram sem ele."
        ),
        fix: RELOAD.into(),
    }
}

pub fn renamed(table: &TableName, oid: u32, from: &str, to: &str, at: Lsn) -> Notice {
    Notice {
        id: format!("rename:{oid}:{at}:{to}"),
        message: format!(
            "A coluna {from} de {table} agora se chama {to}. As linhas antigas do destino têm o valor só em {from}."
        ),
        fix: RELOAD.into(),
    }
}

pub fn retyped(table: &TableName, oid: u32, column: &str, from: impl Display, to: &str, at: Lsn) -> Notice {
    Notice {
        id: format!("type:{oid}:{at}:{column}"),
        message: format!(
            "A coluna {column} de {table} mudou de {from} para {to}. As linhas antigas do destino ficaram com o valor \
             anterior."
        ),
        fix: RELOAD.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn muitas_particoes_viram_um_aviso_so() {
        let table = TableName::new("public", "t");
        let parts = |n: usize| -> Parts { (1..=n).map(|i| (format!("public.t_{i}"), format!("{i}/9"))).collect() };
        let one = left(&table, 7, &parts(1), true);
        assert!(one.message.starts_with("A partição public.t_1 saiu de public.t"), "{}", one.message);
        let many = left(&table, 7, &parts(300), true);
        assert!(many.message.contains("300 partições"), "{}", many.message);
        assert!(many.message.contains(": public.t_1, public.t_2, public.t_3 e mais 297."), "{}", many.message);
        assert_ne!(one.id, left(&table, 7, &vec![("public.t_1".into(), "1/10".into())], true).id);
        assert_ne!(one.id, emptied(&table, 7, &parts(1), true).id);
        // Quem só acompanha o que é novo não tem a limpeza.
        assert!(one.fix.contains("Refletir exclusões") && !left(&table, 7, &parts(1), false).fix.contains("Refletir"));
    }
}
