//! Nomes de tabela e de coluna.

use std::fmt;

use pipedeck_core::{Error, Result, change::RESERVED_PREFIX, driver::PipelineKey};
use serde_json::{Value, json};

/// Uma tabela com o nome completo.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TableRef {
    pub project: String,
    pub dataset: String,
    pub table: String,
}

impl TableRef {
    /// Lê `tabela`, `conjunto.tabela` ou `projeto.conjunto.tabela`.
    pub fn parse(name: &str, project: &str, dataset: &str) -> Result<Self> {
        let parts: Vec<&str> = name.trim().split('.').collect();
        let (project, dataset, table) = match parts[..] {
            [table] => (project, dataset, table),
            [dataset, table] => (project, dataset, table),
            [project, dataset, table] => (project, dataset, table),
            _ => ("", "", ""),
        };
        let plain = |s: &str, extra: &str| {
            !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || extra.contains(c))
        };
        let table_ok = !table.is_empty()
            && table.len() <= 1024
            && table.chars().all(|c| c.is_alphanumeric() || matches!(c, '_' | '-' | ' '));
        if !plain(project, "-:") || !plain(dataset, "") || !table_ok {
            return Err(Error::invalid(format!("O BigQuery não aceita o nome de tabela {}.", name.trim()))
                .with_fix("Use tabela, conjunto.tabela ou projeto.conjunto.tabela, com letras, números, _ e -."));
        }
        Ok(Self { project: project.into(), dataset: dataset.into(), table: table.into() })
    }

    /// Outra tabela no mesmo conjunto de dados.
    pub fn beside(&self, table: impl Into<String>) -> Self {
        Self { table: table.into(), ..self.clone() }
    }

    /// `parse` já recusou a crase, então o nome não sai das aspas.
    pub fn sql(&self) -> String {
        format!("`{}.{}.{}`", self.project, self.dataset, self.table)
    }

    pub fn reference(&self) -> Value {
        json!({"projectId": self.project, "datasetId": self.dataset, "tableId": self.table})
    }
}

impl fmt::Display for TableRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.dataset, self.table)
    }
}

/// Um nome de coluna entre crases. Quem chama já passou por [`check_column`] ou leu o nome do próprio BigQuery.
pub fn ident(name: &str) -> String {
    format!("`{name}`")
}

pub fn check_column(name: &str) -> Result<()> {
    const PREFIXES: [&str; 6] = ["_TABLE_", "_FILE_", "_PARTITION", "_ROW_TIMESTAMP", "__ROOT__", "_COLIDENTIFIER"];
    let upper = name.to_uppercase();
    let fix = "Mude o nome da coluna em uma etapa.";
    if name.to_lowercase().starts_with(RESERVED_PREFIX) {
        return Err(Error::invalid(format!("A coluna {name} usa um nome que o Pipedeck reserva.")).with_fix(fix));
    }
    let bad = |c: char| c.is_control() || "!\"$()*,./;?@[\\]^`{}~".contains(c);
    if name.is_empty()
        || name.chars().count() > 300
        || name.contains(bad)
        || PREFIXES.iter().any(|p| upper.starts_with(p))
    {
        return Err(Error::invalid(format!("O BigQuery não aceita o nome de coluna {name:?}.")).with_fix(fix));
    }
    Ok(())
}

/// O começo do nome de todo job e de toda tabela de apoio de uma tentativa de entrega. O número da entrega não basta: o
/// servidor tenta de novo com a mesma posse, e a origem pode juntar outras linhas na entrega de mesmo número. Com o nome
/// de antes, o BigQuery responderia com a carga de antes.
pub fn delivery_name(pipeline: &PipelineKey, epoch: i64, seq: u64) -> String {
    let attempt = uuid::Uuid::new_v4().simple();
    let id: String = pipeline.id.chars().filter(char::is_ascii_alphanumeric).collect();
    format!("{}_{id}_{epoch}_{seq}_{attempt}", pipeline.snake())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nome_curto_ganha_o_projeto_e_o_conjunto() {
        let full = |name: &str| TableRef::parse(name, "p-1", "vendas").map(|t| t.sql());
        assert_eq!(full("pedidos").expect("curto"), "`p-1.vendas.pedidos`");
        assert_eq!(full(" bruto.pedidos ").expect("médio"), "`p-1.bruto.pedidos`");
        assert_eq!(full("outro.bruto.pedidos").expect("longo"), "`outro.bruto.pedidos`");
        for bad in ["", "a.b.c.d", "a`; DROP TABLE x", "a..b", "x$20260101", "p.d-x.t"] {
            assert!(full(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn coluna_com_nome_reservado_ou_crase_e_recusada() {
        for good in ["id", "Preço médio", "order", "a-b", "_x"] {
            check_column(good).expect(good);
        }
        for bad in ["", "a`b", "a.b", "_PARTITIONTIME", "_pipedeck_load", "_Pipedeck_x", "a\nb"] {
            assert!(check_column(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn cada_tentativa_de_uma_entrega_tem_o_seu_nome() {
        let key = |id: &str| PipelineKey { id: id.into(), slug: "loja-1".into() };
        assert!(delivery_name(&key("0b-c"), 3, 9).starts_with("pipedeck_loja_1_0bc_3_9_"));
        assert_ne!(delivery_name(&key("a"), 3, 9), delivery_name(&key("a"), 3, 9));
    }
}
