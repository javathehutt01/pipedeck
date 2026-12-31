//! O SQL da gravação. Um nome entra entre crases, e um valor entra como parâmetro ou vem da tabela de apoio.
//!
//! O apelido de uma tabela é longo de propósito: com o apelido `t`, uma coluna chamada `t` faz o BigQuery recusar o
//! `MERGE`.

use pipedeck_core::change::LOAD_COLUMN;

use crate::{
    encode::Slot,
    names::{TableRef, ident},
};

/// Tudo o que é preciso para levar a tabela de apoio até a de verdade.
pub struct Move {
    pub target: TableRef,
    pub stage: TableRef,
    pub slots: Vec<Slot>,
    /// As posições das chaves em `slots`.
    pub keys: Vec<usize>,
    /// As colunas em que alguma linha usa o que o destino já tem.
    pub kept: Vec<bool>,
    pub deletes: bool,
    /// Há linhas que só valem se o destino já tem a chave.
    pub partial: bool,
    /// O número da carga, quando ele precisa ficar em cada linha.
    pub load: Option<i64>,
}

impl Move {
    fn pairs(&self) -> String {
        let pair = |k: &usize| {
            let slot = &self.slots[*k];
            format!("_pipedeck_t.{} = {}", ident(&slot.name), slot.cast(&format!("_pipedeck_s.c{k}")))
        };
        self.keys.iter().map(pair).collect::<Vec<_>>().join(" AND ")
    }

    pub fn sql(&self) -> String {
        let (target, stage) = (self.target.sql(), self.stage.sql());
        let value = |c: usize| self.slots[c].cast(&format!("_pipedeck_s.c{c}"));
        let mut names: Vec<String> = self.slots.iter().map(|s| ident(&s.name)).collect();
        let mut values: Vec<String> = (0..self.slots.len()).map(value).collect();
        let mut set: Vec<String> = (0..self.slots.len())
            .filter(|c| !self.keys.contains(c))
            .map(|c| {
                let name = ident(&self.slots[c].name);
                if self.kept[c] {
                    format!("{name} = IF({c} IN UNNEST(_pipedeck_s.k), _pipedeck_t.{name}, {})", value(c))
                } else {
                    format!("{name} = {}", value(c))
                }
            })
            .collect();
        if let Some(load) = self.load {
            names.push(ident(LOAD_COLUMN));
            values.push(load.to_string());
            set.push(format!("{} = {load}", ident(LOAD_COLUMN)));
        }
        let (names, values) = (names.join(", "), values.join(", "));
        if self.keys.is_empty() {
            return format!("INSERT INTO {target} ({names}) SELECT {values} FROM {stage} _pipedeck_s;\n");
        }
        let mut sql = format!("MERGE {target} _pipedeck_t USING {stage} _pipedeck_s ON {}\n", self.pairs());
        if self.deletes {
            sql.push_str("WHEN MATCHED AND _pipedeck_s.d THEN DELETE\n");
        }
        if !set.is_empty() {
            sql.push_str(&format!("WHEN MATCHED THEN UPDATE SET {}\n", set.join(", ")));
        }
        sql.push_str(&format!(
            "WHEN NOT MATCHED AND NOT _pipedeck_s.d AND NOT _pipedeck_s.p THEN \
             INSERT ({names}) VALUES ({values});\n"
        ));
        sql
    }

    /// As linhas incompletas que não têm par no destino.
    pub fn orphans(&self) -> String {
        format!(
            "SELECT _pipedeck_s.n FROM {} _pipedeck_s WHERE _pipedeck_s.p AND NOT EXISTS (\
             SELECT 1 FROM {} _pipedeck_t WHERE {})",
            self.stage.sql(),
            self.target.sql(),
            self.pairs()
        )
    }
}

/// Uma transação altera até 100 tabelas, e uma delas é a de controle.
pub const TABLES: usize = 99;
/// O maior texto de uma consulta.
pub const LENGTH: usize = 1_000_000;

/// O sinal de que a linha de controle não é mais deste worker, ou já tem esta entrega.
pub const NOT_OWNER: &str = "pipedeck:owner";
/// O sinal de que o destino mudou depois da conferência das linhas incompletas.
pub const CHANGED: &str = "pipedeck:changed";

/// Dados e posição em uma transação. A linha de controle muda primeiro: isso trava a tabela de controle até o fim, e
/// dois workers nunca confirmam ao mesmo tempo.
pub fn commit(control: &TableRef, moves: &[(Move, usize)]) -> String {
    let mut sql = format!(
        "BEGIN TRANSACTION;\n\
         UPDATE {} SET `writer` = @epoch, `seq` = @seq, `position` = @position, `totals` = @totals, `load` = @load, \
         `at` = @at WHERE `pipeline` = @pipeline AND `epoch` = @epoch AND IFNULL(`seq`, -1) < @seq;\n{}",
        control.sql(),
        one_row()
    );
    for (step, orphans) in moves {
        if step.partial {
            sql.push_str(&format!(
                "IF (SELECT COUNT(*) FROM ({})) != {orphans} THEN RAISE USING MESSAGE = '{CHANGED}'; END IF;\n",
                step.orphans()
            ));
        }
        sql.push_str(&step.sql());
    }
    sql.push_str("COMMIT TRANSACTION;");
    sql
}

/// Um erro sem tratamento desfaz a transação.
fn one_row() -> String {
    format!("IF @@row_count != 1 THEN RAISE USING MESSAGE = '{NOT_OWNER}'; END IF;\n")
}

/// Cria a tabela de controle, assume o pipeline e lê a última entrega. A tabela já nasce com a linha: dois workers que
/// começam juntos disputam a mesma linha, e não criam duas.
pub fn take_over(control: &TableRef) -> String {
    let name = control.sql();
    let own = |column: &str| format!("`{column}` = IF(`pipeline` = @pipeline, `{column}`, NULL)");
    format!(
        "CREATE TABLE IF NOT EXISTS {name} AS SELECT '' AS `pipeline`, 0 AS `epoch`, CAST(NULL AS INT64) AS `writer`, \
         CAST(NULL AS INT64) AS `seq`, CAST(NULL AS STRING) AS `position`, CAST(NULL AS STRING) AS `totals`, \
         CAST(NULL AS INT64) AS `load`, CAST(NULL AS STRING) AS `at`;\n\
         UPDATE {name} SET `pipeline` = @pipeline, `epoch` = @epoch, {} \
         WHERE `pipeline` != @pipeline OR `epoch` <= @epoch;\n{};",
        ["writer", "seq", "position", "totals", "load", "at"].map(own).join(", "),
        read_control(control)
    )
}

pub fn read_control(control: &TableRef) -> String {
    format!("SELECT `pipeline`, `epoch`, `writer`, `seq`, `position`, `totals`, `load`, `at` FROM {}", control.sql())
}

pub fn count_all(table: &TableRef) -> String {
    format!("SELECT COUNT(*) FROM {}", table.sql())
}

/// Conta as linhas de uma tabela que têm número de carga e as que são de uma carga anterior.
pub fn count_old(table: &TableRef) -> String {
    let column = ident(LOAD_COLUMN);
    format!("SELECT COUNT({column}), COUNTIF({column} < @load) FROM {}", table.sql())
}

/// Apaga as linhas antigas, se este worker ainda é o dono.
pub fn sweep(control: &TableRef, tables: &[TableRef]) -> String {
    let mut sql = format!(
        "DECLARE removed INT64 DEFAULT 0;\nBEGIN TRANSACTION;\n\
         UPDATE {} SET `epoch` = @epoch WHERE `pipeline` = @pipeline AND `epoch` = @epoch;\n{}",
        control.sql(),
        one_row()
    );
    for table in tables {
        sql.push_str(&format!(
            "DELETE FROM {} WHERE {} < @load;\nSET removed = removed + @@row_count;\n",
            table.sql(),
            ident(LOAD_COLUMN)
        ));
    }
    sql.push_str("COMMIT TRANSACTION;\nSELECT removed;");
    sql
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::{DataType, Field};

    use super::*;
    use crate::{encode::bind, types::Column};

    fn step(keys: &[usize], kept: bool, load: Option<i64>) -> Move {
        let slot = |name: &str, kind: &str, t: DataType| {
            let column = Column { name: name.into(), kind: kind.into(), ..Column::default() };
            bind(&Field::new(name, t, true), &column, "t").expect("liga")
        };
        let table = |name: &str| TableRef::parse(name, "p", "d").expect("nome");
        Move {
            target: table("t"),
            stage: table("s"),
            slots: vec![slot("id", "INT64", DataType::Int64), slot("v", "STRING", DataType::Utf8)],
            keys: keys.to_vec(),
            kept: vec![false, kept],
            deletes: kept,
            partial: kept,
            load,
        }
    }

    #[test]
    fn com_chave_apaga_atualiza_e_insere_em_um_comando() {
        assert_eq!(
            step(&[0], true, Some(4)).sql(),
            "MERGE `p.d.t` _pipedeck_t USING `p.d.s` _pipedeck_s ON _pipedeck_t.`id` = CAST(_pipedeck_s.c0 AS INT64)\n\
             WHEN MATCHED AND _pipedeck_s.d THEN DELETE\n\
             WHEN MATCHED THEN UPDATE SET `v` = IF(1 IN UNNEST(_pipedeck_s.k), _pipedeck_t.`v`, _pipedeck_s.c1), `_pipedeck_load` = 4\n\
             WHEN NOT MATCHED AND NOT _pipedeck_s.d AND NOT _pipedeck_s.p THEN INSERT (`id`, `v`, `_pipedeck_load`) \
             VALUES (CAST(_pipedeck_s.c0 AS INT64), _pipedeck_s.c1, 4);\n"
        );
    }

    #[test]
    fn sem_chave_so_insere() {
        assert_eq!(
            step(&[], false, None).sql(),
            "INSERT INTO `p.d.t` (`id`, `v`) SELECT CAST(_pipedeck_s.c0 AS INT64), _pipedeck_s.c1 FROM `p.d.s` _pipedeck_s;\n"
        );
    }

    #[test]
    fn so_com_colunas_de_chave_nao_ha_o_que_atualizar() {
        assert!(!step(&[0, 1], false, None).sql().contains("UPDATE"));
    }

    #[test]
    fn o_dono_e_conferido_antes_de_qualquer_dado() {
        let control = TableRef::parse("c", "p", "d").expect("nome");
        let sql = commit(&control, &[(step(&[0], true, None), 2)]);
        let at = |text: &str| sql.find(text).expect(text);
        assert!(at("BEGIN TRANSACTION") < at("UPDATE `p.d.c`"));
        assert!(at("UPDATE `p.d.c`") < at(NOT_OWNER) && at(NOT_OWNER) < at(CHANGED));
        assert!(at("!= 2 THEN") < at("MERGE `p.d.t`") && at("MERGE `p.d.t`") < at("COMMIT TRANSACTION"));
    }
}
