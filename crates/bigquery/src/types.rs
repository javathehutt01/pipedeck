//! Os tipos do BigQuery na leitura, sem perder nada.
//!
//! Uma célula chega como texto. `TIMESTAMP` chega em microssegundos, porque o formato comum da API é um número
//! aproximado. `ARRAY` e `STRUCT` viram um documento JSON com todos os dígitos.

use std::sync::Arc;

use arrow::{
    array::RecordBatch,
    datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit},
};
use chrono::{DateTime, SecondsFormat};
use pipedeck_core::{
    Error, Result,
    change::{LOGICAL_TYPE, NATIVE_TYPE, RESERVED_PREFIX},
    json::decode_rows,
};
use serde::Deserialize;
use serde_json::{Map, Value};

/// Uma coluna como a API descreve.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Column {
    pub name: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub mode: String,
    pub fields: Vec<Column>,
    pub max_length: Option<String>,
    pub precision: Option<String>,
    pub scale: Option<String>,
    pub timestamp_precision: Option<String>,
    /// O valor que o BigQuery põe quando a gravação não cita a coluna.
    pub default_value_expression: Option<String>,
    /// Como o BigQuery compara os textos da coluna. Vazio: byte a byte.
    pub collation: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Bool,
    Int,
    Float,
    Numeric,
    BigNumeric,
    Text,
    Bytes,
    Date,
    Time,
    DateTime,
    Timestamp,
    Json,
    Record,
    /// `GEOGRAPHY`, `INTERVAL`, `RANGE` e o que o BigQuery criar: o texto que ele manda.
    Other,
}

impl Column {
    /// A API usa os nomes antigos e os novos.
    pub fn kind(&self) -> Kind {
        match self.kind.as_str() {
            "BOOLEAN" | "BOOL" => Kind::Bool,
            "INTEGER" | "INT64" => Kind::Int,
            "FLOAT" | "FLOAT64" => Kind::Float,
            "NUMERIC" => Kind::Numeric,
            "BIGNUMERIC" => Kind::BigNumeric,
            "STRING" => Kind::Text,
            "BYTES" => Kind::Bytes,
            "DATE" => Kind::Date,
            "TIME" => Kind::Time,
            "DATETIME" => Kind::DateTime,
            "TIMESTAMP" => Kind::Timestamp,
            "JSON" => Kind::Json,
            "RECORD" | "STRUCT" => Kind::Record,
            _ => Kind::Other,
        }
    }
    pub fn repeated(&self) -> bool {
        self.mode == "REPEATED"
    }
    pub fn required(&self) -> bool {
        self.mode == "REQUIRED"
    }

    /// Dígitos antes e depois da vírgula.
    pub fn digits(&self) -> (u32, u32) {
        let number = |t: &Option<String>| t.as_ref().and_then(|t| t.parse::<u32>().ok());
        match (number(&self.precision), self.kind()) {
            (Some(p), _) => {
                let scale = number(&self.scale).unwrap_or(0);
                (p.saturating_sub(scale), scale)
            }
            (None, Kind::Numeric) => (29, 9),
            // O BigQuery vai um pouco além de 38 dígitos inteiros. O decimal de 76 dígitos do Arrow, não.
            (None, _) => (38, 38),
        }
    }

    /// O tipo como no SQL.
    pub fn native(&self) -> String {
        let name = match self.kind() {
            Kind::Bool => "bool",
            Kind::Int => "int64",
            Kind::Float => "float64",
            Kind::Record => "struct",
            _ => &self.kind.to_lowercase(),
        };
        let name = match (&self.precision, &self.scale, &self.max_length) {
            (Some(p), Some(s), _) => format!("{name}({p},{s})"),
            (Some(n), None, _) | (_, _, Some(n)) => format!("{name}({n})"),
            _ => name.to_owned(),
        };
        if self.repeated() { format!("array<{name}>") } else { name }
    }

    pub fn field(&self) -> Result<Field> {
        let (kind, logical) = if self.repeated() {
            (DataType::Utf8, Some("json"))
        } else {
            match self.kind() {
                Kind::Bool => (DataType::Boolean, None),
                Kind::Int => (DataType::Int64, None),
                Kind::Float => (DataType::Float64, None),
                Kind::Numeric | Kind::BigNumeric => {
                    let (whole, scale) = self.digits();
                    let digits = (whole + scale).max(1);
                    match (u8::try_from(digits), i8::try_from(scale)) {
                        (Ok(p), Ok(s)) if p <= 38 => (DataType::Decimal128(p, s), None),
                        (Ok(p), Ok(s)) if p <= 76 => (DataType::Decimal256(p, s), None),
                        _ => (DataType::Utf8, Some("decimal")),
                    }
                }
                Kind::Bytes => (DataType::Binary, None),
                Kind::Date => (DataType::Date32, None),
                Kind::Time => (DataType::Time64(TimeUnit::Microsecond), None),
                Kind::DateTime => (DataType::Timestamp(TimeUnit::Microsecond, None), None),
                Kind::Timestamp if self.timestamp_precision.as_deref().is_some_and(|p| p != "6") => {
                    return Err(Error::invalid(format!(
                        "A coluna {} guarda mais que microssegundos, e o Pipedeck cortaria o resto.",
                        self.name
                    ))
                    .with_fix("Crie uma visão que converte a coluna em texto ou em microssegundos."));
                }
                Kind::Timestamp => (DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), None),
                Kind::Json | Kind::Record => (DataType::Utf8, Some("json")),
                Kind::Text | Kind::Other => (DataType::Utf8, None),
            }
        };
        let native = (NATIVE_TYPE.to_owned(), format!("bigquery:{}", self.native()));
        let logical = logical.map(|l| (LOGICAL_TYPE.to_owned(), l.to_owned()));
        let metadata: std::collections::HashMap<_, _> = std::iter::once(native).chain(logical).collect();
        Ok(Field::new(&self.name, kind, !self.required()).with_metadata(metadata))
    }

    /// O valor na forma que [`decode_rows`] lê.
    fn value(&self, cell: Value) -> Value {
        if self.repeated() || self.kind() == Kind::Record {
            if cell.is_null() {
                return Value::Null;
            }
            let mut text = String::new();
            self.document(&cell, &mut text);
            return text.into();
        }
        match (self.kind(), cell) {
            // Um texto que não é a data fica como veio, e a leitura do lote o recusa com motivo.
            (Kind::Timestamp, Value::String(s)) => stamp(&s).unwrap_or(s).into(),
            (_, cell) => cell,
        }
    }

    /// Escreve uma célula com partes como JSON. Os números saem com os dígitos que vieram.
    fn document(&self, cell: &Value, out: &mut String) {
        if self.repeated() {
            let one = Self { mode: String::new(), ..self.clone() };
            out.push('[');
            for (i, item) in cell.as_array().into_iter().flatten().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                one.document(&item["v"], out);
            }
            out.push(']');
            return;
        }
        let Some(text) = cell.as_str() else {
            let Some(cells) = cell.get("f").and_then(Value::as_array) else {
                out.push_str("null");
                return;
            };
            out.push('{');
            for (i, (column, cell)) in self.fields.iter().zip(cells).enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&Value::from(column.name.as_str()).to_string());
                out.push(':');
                column.document(&cell["v"], out);
            }
            out.push('}');
            return;
        };
        let number = || serde_json::from_str::<serde_json::Number>(text).is_ok();
        match self.kind() {
            Kind::Bool | Kind::Json => out.push_str(text),
            Kind::Int | Kind::Float | Kind::Numeric | Kind::BigNumeric if number() => out.push_str(text),
            Kind::Timestamp => {
                out.push_str(&Value::from(stamp(text).unwrap_or_else(|| text.to_owned())).to_string());
            }
            _ => out.push_str(&Value::from(text).to_string()),
        }
    }
}

fn stamp(micros: &str) -> Option<String> {
    let at = DateTime::from_timestamp_micros(micros.parse().ok()?)?;
    Some(at.to_rfc3339_opts(SecondsFormat::Micros, true))
}

/// O resultado de uma consulta não diz o tamanho de `NUMERIC(10, 2)`. A tabela diz.
pub fn refine(result: &mut [Column], table: &[Column]) {
    for column in result {
        let Some(known) = table.iter().find(|c| c.name == column.name) else { continue };
        if known.kind() == column.kind() && known.repeated() == column.repeated() {
            *column = known.clone();
        }
    }
}

/// As colunas que são da pessoa.
pub fn own(columns: &[Column]) -> impl Iterator<Item = (usize, &Column)> {
    columns.iter().enumerate().filter(|(_, c)| !c.name.starts_with(RESERVED_PREFIX))
}

pub fn schema(columns: &[Column]) -> Result<SchemaRef> {
    Ok(Arc::new(Schema::new(own(columns).map(|(_, c)| c.field()).collect::<Result<Vec<_>>>()?)))
}

pub struct Refused {
    pub row: usize,
    pub record: Value,
    pub reason: String,
}

/// Monta um lote com as linhas de uma página. As que não cabem no tipo voltam à parte, com o motivo.
pub fn decode(columns: &[Column], rows: Vec<Vec<Value>>) -> Result<(RecordBatch, Vec<Refused>)> {
    let schema = schema(columns)?;
    let rows: Vec<Value> = rows
        .into_iter()
        .map(|mut cells| {
            let record: Map<String, Value> = own(columns)
                .map(|(i, c)| (c.name.clone(), cells.get_mut(i).map_or(Value::Null, |v| c.value(v.take()))))
                .collect();
            Value::Object(record)
        })
        .collect();
    let (batch, _, rejects) = decode_rows(&rows, &schema)?;
    let refused =
        rejects.into_iter().map(|r| Refused { row: r.row, record: rows[r.row].clone(), reason: r.reason }).collect();
    Ok((batch, refused))
}

#[cfg(test)]
mod tests {
    use pipedeck_core::json::encode_rows;
    use serde_json::json;

    use super::*;

    fn columns(fields: Value) -> Vec<Column> {
        serde_json::from_value(fields).expect("colunas")
    }

    #[test]
    fn todos_os_tipos_chegam_sem_perda() {
        let columns = columns(json!([
            {"name": "id", "type": "INTEGER", "mode": "REQUIRED"},
            {"name": "ok", "type": "BOOLEAN"},
            {"name": "f", "type": "FLOAT"},
            {"name": "n", "type": "NUMERIC"},
            {"name": "p", "type": "NUMERIC", "precision": "10", "scale": "2"},
            {"name": "b", "type": "BIGNUMERIC"},
            {"name": "t", "type": "STRING", "maxLength": "20"},
            {"name": "x", "type": "BYTES"},
            {"name": "d", "type": "DATE"},
            {"name": "h", "type": "TIME"},
            {"name": "l", "type": "DATETIME"},
            {"name": "z", "type": "TIMESTAMP"},
            {"name": "j", "type": "JSON"},
            {"name": "g", "type": "GEOGRAPHY"},
            {"name": "_pipedeck_load", "type": "INTEGER"},
        ]));
        let whole = "9".repeat(38);
        let big = format!("{whole}.{whole}");
        let row = vec![
            json!("-9223372036854775808"),
            json!("true"),
            json!("0.30000000000000004"),
            json!("-99999999999999999999999999999.999999999"),
            json!("10.5"),
            json!(big),
            json!("ação \"x\"\n"),
            json!("AP8K"),
            json!("0001-01-01"),
            json!("23:59:59.999999"),
            json!("9999-12-31T23:59:59.999999"),
            json!("1798677542448123"),
            json!("{\"n\":1.10000000000000000001}"),
            json!("POINT(1 2)"),
            json!("7"),
        ];
        let empty = std::iter::once(json!("1")).chain(vec![Value::Null; 14]).collect();
        let (batch, refused) = decode(&columns, vec![row, empty]).expect("lote");
        assert!(refused.is_empty(), "{}", refused[0].reason);
        assert!(batch.column_by_name("_pipedeck_load").is_none());
        let back = encode_rows(&batch, 0..2).expect("linhas");
        assert_eq!(
            back[0],
            json!({
                "id": "-9223372036854775808", "ok": true, "f": 0.300_000_000_000_000_04,
                "n": "-99999999999999999999999999999.999999999", "p": "10.50", "b": big, "t": "ação \"x\"\n",
                "x": "AP8K", "d": "0001-01-01", "h": "23:59:59.999999", "l": "9999-12-31T23:59:59.999999",
                "z": "2026-12-31T00:39:02.448123Z", "j": "{\"n\":1.10000000000000000001}", "g": "POINT(1 2)",
            })
        );
        assert!(back[1].as_object().expect("linha").iter().all(|(k, v)| k == "id" || v.is_null()));
        assert_eq!(batch.schema().field(4).metadata()[NATIVE_TYPE], "bigquery:numeric(10,2)");
    }

    #[test]
    fn numero_especial_e_lido() {
        let columns = columns(json!([{"name": "f", "type": "FLOAT64"}]));
        let rows = ["NaN", "Infinity", "-Infinity"].map(|v| vec![json!(v)]).to_vec();
        let (batch, refused) = decode(&columns, rows).expect("lote");
        assert!(refused.is_empty());
        assert_eq!(
            encode_rows(&batch, 0..3).expect("linhas"),
            [json!({"f": "NaN"}), json!({"f": "inf"}), json!({"f": "-inf"})]
        );
    }

    #[test]
    fn lista_e_documento_viram_json_com_todos_os_digitos() {
        let columns = columns(json!([
            {"name": "tags", "type": "STRING", "mode": "REPEATED"},
            {"name": "itens", "type": "RECORD", "mode": "REPEATED", "fields": [
                {"name": "sku \"a\"", "type": "STRING"},
                {"name": "preco", "type": "NUMERIC"},
                {"name": "em", "type": "TIMESTAMP"},
                {"name": "extra", "type": "JSON"},
                {"name": "dono", "type": "STRUCT", "fields": [{"name": "ok", "type": "BOOL"}, {"name": "f", "type": "FLOAT"}]},
            ]},
        ]));
        let item = json!({"v": {"f": [
            {"v": "a\"b"}, {"v": "1.10000000000000000001"}, {"v": "0"}, {"v": "{\"k\":[1]}"},
            {"v": {"f": [{"v": "false"}, {"v": "NaN"}]}},
        ]}});
        let gap = json!({"v": {"f": [{"v": null}, {"v": null}, {"v": null}, {"v": null}, {"v": null}]}});
        let (batch, _) =
            decode(&columns, vec![vec![json!([{"v": "x"}, {"v": "y"}]), json!([item, gap])]]).expect("lote");
        let back = encode_rows(&batch, [0]).expect("linha");
        assert_eq!(back[0]["tags"], json!("[\"x\",\"y\"]"));
        assert_eq!(
            back[0]["itens"],
            json!(concat!(
                r#"[{"sku \"a\"":"a\"b","preco":1.10000000000000000001,"em":"1970-01-01T00:00:00.000000Z","#,
                r#""extra":{"k":[1]},"dono":{"ok":false,"f":"NaN"}},"#,
                r#"{"sku \"a\"":null,"preco":null,"em":null,"extra":null,"dono":null}]"#
            ))
        );
        assert!(back[0]["itens"].as_str().is_some_and(|t| serde_json::from_str::<Value>(t).is_ok()));
    }

    #[test]
    fn valor_maior_que_o_tipo_e_recusado_e_o_resto_entra() {
        let columns = columns(json!([{"name": "b", "type": "BIGNUMERIC"}]));
        let (batch, refused) = decode(&columns, vec![vec![json!("5".repeat(39))], vec![json!("1.5")]]).expect("lote");
        assert_eq!((batch.num_rows(), refused.len(), refused[0].row), (1, 1, 0));
        assert!(!refused[0].reason.contains("555"));
    }

    #[test]
    fn data_com_picossegundos_para_a_leitura() {
        let columns = columns(json!([{"name": "z", "type": "TIMESTAMP", "timestampPrecision": "12"}]));
        assert!(schema(&columns).is_err());
    }

    #[test]
    fn tamanho_do_decimal_vem_da_tabela() {
        let table = columns(json!([{"name": "p", "type": "NUMERIC", "precision": "10", "scale": "2"}]));
        let mut result = columns(json!([{"name": "p", "type": "NUMERIC"}, {"name": "q", "type": "NUMERIC"}]));
        refine(&mut result, &table);
        assert_eq!((result[0].digits(), result[1].digits()), ((8, 2), (29, 9)));
    }
}
