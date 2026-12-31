//! Os valores na gravação. Toda coluna da tabela de apoio é texto, e a transação converte o texto para o tipo final.
//!
//! O BigQuery arredonda um decimal que não cabe e recusa a entrega inteira por um valor ruim. Por isso cada valor é
//! conferido aqui, e só a linha ruim fica de fora.

use std::{borrow::Cow, collections::HashSet, fmt::Write};

use arrow::{
    array::{Array, ArrayRef, AsArray},
    datatypes::{
        DataType, Date32Type, Decimal128Type, Decimal256Type, Field, Float32Type, Float64Type, Int8Type, Int16Type,
        Int32Type, Int64Type, Time64MicrosecondType, TimeUnit, TimestampMicrosecondType, UInt8Type, UInt16Type,
        UInt32Type, UInt64Type,
    },
};
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::Datelike;
use pipedeck_core::{
    Error, Result,
    change::LOGICAL_TYPE,
    json::{is_json, label},
};
use serde::{Deserialize, Deserializer, de};
use serde_json::{Value, json, value::RawValue};

use crate::types::{Column, Kind};

/// O maior documento dentro de documento que vale a pena conferir.
const DEPTH: usize = 100;

/// Uma coluna do destino que recebe dados.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Slot {
    /// O nome como está no destino. O BigQuery não separa maiúsculas de minúsculas.
    pub name: String,
    pub kind: Kind,
    pub required: bool,
    whole: u32,
    scale: u32,
    max: Option<usize>,
}

fn logical(field: &Field) -> Option<&str> {
    field.metadata().get(LOGICAL_TYPE).map(String::as_str)
}

/// O tipo de uma coluna nova.
pub fn create_type(field: &Field) -> Result<&'static str> {
    let decimal = |p: u8, s: i8| {
        let (whole, scale) = (i16::from(p) - i16::from(s), s);
        match (whole <= 29 && scale <= 9, whole <= 38 && scale <= 38) {
            (true, _) => "NUMERIC",
            (_, true) => "BIGNUMERIC",
            // Texto guarda todos os dígitos.
            _ => "STRING",
        }
    };
    Ok(match field.data_type() {
        DataType::Boolean => "BOOLEAN",
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => "INTEGER",
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 => "INTEGER",
        DataType::UInt64 => "NUMERIC",
        DataType::Float32 | DataType::Float64 => "FLOAT",
        DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => decimal(*p, *s),
        DataType::Utf8 if is_json(field) => "JSON",
        DataType::Utf8 if logical(field) == Some("decimal") => "BIGNUMERIC",
        DataType::Utf8 => "STRING",
        DataType::Binary => "BYTES",
        DataType::Date32 => "DATE",
        DataType::Time64(TimeUnit::Microsecond) => "TIME",
        DataType::Timestamp(TimeUnit::Microsecond, None) => "DATETIME",
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => "TIMESTAMP",
        _ => {
            return Err(Error::internal(format!("a coluna {} tem um tipo que o BigQuery não recebe", field.name())));
        }
    })
}

pub fn create_column(field: &Field) -> Result<Value> {
    Ok(json!({"name": field.name(), "type": create_type(field)?, "mode": "NULLABLE"}))
}

/// Liga uma coluna do pipeline à do destino. Só aceita uma conversão que guarda o valor inteiro.
pub fn bind(field: &Field, column: &Column, table: &str) -> Result<Slot> {
    let kind = column.kind();
    let text = matches!(field.data_type(), DataType::Utf8);
    let fits = !column.repeated()
        && match field.data_type() {
            DataType::Boolean => matches!(kind, Kind::Bool | Kind::Text),
            t if t.is_integer() => {
                matches!(kind, Kind::Int | Kind::Numeric | Kind::BigNumeric | Kind::Float | Kind::Text)
            }
            DataType::Decimal128(..) | DataType::Decimal256(..) => {
                matches!(kind, Kind::Int | Kind::Numeric | Kind::BigNumeric | Kind::Text)
            }
            DataType::Float32 | DataType::Float64 => matches!(kind, Kind::Float | Kind::Text),
            DataType::Utf8 if is_json(field) => matches!(kind, Kind::Json | Kind::Text),
            DataType::Utf8 if logical(field) == Some("decimal") => {
                matches!(kind, Kind::Int | Kind::Numeric | Kind::BigNumeric | Kind::Text)
            }
            DataType::Binary => kind == Kind::Bytes,
            DataType::Date32 => matches!(kind, Kind::Date | Kind::Text),
            DataType::Time64(_) => matches!(kind, Kind::Time | Kind::Text),
            DataType::Timestamp(_, None) => matches!(kind, Kind::DateTime | Kind::Text),
            DataType::Timestamp(_, Some(_)) => matches!(kind, Kind::Timestamp | Kind::Text),
            _ => text && kind == Kind::Text,
        };
    if !fits {
        return Err(Error::invalid(format!(
            "A coluna {} de {table} é {} no BigQuery, e o que chega é {}.",
            column.name,
            column.native(),
            label(field)
        ))
        .with_fix("Converta a coluna em uma etapa, ou use outro nome para ela no destino."));
    }
    let (whole, scale) = column.digits();
    Ok(Slot {
        name: column.name.clone(),
        kind,
        required: column.required(),
        whole,
        scale,
        max: column.max_length.as_ref().and_then(|n| n.parse().ok()),
    })
}

impl Slot {
    /// A expressão que leva o texto da tabela de apoio ao tipo final.
    pub fn cast(&self, text: &str) -> String {
        let to = match self.kind {
            Kind::Text => return text.to_owned(),
            Kind::Bytes => return format!("FROM_BASE64({text})"),
            // Os números já foram conferidos em `json_reason`.
            Kind::Json => return format!("PARSE_JSON({text}, wide_number_mode=>'round')"),
            Kind::Bool => "BOOL",
            Kind::Int => "INT64",
            Kind::Float => "FLOAT64",
            Kind::Numeric => "NUMERIC",
            Kind::BigNumeric => "BIGNUMERIC",
            Kind::Date => "DATE",
            Kind::Time => "TIME",
            Kind::DateTime => "DATETIME",
            // `bind` não deixa os outros tipos passarem.
            Kind::Timestamp | Kind::Record | Kind::Other => "TIMESTAMP",
        };
        format!("CAST({text} AS {to})")
    }

    fn refuse(&self, why: &str) -> String {
        format!("A coluna {} {why}.", self.name)
    }

    /// O texto de um valor, já conferido. `Err` é o motivo da recusa, sem o valor.
    pub fn text<'a>(&self, array: &'a ArrayRef, row: usize) -> Result<Cow<'a, str>, String> {
        let text = value_text(array, row).ok_or_else(|| self.refuse("tem uma data que não existe"))?;
        let whole = || self.refuse("tem um número que não cabe em INT64");
        match self.kind {
            Kind::Int => {
                let plain = match text.split_once('.') {
                    Some((plain, rest)) if rest.bytes().all(|b| b == b'0') => plain,
                    Some(_) => return Err(self.refuse("tem um número com casas, e o destino é INT64")),
                    None => &text,
                };
                plain.parse::<i64>().map_err(|_| whole())?;
                Ok(Cow::Owned(plain.to_owned()))
            }
            Kind::Numeric | Kind::BigNumeric => {
                let size = digits(&text).ok_or_else(|| self.refuse("tem um valor que não é um decimal"))?;
                if size.0 > self.whole as usize || size.1 > self.scale as usize {
                    return Err(self.refuse(&format!(
                        "tem um número que não cabe em {} dígitos inteiros e {} casas",
                        self.whole, self.scale
                    )));
                }
                Ok(text)
            }
            // Um inteiro acima de 2^53 perderia os últimos dígitos.
            Kind::Float if array.data_type().is_integer() => match text.parse::<i64>() {
                Ok(n) if n.unsigned_abs() <= 1 << 53 => Ok(text),
                _ => Err(self.refuse("tem um inteiro que FLOAT64 não guarda com exatidão")),
            },
            Kind::Text if self.max.is_some_and(|m| text.chars().count() > m) => {
                Err(self.refuse("tem um texto maior que o limite dela"))
            }
            Kind::Bytes if self.max.is_some_and(|m| array.as_binary::<i32>().value(row).len() > m) => {
                Err(self.refuse("tem mais bytes que o limite dela"))
            }
            Kind::Json => match json_reason(&text) {
                Some(why) => Err(self.refuse(why)),
                None => Ok(text),
            },
            Kind::Date | Kind::DateTime | Kind::Timestamp if !(1..=9999).contains(&year(array, row)) => {
                Err(self.refuse("tem uma data fora dos anos 1 a 9999"))
            }
            _ => Ok(text),
        }
    }

    /// O texto de um valor de chave. Dois valores que o BigQuery trata como iguais precisam ter o mesmo texto.
    pub fn key<'a>(&self, array: &'a ArrayRef, row: usize) -> Result<Cow<'a, str>, String> {
        if array.is_null(row) {
            return Err(self.refuse("é da chave e está vazia"));
        }
        let text = self.text(array, row)?;
        match self.kind {
            Kind::Json => Err(self.refuse("é um JSON, e o BigQuery não compara JSON")),
            Kind::Float if text.parse::<f64>().is_ok_and(f64::is_nan) => {
                Err(self.refuse("é da chave e não é um número"))
            }
            // `+ 0.0` tira o sinal do zero.
            Kind::Float => Ok(text.parse::<f64>().map_or(text, |f| format!("{:?}", f + 0.0).into())),
            Kind::Int | Kind::Numeric | Kind::BigNumeric => Ok(plain(&text).into()),
            _ => Ok(text),
        }
    }
}

/// Um decimal sem o que não muda o valor: `+7`, `007.0` e `7` são o mesmo número.
fn plain(text: &str) -> String {
    let (sign, body) = text.strip_prefix('-').map_or(("", text), |t| ("-", t));
    let (whole, scale) = body.split_once('.').unwrap_or((body, ""));
    let (whole, scale) = (whole.trim_start_matches(['+', '0']), scale.trim_end_matches('0'));
    if whole.is_empty() && scale.is_empty() { "0".into() } else { format!("{sign}{whole}.{scale}") }
}

fn year(array: &ArrayRef, row: usize) -> i32 {
    let date = match array.data_type() {
        DataType::Date32 => array.as_primitive::<Date32Type>().value_as_date(row),
        DataType::Timestamp(..) => {
            array.as_primitive::<TimestampMicrosecondType>().value_as_datetime(row).map(|t| t.date())
        }
        _ => return 1,
    };
    date.map_or(0, |d| d.year())
}

fn value_text(array: &ArrayRef, row: usize) -> Option<Cow<'_, str>> {
    macro_rules! plain {
        ($t:ty) => {
            array.as_primitive::<$t>().value(row).to_string()
        };
    }
    Some(Cow::Owned(match array.data_type() {
        DataType::Utf8 => return Some(array.as_string::<i32>().value(row).into()),
        DataType::Boolean => array.as_boolean().value(row).to_string(),
        DataType::Int8 => plain!(Int8Type),
        DataType::Int16 => plain!(Int16Type),
        DataType::Int32 => plain!(Int32Type),
        DataType::Int64 => plain!(Int64Type),
        DataType::UInt8 => plain!(UInt8Type),
        DataType::UInt16 => plain!(UInt16Type),
        DataType::UInt32 => plain!(UInt32Type),
        DataType::UInt64 => plain!(UInt64Type),
        // `Debug` tem os dígitos que levam de volta ao mesmo número.
        DataType::Float32 => format!("{:?}", array.as_primitive::<Float32Type>().value(row)),
        DataType::Float64 => format!("{:?}", array.as_primitive::<Float64Type>().value(row)),
        DataType::Decimal128(..) => array.as_primitive::<Decimal128Type>().value_as_string(row),
        DataType::Decimal256(..) => array.as_primitive::<Decimal256Type>().value_as_string(row),
        DataType::Binary => STANDARD.encode(array.as_binary::<i32>().value(row)),
        DataType::Date32 => array.as_primitive::<Date32Type>().value_as_date(row)?.to_string(),
        DataType::Time64(_) => {
            array.as_primitive::<Time64MicrosecondType>().value_as_time(row)?.format("%H:%M:%S%.6f").to_string()
        }
        DataType::Timestamp(_, zone) => {
            let at = array.as_primitive::<TimestampMicrosecondType>().value_as_datetime(row)?;
            let mut text = String::with_capacity(27);
            _ = write!(text, "{}", at.format("%Y-%m-%dT%H:%M:%S%.6f"));
            if zone.is_some() {
                text.push('Z');
            }
            text
        }
        _ => return None,
    }))
}

/// Quantos dígitos um decimal usa antes e depois da vírgula, sem os zeros que não contam.
fn digits(text: &str) -> Option<(usize, usize)> {
    let body = text.strip_prefix(['-', '+']).unwrap_or(text);
    let (whole, scale) = body.split_once('.').unwrap_or((body, ""));
    let plain = |t: &str| t.bytes().all(|b| b.is_ascii_digit());
    if whole.len() + scale.len() == 0 || !plain(whole) || !plain(scale) {
        return None;
    }
    Some((whole.trim_start_matches('0').len(), scale.trim_end_matches('0').len()))
}

/// Por que o tipo `JSON` do BigQuery mudaria este documento. Ele guarda um número com casas como `FLOAT64`, e de duas
/// chaves iguais guarda uma.
fn json_reason(text: &str) -> Option<&'static str> {
    match serde_json::from_str::<&RawValue>(text) {
        Ok(raw) => part_reason(raw, 0),
        Err(_) => Some("tem um JSON que não é válido"),
    }
}

fn part_reason(raw: &RawValue, depth: usize) -> Option<&'static str> {
    struct Parts<'a>(Vec<&'a RawValue>, bool);
    impl<'de: 'a, 'a> Deserialize<'de> for Parts<'a> {
        fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            struct Visit;
            impl<'de> de::Visitor<'de> for Visit {
                type Value = Parts<'de>;
                fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("um documento ou uma lista")
                }
                fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                    let mut parts = Vec::new();
                    while let Some(part) = seq.next_element()? {
                        parts.push(part);
                    }
                    Ok(Parts(parts, false))
                }
                fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                    let (mut parts, mut names, mut twice) = (Vec::new(), HashSet::new(), false);
                    while let Some((name, part)) = map.next_entry::<String, &'de RawValue>()? {
                        twice |= !names.insert(name);
                        parts.push(part);
                    }
                    Ok(Parts(parts, twice))
                }
            }
            d.deserialize_any(Visit)
        }
    }
    let text = raw.get();
    match text.as_bytes().first() {
        Some(b'{' | b'[') if depth >= DEPTH => Some("tem um JSON com documentos demais um dentro do outro"),
        Some(b'{' | b'[') => match serde_json::from_str::<Parts<'_>>(text) {
            Ok(Parts(_, true)) => Some("tem um JSON com a mesma chave duas vezes"),
            Ok(Parts(parts, _)) => parts.into_iter().find_map(|p| part_reason(p, depth + 1)),
            Err(_) => Some("tem um JSON que não é válido"),
        },
        // Um código como `\ud800` sozinho não é um caractere. O leitor de JSON do GoogleSQL, o SQL do BigQuery, para com um
        // erro nele, e a transação inteira cairia por uma linha.
        Some(b'"') if text.contains("\\u") && serde_json::from_str::<String>(text).is_err() => {
            Some("tem um JSON com metade de um caractere, como \\ud800. Crie a coluna como STRING no destino")
        }
        Some(b'-' | b'0'..=b'9') if !exact(text) => {
            Some("tem um JSON com um número que o BigQuery arredondaria. Crie a coluna como STRING no destino")
        }
        _ => None,
    }
}

/// Informa se um número do JSON volta igual depois de passar por `INT64`, `UINT64` ou `FLOAT64`.
fn exact(text: &str) -> bool {
    if text.parse::<i64>().is_ok() || text.parse::<u64>().is_ok() {
        return true;
    }
    // O sinal, os dígitos que contam e a posição da vírgula.
    let parts = |t: &str| {
        let (sign, t) = t.strip_prefix('-').map_or((false, t), |t| (true, t));
        let (number, power) = t.split_once(['e', 'E']).unwrap_or((t, "0"));
        let (whole, scale) = number.split_once('.').unwrap_or((number, ""));
        let all = format!("{whole}{scale}");
        let trimmed = all.trim_end_matches('0');
        let power = power.trim_start_matches('+').parse::<i64>().ok()?;
        let power = power.checked_sub(scale.len() as i64)?.checked_add((all.len() - trimmed.len()) as i64)?;
        let kept = trimmed.trim_start_matches('0');
        Some(if kept.is_empty() { (false, String::new(), 0) } else { (sign, kept.to_owned(), power) })
    };
    text.parse::<f64>().is_ok_and(|f| f.is_finite() && parts(text).is_some_and(|p| Some(p) == parts(&format!("{f:e}"))))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::{
        array::{
            Date32Array, Decimal128Array, Float64Array, Int64Array, StringArray, TimestampMicrosecondArray, UInt64Array,
        },
        datatypes::{DataType::*, i256},
    };
    use pipedeck_core::json::json_field;

    use super::*;

    fn column(kind: &str) -> Column {
        Column { name: "c".into(), kind: kind.into(), ..Column::default() }
    }
    fn slot(field: &Field, column: &Column) -> Slot {
        bind(field, column, "d.t").expect("aceita")
    }
    fn text(array: impl Array + 'static, field: &Field, column: &Column) -> Result<String, String> {
        let array: ArrayRef = Arc::new(array);
        slot(field, column).text(&array, 0).map(Cow::into_owned)
    }

    #[test]
    fn tipo_novo_guarda_o_valor_inteiro() {
        let make = |t: DataType| create_type(&Field::new("c", t, true)).expect("tipo");
        assert_eq!(make(Decimal128(38, 9)), "NUMERIC");
        assert_eq!(make(Decimal128(38, 0)), "BIGNUMERIC");
        assert_eq!(make(Decimal256(76, 38)), "BIGNUMERIC");
        assert_eq!(make(Decimal256(76, 2)), "STRING");
        assert_eq!(make(UInt64), "NUMERIC");
        assert_eq!(create_type(&json_field("j", true)).expect("json"), "JSON");
        assert!(create_type(&Field::new("c", LargeUtf8, true)).is_err());
    }

    #[test]
    fn coluna_que_mudaria_o_valor_e_recusada() {
        let field = |t: DataType| Field::new("c", t, true);
        for (from, to) in [(Decimal128(10, 2), "FLOAT"), (Utf8, "INTEGER"), (Float64, "NUMERIC"), (Date32, "TIMESTAMP")]
        {
            let error = bind(&field(from), &column(to), "d.t").expect_err(to);
            assert!(error.message.contains("d.t"), "{}", error.message);
        }
        let list = Column { mode: "REPEATED".into(), ..column("STRING") };
        assert!(bind(&field(Utf8), &list, "d.t").is_err());
    }

    #[test]
    fn numero_fora_do_limite_e_recusado_em_vez_de_arredondado() {
        let decimal = |v: i128| Decimal128Array::from(vec![v]).with_precision_and_scale(20, 4).expect("decimal");
        let field = Field::new("c", Decimal128(20, 4), true);
        let small = Column { precision: Some("10".into()), scale: Some("2".into()), ..column("NUMERIC") };
        assert_eq!(text(decimal(123_400), &field, &small).as_deref(), Ok("12.3400"));
        let refused = text(decimal(123_450), &field, &small).expect_err("três casas");
        assert!(refused.contains("8 dígitos inteiros e 2 casas") && !refused.contains("12.3"), "{refused}");
        assert!(text(decimal(1_234_567_890_000), &field, &small).is_err(), "nove dígitos inteiros");
        assert_eq!(text(decimal(70_000), &field, &column("INTEGER")).as_deref(), Ok("7"));
        assert!(text(decimal(75_000), &field, &column("INTEGER")).is_err());
        let big = Field::new("c", UInt64, true);
        assert!(text(UInt64Array::from(vec![u64::MAX]), &big, &column("INT64")).is_err());
        assert!(text(UInt64Array::from(vec![u64::MAX]), &big, &column("NUMERIC")).is_ok());
        let int = Field::new("c", Int64, true);
        assert!(text(Int64Array::from(vec![(1 << 53) + 1]), &int, &column("FLOAT")).is_err());
        let loose = Field::new("c", Utf8, true).with_metadata([(LOGICAL_TYPE.to_owned(), "decimal".to_owned())]);
        assert!(text(StringArray::from(vec!["NaN"]), &loose, &column("BIGNUMERIC")).is_err());
        assert_eq!(digits(&i256::MAX.to_string()), Some((77, 0)));
    }

    #[test]
    fn data_fora_do_calendario_do_bigquery_e_recusada() {
        let field = Field::new("c", Date32, true);
        assert_eq!(text(Date32Array::from(vec![-719_162]), &field, &column("DATE")).as_deref(), Ok("0001-01-01"));
        assert!(text(Date32Array::from(vec![-719_163]), &field, &column("DATE")).is_err());
        let zoned = Field::new("c", Timestamp(TimeUnit::Microsecond, Some("UTC".into())), true);
        let at = |v: i64| TimestampMicrosecondArray::from(vec![v]).with_timezone("UTC");
        assert_eq!(text(at(-1), &zoned, &column("TIMESTAMP")).as_deref(), Ok("1969-12-31T23:59:59.999999Z"));
        assert!(text(at(253_402_300_800_000_000), &zoned, &column("TIMESTAMP")).is_err(), "ano 10000");
    }

    #[test]
    fn texto_maior_que_o_limite_e_recusado() {
        let small = Column { max_length: Some("2".into()), ..column("STRING") };
        let field = Field::new("c", Utf8, true);
        assert_eq!(text(StringArray::from(vec!["çã"]), &field, &small).as_deref(), Ok("çã"));
        assert!(text(StringArray::from(vec!["abc"]), &field, &small).is_err());
    }

    #[test]
    fn json_que_o_bigquery_mudaria_e_recusado() {
        for good in [
            "{\"a\":1.10,\"b\":[1e3,-0.0,18446744073709551615,0.1]}",
            "null",
            "\"x\"",
            "1.0E+2",
            "[]",
            r#""\ud83d\ude00\u0041""#,
        ] {
            assert_eq!(json_reason(good), None, "{good}");
        }
        for bad in [
            "1.10000000000000000001",
            "[18446744073709551616123]",
            "{\"a\":1,\"a\":2}",
            "{",
            "1e999",
            "",
            r#"{"a":"\ud800"}"#,
        ] {
            assert!(json_reason(bad).is_some(), "{bad}");
        }
        let deep = format!("{}{}", "[".repeat(200), "]".repeat(200));
        assert!(json_reason(&deep).is_some());
        // Uma coluna de texto guarda o documento byte a byte.
        let raw = "{\"a\": 1.10000000000000000001}";
        assert_eq!(text(StringArray::from(vec![raw]), &json_field("c", true), &column("STRING")).as_deref(), Ok(raw));
    }

    #[test]
    fn chaves_iguais_no_bigquery_tem_o_mesmo_texto() {
        let float = slot(&Field::new("c", Float64, true), &column("FLOAT"));
        let array: ArrayRef = Arc::new(Float64Array::from(vec![Some(-0.0), Some(0.0), Some(f64::NAN), None]));
        assert_eq!(float.key(&array, 0), float.key(&array, 1));
        assert!(float.key(&array, 2).is_err() && float.key(&array, 3).is_err());
    }
}
