//! Valores do BSON em colunas e em texto JSON.
//!
//! O texto tem dois estilos. [`Style::Plain`] é para quem lê uma coluna: data, decimal e `ObjectId` viram texto.
//! [`Style::Extended`] é o Extended JSON do MongoDB, que diz o tipo de cada valor e volta igual.

use std::{collections::HashSet, fmt::Write};

use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, Datelike, SecondsFormat, Utc};
use mongodb::bson::{
    RawBsonRef, RawDocument,
    raw::{RawBinaryRef, Result as RawResult},
    spec::BinarySubtype,
};
use pipedeck_core::infer::{Cell, Kind};
use serde_json::value::RawValue;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Style {
    Plain,
    Extended,
}

/// Por que um valor não pôde ser lido. Nunca cita o valor.
pub type Broken = String;

pub fn whole<T>(value: RawResult<T>) -> Result<T, Broken> {
    value.map_err(|_| "O documento tem um valor que não segue o formato do BSON.".into())
}

/// Data e hora em UTC. `None`: o ano está fora do calendário que o Pipedeck lê.
pub fn date(millis: i64) -> Option<DateTime<Utc>> {
    DateTime::from_timestamp_millis(millis).filter(|t| (1..=9999).contains(&t.year()))
}

fn date_text(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// A forma do Extended JSON: sem as casas quando elas são zero.
fn extended_date(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(
        if at.timestamp_subsec_millis() == 0 { SecondsFormat::Secs } else { SecondsFormat::Millis },
        true,
    )
}

/// O decimal sem expoente, com todos os dígitos: `1.5E+3` vira `1500`.
pub fn plain_decimal(text: &str) -> String {
    let (sign, digits) = text.strip_prefix('-').map_or(("", text), |rest| ("-", rest));
    let Some((number, power)) = digits.split_once('E') else { return text.to_owned() };
    let Ok(power) = power.parse::<i64>() else { return text.to_owned() };
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    let digits = format!("{whole}{fraction}");
    let point = whole.len() as i64 + power;
    let zeros = |n: i64| "0".repeat(usize::try_from(n).unwrap_or(0));
    let text = if point <= 0 {
        format!("0.{}{digits}", zeros(-point))
    } else if point >= digits.len() as i64 {
        format!("{digits}{}", zeros(point - digits.len() as i64))
    } else {
        // `point` está entre 1 e o número de dígitos.
        let (whole, fraction) = digits.split_at(point as usize);
        format!("{whole}.{fraction}")
    };
    let trimmed = text.trim_start_matches('0');
    let text = if trimmed.is_empty() || trimmed.starts_with('.') { format!("0{trimmed}") } else { trimmed.to_owned() };
    format!("{sign}{text}")
}

pub fn uuid_text(value: RawBinaryRef<'_>) -> Option<String> {
    if value.subtype != BinarySubtype::Uuid {
        return None;
    }
    let bytes: [u8; 16] = value.bytes.try_into().ok()?;
    Some(mongodb::bson::Uuid::from_bytes(bytes).to_string())
}

/// O tipo da coluna que guarda este valor.
pub fn kind(value: RawBsonRef<'_>) -> Kind {
    const SAFE: u64 = 1 << 53;
    match value {
        RawBsonRef::Null | RawBsonRef::Undefined => Kind::Null,
        RawBsonRef::Boolean(_) => Kind::Bool,
        RawBsonRef::Int32(_) => Kind::Int,
        RawBsonRef::Int64(v) if v.unsigned_abs() <= SAFE => Kind::Int,
        RawBsonRef::Int64(_) => Kind::BigInt,
        RawBsonRef::Double(_) => Kind::Float,
        RawBsonRef::Decimal128(_) => Kind::Decimal,
        RawBsonRef::String(_) | RawBsonRef::Symbol(_) | RawBsonRef::ObjectId(_) => Kind::Text,
        RawBsonRef::DateTime(_) => Kind::Timestamp,
        RawBsonRef::Binary(b) if uuid_text(b).is_some() => Kind::Uuid,
        RawBsonRef::Binary(_) => Kind::Binary,
        // Listas, documentos e os tipos que só o MongoDB tem.
        _ => Kind::Json,
    }
}

/// O valor na forma da coluna que [`kind`] escolhe.
pub fn cell(value: RawBsonRef<'_>) -> Result<Cell, Broken> {
    let kind = kind(value);
    Ok(match value {
        RawBsonRef::Null | RawBsonRef::Undefined => Cell::new(kind, serde_json::Value::Null),
        RawBsonRef::Boolean(v) => Cell::new(kind, v),
        RawBsonRef::Int32(v) => Cell::new(kind, v),
        RawBsonRef::Int64(v) => Cell::new(kind, v),
        RawBsonRef::Double(v) if v.is_finite() => Cell::new(kind, v),
        RawBsonRef::Double(v) => Cell::new(kind, v.to_string()),
        RawBsonRef::Decimal128(v) => Cell::new(kind, plain_decimal(&v.to_string())),
        RawBsonRef::String(v) | RawBsonRef::Symbol(v) => Cell::new(kind, v),
        RawBsonRef::ObjectId(v) => Cell::new(kind, v.to_hex()),
        RawBsonRef::DateTime(v) => match date(v.timestamp_millis()) {
            Some(at) => Cell::new(kind, date_text(at)),
            None => return Err("A data está fora dos anos de 1 a 9999.".into()),
        },
        RawBsonRef::Binary(v) => Cell::new(kind, uuid_text(v).unwrap_or_else(|| STANDARD.encode(v.bytes))),
        other => raw(json(other, Style::Plain)?)?,
    })
}

/// Um texto JSON pronto em uma célula.
pub fn raw(text: String) -> Result<Cell, Broken> {
    let text = RawValue::from_string(text).map_err(|_| "O documento não virou um JSON válido.")?;
    Ok(Cell::raw_json(text))
}

pub fn json(value: RawBsonRef<'_>, style: Style) -> Result<String, Broken> {
    let mut out = String::new();
    write(&mut out, value, style)?;
    Ok(out)
}

/// O documento inteiro em texto.
pub fn document(doc: &RawDocument, style: Style) -> Result<String, Broken> {
    json(RawBsonRef::Document(doc), style)
}

fn quote(out: &mut String, text: &str) {
    // Um texto sempre vira JSON.
    out.push_str(&serde_json::Value::from(text).to_string());
}

/// Os nomes que o Extended JSON usa para dizer o tipo de um valor. Ele não tem como escrever um campo com um deles.
const TYPED: [&str; 16] = [
    "$oid",
    "$symbol",
    "$regularExpression",
    "$numberInt",
    "$numberLong",
    "$numberDouble",
    "$numberDecimal",
    "$binary",
    "$uuid",
    "$code",
    "$timestamp",
    "$date",
    "$minKey",
    "$maxKey",
    "$dbPointer",
    "$undefined",
];

/// `{"$nome": "texto"}`.
fn typed(out: &mut String, name: &str, text: &str) {
    _ = write!(out, "{{\"{name}\":");
    quote(out, text);
    out.push('}');
}

fn write(out: &mut String, value: RawBsonRef<'_>, style: Style) -> Result<(), Broken> {
    let plain = style == Style::Plain;
    // Escrever em um `String` não falha, então os resultados de `write!` não dizem nada.
    match value {
        RawBsonRef::Document(doc) => {
            let mut names = HashSet::new();
            out.push('{');
            for (i, element) in doc.iter().enumerate() {
                let (name, value) = whole(element)?;
                if !plain && TYPED.contains(&name) {
                    // `{"$oid": "..."}` como documento voltaria como um ObjectId.
                    return Err(format!(
                        "O documento tem um campo com o nome {name}, que no Extended JSON é um tipo, e o valor voltaria diferente."
                    ));
                }
                if !names.insert(name) {
                    return Err("O documento tem o mesmo campo duas vezes, e um JSON só guarda um.".into());
                }
                if i > 0 {
                    out.push(',');
                }
                quote(out, name);
                out.push(':');
                write(out, value, style)?;
            }
            out.push('}');
        }
        RawBsonRef::Array(list) => {
            out.push('[');
            for (i, value) in list.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write(out, whole(value)?, style)?;
            }
            out.push(']');
        }
        RawBsonRef::Null => out.push_str("null"),
        RawBsonRef::Undefined if plain => out.push_str("null"),
        RawBsonRef::Undefined => out.push_str("{\"$undefined\":true}"),
        RawBsonRef::Boolean(v) => _ = write!(out, "{v}"),
        RawBsonRef::Int32(v) => _ = write!(out, "{v}"),
        RawBsonRef::Int64(v) => _ = write!(out, "{v}"),
        // `Debug` guarda o ponto decimal e os dígitos que levam de volta ao mesmo número.
        RawBsonRef::Double(v) if v.is_finite() => _ = write!(out, "{v:?}"),
        RawBsonRef::Double(v) => {
            let text = if v.is_nan() {
                "NaN"
            } else if v > 0.0 {
                "Infinity"
            } else {
                "-Infinity"
            };
            if plain { quote(out, text) } else { typed(out, "$numberDouble", text) }
        }
        RawBsonRef::Decimal128(v) if plain => quote(out, &plain_decimal(&v.to_string())),
        RawBsonRef::Decimal128(v) => typed(out, "$numberDecimal", &v.to_string()),
        RawBsonRef::String(v) => quote(out, v),
        RawBsonRef::Symbol(v) if plain => quote(out, v),
        RawBsonRef::Symbol(v) => typed(out, "$symbol", v),
        RawBsonRef::ObjectId(v) if plain => quote(out, &v.to_hex()),
        RawBsonRef::ObjectId(v) => typed(out, "$oid", &v.to_hex()),
        RawBsonRef::DateTime(v) => {
            let millis = v.timestamp_millis();
            match date(millis) {
                Some(at) if plain => quote(out, &date_text(at)),
                // O Extended JSON só aceita o texto a partir de 1970.
                Some(at) if millis >= 0 => typed(out, "$date", &extended_date(at)),
                _ => _ = write!(out, "{{\"$date\":{{\"$numberLong\":\"{millis}\"}}}}"),
            }
        }
        RawBsonRef::Binary(v) => match uuid_text(v).filter(|_| plain) {
            Some(uuid) => quote(out, &uuid),
            None if plain => quote(out, &STANDARD.encode(v.bytes)),
            None => {
                let (bytes, subtype) = (STANDARD.encode(v.bytes), u8::from(v.subtype));
                _ = write!(out, "{{\"$binary\":{{\"base64\":\"{bytes}\",\"subType\":\"{subtype:02x}\"}}}}");
            }
        },
        RawBsonRef::Timestamp(v) => {
            _ = write!(out, "{{\"$timestamp\":{{\"t\":{},\"i\":{}}}}}", v.time, v.increment);
        }
        RawBsonRef::RegularExpression(v) => {
            out.push_str("{\"$regularExpression\":{\"pattern\":");
            quote(out, v.pattern);
            out.push_str(",\"options\":");
            quote(out, v.options);
            out.push_str("}}");
        }
        RawBsonRef::JavaScriptCode(v) => typed(out, "$code", v),
        RawBsonRef::JavaScriptCodeWithScope(v) => {
            out.push_str("{\"$code\":");
            quote(out, v.code);
            out.push_str(",\"$scope\":");
            write(out, RawBsonRef::Document(v.scope), Style::Extended)?;
            out.push('}');
        }
        RawBsonRef::MinKey => out.push_str("{\"$minKey\":1}"),
        RawBsonRef::MaxKey => out.push_str("{\"$maxKey\":1}"),
        // Um tipo antigo, que o cliente lê e não deixa abrir.
        RawBsonRef::DbPointer(_) => return Err("O documento tem um DBPointer, um tipo que o MongoDB aposentou.".into()),
    }
    Ok(())
}

#[cfg(test)]
pub mod tests {
    use mongodb::bson::{
        Binary, Bson, DateTime as BsonDate, Decimal128, JavaScriptCodeWithScope, RawDocumentBuf, Regex, Timestamp, doc,
        oid::ObjectId,
    };
    use serde_json::{Value, json};

    use super::*;

    pub fn raw_doc(doc: mongodb::bson::Document) -> RawDocumentBuf {
        RawDocumentBuf::from_document(&doc).expect("BSON")
    }

    fn decimal(text: &str) -> Decimal128 {
        text.parse().expect("decimal")
    }

    /// Um valor de cada tipo do BSON.
    pub fn everything() -> mongodb::bson::Document {
        doc! {
            "oid": ObjectId::parse_str("65a1b2c3d4e5f60718293a4b").expect("id"),
            "text": "çã \"aspas\" \n \u{1F600}", "yes": true, "small": 7_i32, "big": i64::MAX, "real": 0.1 + 0.2, "round": 3.0,
            "nan": f64::NAN, "inf": f64::NEG_INFINITY, "decimal": decimal("1234567890123456789012345678.901230"),
            "power": decimal("-1.5E+3"), "date": BsonDate::from_millis(1_709_208_000_123), "old": BsonDate::from_millis(-1),
            "bytes": Binary { subtype: BinarySubtype::Generic, bytes: vec![0, 255] },
            "uuid": Binary { subtype: BinarySubtype::Uuid, bytes: (0..16).collect() },
            "other": Binary { subtype: BinarySubtype::UserDefined(0x80), bytes: vec![1] },
            "null": Bson::Null, "list": [1_i32, "a", { "b": decimal("1.10") }], "doc": { "x": { "y": BsonDate::from_millis(0) } },
            "stamp": Timestamp { time: 5, increment: 2 }, "regex": Regex { pattern: "^a\"".into(), options: "i".into() },
            "code": Bson::JavaScriptCode("f()".into()),
            "scope": JavaScriptCodeWithScope { code: "f()".into(), scope: doc! { "a": 1_i32 } },
            "symbol": Bson::Symbol("s".into()), "min": Bson::MinKey, "max": Bson::MaxKey, "undefined": Bson::Undefined,
        }
    }

    #[test]
    fn extended_json_e_o_mesmo_do_driver_e_volta_igual() {
        let all = everything();
        let text = document(&raw_doc(all.clone()), Style::Extended).expect("escreve");
        let ours: Value = serde_json::from_str(&text).expect("json");
        assert_eq!(ours, Bson::Document(all.clone()).into_relaxed_extjson());
        let Bson::Document(back) = Bson::try_from(ours).expect("lê") else { panic!("não é um documento") };
        // O formato leve guarda o número, e não se ele tinha 32 ou 64 bits.
        for (name, value) in &all {
            match value {
                Bson::Double(v) if v.is_nan() => assert!(back.get_f64(name).expect("nan").is_nan()),
                value => assert_eq!(back.get(name), Some(value), "{name}"),
            }
        }
    }

    #[test]
    fn json_simples_guarda_o_valor_sem_os_tipos_do_mongodb() {
        let doc = raw_doc(everything());
        let plain: Value = serde_json::from_str(&document(&doc, Style::Plain).expect("escreve")).expect("json");
        assert_eq!(plain["oid"], "65a1b2c3d4e5f60718293a4b");
        assert_eq!(plain["decimal"], "1234567890123456789012345678.901230");
        assert_eq!(plain["power"], "-1500");
        assert_eq!(plain["date"], "2024-02-29T12:00:00.123Z");
        assert_eq!(plain["old"], "1969-12-31T23:59:59.999Z");
        assert_eq!(plain["uuid"], "00010203-0405-0607-0809-0a0b0c0d0e0f");
        assert_eq!(plain["bytes"], "AP8=");
        assert_eq!(plain["big"], json!(i64::MAX));
        assert_eq!(plain["list"], json!([1, "a", {"b": "1.10"}]));
        assert_eq!(plain["stamp"], json!({"$timestamp": {"t": 5, "i": 2}}));
        assert_eq!(plain["inf"], "-Infinity");
    }

    #[test]
    fn decimal_sai_sem_expoente_e_com_todos_os_digitos() {
        for (text, plain) in [
            ("1.10", "1.10"),
            ("-1.5E+3", "-1500"),
            ("1E-9", "0.000000001"),
            ("1.23E-8", "0.0000000123"),
            ("0E+3", "0"),
            ("0E-9", "0.000000000"),
            ("1.234E+2", "123.4"),
            ("NaN", "NaN"),
            ("-Infinity", "-Infinity"),
        ] {
            assert_eq!(plain_decimal(text), plain, "{text}");
        }
        assert_eq!(plain_decimal("9E+6144").len(), 6145);
    }

    #[test]
    fn campo_repetido_e_data_impossivel_sao_recusados() {
        let mut twice = RawDocumentBuf::new();
        twice.append("a", 1);
        twice.append("a", 2);
        assert!(document(&twice, Style::Plain).expect_err("repetido").contains("duas vezes"));
        let far = raw_doc(doc! { "d": BsonDate::from_millis(i64::MAX) });
        let value = far.get("d").expect("lê").expect("existe");
        assert!(cell(value).is_err());
        // Dentro de um documento, o Extended JSON guarda o número.
        assert_eq!(
            json(value, Style::Extended).expect("json"),
            format!(r#"{{"$date":{{"$numberLong":"{}"}}}}"#, i64::MAX)
        );
    }

    #[test]
    fn tipo_e_valor_concordam() {
        for element in &raw_doc(everything()) {
            let (name, value) = element.expect("BSON");
            assert_eq!(cell(value).expect(name).kind, kind(value), "{name}");
        }
    }
}
