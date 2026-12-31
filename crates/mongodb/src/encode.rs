//! Linhas do Arrow em documentos BSON, sem mudar nenhum valor.
//!
//! O que não cabe no tipo do MongoDB recusa a linha, com o motivo. Só uma escolha da pessoa corta algo: com as datas no
//! tipo `Date`, os microssegundos ficam de fora, e a tela diz isso.

use std::collections::HashSet;

use arrow::{
    array::{Array, ArrayRef, AsArray, RecordBatch},
    datatypes::{
        DataType, Date32Type, Decimal128Type, Decimal256Type, Field, Float32Type, Float64Type, Int8Type, Int16Type,
        Int32Type, Int64Type, Time64MicrosecondType, TimeUnit, TimestampMicrosecondType, UInt8Type, UInt16Type,
        UInt32Type, UInt64Type,
    },
};
use chrono::{DateTime, NaiveTime, SecondsFormat};
use mongodb::bson::{
    Binary, Bson, DateTime as BsonDate, Decimal128, RawArrayBuf, RawBson, RawDocumentBuf, spec::BinarySubtype,
};
use pipedeck_core::{
    Error, Result,
    change::{LOGICAL_TYPE, NATIVE_TYPE, RESERVED_PREFIX},
};
use serde::de::{Deserializer, MapAccess, Visitor};
use serde_json::value::RawValue;

use crate::learn::NATIVE_DOCUMENT;

/// Níveis que um documento do MongoDB aceita.
const DEPTH: usize = 100;

/// A forma das datas, escolhida no pipeline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dates {
    Text,
    /// O tipo `Date` do MongoDB, com milissegundos.
    Native,
}

/// Como uma coluna vira um valor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum How {
    Bool,
    I8,
    I16,
    I32,
    I64,
    U8,
    U16,
    U32,
    U64,
    F32,
    F64,
    D128,
    D256,
    Text,
    /// Um decimal em texto.
    Number,
    Uuid,
    Json,
    /// Um documento que veio de um MongoDB, em Extended JSON.
    Document,
    Bytes,
    Date,
    Time,
    Stamp {
        zoned: bool,
    },
}

fn how(field: &Field) -> Result<How> {
    let logical = field.metadata().get(LOGICAL_TYPE).map(String::as_str);
    Ok(match field.data_type() {
        DataType::Boolean => How::Bool,
        DataType::Int8 => How::I8,
        DataType::Int16 => How::I16,
        DataType::Int32 => How::I32,
        DataType::Int64 => How::I64,
        DataType::UInt8 => How::U8,
        DataType::UInt16 => How::U16,
        DataType::UInt32 => How::U32,
        DataType::UInt64 => How::U64,
        DataType::Float32 => How::F32,
        DataType::Float64 => How::F64,
        DataType::Decimal128(..) => How::D128,
        DataType::Decimal256(..) => How::D256,
        DataType::Utf8 => match logical {
            Some("json") if field.metadata().get(NATIVE_TYPE).is_some_and(|t| t == NATIVE_DOCUMENT) => How::Document,
            Some("json") => How::Json,
            Some("decimal") => How::Number,
            Some("uuid") => How::Uuid,
            _ => How::Text,
        },
        DataType::Binary => How::Bytes,
        DataType::Date32 => How::Date,
        DataType::Time64(TimeUnit::Microsecond) => How::Time,
        DataType::Timestamp(TimeUnit::Microsecond, zone) => How::Stamp { zoned: zone.is_some() },
        other => {
            return Err(Error::invalid(format!(
                "A coluna {} tem um tipo que o Pipedeck não grava no MongoDB: {other}.",
                field.name()
            ))
            .with_fix("Converta a coluna em uma etapa."));
        }
    })
}

/// Por que um valor não entrou. Nunca cita o valor.
type Refusal = &'static str;

/// As colunas de um lote, prontas para virar documentos.
pub struct Encoder {
    columns: Vec<(String, How, ArrayRef)>,
    /// As posições das colunas da chave.
    keys: Vec<usize>,
    dates: Dates,
}

/// Confere se cada coluna serve de campo.
pub fn check_fields<'a>(names: impl IntoIterator<Item = &'a str>, keys: &[String], target: &str) -> Result<()> {
    let rename = "Mude o nome da coluna em uma etapa.";
    let mut id = false;
    let names: Vec<&str> = names.into_iter().collect();
    for name in &names {
        if name.is_empty() || name.starts_with('$') || name.contains(['.', '\0']) {
            return Err(Error::invalid(format!(
                "A coluna {name} não pode ser um campo do MongoDB: o nome está vazio, começa com $ ou tem um ponto."
            ))
            .with_fix(rename));
        }
        if name.starts_with(RESERVED_PREFIX) {
            return Err(Error::invalid(format!("A coluna {name} usa um nome que o Pipedeck reserva.")).with_fix(rename));
        }
        id |= *name == "_id";
    }
    if let Some(key) = keys.iter().find(|k| !names.contains(&k.as_str())) {
        return Err(Error::invalid(format!("A chave {key} não existe no que chega a {target}."))
            .with_fix("Escolha outra chave ou mantenha esta coluna nas etapas."));
    }
    if id && keys != ["_id"] {
        return Err(Error::invalid(format!(
            "A coluna _id chega a {target} e não é a chave. No MongoDB, o _id é sempre a chave."
        ))
        .with_fix("Escolha _id como chave deste objeto, ou mude o nome da coluna _id em uma etapa."));
    }
    Ok(())
}

impl Encoder {
    pub fn new(rows: &RecordBatch, keys: &[String], dates: Dates, skip: &str) -> Result<Self> {
        let schema = rows.schema_ref();
        let mut columns = Vec::with_capacity(schema.fields().len());
        for (field, array) in schema.fields().iter().zip(rows.columns()).filter(|(f, _)| f.name() != skip) {
            columns.push((field.name().clone(), how(field)?, array.clone()));
        }
        let place = |k: &String| {
            columns
                .iter()
                .position(|c| c.0 == *k)
                .ok_or_else(|| Error::internal(format!("a chave {k} sumiu antes da gravação")))
        };
        let keys = keys.iter().map(place).collect::<Result<_>>()?;
        Ok(Self { columns, keys, dates })
    }

    /// O `_id` da linha: o valor da chave, ou um documento quando ela tem mais de uma coluna.
    pub fn id(&self, row: usize) -> Result<Option<RawBson>, String> {
        let part = |at: usize| {
            let (name, how, array) = &self.columns[at];
            if array.is_null(row) {
                return Err(format!("A coluna {name} da chave está vazia."));
            }
            // Duas chaves que só mudam nos microssegundos virariam a mesma.
            if self.dates == Dates::Native && matches!(how, How::Stamp { .. }) && micros(array, row) % 1_000 != 0 {
                return Err(format!(
                    "A coluna {name} da chave tem microssegundos, e o tipo Date do MongoDB não guarda. Use Datas em texto."
                ));
            }
            value(*how, array, row, self.dates).map_err(|why| format!("Na coluna {name}: {why}"))
        };
        match self.keys.as_slice() {
            [] => Ok(None),
            [only] => part(*only).map(Some),
            many => {
                let mut id = RawDocumentBuf::new();
                for at in many {
                    id.append(&self.columns[*at].0, part(*at)?);
                }
                Ok(Some(RawBson::Document(id)))
            }
        }
    }

    /// Acrescenta as colunas da linha a `out`, menos o `_id`, que já está lá.
    pub fn fill(&self, row: usize, out: &mut RawDocumentBuf) -> Result<(), String> {
        for (name, how, array) in self.columns.iter().filter(|c| c.0 != "_id") {
            let value = if array.is_null(row) {
                RawBson::Null
            } else {
                value(*how, array, row, self.dates).map_err(|why| format!("Na coluna {name}: {why}"))?
            };
            out.append(name, value);
        }
        Ok(())
    }
}

fn micros(array: &ArrayRef, row: usize) -> i64 {
    array.as_primitive::<TimestampMicrosecondType>().value(row)
}

fn decimal(text: &str) -> Result<RawBson, Refusal> {
    text.parse::<Decimal128>()
        .map(RawBson::Decimal128)
        .map_err(|_| "o decimal tem mais de 34 dígitos, o limite do MongoDB.")
}

fn native(millis: i64) -> RawBson {
    RawBson::DateTime(BsonDate::from_millis(millis))
}

fn value(how: How, array: &ArrayRef, row: usize, dates: Dates) -> Result<RawBson, Refusal> {
    const DAY: i64 = 86_400_000;
    let calendar = "a data está fora do calendário.";
    macro_rules! number {
        ($t:ty) => {
            array.as_primitive::<$t>().value(row)
        };
    }
    Ok(match how {
        How::Bool => RawBson::Boolean(array.as_boolean().value(row)),
        How::I8 => RawBson::Int32(number!(Int8Type).into()),
        How::I16 => RawBson::Int32(number!(Int16Type).into()),
        How::I32 => RawBson::Int32(number!(Int32Type)),
        How::I64 => RawBson::Int64(number!(Int64Type)),
        How::U8 => RawBson::Int32(number!(UInt8Type).into()),
        How::U16 => RawBson::Int32(number!(UInt16Type).into()),
        How::U32 => RawBson::Int64(number!(UInt32Type).into()),
        How::U64 => {
            let v = number!(UInt64Type);
            i64::try_from(v).map_or_else(|_| decimal(&v.to_string()), |v| Ok(RawBson::Int64(v)))?
        }
        How::F32 => RawBson::Double(number!(Float32Type).into()),
        How::F64 => RawBson::Double(number!(Float64Type)),
        How::D128 => decimal(&array.as_primitive::<Decimal128Type>().value_as_string(row))?,
        How::D256 => decimal(&array.as_primitive::<Decimal256Type>().value_as_string(row))?,
        How::Number => decimal(array.as_string::<i32>().value(row))?,
        How::Text => RawBson::String(array.as_string::<i32>().value(row).to_owned()),
        How::Uuid => {
            let uuid = mongodb::bson::Uuid::parse_str(array.as_string::<i32>().value(row));
            RawBson::Binary(Binary::from(uuid.map_err(|_| "o valor não é um UUID.")?))
        }
        How::Json => json(array.as_string::<i32>().value(row), 1)?,
        How::Document => extended(array.as_string::<i32>().value(row))?,
        How::Bytes => RawBson::Binary(Binary {
            subtype: BinarySubtype::Generic,
            bytes: array.as_binary::<i32>().value(row).to_vec(),
        }),
        How::Date => {
            let days = number!(Date32Type);
            match dates {
                Dates::Native => native(i64::from(days) * DAY),
                Dates::Text => {
                    let day = Date32Type::to_naive_date_opt(days).ok_or(calendar)?;
                    RawBson::String(day.to_string())
                }
            }
        }
        How::Time => {
            let at = number!(Time64MicrosecondType);
            let seconds = u32::try_from(at.div_euclid(1_000_000)).ok();
            let nanos = u32::try_from(at.rem_euclid(1_000_000) * 1_000).ok();
            let time = seconds.zip(nanos).and_then(|(s, n)| NaiveTime::from_num_seconds_from_midnight_opt(s, n));
            RawBson::String(time.ok_or("a hora passa de 24 h.")?.format("%H:%M:%S%.6f").to_string())
        }
        How::Stamp { zoned } => {
            let at = micros(array, row);
            match dates {
                Dates::Native => native(at.div_euclid(1_000)),
                Dates::Text => {
                    let time = DateTime::from_timestamp_micros(at).ok_or(calendar)?;
                    RawBson::String(if zoned {
                        time.to_rfc3339_opts(SecondsFormat::Micros, true)
                    } else {
                        time.naive_utc().format("%Y-%m-%dT%H:%M:%S%.6f").to_string()
                    })
                }
            }
        }
    })
}

fn extended(text: &str) -> Result<RawBson, Refusal> {
    let broken = "o documento não é um Extended JSON válido.";
    let value: serde_json::Value = serde_json::from_str(text).map_err(|_| broken)?;
    RawBson::try_from(Bson::try_from(value).map_err(|_| broken)?).map_err(|_| broken)
}

/// Um objeto com os campos em ordem e cada valor ainda em texto.
struct Pairs(Vec<(String, Box<RawValue>)>);

impl<'de> serde::Deserialize<'de> for Pairs {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct All;
        impl<'de> Visitor<'de> for All {
            type Value = Pairs;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("um objeto")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Pairs, A::Error> {
                let mut pairs = Vec::new();
                while let Some(pair) = map.next_entry()? {
                    pairs.push(pair);
                }
                Ok(Pairs(pairs))
            }
        }
        d.deserialize_map(All)
    }
}

/// Um JSON comum em BSON. Os campos que começam com `$` são só nomes, e um número nunca perde dígitos.
fn json(text: &str, depth: usize) -> Result<RawBson, Refusal> {
    const BROKEN: Refusal = "o valor não é um JSON válido.";
    if depth > DEPTH {
        return Err("o JSON tem mais de 100 níveis, o limite do MongoDB.");
    }
    let text = text.trim();
    match text.as_bytes().first() {
        Some(b'{') => {
            let Pairs(pairs) = serde_json::from_str(text).map_err(|_| BROKEN)?;
            let mut names = HashSet::new();
            let mut doc = RawDocumentBuf::new();
            for (name, value) in &pairs {
                if name.contains('\0') {
                    return Err("o JSON tem um nome de campo com o caractere nulo.");
                }
                if !names.insert(name.as_str()) {
                    return Err("o JSON tem o mesmo campo duas vezes.");
                }
                doc.append(name, json(value.get(), depth + 1)?);
            }
            Ok(RawBson::Document(doc))
        }
        Some(b'[') => {
            let items: Vec<Box<RawValue>> = serde_json::from_str(text).map_err(|_| BROKEN)?;
            let mut list = RawArrayBuf::new();
            for item in &items {
                list.push(json(item.get(), depth + 1)?);
            }
            Ok(RawBson::Array(list))
        }
        Some(b'"') => serde_json::from_str(text).map(RawBson::String).map_err(|_| BROKEN),
        Some(b't' | b'f') => serde_json::from_str(text).map(RawBson::Boolean).map_err(|_| BROKEN),
        Some(b'n') if text == "null" => Ok(RawBson::Null),
        Some(b'-' | b'0'..=b'9') => {
            // Confere a forma antes de ler os dígitos.
            serde_json::from_str::<serde::de::IgnoredAny>(text).map_err(|_| BROKEN)?;
            if let Ok(whole) = text.parse::<i64>() {
                return Ok(RawBson::Int64(whole));
            }
            if let Ok(near) = text.parse::<f64>()
                && near.is_finite()
                && digits(text) == digits(&format!("{near:e}"))
            {
                return Ok(RawBson::Double(near));
            }
            decimal(text).map_err(|_| "o JSON tem um número com mais dígitos do que o MongoDB guarda.")
        }
        _ => Err(BROKEN),
    }
}

/// Os dígitos que contam e a posição da vírgula, para comparar `1.50` com `15e-1`.
fn digits(number: &str) -> (bool, String, i64) {
    let (negative, number) = number.strip_prefix('-').map_or((false, number), |n| (true, n));
    let (number, power) = number.split_once(['e', 'E']).unwrap_or((number, "0"));
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    let all = format!("{whole}{fraction}");
    let kept = all.trim_start_matches('0');
    let point = whole.len() as i64 - (all.len() - kept.len()) as i64 + power.parse::<i64>().unwrap_or(i64::MAX / 2);
    let kept = kept.trim_end_matches('0');
    if kept.is_empty() { (false, String::new(), 0) } else { (negative, kept.to_owned(), point) }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::{
        array::{
            BinaryArray, Date32Array, Decimal128Array, Decimal256Array, Float64Array, Int64Array, StringArray,
            Time64MicrosecondArray, TimestampMicrosecondArray, UInt64Array,
        },
        datatypes::{Schema, i256},
    };
    use mongodb::bson::{Document, doc};
    use pipedeck_core::json::json_field;
    use proptest::prelude::*;

    use super::*;

    fn text(name: &str, logical: &str) -> Field {
        Field::new(name, DataType::Utf8, true).with_metadata([(LOGICAL_TYPE.to_owned(), logical.to_owned())])
    }

    fn one(field: Field, array: ArrayRef, dates: Dates) -> Result<Bson, String> {
        let rows = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array]).expect("lote");
        let mut out = RawDocumentBuf::new();
        Encoder::new(&rows, &[], dates, "").expect("prepara").fill(0, &mut out)?;
        let mut doc = Document::try_from(out).expect("BSON");
        Ok(doc.remove("c").expect("valor"))
    }

    fn string(value: &str) -> ArrayRef {
        Arc::new(StringArray::from(vec![value]))
    }

    #[test]
    fn cada_tipo_vira_o_do_mongodb() {
        let plain = |t| Field::new("c", t, true);
        let get = |f, a, d| one(f, a, d).expect("cabe");
        let d = |t: &str| Bson::Decimal128(t.parse().expect("decimal"));
        let big: ArrayRef = Arc::new(UInt64Array::from(vec![u64::MAX]));
        assert_eq!(get(plain(DataType::UInt64), big, Dates::Text), d("18446744073709551615"));
        let small: ArrayRef = Arc::new(UInt64Array::from(vec![5]));
        assert_eq!(get(plain(DataType::UInt64), small, Dates::Text), Bson::Int64(5));
        let money = Decimal128Array::from(vec![-12_300]).with_precision_and_scale(10, 2).expect("decimal");
        assert_eq!(get(plain(DataType::Decimal128(10, 2)), Arc::new(money), Dates::Text), d("-123.00"));
        assert_eq!(get(text("c", "decimal"), string("1.10"), Dates::Text), d("1.10"));
        let bytes: ArrayRef = Arc::new(BinaryArray::from(vec![&[0_u8, 255][..]]));
        let binary = Bson::Binary(Binary { subtype: BinarySubtype::Generic, bytes: vec![0, 255] });
        assert_eq!(get(plain(DataType::Binary), bytes, Dates::Text), binary);
        let Bson::Binary(uuid) = get(text("c", "uuid"), string("00010203-0405-0607-0809-0A0B0C0D0E0F"), Dates::Text)
        else {
            panic!("bytes")
        };
        assert_eq!((uuid.subtype, uuid.bytes), (BinarySubtype::Uuid, (0..16).collect::<Vec<u8>>()));
    }

    #[test]
    fn datas_em_texto_guardam_tudo_e_no_tipo_date_guardam_milissegundos() {
        let zone = |z: Option<&str>| DataType::Timestamp(TimeUnit::Microsecond, z.map(Into::into));
        let stamp = |z: Option<&str>| -> (Field, ArrayRef) {
            let array =
                TimestampMicrosecondArray::from(vec![1_709_208_000_123_456]).with_timezone_opt(z.map(str::to_owned));
            (Field::new("c", zone(z), true), Arc::new(array))
        };
        let (f, a) = stamp(Some("UTC"));
        assert_eq!(one(f.clone(), a.clone(), Dates::Text), Ok("2024-02-29T12:00:00.123456Z".into()));
        assert_eq!(one(f, a, Dates::Native), Ok(Bson::DateTime(BsonDate::from_millis(1_709_208_000_123))));
        let (f, a) = stamp(None);
        assert_eq!(one(f, a, Dates::Text), Ok("2024-02-29T12:00:00.123456".into()));
        let day: ArrayRef = Arc::new(Date32Array::from(vec![-1]));
        let field = Field::new("c", DataType::Date32, true);
        assert_eq!(one(field.clone(), day.clone(), Dates::Text), Ok("1969-12-31".into()));
        assert_eq!(one(field, day, Dates::Native), Ok(Bson::DateTime(BsonDate::from_millis(-86_400_000))));
        let hour: ArrayRef = Arc::new(Time64MicrosecondArray::from(vec![86_399_000_001]));
        let field = Field::new("c", DataType::Time64(TimeUnit::Microsecond), true);
        assert_eq!(one(field, hour, Dates::Native), Ok("23:59:59.000001".into()));
    }

    #[test]
    fn valor_que_nao_cabe_recusa_a_linha_sem_citar_o_valor() {
        let long = "9".repeat(35);
        let wide =
            Decimal256Array::from(vec![i256::from_string(&long).expect("número")]).with_precision_and_scale(76, 0);
        let bad: [(Field, ArrayRef); 5] = [
            (Field::new("c", DataType::Decimal256(76, 0), true), Arc::new(wide.expect("decimal"))),
            (text("c", "decimal"), string(&long)),
            (text("c", "uuid"), string("segredo")),
            (json_field("c", true), string(r#"{"a": 1, "a": 2}"#)),
            (json_field("c", true), string(&format!("[{long}.5]"))),
        ];
        for (field, array) in bad {
            let reason = one(field, array, Dates::Text).expect_err("não cabe");
            assert!(reason.starts_with("Na coluna c") && !reason.contains("999") && !reason.contains("segredo"));
        }
        let deep = format!("{}{}", "[".repeat(120), "]".repeat(120));
        assert!(one(json_field("c", true), string(&deep), Dates::Text).expect_err("fundo").contains("níveis"));
    }

    #[test]
    fn json_guarda_a_ordem_os_nomes_com_cifrao_e_todos_os_digitos() {
        let source = r#"{"b": 1, "a": {"$oid": "x", "c.d": [1.5, 0.1, 1e2, 12345678901234567890, 1.10000000000000000001, null, true]}}"#;
        let Ok(Bson::Document(doc)) = one(json_field("c", true), string(source), Dates::Text) else {
            panic!("documento")
        };
        assert_eq!(doc.keys().collect::<Vec<_>>(), ["b", "a"]);
        let d = |t: &str| Bson::Decimal128(t.parse().expect("decimal"));
        let list = doc.get_document("a").expect("a").get_array("c.d").expect("lista");
        let want = [
            Bson::Double(1.5),
            Bson::Double(0.1),
            Bson::Double(100.0),
            Bson::Double(12_345_678_901_234_567_890.0),
            d("1.10000000000000000001"),
            Bson::Null,
            Bson::Boolean(true),
        ];
        assert_eq!(list[..3], want[..3]);
        // O número mais perto tem outros dígitos, então ele fica exato em decimal.
        assert_eq!(list[3], d("12345678901234567890"));
        assert_eq!(list[4..], want[4..]);
        assert_eq!(doc.get_document("a").expect("a").get_str("$oid"), Ok("x"));
    }

    #[test]
    fn documento_do_mongodb_volta_com_os_tipos() {
        let mut metadata = json_field("c", true).metadata().clone();
        metadata.insert(NATIVE_TYPE, NATIVE_DOCUMENT);
        let field = Field::new("c", DataType::Utf8, true).with_metadata(metadata);
        let source = r#"{"_id": {"$oid": "65a1b2c3d4e5f60718293a4b"}, "at": {"$date": "2024-02-29T12:00:00.123Z"}, "n": {"$numberDecimal": "1.10"}}"#;
        let Ok(Bson::Document(doc)) = one(field, string(source), Dates::Text) else { panic!("documento") };
        assert_eq!(doc.get_object_id("_id").expect("id").to_hex(), "65a1b2c3d4e5f60718293a4b");
        assert_eq!(doc.get_datetime("at").expect("data").timestamp_millis(), 1_709_208_000_123);
        assert!(matches!(doc.get("n"), Some(Bson::Decimal128(_))));
    }

    #[test]
    fn a_chave_vira_o_id() {
        let stamp = DataType::Timestamp(TimeUnit::Microsecond, None);
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Utf8, true),
            Field::new("t", stamp, true),
        ]);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![Some(1), None])),
            string("x").slice(0, 1),
            Arc::new(TimestampMicrosecondArray::from(vec![1_001, 2_000])),
        ];
        let b: ArrayRef = Arc::new(StringArray::from(vec!["x", "y"]));
        let rows =
            RecordBatch::try_new(Arc::new(schema), vec![columns[0].clone(), b, columns[2].clone()]).expect("lote");
        let id = |keys: &[&str], row, dates| {
            let keys: Vec<String> = keys.iter().map(|k| (*k).to_owned()).collect();
            let id = Encoder::new(&rows, &keys, dates, "").expect("prepara").id(row)?;
            Ok::<_, String>(id.map(|id| Bson::try_from(id).expect("BSON")))
        };
        assert_eq!(id(&["a"], 0, Dates::Text), Ok(Some(Bson::Int64(1))));
        assert_eq!(id(&["b", "a"], 0, Dates::Text), Ok(Some(Bson::Document(doc! { "b": "x", "a": 1_i64 }))));
        assert_eq!(id(&[], 0, Dates::Text), Ok(None));
        assert!(id(&["a"], 1, Dates::Text).expect_err("vazia").contains("vazia"));
        assert!(id(&["t"], 0, Dates::Native).expect_err("microssegundos").contains("microssegundos"));
        assert!(id(&["t"], 1, Dates::Native).is_ok() && id(&["t"], 0, Dates::Text).is_ok());
    }

    #[test]
    fn nomes_que_o_mongodb_interpreta_sao_recusados() {
        let check = |names: &[&str], keys: &[&str]| {
            let keys: Vec<String> = keys.iter().map(|k| (*k).to_owned()).collect();
            check_fields(names.iter().copied(), &keys, "pedidos")
        };
        assert!(check(&["id", "nome completo", "ação"], &["id"]).is_ok());
        assert!(check(&["_id", "a"], &["_id"]).is_ok());
        for names in [&["a.b"][..], &["$a"], &[""], &["_pipedeck_load"]] {
            assert!(check(names, &[]).is_err(), "{names:?}");
        }
        assert!(check(&["_id", "a"], &["a"]).is_err(), "dois valores para o _id");
        assert!(check(&["_id", "a"], &[]).is_err());
        assert!(check(&["a"], &["b"]).is_err(), "chave que não chega");
    }

    proptest! {
        #[test]
        fn numero_do_json_nunca_muda(value in any::<f64>().prop_filter("finito", |f| f.is_finite())) {
            for text in [format!("{value:?}"), format!("{value:e}")] {
                match json(&text, 1) {
                    Ok(RawBson::Double(back)) => prop_assert_eq!(back, value),
                    Ok(RawBson::Int64(back)) => prop_assert_eq!(back.to_string(), text),
                    other => prop_assert!(false, "{text}: {other:?}"),
                }
            }
        }
    }
    #[test]
    fn numero_com_casas_continua_com_casas() {
        let field = Field::new("c", DataType::Float64, true);
        assert_eq!(one(field, Arc::new(Float64Array::from(vec![1.0])), Dates::Text), Ok(Bson::Double(1.0)));
    }
}
