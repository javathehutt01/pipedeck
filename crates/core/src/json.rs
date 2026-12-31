//! Linhas do Arrow em JSON e de volta, sem perder nem mudar valor.
//!
//! * Um decimal vira texto. Um inteiro fora de ±2^53 também, porque o navegador arredonda números maiores.
//! * Data e hora saem em RFC 3339, com seis casas. Com fuso, sempre em UTC.
//! * Bytes saem em base64.
//! * `NaN` e infinito viram texto.
//! * Uma coluna `json` vira texto em [`encode_row`], que precisa voltar igual, e JSON de verdade em [`RowWriter`],
//!   que escreve para o destino.

use std::{io::Write, sync::Arc};

use arrow::{
    array::{
        Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Decimal256Array,
        Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, RecordBatch, StringArray,
        Time64MicrosecondArray, TimestampMicrosecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
    },
    compute::{CastOptions, cast_with_options, filter_record_batch},
    datatypes::{DataType, Field, SchemaRef, TimeUnit},
    util::display::{ArrayFormatter, FormatOptions},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, NaiveTime, SecondsFormat, TimeDelta};
use serde_json::Value;

use crate::{Error, Result, change::LOGICAL_TYPE};

const SAFE: i64 = 1 << 53;

/// Informa se a coluna guarda um documento JSON em texto.
pub fn is_json(field: &Field) -> bool {
    field.metadata().get(LOGICAL_TYPE).is_some_and(|t| t == "json")
}

/// Campo de texto que guarda JSON.
pub fn json_field(name: impl Into<String>, nullable: bool) -> Field {
    Field::new(name, DataType::Utf8, nullable).with_metadata([(LOGICAL_TYPE.to_owned(), "json".to_owned())])
}

enum Column<'a> {
    Bool(&'a BooleanArray),
    I8(&'a Int8Array),
    I16(&'a Int16Array),
    I32(&'a Int32Array),
    I64(&'a Int64Array),
    U8(&'a UInt8Array),
    U16(&'a UInt16Array),
    U32(&'a UInt32Array),
    U64(&'a UInt64Array),
    F32(&'a Float32Array),
    F64(&'a Float64Array),
    D128(&'a Decimal128Array),
    D256(&'a Decimal256Array),
    Text(&'a StringArray),
    Json(&'a StringArray),
    Bytes(&'a BinaryArray),
    Date(&'a Date32Array),
    Time(&'a Time64MicrosecondArray),
    Stamp(&'a TimestampMicrosecondArray, bool),
    Other(ArrayFormatter<'a>),
}

/// Escreve as linhas de um lote em JSON, direto em bytes.
pub struct RowWriter<'a> {
    columns: Vec<(Vec<u8>, &'a ArrayRef, Column<'a>)>,
    raw_json: bool,
}

impl<'a> RowWriter<'a> {
    /// Para o destino: uma coluna `json` sai como JSON de verdade.
    pub fn new(batch: &'a RecordBatch) -> Result<Self> {
        Self::build(batch, true)
    }

    fn build(batch: &'a RecordBatch, raw_json: bool) -> Result<Self> {
        let schema = batch.schema_ref();
        let columns = schema
            .fields()
            .iter()
            .zip(batch.columns())
            .map(|(field, array)| {
                let mut name = Vec::new();
                text(&mut name, field.name());
                name.push(b':');
                Ok((name, array, column(field, array)?))
            })
            .collect::<Result<_>>()?;
        Ok(Self { columns, raw_json })
    }

    /// Acrescenta uma linha a `out`, como um objeto e sem quebra no fim.
    pub fn write(&self, row: usize, out: &mut Vec<u8>) {
        out.push(b'{');
        for (i, (name, array, column)) in self.columns.iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }
            out.extend_from_slice(name);
            if array.is_null(row) { out.extend_from_slice(b"null") } else { self.value(column, row, out) }
        }
        out.push(b'}');
    }

    fn value(&self, column: &Column<'_>, row: usize, out: &mut Vec<u8>) {
        // Gravar em um `Vec` não falha, então os resultados de `write!` não dizem nada.
        macro_rules! plain {
            ($a:expr) => {
                _ = write!(out, "{}", $a.value(row))
            };
        }
        match column {
            Column::Bool(a) => plain!(a),
            Column::I8(a) => plain!(a),
            Column::I16(a) => plain!(a),
            Column::I32(a) => plain!(a),
            Column::U8(a) => plain!(a),
            Column::U16(a) => plain!(a),
            Column::U32(a) => plain!(a),
            Column::I64(a) if a.value(row).unsigned_abs() <= SAFE as u64 => plain!(a),
            Column::I64(a) => _ = write!(out, "\"{}\"", a.value(row)),
            Column::U64(a) if a.value(row) <= SAFE as u64 => plain!(a),
            Column::U64(a) => _ = write!(out, "\"{}\"", a.value(row)),
            Column::F32(a) => float(out, a.value(row).is_finite(), a.value(row)),
            Column::F64(a) => float(out, a.value(row).is_finite(), a.value(row)),
            Column::D128(a) => _ = write!(out, "\"{}\"", a.value_as_string(row)),
            Column::D256(a) => _ = write!(out, "\"{}\"", a.value_as_string(row)),
            Column::Text(a) => text(out, a.value(row)),
            Column::Json(a) if self.raw_json && serde_json::from_str::<serde::de::IgnoredAny>(a.value(row)).is_ok() => {
                // Uma quebra de linha dentro do documento partiria um arquivo JSON Lines.
                out.extend(a.value(row).bytes().map(|b| if b == b'\n' || b == b'\r' { b' ' } else { b }));
            }
            Column::Json(a) => text(out, a.value(row)),
            Column::Bytes(a) => _ = write!(out, "\"{}\"", STANDARD.encode(a.value(row))),
            Column::Date(a) => match a.value_as_date(row) {
                Some(d) => _ = write!(out, "\"{d}\""),
                None => _ = write!(out, "\"{}\"", a.value(row)),
            },
            Column::Time(a) => _ = write!(out, "\"{}\"", time_text(a.value(row))),
            Column::Stamp(a, zoned) => _ = write!(out, "\"{}\"", stamp_text(a.value(row), *zoned)),
            Column::Other(f) => text(out, &f.value(row).to_string()),
        }
    }
}

fn column<'a>(field: &Field, array: &'a ArrayRef) -> Result<Column<'a>> {
    use arrow::datatypes::{
        Date32Type, Decimal128Type, Decimal256Type, Float32Type, Float64Type, Time64MicrosecondType,
        TimestampMicrosecondType,
    };
    use arrow::datatypes::{Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type};
    Ok(match array.data_type() {
        DataType::Boolean => Column::Bool(array.as_boolean()),
        DataType::Int8 => Column::I8(array.as_primitive::<Int8Type>()),
        DataType::Int16 => Column::I16(array.as_primitive::<Int16Type>()),
        DataType::Int32 => Column::I32(array.as_primitive::<Int32Type>()),
        DataType::Int64 => Column::I64(array.as_primitive::<Int64Type>()),
        DataType::UInt8 => Column::U8(array.as_primitive::<UInt8Type>()),
        DataType::UInt16 => Column::U16(array.as_primitive::<UInt16Type>()),
        DataType::UInt32 => Column::U32(array.as_primitive::<UInt32Type>()),
        DataType::UInt64 => Column::U64(array.as_primitive::<UInt64Type>()),
        DataType::Float32 => Column::F32(array.as_primitive::<Float32Type>()),
        DataType::Float64 => Column::F64(array.as_primitive::<Float64Type>()),
        DataType::Decimal128(..) => Column::D128(array.as_primitive::<Decimal128Type>()),
        DataType::Decimal256(..) => Column::D256(array.as_primitive::<Decimal256Type>()),
        DataType::Utf8 if is_json(field) => Column::Json(array.as_string::<i32>()),
        DataType::Utf8 => Column::Text(array.as_string::<i32>()),
        DataType::Binary => Column::Bytes(array.as_binary::<i32>()),
        DataType::Date32 => Column::Date(array.as_primitive::<Date32Type>()),
        DataType::Time64(TimeUnit::Microsecond) => Column::Time(array.as_primitive::<Time64MicrosecondType>()),
        DataType::Timestamp(TimeUnit::Microsecond, zone) => {
            Column::Stamp(array.as_primitive::<TimestampMicrosecondType>(), zone.is_some())
        }
        _ => Column::Other(ArrayFormatter::try_new(array, &FormatOptions::default())?),
    })
}

fn text(out: &mut Vec<u8>, value: &str) {
    // Texto sempre vira JSON, e o `Vec` não falha.
    _ = serde_json::to_writer(out, value);
}

fn float(out: &mut Vec<u8>, finite: bool, value: impl std::fmt::Debug) {
    // `Debug` guarda o ponto decimal e os dígitos que levam de volta ao mesmo número.
    _ = if finite { write!(out, "{value:?}") } else { write!(out, "\"{value:?}\"") };
}

fn time_text(micros: i64) -> String {
    let secs = u32::try_from(micros.div_euclid(1_000_000)).ok();
    let nanos = u32::try_from(micros.rem_euclid(1_000_000) * 1000).ok();
    match secs.zip(nanos).and_then(|(s, n)| NaiveTime::from_num_seconds_from_midnight_opt(s, n)) {
        Some(t) => t.format("%H:%M:%S%.6f").to_string(),
        None => micros.to_string(),
    }
}

fn stamp_text(micros: i64, zoned: bool) -> String {
    match DateTime::from_timestamp_micros(micros) {
        Some(t) if zoned => t.to_rfc3339_opts(SecondsFormat::Micros, true),
        Some(t) => t.naive_utc().format("%Y-%m-%dT%H:%M:%S%.6f").to_string(),
        None => micros.to_string(),
    }
}

/// Uma linha como objeto JSON, na forma que [`decode_rows`] lê de volta sem mudar nada.
pub fn encode_row(batch: &RecordBatch, row: usize) -> Result<Value> {
    Ok(encode_rows(batch, [row])?.remove(0))
}

/// Várias linhas de uma vez. Prepara as colunas uma vez só.
pub fn encode_rows(batch: &RecordBatch, rows: impl IntoIterator<Item = usize>) -> Result<Vec<Value>> {
    let writer = RowWriter::build(batch, false)?;
    let mut line = Vec::new();
    rows.into_iter()
        .map(|row| {
            line.clear();
            writer.write(row, &mut line);
            serde_json::from_slice(&line)
                .map_err(|e| Error::internal(format!("falha ao escrever uma linha em JSON: {e}")))
        })
        .collect()
}

/// Uma linha que não coube no esquema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodeReject {
    /// Posição em `rows`.
    pub row: usize,
    pub column: String,
    /// Em português, sem o valor.
    pub reason: String,
}

/// Monta um lote a partir de objetos JSON. Uma linha com valor que não cabe no tipo sai do lote e vai para os
/// recusados. Um campo ausente vira nulo. Um campo que não está no esquema é ignorado: quem chama confere antes.
///
/// O segundo valor tem a posição original de cada linha que ficou.
pub fn decode_rows(rows: &[Value], schema: &SchemaRef) -> Result<(RecordBatch, Vec<usize>, Vec<DecodeReject>)> {
    let mut rejects: Vec<DecodeReject> = Vec::new();
    let mut good = vec![true; rows.len()];
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let (array, bad) = decode_column(rows, field)?;
        for (row, reason) in bad {
            if std::mem::replace(&mut good[row], false) {
                rejects.push(DecodeReject { row, column: field.name().clone(), reason });
            }
        }
        columns.push(array);
    }
    // As colunas saem como opcionais para um valor recusado caber até a linha sair do lote.
    let open: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone().with_nullable(true)).collect();
    let options = arrow::array::RecordBatchOptions::new().with_row_count(Some(rows.len()));
    let open = Arc::new(arrow::datatypes::Schema::new_with_metadata(open, schema.metadata().clone()));
    let batch = RecordBatch::try_new_with_options(open, columns, &options)?;
    let batch =
        if rejects.is_empty() { batch } else { filter_record_batch(&batch, &BooleanArray::from(good.clone()))? };
    let options = arrow::array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    let batch = RecordBatch::try_new_with_options(schema.clone(), batch.columns().to_vec(), &options)?;
    let kept = good.iter().enumerate().filter_map(|(i, g)| g.then_some(i)).collect();
    rejects.sort_by_key(|r| r.row);
    Ok((batch, kept, rejects))
}

fn decode_column(rows: &[Value], field: &Field) -> Result<(ArrayRef, Vec<(usize, String)>)> {
    let name = field.name();
    let mut bad = Vec::new();
    let mut texts: Vec<Option<String>> = Vec::with_capacity(rows.len());
    let wants_text = matches!(field.data_type(), DataType::Utf8);
    let json = is_json(field);
    for (i, row) in rows.iter().enumerate() {
        let value = match row.get(name) {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) => Some(s.clone()),
            Some(v @ (Value::Array(_) | Value::Object(_))) if !json => {
                if wants_text {
                    Some(v.to_string())
                } else {
                    bad.push((i, format!("A coluna {name} recebeu um documento e espera {}.", label(field))));
                    None
                }
            }
            Some(v) => Some(v.to_string()),
        };
        if value.is_none() && !field.is_nullable() && !matches!(bad.last(), Some((r, _)) if *r == i) {
            bad.push((i, format!("A coluna {name} é obrigatória e veio vazia.")));
        }
        texts.push(value);
    }
    if wants_text {
        return Ok((Arc::new(StringArray::from(texts)), bad));
    }
    if matches!(field.data_type(), DataType::Binary) {
        let mut out = arrow::array::BinaryBuilder::new();
        for (i, t) in texts.iter().enumerate() {
            match t.as_ref().map(|t| STANDARD.decode(t)) {
                Some(Ok(b)) => out.append_value(b),
                None => out.append_null(),
                Some(Err(_)) => {
                    bad.push((i, format!("A coluna {name} espera bytes em base64.")));
                    out.append_null();
                }
            }
        }
        return Ok((Arc::new(out.finish()), bad));
    }
    for (i, t) in texts.iter_mut().enumerate() {
        if t.as_ref().is_some_and(|t| loses_value(t, field.data_type())) {
            bad.push((i, format!("A coluna {name} tem um valor com mais casas do que {} guarda.", label(field))));
            *t = None;
        } else if let Some(text) = t {
            normalize(text, field.data_type());
        }
    }
    let source: ArrayRef = Arc::new(StringArray::from(texts));
    let options = CastOptions { safe: true, ..CastOptions::default() };
    let array = cast_with_options(&source, field.data_type(), &options)?;
    for i in 0..rows.len() {
        if array.is_null(i) && source.is_valid(i) {
            bad.push((i, format!("A coluna {name} tem um valor que não é {}.", label(field))));
        }
    }
    Ok((array, bad))
}

/// Informa se converter o texto cortaria casas em silêncio.
fn loses_value(text: &str, to: &DataType) -> bool {
    let fraction = |t: &str| t.split_once('.').map_or(0, |(_, f)| f.trim_end_matches('0').len());
    match to {
        DataType::Decimal128(_, s) | DataType::Decimal256(_, s) if !text.contains(['e', 'E']) => {
            fraction(text) > usize::try_from(*s).unwrap_or(0)
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) | DataType::Time64(TimeUnit::Microsecond) => {
            let digits = text.rsplit_once('.').map_or("", |(_, f)| f);
            let end = digits.find(|c: char| !c.is_ascii_digit()).unwrap_or(digits.len());
            digits[..end].trim_end_matches('0').len() > 6
        }
        _ => false,
    }
}

/// Um inteiro que o JSON escreveu como `10.0` continua inteiro.
fn normalize(text: &mut String, to: &DataType) {
    if to.is_integer()
        && let Some((whole, fraction)) = text.split_once('.')
        && fraction.bytes().all(|b| b == b'0')
    {
        *text = whole.to_owned();
    }
}

/// O tipo de um campo para gente ler.
pub fn label(field: &Field) -> String {
    if let Some(t) = field.metadata().get(LOGICAL_TYPE) {
        return match t.as_str() {
            "json" => "JSON".into(),
            "uuid" => "UUID".into(),
            "decimal" => "decimal".into(),
            other => other.into(),
        };
    }
    match field.data_type() {
        DataType::Boolean => "sim ou não".into(),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::UInt8 | DataType::UInt16 => "inteiro".into(),
        DataType::Int64 | DataType::UInt32 | DataType::UInt64 => "inteiro grande".into(),
        DataType::Float16 | DataType::Float32 | DataType::Float64 => "número com casas".into(),
        DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => format!("decimal({p},{s})"),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "texto".into(),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_) => {
            "bytes".into()
        }
        DataType::Date32 | DataType::Date64 => "data".into(),
        DataType::Time32(_) | DataType::Time64(_) => "hora".into(),
        DataType::Timestamp(_, Some(_)) => "data e hora com fuso".into(),
        DataType::Timestamp(_, None) => "data e hora".into(),
        DataType::List(_) | DataType::LargeList(_) => "lista".into(),
        DataType::Struct(_) => "documento".into(),
        other => other.to_string(),
    }
}

/// As colunas de um esquema como a tela mostra.
pub fn columns(schema: &SchemaRef) -> Vec<crate::model::ColumnInfo> {
    schema
        .fields()
        .iter()
        .map(|f| crate::model::ColumnInfo {
            name: f.name().clone(),
            label: label(f),
            native: f.metadata().get(crate::change::NATIVE_TYPE).cloned().unwrap_or_default(),
            nullable: f.is_nullable(),
        })
        .collect()
}

/// Microssegundos desde a meia-noite, para quem monta uma coluna de hora.
pub fn time_micros(t: NaiveTime) -> i64 {
    t.signed_duration_since(NaiveTime::MIN).num_microseconds().unwrap_or(TimeDelta::zero().num_seconds())
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::{Schema, i256};
    use proptest::prelude::*;
    use serde_json::json;

    use super::*;

    fn round_trip(schema: Schema, columns: Vec<ArrayRef>) {
        let batch = RecordBatch::try_new(Arc::new(schema), columns).expect("lote");
        let rows = encode_rows(&batch, 0..batch.num_rows()).expect("escreve");
        let (back, kept, rejects) = decode_rows(&rows, &batch.schema()).expect("lê");
        assert_eq!(rejects, vec![]);
        assert_eq!(kept.len(), batch.num_rows());
        assert_eq!(back, batch);
    }

    #[test]
    fn todos_os_tipos_voltam_iguais() {
        let schema = Schema::new(vec![
            Field::new("b", DataType::Boolean, true),
            Field::new("i", DataType::Int64, true),
            Field::new("u", DataType::UInt64, true),
            Field::new("f", DataType::Float64, true),
            Field::new("d", DataType::Decimal128(38, 9), true),
            Field::new("dd", DataType::Decimal256(76, 2), true),
            Field::new("t", DataType::Utf8, true),
            json_field("j", true),
            Field::new("x", DataType::Binary, true),
            Field::new("day", DataType::Date32, true),
            Field::new("hour", DataType::Time64(TimeUnit::Microsecond), true),
            Field::new("local", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("zoned", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), true),
        ]);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(BooleanArray::from(vec![Some(true), None])),
            Arc::new(Int64Array::from(vec![Some(i64::MIN), None])),
            Arc::new(UInt64Array::from(vec![Some(u64::MAX), None])),
            Arc::new(Float64Array::from(vec![Some(0.1 + 0.2), None])),
            Arc::new(
                Decimal128Array::from(vec![Some(-12_345_678_901_234_567_890_123_456_789), None])
                    .with_precision_and_scale(38, 9)
                    .expect("decimal"),
            ),
            Arc::new(
                Decimal256Array::from(vec![Some(i256::from_i128(i128::MAX)), None])
                    .with_precision_and_scale(76, 2)
                    .expect("decimal"),
            ),
            Arc::new(StringArray::from(vec![Some("çã \"aspas\" \n \u{1F600}"), None])),
            Arc::new(StringArray::from(vec![Some("{\"a\": 1.0000000000000000001, \"b\":[1, 2]}"), None])),
            Arc::new(BinaryArray::from_opt_vec(vec![Some(&[0, 255, 10]), None])),
            Arc::new(Date32Array::from(vec![Some(-1), None])),
            Arc::new(Time64MicrosecondArray::from(vec![Some(86_399_999_999), None])),
            Arc::new(TimestampMicrosecondArray::from(vec![Some(-1), None])),
            Arc::new(TimestampMicrosecondArray::from(vec![Some(1_798_677_542_448_123), None]).with_timezone("UTC")),
        ];
        round_trip(schema, columns);
    }

    #[test]
    fn json_do_destino_sai_byte_a_byte_e_em_uma_linha() {
        let schema = Schema::new(vec![json_field("j", true)]);
        let array: ArrayRef = Arc::new(StringArray::from(vec!["{\"n\":\n1.10000000000000000001}", "quebrado{"]));
        let batch = RecordBatch::try_new(Arc::new(schema), vec![array]).expect("lote");
        let writer = RowWriter::new(&batch).expect("escritor");
        let mut out = Vec::new();
        writer.write(0, &mut out);
        assert_eq!(out, b"{\"j\":{\"n\": 1.10000000000000000001}}");
        out.clear();
        writer.write(1, &mut out);
        assert_eq!(out, b"{\"j\":\"quebrado{\"}");
    }

    #[test]
    fn valor_que_nao_cabe_e_recusado_sem_citar_o_valor() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("price", DataType::Decimal128(10, 2), true),
        ]));
        let rows = [
            json!({"id": 1, "price": "10.50"}),
            json!({"id": "abc123"}),
            json!({"id": 3, "price": 1.239}),
            json!({"price": 1}),
            json!({"id": 5.0, "price": 1}),
            json!({"id": 3_000_000_000_i64}),
        ];
        let (batch, kept, rejects) = decode_rows(&rows, &schema).expect("lê");
        assert_eq!(kept, vec![0, 4]);
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(rejects.iter().map(|r| r.row).collect::<Vec<_>>(), vec![1, 2, 3, 5]);
        assert!(rejects.iter().all(|r| !r.reason.contains("abc123")));
    }

    proptest! {
        #[test]
        fn numero_e_texto_quaisquer_voltam_iguais(ints in prop::collection::vec(any::<Option<i64>>(), 1..20), floats in prop::collection::vec(any::<Option<f64>>(), 1..20), texts in prop::collection::vec(any::<Option<String>>(), 1..20)) {
            let n = ints.len().min(floats.len()).min(texts.len());
            let schema = Schema::new(vec![Field::new("i", DataType::Int64, true), Field::new("f", DataType::Float64, true), Field::new("t", DataType::Utf8, true)]);
            // `NaN` nunca é igual a si mesmo, e os outros valores especiais cabem no teste.
            let floats: Vec<_> = floats[..n].iter().map(|f| f.filter(|f| !f.is_nan())).collect();
            round_trip(schema, vec![Arc::new(Int64Array::from(ints[..n].to_vec())), Arc::new(Float64Array::from(floats)), Arc::new(StringArray::from(texts[..n].to_vec()))]);
        }
    }
}
