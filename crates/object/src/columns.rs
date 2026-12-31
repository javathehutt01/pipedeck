//! Colunas de um Parquet alheio nos tipos que o Pipedeck usa, sem mudar nenhum valor.

use std::{collections::HashSet, io::Write, sync::Arc};

use arrow::{
    array::{
        Array, ArrayRef, ArrowPrimitiveType, AsArray, BooleanArray, PrimitiveArray, RecordBatch, StringArray,
        UInt8Array,
    },
    compute::{CastOptions, cast_with_options, filter_record_batch},
    datatypes::{
        DataType, Field, FieldRef, Float32Type, Float64Type, Schema, Time64NanosecondType, TimeUnit,
        TimestampMicrosecondType, TimestampNanosecondType,
    },
    error::ArrowError,
    json::{
        Encoder, EncoderFactory, EncoderOptions, WriterBuilder,
        writer::{LineDelimited, NullableEncoder},
    },
};
use pipedeck_core::{
    Error, Result,
    change::RESERVED_PREFIX,
    json::{encode_row, json_field},
    model::Op,
};
use serde_json::Value;

/// A coluna que o destino de arquivos grava com a operação de cada linha.
pub const OP: &str = "_pipedeck_op";
pub const AT: &str = "_pipedeck_at";

pub fn op_name(op: Op) -> &'static str {
    match op {
        Op::Insert => "insert",
        Op::Update => "update",
        Op::Delete => "delete",
    }
}

/// `None`: o texto não é uma operação.
pub fn op_of(text: &str) -> Option<Op> {
    [Op::Insert, Op::Update, Op::Delete].into_iter().find(|op| op_name(*op) == text)
}

/// Uma linha que ficou fora do lote.
#[derive(Debug)]
pub struct Refused {
    pub row: usize,
    pub op: Op,
    pub record: Value,
    pub reason: String,
}

/// Para onde um tipo vai. `None`: já serve.
fn target(from: &DataType) -> Result<Option<DataType>, ()> {
    use DataType as T;
    let utc = |zone: &Option<Arc<str>>| zone.as_ref().map(|_| Arc::from("UTC"));
    Ok(match from {
        T::Boolean | T::Int16 | T::Int32 | T::Int64 | T::UInt64 | T::Float32 | T::Float64 | T::Utf8 | T::Binary => None,
        T::Decimal128(..) | T::Decimal256(..) | T::Date32 | T::Time64(TimeUnit::Microsecond) => None,
        T::Timestamp(TimeUnit::Microsecond, zone) if zone.as_deref().is_none_or(|z| z == "UTC") => None,
        T::Timestamp(_, zone) => Some(T::Timestamp(TimeUnit::Microsecond, utc(zone))),
        T::Time32(_) | T::Time64(_) => Some(T::Time64(TimeUnit::Microsecond)),
        T::Date64 => Some(T::Timestamp(TimeUnit::Microsecond, None)),
        T::Int8 | T::UInt8 => Some(T::Int16),
        T::UInt16 => Some(T::Int32),
        T::UInt32 => Some(T::Int64),
        T::Float16 => Some(T::Float32),
        T::Decimal32(p, s) | T::Decimal64(p, s) => Some(T::Decimal128(*p, *s)),
        T::LargeUtf8 | T::Utf8View | T::Null => Some(T::Utf8),
        T::LargeBinary | T::BinaryView | T::FixedSizeBinary(_) => Some(T::Binary),
        T::Dictionary(_, value) => Some(target(value)?.unwrap_or_else(|| (**value).clone())),
        _ => return Err(()),
    })
}

fn nested(from: &DataType) -> bool {
    use DataType as T;
    matches!(
        from,
        T::Struct(_)
            | T::List(_)
            | T::LargeList(_)
            | T::ListView(_)
            | T::LargeListView(_)
            | T::FixedSizeList(..)
            | T::Map(..)
    )
}

/// `NaN` e infinito dentro de um documento, com o mesmo texto que o Pipedeck usa fora dele. O Arrow escreveria nulo.
#[derive(Debug)]
struct Floats;

struct FloatText<'a, T: ArrowPrimitiveType>(&'a PrimitiveArray<T>);

impl<T: ArrowPrimitiveType> Encoder for FloatText<'_, T>
where
    T::Native: Into<f64> + std::fmt::Debug,
{
    fn encode(&mut self, row: usize, out: &mut Vec<u8>) {
        let value = self.0.value(row);
        let finite = value.into().is_finite();
        // Gravar em um `Vec` não falha.
        _ = if finite { write!(out, "{value:?}") } else { write!(out, "\"{value:?}\"") };
    }
}

impl EncoderFactory for Floats {
    fn make_default_encoder<'a>(
        &self,
        _: &'a FieldRef,
        array: &'a dyn Array,
        _: &'a EncoderOptions,
    ) -> Result<Option<NullableEncoder<'a>>, ArrowError> {
        let encoder: Box<dyn Encoder + 'a> = match array.data_type() {
            DataType::Float32 => Box::new(FloatText(array.as_primitive::<Float32Type>())),
            DataType::Float64 => Box::new(FloatText(array.as_primitive::<Float64Type>())),
            _ => return Ok(None),
        };
        Ok(Some(NullableEncoder::new(encoder, array.nulls().cloned())))
    }
}

/// O mesmo tipo, com a chave de cada mapa em texto. O JSON não tem outra.
fn text_keys(from: &DataType) -> DataType {
    let inner = |f: &FieldRef| Arc::new(f.as_ref().clone().with_data_type(text_keys(f.data_type())));
    match from {
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(inner).collect()),
        DataType::List(f) => DataType::List(inner(f)),
        DataType::LargeList(f) => DataType::LargeList(inner(f)),
        DataType::Map(entries, sorted) => {
            let DataType::Struct(pair) = entries.data_type() else { return from.clone() };
            let mut pair: Vec<FieldRef> = pair.iter().map(inner).collect();
            if let Some(key) = pair.first_mut() {
                *key = Arc::new(key.as_ref().clone().with_data_type(DataType::Utf8));
            }
            let entries = entries.as_ref().clone().with_data_type(DataType::Struct(pair.into()));
            DataType::Map(Arc::new(entries), *sorted)
        }
        other => other.clone(),
    }
}

/// Um documento por linha, em texto.
fn documents(column: &ArrayRef) -> Result<ArrayRef, ArrowError> {
    const NAME: &str = "v";
    let kind = text_keys(column.data_type());
    let column = if kind == *column.data_type() {
        Arc::clone(column)
    } else {
        cast_with_options(column, &kind, &CastOptions { safe: false, ..CastOptions::default() })?
    };
    let schema = Schema::new(vec![Field::new(NAME, kind, true)]);
    let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::clone(&column)])?;
    let builder = WriterBuilder::new().with_explicit_nulls(true).with_encoder_factory(Arc::new(Floats));
    let mut writer = builder.build::<_, LineDelimited>(Vec::new());
    writer.write(&batch)?;
    writer.finish()?;
    let text = String::from_utf8(writer.into_inner()).map_err(|_| ArrowError::JsonError("não é UTF-8".into()))?;
    let lines = text.lines().enumerate().map(|(row, line)| {
        // Cada linha é `{"v":...}`.
        (!column.is_null(row)).then(|| line.get(5..line.len().saturating_sub(1)).unwrap_or_default())
    });
    Ok(Arc::new(lines.collect::<StringArray>()))
}

const TOO_FINE: &str = "tem nanossegundos, e o Pipedeck guarda até o microssegundo";

/// As linhas de `column` com nanossegundos que o microssegundo não guarda.
fn finer(column: &ArrayRef) -> Vec<usize> {
    let odd = |values: &[i64]| {
        values
            .iter()
            .enumerate()
            .filter(|(row, v)| *v % 1000 != 0 && !column.is_null(*row))
            .map(|(row, _)| row)
            .collect()
    };
    match column.data_type() {
        DataType::Timestamp(TimeUnit::Nanosecond, _) => odd(column.as_primitive::<TimestampNanosecondType>().values()),
        DataType::Time64(TimeUnit::Nanosecond) => odd(column.as_primitive::<Time64NanosecondType>().values()),
        _ => Vec::new(),
    }
}

/// O tipo de uma coluna com as datas de 96 bits em microssegundos. `leaves` diz, na ordem do arquivo, quais folhas são
/// assim. O leitor as entregaria em nanossegundos, que só vão de 1677 a 2262: fora disso, a data daria a volta.
pub fn micros(from: &DataType, leaves: &mut impl Iterator<Item = bool>) -> DataType {
    let mut inner = |f: &FieldRef| Arc::new(f.as_ref().clone().with_data_type(micros(f.data_type(), leaves)));
    match from {
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(inner).collect()),
        DataType::List(f) => DataType::List(inner(f)),
        DataType::LargeList(f) => DataType::LargeList(inner(f)),
        DataType::ListView(f) => DataType::ListView(inner(f)),
        DataType::LargeListView(f) => DataType::LargeListView(inner(f)),
        DataType::FixedSizeList(f, n) => DataType::FixedSizeList(inner(f), *n),
        DataType::Map(f, sorted) => DataType::Map(inner(f), *sorted),
        leaf => match (leaves.next(), leaf) {
            (Some(true), DataType::Timestamp(TimeUnit::Nanosecond, zone)) => {
                DataType::Timestamp(TimeUnit::Microsecond, zone.clone())
            }
            _ => leaf.clone(),
        },
    }
}

/// Quais linhas de uma data de 96 bits perderam nanossegundos na leitura em microssegundos. A leitura em nanossegundos
/// pode ter dado a volta, e a diferença entre as duas dá a mesma volta.
fn cut(micros: &dyn Array, nanos: &dyn Array) -> Vec<bool> {
    let within = |offsets: &[i32], inner: Vec<bool>| {
        offsets.windows(2).map(|w| inner[w[0] as usize..w[1] as usize].contains(&true)).collect()
    };
    match (micros.data_type(), nanos.data_type()) {
        (DataType::Timestamp(TimeUnit::Microsecond, _), DataType::Timestamp(TimeUnit::Nanosecond, _)) => {
            let nanos = nanos.as_primitive::<TimestampNanosecondType>();
            let pairs = micros.as_primitive::<TimestampMicrosecondType>().iter().zip(nanos.values());
            pairs.map(|(us, ns)| us.is_some_and(|us| ns.wrapping_sub(us.wrapping_mul(1000)) != 0)).collect()
        }
        (DataType::Struct(_), DataType::Struct(_)) => {
            let pairs = micros.as_struct().columns().iter().zip(nanos.as_struct().columns());
            pairs.fold(vec![false; micros.len()], |mut all, (us, ns)| {
                all.iter_mut().zip(cut(us, ns)).for_each(|(a, b)| *a |= b);
                all
            })
        }
        (DataType::List(_), DataType::List(_)) => {
            let (us, ns) = (micros.as_list::<i32>(), nanos.as_list::<i32>());
            within(us.value_offsets(), cut(us.values(), ns.values()))
        }
        (DataType::Map(..), DataType::Map(..)) => {
            let (us, ns) = (micros.as_map(), nanos.as_map());
            within(us.value_offsets(), cut(us.entries(), ns.entries()))
        }
        _ => vec![false; micros.len()],
    }
}

/// O registro de uma linha recusada, como o destino o receberia. A célula que não coube fica como estava no arquivo.
fn record(kept: &RecordBatch, file: &RecordBatch, exact: Option<&RecordBatch>, row: usize, bad: &[&str]) -> Value {
    let read = |batch: &RecordBatch| encode_row(batch, row).unwrap_or_default();
    let mut record = read(kept);
    let (file, exact) = (read(file), exact.map(read));
    for name in bad {
        // Uma data de 96 bits só tem os nanossegundos na segunda leitura.
        let cell = exact.as_ref().and_then(|e| e.get(*name)).or_else(|| file.get(*name));
        if let (Value::Object(record), Some(cell)) = (&mut record, cell) {
            record.insert((*name).to_owned(), cell.clone());
        }
    }
    record
}

/// Converte as colunas e tira as de controle do Pipedeck. As linhas com um valor que não cabe saem do lote.
///
/// `exact` tem as colunas com datas de 96 bits, em nanossegundos.
pub fn normalize(rows: &RecordBatch, exact: Option<&RecordBatch>) -> Result<(RecordBatch, UInt8Array, Vec<Refused>)> {
    let schema = rows.schema();
    // A linha, a coluna e o motivo.
    let mut bad: Vec<(usize, &str, String)> = Vec::new();
    let (mut fields, mut columns) = (Vec::new(), Vec::new());
    let mut ops = vec![Op::Insert; rows.num_rows()];
    for (field, column) in schema.fields().iter().zip(rows.columns()) {
        let name = field.name().as_str();
        if name == OP {
            let names = cast_with_options(column, &DataType::Utf8, &CastOptions::default())?;
            for (row, text) in names.as_string::<i32>().iter().enumerate() {
                match text.map(op_of) {
                    None => {}
                    Some(Some(op)) => ops[row] = op,
                    Some(None) => {
                        bad.push((row, name, format!("A coluna {OP} tem uma operação que não existe.")));
                    }
                }
            }
        }
        if name.starts_with(RESERVED_PREFIX) {
            continue;
        }
        let unreadable = || {
            Error::data(format!("A coluna {name} tem um tipo que o Pipedeck não lê."))
                .with_fix("Grave esta coluna como texto, número, data ou lista, ou tire o arquivo da pasta.")
        };
        let mut odd: Vec<(usize, &str)> = Vec::new();
        if let Some(exact) = exact.and_then(|e| e.column_by_name(name)) {
            let lost = cut(column, exact).into_iter().enumerate().filter(|(_, lost)| *lost);
            odd.extend(lost.map(|(row, _)| (row, TOO_FINE)));
        }
        let (field, column) = if nested(column.data_type()) {
            let text = documents(column).map_err(|_| unreadable())?;
            (Arc::new(json_field(name, field.is_nullable())), text)
        } else {
            match target(column.data_type()).map_err(|()| unreadable())? {
                None => (Arc::clone(field), Arc::clone(column)),
                Some(to) => {
                    odd.extend(finer(column).into_iter().map(|row| (row, TOO_FINE)));
                    // `safe` troca por nulo o que não cabe, e um nulo novo é uma linha recusada.
                    let new = cast_with_options(column, &to, &CastOptions::default())?;
                    let gone = |row: &usize| new.is_null(*row) && column.is_valid(*row);
                    if column.data_type() != &DataType::Null && new.logical_null_count() > column.logical_null_count() {
                        odd.extend((0..rows.num_rows()).filter(gone).map(|row| (row, "não cabe no tipo do Pipedeck")));
                    }
                    // O nulo de uma linha recusada só sai do lote depois.
                    let field = Field::new(name, to, field.is_nullable()).with_metadata(field.metadata().clone());
                    (Arc::new(field), new)
                }
            }
        };
        bad.extend(odd.into_iter().map(|(row, why)| (row, name, format!("O valor de {name} {why}."))));
        fields.push(field);
        columns.push(column);
    }
    let options = arrow::array::RecordBatchOptions::new().with_row_count(Some(rows.num_rows()));
    let codes = |keep: &dyn Fn(usize) -> bool| -> UInt8Array {
        ops.iter().enumerate().filter(|(row, _)| keep(*row)).map(|(_, op)| *op as u8).collect::<Vec<_>>().into()
    };
    if bad.is_empty() {
        let kept = RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options)?;
        return Ok((kept, codes(&|_| true), Vec::new()));
    }
    // Um valor que não coube é nulo até a linha dele sair, também em uma coluna obrigatória.
    let open: Vec<Field> = fields.iter().map(|f| f.as_ref().clone().with_nullable(true)).collect();
    let all = RecordBatch::try_new_with_options(Arc::new(Schema::new(open)), columns, &options)?;
    bad.sort_by_key(|b| b.0);
    let mut refused = Vec::new();
    for cells in bad.chunk_by(|a, b| a.0 == b.0) {
        let (row, _, reason) = &cells[0];
        let names: Vec<&str> = cells.iter().map(|c| c.1).collect();
        let record = record(&all, rows, exact, *row, &names);
        refused.push(Refused { row: *row, op: ops[*row], record, reason: reason.clone() });
    }
    let gone: HashSet<usize> = refused.iter().map(|r| r.row).collect();
    let good: BooleanArray = (0..rows.num_rows()).map(|row| Some(!gone.contains(&row))).collect();
    let kept = filter_record_batch(&all, &good)?;
    let options = arrow::array::RecordBatchOptions::new().with_row_count(Some(kept.num_rows()));
    let kept = RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), kept.columns().to_vec(), &options)?;
    Ok((kept, codes(&|row| !gone.contains(&row)), refused))
}

#[cfg(test)]
mod tests {
    use arrow::{
        array::{
            DictionaryArray, Int8Array, Int32Array, ListArray, StructArray, TimestampMillisecondArray,
            TimestampNanosecondArray, UInt32Array,
        },
        datatypes::Int32Type,
    };
    use pipedeck_core::json::encode_rows;
    use serde_json::json;

    use super::*;

    #[test]
    fn tipos_alheios_viram_os_nossos_sem_mudar_de_valor() {
        let texts: DictionaryArray<Int32Type> = vec![Some("a"), None].into_iter().collect();
        let list = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![Some(1), None]), None]);
        let inner: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None]));
        let document = StructArray::from(vec![(Arc::new(Field::new("x", DataType::Int32, true)), inner)]);
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("i", Arc::new(Int8Array::from(vec![-1, 2]))),
            ("u", Arc::new(UInt32Array::from(vec![u32::MAX, 0]))),
            (
                "t",
                Arc::new(
                    TimestampMillisecondArray::from(vec![1_700_000_000_123, 0]).with_timezone("America/Sao_Paulo"),
                ),
            ),
            ("d", Arc::new(texts)),
            ("l", Arc::new(list)),
            ("s", Arc::new(document)),
        ];
        let (rows, _, refused) =
            normalize(&RecordBatch::try_from_iter(columns).expect("lote"), None).expect("converte");
        assert!(refused.is_empty());
        let lines = encode_rows(&rows, 0..2).expect("linhas");
        assert_eq!(
            lines[0],
            json!({"i": -1, "u": u32::MAX, "t": "2023-11-14T22:13:20.123000Z", "d": "a", "l": "[1,null]", "s": r#"{"x":1}"#})
        );
        assert_eq!((&lines[1]["d"], &lines[1]["l"]), (&json!(null), &json!(null)));
    }

    #[test]
    fn nanossegundo_que_nao_cabe_recusa_so_a_linha() {
        let at: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![1_000, 1_001, 2_000]));
        let (rows, ops, refused) =
            normalize(&RecordBatch::try_from_iter([("t", at)]).expect("lote"), None).expect("converte");
        assert_eq!((rows.num_rows(), ops.len()), (2, 2));
        assert_eq!(refused.iter().map(|r| r.row).collect::<Vec<_>>(), [1]);
        assert!(refused[0].reason.contains("nanossegundos"));
    }

    #[test]
    fn operacao_gravada_por_nos_volta_como_operacao() {
        let ops: ArrayRef = Arc::new(StringArray::from(vec!["insert", "delete", "outra"]));
        let id: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
        let batch = RecordBatch::try_from_iter([(OP, ops), ("id", id)]).expect("lote");
        let (rows, ops, refused) = normalize(&batch, None).expect("converte");
        assert_eq!((rows.num_columns(), ops.values().to_vec(), refused.len()), (1, vec![0, 2], 1));
    }
}
