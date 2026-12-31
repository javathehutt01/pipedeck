//! Valores do MySQL em colunas do Arrow.
//!
//! A cópia e o binlog trazem o mesmo valor em formas diferentes. As duas viram uma [`Cell`], e daí em diante o caminho
//! é um só: uma linha copiada e depois alterada não pode mudar de forma no destino.

use std::{borrow::Cow, collections::HashMap, sync::Arc};

use arrow::{
    array::{
        Array, ArrayRef, AsArray, BinaryBuilder, BooleanArray, BooleanBuilder, Date32Builder, Decimal128Builder,
        Decimal256Builder, Float32Builder, Float64Builder, Int16Builder, Int32Builder, Int64Builder, RecordBatch,
        RecordBatchOptions, StringBuilder, Time64MicrosecondBuilder, TimestampMicrosecondBuilder, UInt8Array,
        UInt64Builder,
    },
    compute::filter_record_batch,
    datatypes::{
        DataType, Date32Type, Decimal128Type, Decimal256Type, Field, Int16Type, Int32Type, Int64Type, Schema,
        SchemaRef, Time64MicrosecondType, TimestampMicrosecondType, UInt64Type, i256,
    },
};
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, NaiveDate, Utc};
use mysql_async::Value as Sent;
use pipedeck_core::{ChangeBatch, Error, Op, Result, driver::SourceReject, json::encode_rows};
use serde_json::Value;

use crate::{
    image::{DAY, span_text},
    names::hex,
    types::{Column, Kind, Reading},
};

/// Um valor, venha ele da cópia ou do binlog.
#[derive(Debug, Clone, PartialEq)]
pub enum Cell<'a> {
    Null,
    Int(i64),
    UInt(u64),
    Float(f32),
    Double(f64),
    /// Texto em UTF-8, decimal em texto, JSON ou bytes.
    Bytes(Cow<'a, [u8]>),
    /// Uma data com a hora do dia. O mês e o dia podem ser zero.
    Moment {
        year: u16,
        month: u8,
        day: u8,
        micros: i64,
    },
    /// Microssegundos desde 1970.
    Instant(i64),
    /// Um tempo com sinal, em microssegundos.
    Span(i64),
}

impl<'a> From<&'a Sent> for Cell<'a> {
    fn from(value: &'a Sent) -> Self {
        let clock = |hours: i64, minutes: u8, seconds: u8, micros: u32| {
            (hours * 3600 + i64::from(minutes) * 60 + i64::from(seconds)) * 1_000_000 + i64::from(micros)
        };
        match value {
            Sent::NULL => Self::Null,
            Sent::Bytes(bytes) => Self::Bytes(Cow::Borrowed(bytes)),
            Sent::Int(v) => Self::Int(*v),
            Sent::UInt(v) => Self::UInt(*v),
            Sent::Float(v) => Self::Float(*v),
            Sent::Double(v) => Self::Double(*v),
            Sent::Date(year, month, day, h, m, s, micros) => {
                Self::Moment { year: *year, month: *month, day: *day, micros: clock((*h).into(), *m, *s, *micros) }
            }
            Sent::Time(negative, days, h, m, s, micros) => {
                let span = clock(i64::from(*days) * 24 + i64::from(*h), *m, *s, *micros);
                Self::Span(if *negative { -span } else { span })
            }
        }
    }
}

/// Um valor que o tipo da coluna não guarda. O texto vai para a fila de erros, e o motivo não cita o valor.
#[derive(Debug, PartialEq, Eq)]
pub struct Misfit {
    text: String,
    pub reason: &'static str,
}

impl Misfit {
    pub fn new(text: impl Into<String>, reason: &'static str) -> Self {
        Self { text: text.into(), reason }
    }
}

fn misfit<T>(text: impl Into<String>, reason: &'static str) -> Result<T, Misfit> {
    Err(Misfit::new(text, reason))
}

const UNREADABLE: &str = "o valor não está na forma que o tipo da coluna usa";
const NOT_BOOL: &str = "o valor não é 0 nem 1, e TINYINT(1) é lido como sim ou não. Para guardar o número, mude a opção \"TINYINT(1)\" do pipeline";
const LONG: &str = "o número tem mais dígitos do que o tipo da coluna guarda";
const ZERO: &str =
    "a data é 0000-00-00, que não existe no calendário. Para guardar vazio, mude a opção \"Data zero\" do pipeline";
const NO_DAY: &str = "a data tem mês ou dia que não existe no calendário";
const NOT_CLOCK: &str = "o tempo é negativo ou passa de 24 horas, e não é uma hora do dia. Para guardar o texto, mude a opção \"TIME\" do pipeline";
const NOT_UTF8: &str = "o texto não está em UTF-8";
const NO_NAME: &str = "o número não tem um nome na lista da coluna";

enum Builder {
    Bool(BooleanBuilder),
    Int16(Int16Builder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    UInt64(UInt64Builder),
    Float32(Float32Builder),
    Float64(Float64Builder),
    Decimal128(Decimal128Builder, u8),
    Decimal256(Decimal256Builder, u8),
    Text(StringBuilder),
    Bytes(BinaryBuilder),
    Date(Date32Builder),
    Time(Time64MicrosecondBuilder),
    Stamp(TimestampMicrosecondBuilder),
}

macro_rules! each {
    ($self:expr, $b:ident => $run:expr) => {
        match $self {
            Builder::Bool($b) => $run,
            Builder::Int16($b) => $run,
            Builder::Int32($b) => $run,
            Builder::Int64($b) => $run,
            Builder::UInt64($b) => $run,
            Builder::Float32($b) => $run,
            Builder::Float64($b) => $run,
            Builder::Decimal128($b, _) => $run,
            Builder::Decimal256($b, _) => $run,
            Builder::Text($b) => $run,
            Builder::Bytes($b) => $run,
            Builder::Date($b) => $run,
            Builder::Time($b) => $run,
            Builder::Stamp($b) => $run,
        }
    };
}

impl Builder {
    fn new(kind: &Kind) -> Self {
        let places = |scale: i8| u8::try_from(scale).unwrap_or(0);
        match kind.data_type() {
            DataType::Boolean => Self::Bool(BooleanBuilder::new()),
            DataType::Int16 => Self::Int16(Int16Builder::new()),
            DataType::Int32 => Self::Int32(Int32Builder::new()),
            DataType::Int64 => Self::Int64(Int64Builder::new()),
            DataType::UInt64 => Self::UInt64(UInt64Builder::new()),
            DataType::Float32 => Self::Float32(Float32Builder::new()),
            DataType::Float64 => Self::Float64(Float64Builder::new()),
            t @ DataType::Decimal128(_, s) => Self::Decimal128(Decimal128Builder::new().with_data_type(t), places(s)),
            t @ DataType::Decimal256(_, s) => Self::Decimal256(Decimal256Builder::new().with_data_type(t), places(s)),
            DataType::Binary => Self::Bytes(BinaryBuilder::new()),
            DataType::Date32 => Self::Date(Date32Builder::new()),
            DataType::Time64(_) => Self::Time(Time64MicrosecondBuilder::new()),
            t @ DataType::Timestamp(..) => Self::Stamp(TimestampMicrosecondBuilder::new().with_data_type(t)),
            _ => Self::Text(StringBuilder::new()),
        }
    }
    fn null(&mut self) {
        each!(self, b => b.append_null());
    }
    fn finish(&mut self) -> ArrayRef {
        each!(self, b => Arc::new(b.finish()))
    }

    fn put(&mut self, kind: &Kind, cell: Cell<'_>, reading: Reading) -> Result<(), Misfit> {
        if cell == Cell::Null {
            self.null();
            return Ok(());
        }
        macro_rules! int {
            () => {
                match &cell {
                    Cell::Int(v) => (*v).try_into().or_else(|_| misfit(v.to_string(), LONG))?,
                    Cell::UInt(v) => (*v).try_into().or_else(|_| misfit(v.to_string(), LONG))?,
                    // A cópia recebe um `BIT` como bytes, do maior para o menor.
                    Cell::Bytes(b) if matches!(kind, Kind::Bit(_)) && b.len() <= 8 => {
                        let bits = b.iter().fold(0_u64, |v, b| v << 8 | u64::from(*b));
                        bits.try_into().or_else(|_| misfit(bits.to_string(), LONG))?
                    }
                    _ => return misfit("", UNREADABLE),
                }
            };
        }
        match self {
            Self::Bool(b) => match int!() {
                0_i64 => b.append_value(false),
                1 => b.append_value(true),
                v => return misfit(v.to_string(), NOT_BOOL),
            },
            Self::Int16(b) => b.append_value(int!()),
            Self::Int32(b) => b.append_value(int!()),
            Self::Int64(b) => b.append_value(int!()),
            Self::UInt64(b) => b.append_value(int!()),
            Self::Float32(b) => match cell {
                Cell::Float(v) => b.append_value(v),
                _ => return misfit("", UNREADABLE),
            },
            Self::Float64(b) => match cell {
                Cell::Double(v) => b.append_value(v),
                _ => return misfit("", UNREADABLE),
            },
            Self::Decimal128(b, scale) => {
                let text = utf8(&cell)?;
                b.append_value(decimal(text, *scale)?.to_i128().map_or_else(|| misfit(text, LONG), Ok)?);
            }
            Self::Decimal256(b, scale) => b.append_value(decimal(utf8(&cell)?, *scale)?),
            Self::Text(b) => match (kind, &cell) {
                (Kind::Enum(names), Cell::UInt(at)) => match usize::try_from(*at).ok().map(|at| at.checked_sub(1)) {
                    // Zero é o valor inválido que o servidor guarda fora do modo estrito, e ele aparece como vazio.
                    Some(None) => b.append_value(""),
                    Some(Some(at)) => {
                        b.append_value(names.get(at).map_or_else(|| misfit((at + 1).to_string(), NO_NAME), Ok)?)
                    }
                    None => return misfit(at.to_string(), NO_NAME),
                },
                (Kind::Set(names), Cell::UInt(bits)) => {
                    if names.len() < 64 && bits >> names.len() != 0 {
                        return misfit(bits.to_string(), NO_NAME);
                    }
                    let chosen: Vec<&str> =
                        names.iter().enumerate().filter(|(i, _)| bits >> i & 1 == 1).map(|(_, n)| n.as_str()).collect();
                    b.append_value(chosen.join(","));
                }
                (Kind::TimeText, Cell::Span(v)) => b.append_value(span_text(*v, false)),
                _ => b.append_value(utf8(&cell)?),
            },
            Self::Bytes(b) => match &cell {
                Cell::Bytes(v) => b.append_value(v),
                _ => return misfit("", UNREADABLE),
            },
            Self::Date(b) => match day(&cell, reading)? {
                Some((days, _)) => b.append_value(days),
                None => b.append_null(),
            },
            Self::Stamp(b) => match cell {
                Cell::Instant(v) => b.append_value(v),
                _ => match day(&cell, reading)? {
                    Some((days, micros)) => b.append_value(i64::from(days) * DAY + micros),
                    None => b.append_null(),
                },
            },
            Self::Time(b) => match cell {
                Cell::Span(v) if (0..DAY).contains(&v) => b.append_value(v),
                Cell::Span(v) => return misfit(span_text(v, false), NOT_CLOCK),
                _ => return misfit("", UNREADABLE),
            },
        }
        Ok(())
    }
}

/// O dia desde 1970 e a hora. `None`: a data zero, que a pessoa quer vazia.
fn day(cell: &Cell<'_>, reading: Reading) -> Result<Option<(i32, i64)>, Misfit> {
    let Cell::Moment { year, month, day, micros } = *cell else { return misfit("", UNREADABLE) };
    if (year, month, day, micros) == (0, 0, 0, 0) {
        return if reading.zero_as_null { Ok(None) } else { misfit("0000-00-00", ZERO) };
    }
    match NaiveDate::from_ymd_opt(year.into(), month.into(), day.into()) {
        Some(date) => Ok(Some((date.to_epoch_days(), micros))),
        None => misfit(format!("{year:04}-{month:02}-{day:02} {}", span_text(micros, false)), NO_DAY),
    }
}

fn utf8<'a>(cell: &'a Cell<'_>) -> Result<&'a str, Misfit> {
    match cell {
        Cell::Bytes(raw) => std::str::from_utf8(raw).or_else(|_| misfit(String::from_utf8_lossy(raw), NOT_UTF8)),
        _ => misfit("", UNREADABLE),
    }
}

/// Um decimal em texto como inteiro na escala pedida. Só passa o que cabe inteiro.
pub fn decimal(text: &str, scale: u8) -> Result<i256, Misfit> {
    let (negative, digits) = text.strip_prefix('-').map_or((false, text), |t| (true, t));
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let (kept, extra) = fraction.split_at_checked(fraction.len().min(usize::from(scale))).unwrap_or(("", fraction));
    if extra.bytes().any(|b| b != b'0') {
        return misfit(text, LONG);
    }
    let all = || whole.bytes().chain(kept.bytes()).chain(std::iter::repeat_n(b'0', usize::from(scale) - kept.len()));
    if !all().all(|b| b.is_ascii_digit()) {
        return misfit(text, UNREADABLE);
    }
    // Quase todo decimal cabe na conta de 128 bits, que é muito mais rápida.
    let short = all().try_fold(0_i128, |v, d| v.checked_mul(10)?.checked_add((d - b'0').into()));
    let ten = i256::from_i128(10);
    let value = match short {
        Some(v) => Some(i256::from_i128(v)),
        None => all().try_fold(i256::ZERO, |v, d| v.checked_mul(ten)?.checked_add(i256::from_i128((d - b'0').into()))),
    };
    let value = value.map_or_else(|| misfit(text, LONG), Ok)?;
    Ok(if negative { value.wrapping_neg() } else { value })
}

// ---------------------------------------------------------------- linhas

struct Bad {
    row: usize,
    column: usize,
    misfit: Misfit,
}

/// Linhas de uma tabela à espera de virar um lote.
pub struct RowSet {
    stream: Arc<str>,
    schema: SchemaRef,
    kinds: Vec<Kind>,
    /// As colunas que toda linha tem, até a de uma exclusão.
    required: Vec<bool>,
    builders: Vec<Builder>,
    ops: Vec<u8>,
    bad: Vec<Bad>,
    bytes: usize,
    reading: Reading,
}

/// O que saiu de um [`RowSet`].
pub struct Rows {
    pub batch: ChangeBatch,
    pub rejects: Vec<SourceReject>,
}

impl RowSet {
    /// `keys` são as colunas que toda linha tem, até a de uma exclusão.
    pub fn new<'a>(
        stream: Arc<str>,
        columns: impl IntoIterator<Item = &'a Column>,
        keys: &[String],
        reading: Reading,
    ) -> Self {
        let columns: Vec<&Column> = columns.into_iter().collect();
        let fields: Vec<Field> = columns
            .iter()
            .map(|c| {
                let field = c.field(keys.contains(&c.name));
                // Uma data zero na chave vira vazio só se a pessoa pediu.
                let open = reading.zero_as_null && matches!(c.kind, Kind::Date | Kind::DateTime | Kind::Timestamp);
                if open { field.with_nullable(true) } else { field }
            })
            .collect();
        Self {
            stream,
            schema: Arc::new(Schema::new(fields)),
            builders: columns.iter().map(|c| Builder::new(&c.kind)).collect(),
            kinds: columns.iter().map(|c| c.kind.clone()).collect(),
            required: columns.iter().map(|c| keys.contains(&c.name)).collect(),
            ops: Vec::new(),
            bad: Vec::new(),
            bytes: 0,
            reading,
        }
    }

    pub fn len(&self) -> usize {
        self.ops.len()
    }
    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }
    /// O tamanho aproximado dos valores.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Acrescenta uma linha com os valores na ordem das colunas.
    pub fn push<'a>(&mut self, op: Op, values: impl IntoIterator<Item = Result<Cell<'a>, Misfit>>) {
        let mut values = values.into_iter();
        for (column, builder) in self.builders.iter_mut().enumerate() {
            let cell = values.next().unwrap_or(Ok(Cell::Null));
            self.bytes += match &cell {
                Ok(Cell::Bytes(b)) => b.len(),
                Ok(Cell::Null) => 0,
                _ => 8,
            };
            let done = cell.and_then(|cell| builder.put(&self.kinds[column], cell, self.reading));
            if let Err(misfit) = done {
                // O lugar fica guardado até a linha sair do lote.
                builder.null();
                // Uma exclusão só precisa da chave: um valor antigo que não cabe não pode impedir a linha de sair.
                if op != Op::Delete || self.required[column] {
                    self.bad.push(Bad { row: self.ops.len(), column, misfit });
                }
            }
        }
        self.ops.push(op as u8);
    }

    /// Fecha o lote. Uma linha com um valor que não cabe sai dele e vai para os recusados.
    pub fn finish(&mut self, origin: &str, at: Option<DateTime<Utc>>) -> Result<Rows> {
        let columns: Vec<ArrayRef> = self.builders.iter_mut().map(Builder::finish).collect();
        let ops = std::mem::take(&mut self.ops);
        let bad = std::mem::take(&mut self.bad);
        self.bytes = 0;
        let options = RecordBatchOptions::new().with_row_count(Some(ops.len()));
        let mut ops = UInt8Array::from(ops);
        let mut rejects = Vec::new();
        let rows = if bad.is_empty() {
            RecordBatch::try_new_with_options(self.schema.clone(), columns, &options)?
        } else {
            let open: Vec<Field> =
                self.schema.fields().iter().map(|f| f.as_ref().clone().with_nullable(true)).collect();
            let open = RecordBatch::try_new_with_options(Arc::new(Schema::new(open)), columns, &options)?;
            rejects = self.reject(&open, &ops, bad, origin)?;
            let mut keep = vec![true; ops.len()];
            for (row, _) in &rejects {
                keep[*row] = false;
            }
            let keep = BooleanArray::from(keep);
            let kept = filter_record_batch(&open, &keep)?;
            ops = arrow::compute::filter(&ops, &keep)?.as_primitive().clone();
            let options = RecordBatchOptions::new().with_row_count(Some(ops.len()));
            RecordBatch::try_new_with_options(self.schema.clone(), kept.columns().to_vec(), &options)?
        };
        let mut batch = ChangeBatch::new(self.stream.clone(), rows, ops, origin)?;
        batch.at = at;
        Ok(Rows { batch, rejects: rejects.into_iter().map(|(_, r)| r).collect() })
    }

    fn reject(
        &self,
        rows: &RecordBatch,
        ops: &UInt8Array,
        bad: Vec<Bad>,
        origin: &str,
    ) -> Result<Vec<(usize, SourceReject)>> {
        let mut by_row: Vec<(usize, Vec<Bad>)> = Vec::new();
        let mut place: HashMap<usize, usize> = HashMap::new();
        for bad in bad {
            let at = *place.entry(bad.row).or_insert_with(|| {
                by_row.push((bad.row, Vec::new()));
                by_row.len() - 1
            });
            by_row[at].1.push(bad);
        }
        let records = encode_rows(rows, by_row.iter().map(|(row, _)| *row))?;
        by_row
            .into_iter()
            .zip(records)
            .map(|((row, bad), mut record)| {
                let mut reasons = Vec::new();
                for Bad { column, misfit, .. } in bad {
                    let name = self.schema.field(column).name();
                    reasons.push(format!("Na coluna {name}, {}.", misfit.reason));
                    record[name.as_str()] = Value::String(misfit.text);
                }
                let reject = SourceReject {
                    stream: self.stream.clone(),
                    op: Op::from_u8(ops.value(row))?,
                    record,
                    reason: reasons.join(" "),
                    origin: origin.to_owned(),
                };
                Ok((row, reject))
            })
            .collect()
    }
}

/// O valor de uma coluna da chave em texto, para guardar na posição. [`key_sql`] lê de volta.
pub fn key_text(array: &ArrayRef, row: usize) -> Option<String> {
    if array.is_null(row) {
        return None;
    }
    let moment =
        |micros: i64| DateTime::from_timestamp_micros(micros).map(|t| t.format("%Y-%m-%d %H:%M:%S%.6f").to_string());
    Some(match array.data_type() {
        DataType::Boolean => u8::from(array.as_boolean().value(row)).to_string(),
        DataType::Int16 => array.as_primitive::<Int16Type>().value(row).to_string(),
        DataType::Int32 => array.as_primitive::<Int32Type>().value(row).to_string(),
        DataType::Int64 => array.as_primitive::<Int64Type>().value(row).to_string(),
        DataType::UInt64 => array.as_primitive::<UInt64Type>().value(row).to_string(),
        DataType::Decimal128(..) => array.as_primitive::<Decimal128Type>().value_as_string(row),
        DataType::Decimal256(..) => array.as_primitive::<Decimal256Type>().value_as_string(row),
        DataType::Utf8 => array.as_string::<i32>().value(row).to_owned(),
        DataType::Binary => STANDARD.encode(array.as_binary::<i32>().value(row)),
        DataType::Date32 => {
            moment(i64::from(array.as_primitive::<Date32Type>().value(row)) * DAY)?.chars().take(10).collect()
        }
        DataType::Time64(_) => span_text(array.as_primitive::<Time64MicrosecondType>().value(row), false),
        DataType::Timestamp(..) => moment(array.as_primitive::<TimestampMicrosecondType>().value(row))?,
        _ => return None,
    })
}

/// O valor de [`key_text`] como SQL. Um texto que não é do tipo da coluna não entra no comando.
pub fn key_sql(kind: &Kind, text: &str) -> Result<String> {
    let odd = || Error::position_lost("A chave gravada não combina mais com a tabela.").with_fix("Refaça a carga.");
    match kind {
        Kind::Text => Ok(crate::names::literal(text)),
        Kind::Binary(_) => STANDARD.decode(text).map(|b| format!("X'{}'", hex(&b))).map_err(|_| odd()),
        Kind::Date | Kind::DateTime | Kind::Timestamp | Kind::Time => {
            let plain = text.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'-' | b':' | b'.' | b' '));
            if plain { Ok(format!("'{text}'")) } else { Err(odd()) }
        }
        _ => {
            let number = text.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'-' | b'.'));
            if number && !text.is_empty() { Ok(text.to_owned()) } else { Err(odd()) }
        }
    }
}

#[cfg(test)]
mod tests {
    use pipedeck_core::json::encode_row;

    use super::*;

    fn column(name: &str, native: &str) -> Column {
        Column::new(name, native, true, "utf8mb4", Reading::default()).expect("tipo")
    }

    fn one(native: &str, cell: Cell<'_>, reading: Reading) -> Result<Value, String> {
        let column = Column::new("c", native, true, "utf8mb4", reading).expect("tipo");
        let mut rows = RowSet::new("t".into(), [&column], &[], reading);
        rows.push(Op::Insert, [Ok(cell)]);
        let mut rows = rows.finish("x", None).expect("lote");
        match rows.rejects.pop() {
            Some(reject) => Err(reject.reason),
            None => Ok(encode_row(&rows.batch.rows, 0).expect("json")["c"].clone()),
        }
    }

    fn date(year: u16, month: u8, day: u8) -> Cell<'static> {
        Cell::Moment { year, month, day, micros: 0 }
    }

    fn bytes(text: &str) -> Cell<'_> {
        Cell::Bytes(Cow::Borrowed(text.as_bytes()))
    }

    #[test]
    fn os_dois_caminhos_dao_o_mesmo_valor() {
        let plain = Reading::default();
        for (native, copied, followed) in [
            ("enum('a','b')", bytes("b"), Cell::UInt(2)),
            ("enum('a','b')", bytes(""), Cell::UInt(0)),
            ("set('a','b','c')", bytes("a,c"), Cell::UInt(5)),
            ("set('a')", bytes(""), Cell::UInt(0)),
            ("bit(10)", Cell::Bytes(Cow::Borrowed(&[3, 0xff])), Cell::UInt(1023)),
            ("timestamp", Cell::Moment { year: 1970, month: 1, day: 2, micros: 5 }, Cell::Instant(DAY + 5)),
            ("bigint unsigned", Cell::UInt(u64::MAX), Cell::UInt(u64::MAX)),
        ] {
            let copied = one(native, copied, plain).expect("cópia");
            assert_eq!(copied, one(native, followed, plain).expect("binlog"), "{native}");
        }
    }

    #[test]
    fn valor_que_nao_cabe_e_recusado_e_a_opcao_resolve() {
        let plain = Reading::default();
        let open = Reading { tinyint1_as_number: true, zero_as_null: true, time_as_text: true };
        for (native, cell, value) in [
            ("tinyint(1)", Cell::Int(2), Value::from(2)),
            ("date", date(0, 0, 0), Value::Null),
            ("datetime", date(0, 0, 0), Value::Null),
            ("time", Cell::Span(-1_000_000), Value::from("-00:00:01")),
            ("time", Cell::Span(25 * 3_600_000_000), Value::from("25:00:00")),
        ] {
            let reason = one(native, cell.clone(), plain).expect_err(native);
            assert!(reason.contains("opção"), "{reason}");
            assert_eq!(one(native, cell, open).expect("com a opção"), value, "{native}");
        }
        assert!(one("date", date(2024, 2, 30), open).is_err());
        assert!(one("date", date(2024, 0, 0), open).is_err());
        assert!(one("enum('a')", Cell::UInt(2), open).is_err());
        assert!(one("varchar(9)", Cell::Bytes(Cow::Borrowed(b"\xff")), open).is_err());
    }

    #[test]
    fn casa_a_mais_nunca_e_cortada() {
        assert_eq!(decimal("1.230", 2).expect("zero à direita"), i256::from_i128(123));
        assert_eq!(decimal("1.239", 2).expect_err("corta").reason, LONG);
        assert_eq!(decimal("-0.5", 1).expect("negativo"), i256::from_i128(-5));
        assert_eq!(decimal(&"9".repeat(65), 0).expect("65 dígitos").to_string(), "9".repeat(65));
    }

    #[test]
    fn exclusao_passa_mesmo_com_um_valor_antigo_que_nao_cabe() {
        let columns = [column("id", "int"), column("at", "date")];
        let mut rows = RowSet::new("t".into(), &columns, &["id".into()], Reading::default());
        rows.push(Op::Delete, [Ok(Cell::Int(1)), Ok(date(0, 0, 0))]);
        rows.push(Op::Update, [Ok(Cell::Int(2)), Ok(date(0, 0, 0))]);
        let rows = rows.finish("x", None).expect("lote");
        assert_eq!((rows.batch.len(), rows.batch.op(0).expect("op")), (1, Op::Delete));
        assert_eq!(rows.rejects[0].record, serde_json::json!({"id": 2, "at": "0000-00-00"}));
        assert!(!rows.rejects[0].reason.contains("coluna id"));
    }

    #[test]
    fn chave_gravada_volta_como_sql_e_nao_aceita_outro_comando() {
        assert_eq!(key_sql(&Kind::BigInt(false), "-7").expect("número"), "-7");
        assert_eq!(key_sql(&Kind::Text, "d'água").expect("texto"), "_utf8mb4 X'6427C3A1677561'");
        assert_eq!(key_sql(&Kind::Binary(0), "AP8=").expect("bytes"), "X'00FF'");
        assert_eq!(key_sql(&Kind::Date, "2024-01-01").expect("data"), "'2024-01-01'");
        assert!(key_sql(&Kind::Int(false), "1 OR 1=1").is_err());
        assert!(key_sql(&Kind::Date, "2024' OR '1").is_err());
    }
}
