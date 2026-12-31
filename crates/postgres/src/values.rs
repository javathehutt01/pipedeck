//! Valores do Postgres em colunas do Arrow.
//!
//! A cópia lê a forma binária e a replicação lê o texto. As duas precisam dar o mesmo valor: uma linha copiada e
//! depois alterada não pode mudar de forma no destino.

use std::{collections::HashMap, fmt::Write as _, sync::Arc};

use arrow::{
    array::{
        Array, ArrayRef, AsArray, BinaryBuilder, BooleanArray, BooleanBuilder, Date32Builder, Decimal128Builder,
        Decimal256Builder, Float32Builder, Float64Builder, Int16Builder, Int32Builder, Int64Builder, RecordBatch,
        RecordBatchOptions, StringBuilder, Time64MicrosecondBuilder, TimestampMicrosecondBuilder, UInt8Array,
    },
    compute::filter_record_batch,
    datatypes::{
        DataType, Date32Type, Decimal128Type, Decimal256Type, Field, Float32Type, Float64Type, Int16Type, Int32Type,
        Int64Type, Schema, SchemaRef, Time64MicrosecondType, TimestampMicrosecondType, i256,
    },
};
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, Utc};
use pipedeck_core::{ChangeBatch, Error, Op, Result, driver::SourceReject, json::encode_rows};
use serde_json::Value;

use crate::{
    time::{self, DAY, DAYS_2000},
    types::{Column, Kind},
    wire::EPOCH_2000,
};

/// Um valor que o tipo da coluna não guarda. O texto vai para a fila de erros, e o motivo não cita o valor.
#[derive(Debug, PartialEq, Eq)]
pub struct Misfit {
    text: String,
    reason: &'static str,
}

fn misfit<T>(text: impl Into<String>, reason: &'static str) -> Result<T, Misfit> {
    Err(Misfit { text: text.into(), reason })
}

const UNREADABLE: &str = "o valor não está na forma que o tipo da coluna usa";
const INFINITE: &str = "o valor é infinito, e uma data comum não guarda isso";
const FAR: &str = "a data está fora da faixa que o Pipedeck guarda";
const NOT_NUMBER: &str = "o valor não é um número finito, e um decimal com precisão não guarda isso";
const LONG: &str = "o número tem mais dígitos do que o tipo da coluna guarda";
const MIDNIGHT: &str = "a hora 24:00 não tem lugar no tipo de hora";
const NOT_UTF8: &str = "o texto não está em UTF-8";
const SHIFTED: &str = "a lista não começa na posição 1, e o JSON não guarda isso";

enum Builder {
    Bool(BooleanBuilder),
    Int16(Int16Builder),
    Int32(Int32Builder),
    Int64(Int64Builder),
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
        match kind {
            Kind::Bool => Self::Bool(BooleanBuilder::new()),
            Kind::Int2 => Self::Int16(Int16Builder::new()),
            Kind::Int4 => Self::Int32(Int32Builder::new()),
            Kind::Int8 | Kind::Oid => Self::Int64(Int64Builder::new()),
            Kind::Float4 => Self::Float32(Float32Builder::new()),
            Kind::Float8 => Self::Float64(Float64Builder::new()),
            Kind::Decimal { precision, scale } if *precision <= 38 => {
                Self::Decimal128(Decimal128Builder::new().with_data_type(kind.data_type()), *scale)
            }
            Kind::Decimal { scale, .. } => {
                Self::Decimal256(Decimal256Builder::new().with_data_type(kind.data_type()), *scale)
            }
            Kind::Bytes => Self::Bytes(BinaryBuilder::new()),
            Kind::Date => Self::Date(Date32Builder::new()),
            Kind::Time => Self::Time(Time64MicrosecondBuilder::new()),
            Kind::Timestamp | Kind::Timestamptz => {
                Self::Stamp(TimestampMicrosecondBuilder::new().with_data_type(kind.data_type()))
            }
            Kind::Numeric | Kind::Text | Kind::Json | Kind::Jsonb | Kind::Uuid | Kind::Array { .. } | Kind::Other => {
                Self::Text(StringBuilder::new())
            }
        }
    }
    fn null(&mut self) {
        each!(self, b => b.append_null());
    }
    fn finish(&mut self) -> ArrayRef {
        each!(self, b => Arc::new(b.finish()))
    }

    /// A forma binária, a mesma de `COPY ... (FORMAT binary)`.
    fn binary(&mut self, kind: &Kind, raw: &[u8]) -> Result<(), Misfit> {
        macro_rules! int {
            ($t:ty) => {
                <$t>::from_be_bytes(raw.try_into().or_else(|_| misfit("", UNREADABLE))?)
            };
        }
        match (self, kind) {
            (Self::Bool(b), _) => b.append_value(raw.first().is_some_and(|v| *v != 0)),
            (Self::Int16(b), _) => b.append_value(int!(i16)),
            (Self::Int32(b), _) => b.append_value(int!(i32)),
            (Self::Int64(b), Kind::Oid) => b.append_value(i64::from(int!(u32))),
            (Self::Int64(b), _) => b.append_value(int!(i64)),
            (Self::Float32(b), _) => b.append_value(f32::from_bits(int!(u32))),
            (Self::Float64(b), _) => b.append_value(f64::from_bits(int!(u64))),
            (Self::Decimal128(b, scale), _) => b.append_value(match Digits::read(raw)?.to_i128(*scale) {
                Some(v) => v,
                None => numeric_i256(raw, *scale)?.to_i128().map_or_else(|| misfit(numeric_text(raw)?, LONG), Ok)?,
            }),
            (Self::Decimal256(b, scale), _) => b.append_value(numeric_i256(raw, *scale)?),
            (Self::Text(b), Kind::Numeric) => b.append_value(numeric_text(raw)?),
            (Self::Text(b), Kind::Uuid) => {
                let id = uuid::Uuid::from_slice(raw).or_else(|_| misfit("", UNREADABLE))?;
                b.append_value(id.hyphenated().encode_lower(&mut uuid::Uuid::encode_buffer()));
            }
            // A primeira posição é a versão do formato.
            (Self::Text(b), Kind::Jsonb) => b.append_value(utf8(raw.get(1..).unwrap_or_default())?),
            (Self::Text(b), _) => b.append_value(utf8(raw)?),
            (Self::Bytes(b), _) => b.append_value(raw),
            (Self::Date(b), _) => b.append_value(match int!(i32) {
                i32::MAX => return misfit("infinity", INFINITE),
                i32::MIN => return misfit("-infinity", INFINITE),
                days => days.checked_add(DAYS_2000).map_or_else(|| misfit(days.to_string(), FAR), Ok)?,
            }),
            (Self::Time(b), _) => b.append_value(clock(int!(i64))?),
            (Self::Stamp(b), _) => b.append_value(match int!(i64) {
                i64::MAX => return misfit("infinity", INFINITE),
                i64::MIN => return misfit("-infinity", INFINITE),
                v => instant(v.checked_add(EPOCH_2000), &v.to_string())?,
            }),
        }
        Ok(())
    }

    /// O texto que o Postgres escreve, o mesmo do `pgoutput`.
    fn text(&mut self, kind: &Kind, raw: &[u8]) -> Result<(), Misfit> {
        let text = utf8(raw)?;
        macro_rules! parsed {
            ($v:expr) => {
                $v.ok().map_or_else(|| misfit(text, UNREADABLE), Ok)?
            };
        }
        match (self, kind) {
            (Self::Bool(b), _) => b.append_value(match text {
                "t" => true,
                "f" => false,
                _ => return misfit(text, UNREADABLE),
            }),
            (Self::Int16(b), _) => b.append_value(parsed!(text.parse())),
            (Self::Int32(b), _) => b.append_value(parsed!(text.parse())),
            (Self::Int64(b), _) => b.append_value(parsed!(text.parse())),
            (Self::Float32(b), _) => b.append_value(parsed!(text.parse())),
            (Self::Float64(b), _) => b.append_value(parsed!(text.parse())),
            (Self::Decimal128(b, scale), _) => match decimal(text, *scale)?.to_i128() {
                Some(v) => b.append_value(v),
                None => return misfit(text, LONG),
            },
            (Self::Decimal256(b, scale), _) => b.append_value(decimal(text, *scale)?),
            (Self::Text(b), Kind::Array { element, delimiter }) => {
                let mut json = String::with_capacity(text.len() + 8);
                array_json(text, element, *delimiter, &mut json)?;
                b.append_value(json);
            }
            (Self::Text(b), _) => b.append_value(text),
            (Self::Bytes(b), _) => b.append_value(unhex(text).map_or_else(|| misfit(text, UNREADABLE), Ok)?),
            (Self::Date(b), _) => b.append_value(match time::parse_date(text) {
                Some(days) => days,
                None => return misfit(text, endless(text)),
            }),
            (Self::Time(b), _) => b.append_value(clock(parsed!(time::parse_time(text).ok_or(())))?),
            (Self::Stamp(b), _) => {
                if endless(text) == INFINITE {
                    return misfit(text, INFINITE);
                }
                b.append_value(instant(time::parse_timestamp(text, *kind == Kind::Timestamptz), text)?);
            }
        }
        Ok(())
    }
}

fn endless(text: &str) -> &'static str {
    if matches!(text, "infinity" | "-infinity") { INFINITE } else { UNREADABLE }
}

fn utf8(raw: &[u8]) -> Result<&str, Misfit> {
    std::str::from_utf8(raw).or_else(|_| misfit(String::from_utf8_lossy(raw), NOT_UTF8))
}

fn clock(micros: i64) -> Result<i64, Misfit> {
    if (0..DAY).contains(&micros) { Ok(micros) } else { misfit(time::time_text(micros), MIDNIGHT) }
}

fn instant(micros: Option<i64>, text: &str) -> Result<i64, Misfit> {
    micros.filter(|m| time::shown(*m)).map_or_else(|| misfit(text, FAR), Ok)
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    let digits = text.strip_prefix("\\x")?.as_bytes();
    let value = |b: u8| char::from(b).to_digit(16).and_then(|v| u8::try_from(v).ok());
    let (pairs, rest) = digits.as_chunks::<2>();
    if !rest.is_empty() {
        return None;
    }
    pairs.iter().map(|[a, b]| Some(value(*a)? << 4 | value(*b)?)).collect()
}

// ---------------------------------------------------------------- decimais

/// Um `numeric` em binário: grupos de quatro dígitos, a posição do primeiro grupo, o sinal e as casas à mostra.
struct Digits<'a> {
    groups: &'a [[u8; 2]],
    weight: i32,
    negative: bool,
    shown: usize,
}

impl<'a> Digits<'a> {
    fn read(raw: &'a [u8]) -> Result<Self, Misfit> {
        let digits = Self::finite(raw)?;
        digits.map_or_else(|name| misfit(name, NOT_NUMBER), Ok)
    }

    /// O nome no lugar dos dígitos quando o valor é `NaN` ou infinito.
    fn finite(raw: &'a [u8]) -> Result<Result<Self, &'static str>, Misfit> {
        let (words, _) = raw.as_chunks::<2>();
        let [_, weight, sign, shown, groups @ ..] = words else { return misfit("", UNREADABLE) };
        let negative = match u16::from_be_bytes(*sign) {
            0 => false,
            0x4000 => true,
            0xC000 => return Ok(Err("NaN")),
            0xD000 => return Ok(Err("Infinity")),
            0xF000 => return Ok(Err("-Infinity")),
            _ => return misfit("", UNREADABLE),
        };
        let weight = i32::from(i16::from_be_bytes(*weight));
        Ok(Ok(Self { groups, weight, negative, shown: usize::from(u16::from_be_bytes(*shown)) }))
    }

    /// O caminho rápido. `None` quando a conta passa de 128 bits ou quando sobrariam casas.
    fn to_i128(&self, scale: u8) -> Option<i128> {
        let mut value: i128 = 0;
        for group in self.groups {
            value = value.checked_mul(10_000)?.checked_add(i128::from(u16::from_be_bytes(*group)))?;
        }
        let power = (self.weight - i32::try_from(self.groups.len()).ok()? + 1) * 4 + i32::from(scale);
        if value != 0 {
            let factor = 10_i128.checked_pow(power.unsigned_abs())?;
            value = match power {
                0.. => value.checked_mul(factor)?,
                _ if value % factor == 0 => value / factor,
                _ => return None,
            };
        }
        // O tipo do Arrow guarda 38 dígitos, um pouco menos que 128 bits.
        (value < 10_i128.pow(38)).then_some(if self.negative { -value } else { value })
    }
}

fn numeric_i256(raw: &[u8], scale: u8) -> Result<i256, Misfit> {
    decimal(&numeric_text(raw)?, scale)
}

/// O texto exato, com os zeros que o Postgres mostra.
fn numeric_text(raw: &[u8]) -> Result<String, Misfit> {
    let digits = match Digits::finite(raw)? {
        Ok(digits) => digits,
        Err(name) => return Ok(name.to_owned()),
    };
    let group =
        |at: i32| usize::try_from(at).ok().and_then(|at| digits.groups.get(at)).map_or(0, |g| u16::from_be_bytes(*g));
    let mut out = String::with_capacity(digits.groups.len() * 4 + digits.shown + 3);
    if digits.negative {
        out.push('-');
    }
    // Escrever em uma `String` não falha.
    if digits.weight < 0 {
        out.push('0');
    } else {
        _ = write!(out, "{}", group(0));
        for at in 1..=digits.weight {
            _ = write!(out, "{:04}", group(at));
        }
    }
    if digits.shown > 0 {
        out.push('.');
        let end = out.len() + digits.shown;
        let mut at = digits.weight + 1;
        while out.len() < end {
            _ = write!(out, "{:04}", group(at));
            at += 1;
        }
        out.truncate(end);
    }
    Ok(out)
}

/// Um decimal em texto como inteiro na escala pedida. Só passa o que cabe inteiro.
fn decimal(text: &str, scale: u8) -> Result<i256, Misfit> {
    let (negative, digits) = text.strip_prefix('-').map_or((false, text), |t| (true, t));
    if matches!(digits, "NaN" | "Infinity") {
        return misfit(text, NOT_NUMBER);
    }
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let (kept, extra) = fraction.split_at(fraction.len().min(usize::from(scale)));
    if extra.bytes().any(|b| b != b'0') {
        return misfit(text, LONG);
    }
    let mut value = i256::ZERO;
    let zeros = std::iter::repeat_n(b'0', usize::from(scale) - kept.len());
    for digit in whole.bytes().chain(kept.bytes()).chain(zeros) {
        if !digit.is_ascii_digit() {
            return misfit(text, UNREADABLE);
        }
        let next =
            value.checked_mul(i256::from_i128(10)).and_then(|v| v.checked_add(i256::from_i128((digit - b'0').into())));
        value = next.map_or_else(|| misfit(text, LONG), Ok)?;
    }
    Ok(if negative { value.wrapping_neg() } else { value })
}

// ---------------------------------------------------------------- listas

/// `{1,NULL,"a b"}` em JSON. Uma lista de listas vira uma lista de listas.
fn array_json(text: &str, element: &Kind, delimiter: u8, out: &mut String) -> Result<(), Misfit> {
    if text.starts_with('[') {
        return misfit(text, SHIFTED);
    }
    let raw = text.as_bytes();
    let odd = || misfit(text, UNREADABLE);
    let (mut at, mut depth, mut first) = (0, 0_usize, true);
    let mut value = String::new();
    while let Some(byte) = raw.get(at) {
        match *byte {
            b'{' => {
                if !std::mem::replace(&mut first, true) {
                    out.push(',');
                }
                out.push('[');
                depth += 1;
                at += 1;
                continue;
            }
            b'}' if depth > 0 => {
                out.push(']');
                depth -= 1;
                at += 1;
                first = false;
                continue;
            }
            b if b == delimiter && depth > 0 => {
                at += 1;
                continue;
            }
            _ if depth == 0 => return odd(),
            _ => {}
        }
        if !std::mem::replace(&mut first, false) {
            out.push(',');
        }
        value.clear();
        let quoted = *byte == b'"';
        let mut start = at + usize::from(quoted);
        loop {
            let end = raw[start..]
                .iter()
                .position(|b| *b == b'\\' || if quoted { *b == b'"' } else { *b == delimiter || *b == b'}' });
            let Some(end) = end.map(|e| start + e) else { return odd() };
            // Os cortes ficam sempre em um caractere ASCII, então a fatia é um texto válido.
            value.push_str(text.get(start..end).unwrap_or_default());
            if raw[end] != b'\\' {
                at = end + usize::from(quoted);
                break;
            }
            let Some(escaped) = text.get(end + 1..).and_then(|t| t.chars().next()) else { return odd() };
            value.push(escaped);
            start = end + 1 + escaped.len_utf8();
        }
        if !quoted && value == "NULL" { out.push_str("null") } else { element_json(&value, element, out)? }
    }
    if depth == 0 && !text.is_empty() { Ok(()) } else { odd() }
}

fn element_json(text: &str, kind: &Kind, out: &mut String) -> Result<(), Misfit> {
    let plain = match kind {
        Kind::Bool => {
            out.push_str(if text == "t" { "true" } else { "false" });
            return Ok(());
        }
        Kind::Json | Kind::Jsonb => true,
        Kind::Int2
        | Kind::Int4
        | Kind::Int8
        | Kind::Oid
        | Kind::Float4
        | Kind::Float8
        | Kind::Numeric
        | Kind::Decimal { .. } => !matches!(text, "NaN" | "Infinity" | "-Infinity"),
        _ => false,
    };
    if plain {
        out.push_str(text);
        return Ok(());
    }
    let encoded = match kind {
        Kind::Bytes => Some(STANDARD.encode(unhex(text).map_or_else(|| misfit(text, UNREADABLE), Ok)?)),
        _ => None,
    };
    let quoted = serde_json::to_string(encoded.as_deref().unwrap_or(text));
    out.push_str(&quoted.or_else(|_| misfit(text, UNREADABLE))?);
    Ok(())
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
    builders: Vec<Builder>,
    /// As colunas que toda linha tem. Vazio: a tabela não tem chave.
    key: Vec<bool>,
    ops: Vec<u8>,
    bad: Vec<Bad>,
    bytes: usize,
}

/// O que saiu de um [`RowSet`].
pub struct Rows {
    pub batch: ChangeBatch,
    pub rejects: Vec<SourceReject>,
}

impl RowSet {
    /// `keys` são as colunas que toda linha tem, até a de uma exclusão.
    pub fn new<'a>(stream: Arc<str>, columns: impl IntoIterator<Item = &'a Column>, keys: &[String]) -> Self {
        let columns: Vec<&Column> = columns.into_iter().collect();
        let fields: Vec<Field> = columns.iter().map(|c| c.field(keys.contains(&c.name))).collect();
        Self {
            stream,
            schema: Arc::new(Schema::new(fields)),
            builders: columns.iter().map(|c| Builder::new(&c.kind)).collect(),
            kinds: columns.iter().map(|c| c.kind.clone()).collect(),
            key: if keys.is_empty() { Vec::new() } else { columns.iter().map(|c| keys.contains(&c.name)).collect() },
            ops: Vec::new(),
            bad: Vec::new(),
            bytes: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.ops.len()
    }
    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }
    /// O tamanho dos valores como chegaram.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Acrescenta uma linha com os valores em texto, na ordem das colunas.
    pub fn push_text<'a>(&mut self, op: Op, values: impl IntoIterator<Item = Option<&'a [u8]>>) {
        let mut values = values.into_iter();
        for column in 0..self.builders.len() {
            // `REPLICA IDENTITY FULL` manda a linha inteira. Recusar a exclusão por causa de uma coluna que não importa
            // deixaria a linha no destino.
            let spare = op == Op::Delete && self.key.get(column) == Some(&false);
            self.push(column, values.next().flatten(), false, spare);
        }
        self.ops.push(op as u8);
    }

    /// Acrescenta uma linha de `COPY ... (FORMAT binary)`, sem o cabeçalho do arquivo.
    pub fn push_tuple(&mut self, tuple: &[u8]) -> Result<()> {
        let odd = || Error::internal("uma linha da cópia chegou com outra forma");
        let (count, mut rest) = tuple.split_first_chunk::<2>().ok_or_else(odd)?;
        if usize::from(u16::from_be_bytes(*count)) != self.builders.len() {
            return Err(odd());
        }
        for column in 0..self.builders.len() {
            let (size, tail) = rest.split_first_chunk::<4>().ok_or_else(odd)?;
            let value = match usize::try_from(i32::from_be_bytes(*size)) {
                Ok(size) => {
                    let (value, tail) = tail.split_at_checked(size).ok_or_else(odd)?;
                    rest = tail;
                    Some(value)
                }
                Err(_) => {
                    rest = tail;
                    None
                }
            };
            let binary = self.kinds[column].binary();
            self.push(column, value, binary, false);
        }
        self.ops.push(Op::Insert as u8);
        if rest.is_empty() { Ok(()) } else { Err(odd()) }
    }

    /// Com `spare`, um valor que não cabe fica vazio em vez de recusar a linha.
    fn push(&mut self, column: usize, value: Option<&[u8]>, binary: bool, spare: bool) {
        let (builder, kind) = (&mut self.builders[column], &self.kinds[column]);
        let Some(raw) = value else { return builder.null() };
        self.bytes += raw.len();
        let done = if binary { builder.binary(kind, raw) } else { builder.text(kind, raw) };
        if let Err(misfit) = done {
            // O lugar fica guardado até a linha sair do lote.
            builder.null();
            if !spare {
                self.bad.push(Bad { row: self.ops.len(), column, misfit });
            }
        }
    }

    /// Fecha o lote. Uma linha com um valor que não cabe sai dele e vai para os recusados.
    pub fn finish(&mut self, origin: &str, at: Option<DateTime<Utc>>, unset: Arc<[String]>) -> Result<Rows> {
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
        batch.unset = unset;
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

/// O valor como o Postgres lê de volta. Serve para retomar a cópia depois de uma chave.
pub fn key_text(array: &ArrayRef, row: usize) -> Option<String> {
    if array.is_null(row) {
        return None;
    }
    let float = |v: f64, short: String| match v {
        v if v.is_nan() => "NaN".to_owned(),
        v if v.is_infinite() => if v > 0.0 { "Infinity" } else { "-Infinity" }.to_owned(),
        _ => short,
    };
    Some(match array.data_type() {
        DataType::Boolean => array.as_boolean().value(row).to_string(),
        DataType::Int16 => array.as_primitive::<Int16Type>().value(row).to_string(),
        DataType::Int32 => array.as_primitive::<Int32Type>().value(row).to_string(),
        DataType::Int64 => array.as_primitive::<Int64Type>().value(row).to_string(),
        DataType::Float32 => {
            let v = array.as_primitive::<Float32Type>().value(row);
            float(v.into(), format!("{v:?}"))
        }
        DataType::Float64 => {
            let v = array.as_primitive::<Float64Type>().value(row);
            float(v, format!("{v:?}"))
        }
        DataType::Decimal128(..) => array.as_primitive::<Decimal128Type>().value_as_string(row),
        DataType::Decimal256(..) => array.as_primitive::<Decimal256Type>().value_as_string(row),
        DataType::Utf8 => array.as_string::<i32>().value(row).to_owned(),
        DataType::Binary => array.as_binary::<i32>().value(row).iter().fold("\\x".to_owned(), |mut out, b| {
            _ = write!(out, "{b:02x}");
            out
        }),
        DataType::Date32 => time::date_text(array.as_primitive::<Date32Type>().value(row)),
        DataType::Time64(_) => time::time_text(array.as_primitive::<Time64MicrosecondType>().value(row)),
        DataType::Timestamp(_, zone) => {
            time::timestamp_text(array.as_primitive::<TimestampMicrosecondType>().value(row), zone.is_some())
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use pipedeck_core::json::encode_row;

    use super::*;

    fn column(name: &str, kind: Kind) -> Column {
        Column { name: name.into(), kind, native: "x".into(), nullable: true, generated: false }
    }

    fn numeric_binary(groups: &[u16], weight: i16, sign: u16, shown: u16) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend((groups.len() as u16).to_be_bytes());
        out.extend(weight.to_be_bytes());
        out.extend(sign.to_be_bytes());
        out.extend(shown.to_be_bytes());
        out.extend(groups.iter().flat_map(|g| g.to_be_bytes()));
        out
    }

    fn json(text: &str, element: Kind) -> Result<String, Misfit> {
        let mut out = String::new();
        array_json(text, &element, b',', &mut out).map(|()| out)
    }

    #[test]
    fn decimal_binario_e_texto_dao_o_mesmo_numero() {
        for (raw, text, scale, value) in [
            (numeric_binary(&[1234, 5600], 0, 0, 2), "1234.56", 2, 123_456),
            (numeric_binary(&[1, 0, 100], 1, 0x4000, 2), "-10000.01", 2, -1_000_001),
            (numeric_binary(&[], 0, 0, 3), "0.000", 3, 0),
            (numeric_binary(&[5], -2, 0, 8), "0.00000005", 8, 5),
            (numeric_binary(&[12], 2, 0, 0), "1200000000", 0, 1_200_000_000),
        ] {
            assert_eq!(numeric_text(&raw).expect("texto"), text);
            assert_eq!(Digits::read(&raw).expect("dígitos").to_i128(scale), Some(value), "{text}");
            assert_eq!(decimal(text, scale).expect("decimal"), i256::from_i128(value), "{text}");
        }
    }

    #[test]
    fn decimal_de_38_digitos_com_casas_quebradas_nao_transborda() {
        // 38 noves com uma casa: os grupos de quatro dígitos passam de 128 bits no meio da conta.
        let mut groups = vec![9];
        groups.extend([9999; 9]);
        groups.push(9000);
        let raw = numeric_binary(&groups, 9, 0, 1);
        let mut rows = RowSet::new("t".into(), &[column("n", Kind::Decimal { precision: 38, scale: 1 })], &[]);
        let mut tuple = vec![0, 1];
        tuple.extend((raw.len() as i32).to_be_bytes());
        tuple.extend(raw);
        rows.push_tuple(&tuple).expect("linha");
        let rows = rows.finish("x", None, Arc::from([])).expect("lote");
        assert!(rows.rejects.is_empty());
        assert_eq!(encode_row(&rows.batch.rows, 0).expect("json")["n"], format!("{}.9", "9".repeat(37)));
    }

    #[test]
    fn casa_a_mais_nunca_e_cortada() {
        assert_eq!(decimal("1.230", 2).expect("zero à direita"), i256::from_i128(123));
        assert_eq!(decimal("1.239", 2).expect_err("corta").reason, LONG);
        let raw = numeric_binary(&[1, 2390], 0, 0, 3);
        assert_eq!(Digits::read(&raw).expect("dígitos").to_i128(2), None);
    }

    #[test]
    fn lista_vira_json() {
        assert_eq!(json("{1,NULL,-3}", Kind::Int4).expect("lista"), "[1,null,-3]");
        assert_eq!(json("{}", Kind::Int4).expect("lista"), "[]");
        assert_eq!(json("{{1,2},{3,4}}", Kind::Int4).expect("lista"), "[[1,2],[3,4]]");
        assert_eq!(
            json("{\"a,b\",\"NULL\",\"d\\\"\\\\é\",x y}", Kind::Text).expect("lista"),
            r#"["a,b","NULL","d\"\\é","x y"]"#
        );
        assert_eq!(json("{1.10,NaN}", Kind::Numeric).expect("lista"), "[1.10,\"NaN\"]");
        assert_eq!(json("{\"{\\\"a\\\": 1}\"}", Kind::Jsonb).expect("lista"), "[{\"a\": 1}]");
        assert_eq!(json("{\"\\\\x00ff\"}", Kind::Bytes).expect("lista"), "[\"AP8=\"]");
        assert_eq!(json("[0:1]={1,2}", Kind::Int4).expect_err("posição").reason, SHIFTED);
        for broken in ["", "{1", "1}", "{\"a}", "{a\\"] {
            assert!(json(broken, Kind::Text).is_err(), "{broken}");
        }
    }

    #[test]
    fn valor_que_nao_cabe_sai_do_lote_com_motivo_e_sem_citar_o_valor() {
        let columns = [
            column("id", Kind::Int4),
            column("at", Kind::Timestamptz),
            column("price", Kind::Decimal { precision: 5, scale: 2 }),
        ];
        let mut rows = RowSet::new("public.t".into(), &columns, &["id".into()]);
        let line = |id: &'static [u8], at: &'static [u8], price: &'static [u8]| [Some(id), Some(at), Some(price)];
        rows.push_text(Op::Insert, line(b"1", b"2024-01-01 00:00:00+00", b"1.50"));
        rows.push_text(Op::Update, line(b"2", b"infinity", b"NaN"));
        rows.push_text(Op::Delete, [Some(b"3".as_slice()), None, None]);
        let rows = rows.finish("0/1", None, Arc::from([])).expect("lote");
        assert_eq!(rows.batch.len(), 2);
        assert_eq!(rows.batch.op(1).expect("op"), Op::Delete);
        let [reject] = rows.rejects.as_slice() else { panic!("esperava uma recusa") };
        assert_eq!(reject.op, Op::Update);
        assert_eq!(reject.record, serde_json::json!({"id": 2, "at": "infinity", "price": "NaN"}));
        assert!(reject.reason.contains("coluna at") && reject.reason.contains("coluna price"));
        assert!(!reject.reason.contains("NaN"));
    }

    #[test]
    fn hora_24_e_data_distante_sao_recusadas() {
        let mut time = Builder::new(&Kind::Time);
        assert!(time.text(&Kind::Time, b"24:00:00").is_err());
        assert!(time.binary(&Kind::Time, &DAY.to_be_bytes()).is_err());
        let mut stamp = Builder::new(&Kind::Timestamp);
        assert!(stamp.binary(&Kind::Timestamp, &(i64::MAX - 1).to_be_bytes()).is_err());
        assert!(stamp.text(&Kind::Timestamp, b"294276-12-31 00:00:00").is_err());
    }
}
