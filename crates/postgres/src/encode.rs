//! Do Arrow para o `COPY` binário do destino.
//!
//! Cada coluna tem duas partes: como o valor viaja até a tabela de passagem, e como ele entra na coluna de verdade.
//! Um valor que perderia algo no caminho sai antes de o banco ver.

use arrow::{
    array::{Array, ArrayRef, AsArray, RecordBatch},
    datatypes::{
        DataType, Date32Type, Decimal128Type, Decimal256Type, Field, Float32Type, Float64Type, Int16Type, Int32Type,
        Int64Type, Time64MicrosecondType, TimeUnit, TimestampMicrosecondType, UInt64Type,
    },
};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::{BufMut, Bytes, BytesMut};
use pipedeck_core::{
    Error, Result,
    change::{LOGICAL_TYPE, NATIVE_TYPE},
    json::label,
};
use serde_json::value::RawValue;

use crate::{
    copy::SIGNATURE,
    names::ident,
    time::{DAY, DAYS_2000},
    wire::EPOCH_2000,
};

/// O tamanho de cada pedaço que vai para a rede.
const CHUNK: usize = 256 << 10;
/// O que o Postgres guarda em um `timestamp`, em microssegundos desde 2000.
const STAMPS: std::ops::Range<i64> = -211_813_488_000_000_000..9_223_371_331_200_000_000;

/// As casas decimais que um `numeric` guarda.
const MOST_PLACES: usize = 16_383;

/// Uma coluna que já existe no destino.
#[derive(Debug, Clone, Default)]
pub struct Existing {
    pub name: String,
    /// O tipo de baixo, quando a coluna usa um domínio.
    pub oid: u32,
    pub modifier: i32,
    /// O tipo sem tamanho, pronto para uma conversão.
    pub cast: String,
    /// O tipo como a pessoa lê.
    pub native: String,
    pub category: String,
    /// O tipo de cada item, quando a coluna é uma lista.
    pub element: Option<u32>,
    pub required: bool,
    pub generated: bool,
    pub always_identity: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Code {
    Bool,
    Int2,
    Int4,
    Int8,
    UInt64,
    Float4,
    Float8,
    Decimal,
    DecimalText,
    Text,
    /// O formato binário de `jsonb` tem um byte de versão. Só o caminho direto usa.
    Jsonb,
    /// Uma lista em JSON vira o texto de uma lista do Postgres. `true`: os itens são bytes em base64.
    List(bool),
    Uuid,
    Bytes,
    Date,
    Time,
    Stamp,
}

/// O que conferir antes de mandar, porque o banco arredondaria sem avisar.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fit {
    Any,
    /// Casas decimais que a coluna guarda.
    Scale(u8),
    /// A hora precisa ser múltipla deste passo, em microssegundos.
    Step(i64),
    /// Letras que a coluna guarda. O banco corta espaços a mais no fim sem dizer nada.
    Letters(usize),
}

/// O caminho de uma coluna do lote até a tabela.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bound {
    pub name: String,
    /// O tipo na tabela de passagem.
    pub stage: &'static str,
    /// A conversão ao gravar. Vazio: o valor entra como está.
    pub cast: String,
    code: Code,
    fit: Fit,
    /// Como o valor entra sem a tabela de passagem. Vazio: ele precisa dela.
    direct: Option<Code>,
}

impl Bound {
    pub fn direct(&self) -> bool {
        self.direct.is_some()
    }
    pub fn expression(&self, alias: &str) -> String {
        format!("{alias}.{}{}", ident(&self.name), self.cast)
    }
}

fn logical(field: &Field) -> &str {
    field.metadata().get(LOGICAL_TYPE).map_or("", String::as_str)
}

/// O tipo de uma coluna nova. Ele guarda tudo o que o Arrow guarda.
pub fn create_type(field: &Field) -> Result<String> {
    Ok(match field.data_type() {
        DataType::Boolean => "boolean".into(),
        DataType::Int8 | DataType::Int16 | DataType::UInt8 => "smallint".into(),
        DataType::Int32 | DataType::UInt16 => "integer".into(),
        DataType::Int64 | DataType::UInt32 => "bigint".into(),
        DataType::UInt64 => "numeric(20,0)".into(),
        DataType::Float16 | DataType::Float32 => "real".into(),
        DataType::Float64 => "double precision".into(),
        DataType::Decimal128(p, s) | DataType::Decimal256(p, s) if *s >= 0 => format!("numeric({p},{s})"),
        DataType::Decimal128(..) | DataType::Decimal256(..) => "numeric".into(),
        DataType::Utf8 => match logical(field) {
            "decimal" => "numeric".into(),
            "uuid" => "uuid".into(),
            // `json` guarda o texto como veio. `jsonb` é mais rápido para consultar, e é o padrão.
            "json" if field.metadata().get(NATIVE_TYPE).is_some_and(|t| t == "postgres:json") => "json".into(),
            "json" => "jsonb".into(),
            _ => "text".into(),
        },
        DataType::Binary => "bytea".into(),
        DataType::Date32 => "date".into(),
        DataType::Time64(TimeUnit::Microsecond) => "time".into(),
        DataType::Timestamp(TimeUnit::Microsecond, None) => "timestamp".into(),
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => "timestamptz".into(),
        other => return Err(unknown(field, other)),
    })
}

fn unknown(field: &Field, kind: &DataType) -> Error {
    Error::invalid(format!("A coluna {} chegou como {kind}, e o Postgres não guarda esse tipo.", field.name()))
        .with_fix("Converta a coluna para texto em uma etapa.")
}

/// Liga uma coluna do lote a uma coluna que existe. Um par que perderia valor é erro.
pub fn bind(field: &Field, target: &Existing) -> Result<Bound> {
    const TEXTS: [u32; 3] = [25, 1043, 1042];
    let oid = target.oid;
    let text = TEXTS.contains(&oid);
    let step = |fraction: i32| {
        let lost = u32::try_from(6 - fraction).unwrap_or(0);
        if fraction < 0 || lost == 0 { Fit::Any } else { Fit::Step(10_i64.pow(lost)) }
    };
    let scale = match target.modifier {
        m if m >= 4 && oid == 1700 => u8::try_from((((m - 4) & 0x7ff) ^ 1024) - 1024).map_or(Fit::Scale(0), Fit::Scale),
        _ if oid == 1700 => Fit::Any,
        _ => Fit::Scale(0),
    };
    // `numeric(6, -2)` arredonda para a centena sem avisar.
    let coarse = oid == 1700 && target.modifier >= 4 && (target.modifier - 4) & 0x400 != 0;
    let letters = match usize::try_from(target.modifier - 4) {
        Ok(most) if oid == 1043 => Fit::Letters(most),
        _ => Fit::Any,
    };
    let whole = matches!(oid, 20 | 21 | 23);
    let found = |stage, code, fit| {
        let cast = if text && stage != "text" { "::text".to_owned() } else { String::new() };
        Some((stage, code, fit, cast, None))
    };
    let same = |stage, code, fit| Some((stage, code, fit, String::new(), Some(code)));
    let bound = match field.data_type() {
        _ if coarse => None,
        DataType::Boolean if oid == 16 => same("bool", Code::Bool, Fit::Any),
        DataType::Boolean if text => found("bool", Code::Bool, Fit::Any),
        DataType::Int8 | DataType::Int16 | DataType::UInt8 => match oid {
            21 => same("int2", Code::Int2, Fit::Any),
            20 | 23 | 1700 | 700 | 701 => found("int2", Code::Int2, Fit::Any),
            _ if text => found("int2", Code::Int2, Fit::Any),
            _ => None,
        },
        DataType::Int32 | DataType::UInt16 => match oid {
            23 => same("int4", Code::Int4, Fit::Any),
            20 | 21 | 1700 | 701 => found("int4", Code::Int4, Fit::Any),
            _ if text => found("int4", Code::Int4, Fit::Any),
            _ => None,
        },
        // Um inteiro de 64 bits não cabe inteiro em um `double precision`.
        DataType::Int64 | DataType::UInt32 => match oid {
            20 => same("int8", Code::Int8, Fit::Any),
            21 | 23 | 1700 => found("int8", Code::Int8, Fit::Any),
            _ if text => found("int8", Code::Int8, Fit::Any),
            _ => None,
        },
        DataType::UInt64 if whole || text || oid == 1700 => found("numeric", Code::UInt64, Fit::Any),
        DataType::Float32 if oid == 700 => same("float4", Code::Float4, Fit::Any),
        DataType::Float32 if oid == 701 || text => found("float4", Code::Float4, Fit::Any),
        DataType::Float64 if oid == 701 => same("float8", Code::Float8, Fit::Any),
        DataType::Float64 if text => found("float8", Code::Float8, Fit::Any),
        DataType::Decimal128(..) | DataType::Decimal256(..) if oid == 1700 => same("numeric", Code::Decimal, scale),
        DataType::Decimal128(..) | DataType::Decimal256(..) if whole => found("numeric", Code::Decimal, scale),
        DataType::Decimal128(..) | DataType::Decimal256(..) if text => found("numeric", Code::Decimal, Fit::Any),
        DataType::Utf8 => match (logical(field), oid) {
            ("decimal", 1700) => same("numeric", Code::DecimalText, scale),
            ("decimal", _) if whole => found("numeric", Code::DecimalText, scale),
            ("uuid", 2950) => same("uuid", Code::Uuid, Fit::Any),
            (_, 25 | 1043 | 1042) => same("text", Code::Text, letters),
            ("json", 114) => Some(("text", Code::Text, Fit::Any, "::json".into(), Some(Code::Text))),
            ("json", 3802) => Some(("text", Code::Text, Fit::Any, "::jsonb".into(), Some(Code::Jsonb))),
            ("json", _) if target.element.is_some() => {
                let bytes = target.element == Some(17);
                Some(("text", Code::List(bytes), Fit::Any, format!("::{}", target.cast), None))
            }
            // Um texto que a pessoa guarda em JSON precisa ser um JSON. O banco confere linha por linha.
            ("", 114 | 3802) => Some(("text", Code::Text, Fit::Any, format!("::{}", target.cast), None)),
            // Número, sim ou não e data têm mais de uma leitura em texto. `name` corta o texto sem avisar.
            ("", o) if o != 19 && (o == 1266 || !matches!(target.category.as_str(), "N" | "B" | "D" | "A" | "P")) => {
                let rounds = o == 1186 && target.modifier >= 0;
                (!rounds).then(|| ("text", Code::Text, Fit::Any, format!("::{}", target.cast), None))
            }
            _ => None,
        },
        DataType::Binary if oid == 17 => same("bytea", Code::Bytes, Fit::Any),
        DataType::Date32 if oid == 1082 => same("date", Code::Date, Fit::Any),
        DataType::Date32 if text => found("date", Code::Date, Fit::Any),
        DataType::Time64(TimeUnit::Microsecond) if oid == 1083 => same("time", Code::Time, step(target.modifier)),
        DataType::Time64(TimeUnit::Microsecond) if text => found("time", Code::Time, Fit::Any),
        DataType::Timestamp(TimeUnit::Microsecond, zone) => {
            let (own, stage) = if zone.is_some() { (1184, "timestamptz") } else { (1114, "timestamp") };
            match oid {
                o if o == own => same(stage, Code::Stamp, step(target.modifier)),
                _ if text => found(stage, Code::Stamp, Fit::Any),
                _ => None,
            }
        }
        _ => None,
    };
    let Some((stage, code, fit, cast, direct)) = bound else {
        create_type(field)?;
        return Err(Error::invalid(format!(
            "A coluna {} do destino é {} e recebe {}.",
            target.name,
            target.native,
            label(field)
        ))
        .with_fix("Converta a coluna em uma etapa, troque o tipo dela no destino, ou use outra tabela."));
    };
    Ok(Bound { name: target.name.clone(), stage, cast, code, fit, direct })
}

/// Troca as variações do Arrow que as etapas podem criar pelos tipos do contrato.
pub fn normalize(batch: &RecordBatch) -> Result<RecordBatch> {
    let plain = |kind: &DataType| match kind {
        DataType::Utf8View | DataType::LargeUtf8 => Some(DataType::Utf8),
        DataType::Dictionary(_, value) if matches!(**value, DataType::Utf8 | DataType::Utf8View) => {
            Some(DataType::Utf8)
        }
        DataType::BinaryView | DataType::LargeBinary | DataType::FixedSizeBinary(_) => Some(DataType::Binary),
        DataType::Int8 | DataType::UInt8 => Some(DataType::Int16),
        DataType::UInt16 => Some(DataType::Int32),
        DataType::UInt32 => Some(DataType::Int64),
        DataType::Float16 => Some(DataType::Float32),
        DataType::Null => Some(DataType::Utf8),
        _ => None,
    };
    if batch.schema_ref().fields().iter().all(|f| plain(f.data_type()).is_none()) {
        return Ok(batch.clone());
    }
    let mut fields = Vec::new();
    let mut columns: Vec<ArrayRef> = Vec::new();
    for (field, column) in batch.schema_ref().fields().iter().zip(batch.columns()) {
        match plain(field.data_type()) {
            Some(kind) => {
                columns.push(arrow::compute::cast(column, &kind)?);
                fields.push(field.as_ref().clone().with_data_type(kind));
            }
            None => {
                columns.push(column.clone());
                fields.push(field.as_ref().clone());
            }
        }
    }
    let options = arrow::array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    Ok(RecordBatch::try_new_with_options(arrow::datatypes::Schema::new(fields).into(), columns, &options)?)
}

/// Um valor que a coluna do destino não guarda.
type Refused = String;

/// Um lote para mandar.
pub struct Part<'a> {
    pub rows: RecordBatch,
    /// O número da primeira linha, quando `rows` é um pedaço do lote.
    pub first: usize,
    /// As linhas que são exclusões. Delas só a chave importa.
    pub deletes: &'a [bool],
}

#[derive(Debug, Clone, Copy)]
pub struct Shape {
    /// Direto para a tabela, sem as colunas de controle.
    pub direct: bool,
    /// O número da carga no fim de cada linha. Só no caminho direto: no outro, o comando já tem o número.
    pub load: Option<i64>,
    /// O servidor guarda infinito em `numeric`, desde a versão 14.
    pub infinite: bool,
}

#[derive(Default)]
pub struct Encoded {
    pub chunks: Vec<Bytes>,
    pub bytes: u64,
    /// Lote, linha e motivo.
    pub refused: Vec<(usize, usize, String)>,
}

/// Escreve os lotes no formato binário. Uma linha recusada não entra.
///
/// Sem `direct`, cada linha começa com o número do lote, o número da linha e se ela é uma exclusão.
pub fn encode(parts: &[Part<'_>], columns: &[Bound], keys: &[String], shape: Shape) -> Result<Encoded> {
    let mut out = Encoded::default();
    let mut buffer = BytesMut::with_capacity(CHUNK + (64 << 10));
    buffer.put_slice(SIGNATURE);
    buffer.put_slice(&[0; 8]);
    let extra = if shape.direct { usize::from(shape.load.is_some()) } else { 3 };
    let count = i16::try_from(columns.len() + extra)
        .map_err(|_| Error::invalid("Uma tabela passou do número de colunas que o Postgres aceita."))?;
    let is_key: Vec<bool> = columns.iter().map(|c| keys.contains(&c.name)).collect();
    for (p, part) in parts.iter().enumerate() {
        let arrays = columns
            .iter()
            .map(|c| {
                part.rows
                    .column_by_name(&c.name)
                    .ok_or_else(|| Error::internal(format!("a coluna {} saiu do lote", c.name)))
            })
            .collect::<Result<Vec<_>>>()?;
        for (row, &delete) in part.deletes.iter().enumerate() {
            let (start, number) = (buffer.len(), part.first + row);
            buffer.put_i16(count);
            if !shape.direct {
                buffer.put_i32(4);
                buffer.put_i32(p as i32);
                buffer.put_i32(4);
                buffer.put_i32(number as i32);
                buffer.put_i32(1);
                buffer.put_u8(u8::from(delete));
            }
            let mut refused = None;
            for ((column, array), key) in columns.iter().zip(&arrays).zip(&is_key) {
                if array.is_null(row) || (delete && !key) {
                    if *key {
                        refused = Some(format!("A chave {} veio vazia.", column.name));
                        break;
                    }
                    buffer.put_i32(-1);
                    continue;
                }
                let at = buffer.len();
                buffer.put_i32(0);
                let code = column.direct.filter(|_| shape.direct).unwrap_or(column.code);
                if let Err(reason) = value(&mut buffer, array, row, code, column.fit, shape.infinite) {
                    refused = Some(format!("Na coluna {}, {reason}.", column.name));
                    break;
                }
                let size = i32::try_from(buffer.len() - at - 4)
                    .map_err(|_| Error::data(format!("Um valor da coluna {} passa de 2 GB.", column.name)))?;
                buffer[at..at + 4].copy_from_slice(&size.to_be_bytes());
            }
            if let Some(reason) = refused {
                buffer.truncate(start);
                out.refused.push((p, number, reason));
                continue;
            }
            if let Some(load) = shape.load.filter(|_| shape.direct) {
                buffer.put_i32(8);
                buffer.put_i64(load);
            }
            if buffer.len() >= CHUNK {
                out.bytes += buffer.len() as u64;
                out.chunks.push(buffer.split().freeze());
            }
        }
    }
    buffer.put_i16(-1);
    out.bytes += buffer.len() as u64;
    out.chunks.push(buffer.freeze());
    Ok(out)
}

fn value(
    out: &mut BytesMut,
    array: &ArrayRef,
    row: usize,
    code: Code,
    fit: Fit,
    infinite: bool,
) -> Result<(), Refused> {
    match code {
        Code::Bool => out.put_u8(u8::from(array.as_boolean().value(row))),
        Code::Int2 => out.put_i16(array.as_primitive::<Int16Type>().value(row)),
        Code::Int4 => out.put_i32(array.as_primitive::<Int32Type>().value(row)),
        Code::Int8 => out.put_i64(array.as_primitive::<Int64Type>().value(row)),
        Code::UInt64 => numeric(out, false, array.as_primitive::<UInt64Type>().value(row).into(), 0),
        Code::Float4 => out.put_f32(array.as_primitive::<Float32Type>().value(row)),
        Code::Float8 => out.put_f64(array.as_primitive::<Float64Type>().value(row)),
        Code::Decimal => match array.data_type() {
            DataType::Decimal128(_, scale) if *scale >= 0 => {
                let (value, scale) = (array.as_primitive::<Decimal128Type>().value(row), scale.unsigned_abs());
                if let Fit::Scale(kept) = fit
                    && kept < scale
                    && value % 10_i128.pow(u32::from(scale - kept)) != 0
                {
                    return Err("o número tem mais casas do que a coluna do destino guarda".into());
                }
                numeric(out, value < 0, value.unsigned_abs(), scale.into());
            }
            DataType::Decimal128(..) => {
                numeric_text(out, &array.as_primitive::<Decimal128Type>().value_as_string(row), fit, infinite)?;
            }
            _ => numeric_text(out, &array.as_primitive::<Decimal256Type>().value_as_string(row), fit, infinite)?,
        },
        Code::DecimalText => numeric_text(out, array.as_string::<i32>().value(row), fit, infinite)?,
        Code::Text => {
            let value = array.as_string::<i32>().value(row);
            if let Fit::Letters(most) = fit
                && value.len() > most
                && value.chars().count() > most
            {
                return Err("o texto é maior que o limite da coluna do destino".into());
            }
            text(out, value)?;
        }
        Code::Jsonb => {
            out.put_u8(1);
            text(out, array.as_string::<i32>().value(row))?;
        }
        Code::List(bytes) => {
            let raw = array.as_string::<i32>().value(row);
            let mut list = String::with_capacity(raw.len() + 8);
            let parsed = serde_json::from_str::<&RawValue>(raw).ok().and_then(|v| list_text(v, bytes, &mut list));
            match parsed {
                Some(()) if raw.trim_start().starts_with('[') => text(out, &list)?,
                _ => return Err("o valor não é uma lista que a coluna guarda".into()),
            }
        }
        Code::Uuid => {
            let id = uuid::Uuid::try_parse(array.as_string::<i32>().value(row));
            out.put_slice(id.map_err(|_| "o valor não é um UUID")?.as_bytes());
        }
        Code::Bytes => out.put_slice(array.as_binary::<i32>().value(row)),
        Code::Date => {
            let days = array.as_primitive::<Date32Type>().value(row).checked_sub(DAYS_2000);
            let days = days.filter(|d| (-2_451_545..=2_145_031_948).contains(d));
            out.put_i32(days.ok_or("a data está fora da faixa do Postgres")?);
        }
        Code::Time => {
            let micros = array.as_primitive::<Time64MicrosecondType>().value(row);
            if !(0..=DAY).contains(&micros) {
                return Err("a hora está fora da faixa do Postgres".into());
            }
            stepped(micros, fit)?;
            out.put_i64(micros);
        }
        Code::Stamp => {
            let micros = array.as_primitive::<TimestampMicrosecondType>().value(row);
            stepped(micros, fit)?;
            let since = micros.checked_sub(EPOCH_2000).filter(|m| STAMPS.contains(m));
            out.put_i64(since.ok_or("a data está fora da faixa do Postgres")?);
        }
    }
    Ok(())
}

fn stepped(micros: i64, fit: Fit) -> Result<(), Refused> {
    match fit {
        Fit::Step(step) if micros % step != 0 => {
            Err("a hora tem mais casas de segundo do que a coluna do destino guarda".into())
        }
        _ => Ok(()),
    }
}

fn text(out: &mut BytesMut, value: &str) -> Result<(), Refused> {
    if value.as_bytes().contains(&0) {
        return Err("o texto tem um byte nulo, que o Postgres não guarda".into());
    }
    out.put_slice(value.as_bytes());
    Ok(())
}

/// Um inteiro com casas, em grupos de quatro dígitos alinhados à vírgula.
fn numeric(out: &mut BytesMut, negative: bool, mut value: u128, scale: u16) {
    // 39 dígitos dão no máximo 11 grupos, com a vírgula fora do alinhamento.
    let mut groups = [0_u16; 12];
    let mut count = 0;
    let mut push = |group: u128| {
        groups[count] = group as u16;
        count += 1;
    };
    let broken = u32::from(scale % 4);
    if broken > 0 {
        let unit = 10_u128.pow(broken);
        push(value % unit * 10_u128.pow(4 - broken));
        value /= unit;
    }
    while value > 0 {
        push(value % 10_000);
        value /= 10_000;
    }
    let weight = count as i16 - scale.div_ceil(4) as i16 - 1;
    let digits: &mut [u16] = &mut groups[..count];
    digits.reverse();
    put_groups(out, digits, weight, negative, scale);
}

fn put_groups(out: &mut BytesMut, groups: &[u16], mut weight: i16, negative: bool, scale: u16) {
    let zeros = groups.iter().take_while(|g| **g == 0).count();
    let groups = &groups[zeros..];
    let end = groups.iter().rposition(|g| *g != 0).map_or(0, |at| at + 1);
    let groups = &groups[..end];
    weight = if groups.is_empty() { 0 } else { weight - zeros as i16 };
    out.put_i16(groups.len() as i16);
    out.put_i16(weight);
    out.put_u16(if negative && !groups.is_empty() { 0x4000 } else { 0 });
    out.put_u16(scale);
    for group in groups {
        out.put_u16(*group);
    }
}

fn numeric_text(out: &mut BytesMut, text: &str, fit: Fit, infinite: bool) -> Result<(), Refused> {
    let odd = || "o valor não é um número".to_owned();
    let special = match text {
        "NaN" => Some(0xC000),
        "Infinity" if infinite => Some(0xD000),
        "-Infinity" if infinite => Some(0xF000),
        _ => None,
    };
    if let Some(sign) = special {
        out.put_slice(&[0, 0, 0, 0]);
        out.put_u16(sign);
        out.put_u16(0);
        return Ok(());
    }
    let (negative, digits) = match text.as_bytes() {
        [b'-', ..] => (true, &text[1..]),
        [b'+', ..] => (false, &text[1..]),
        _ => (false, text),
    };
    let (digits, power) = match digits.split_once(['e', 'E']) {
        Some((d, e)) => (d, e.parse::<i32>().map_err(|_| odd())?),
        None => (digits, 0),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    if whole.len() + fraction.len() == 0 || !whole.bytes().chain(fraction.bytes()).all(|b| b.is_ascii_digit()) {
        return Err(odd());
    }
    // A vírgula anda `power` casas. O limite evita que um expoente absurdo peça memória demais.
    if power.unsigned_abs() > 20_000 || fraction.len() > 16_000 || whole.len() > 131_072 {
        return Err("o número é maior do que o Postgres guarda".into());
    }
    let mut all: Vec<u8> = whole.bytes().chain(fraction.bytes()).map(|b| b - b'0').collect();
    let mut point = whole.len() as i64 + i64::from(power);
    if point < 0 {
        all.splice(0..0, std::iter::repeat_n(0, point.unsigned_abs() as usize));
        point = 0;
    }
    let mut point = point as usize;
    if point > all.len() {
        all.resize(point, 0);
    }
    let scale = all.len() - point;
    if let Fit::Scale(kept) = fit
        && all[point..].iter().skip(kept.into()).any(|d| *d != 0)
    {
        return Err("o número tem mais casas do que a coluna do destino guarda".into());
    }
    if scale > MOST_PLACES {
        return Err("o número tem mais casas do que o Postgres guarda".into());
    }
    let pad = (4 - point % 4) % 4;
    all.splice(0..0, std::iter::repeat_n(0, pad));
    point += pad;
    all.resize(all.len().next_multiple_of(4), 0);
    let groups: Vec<u16> = all.chunks(4).map(|c| c.iter().fold(0, |v, d| v * 10 + u16::from(*d))).collect();
    let weight = i16::try_from(point / 4).map_err(|_| odd())? - 1;
    put_groups(out, &groups, weight, negative, u16::try_from(scale).map_err(|_| odd())?);
    Ok(())
}

/// `[1,null,"a"]` como `{1,NULL,"a"}`. Os números passam como texto, sem virar ponto flutuante.
fn list_text(value: &RawValue, bytes: bool, out: &mut String) -> Option<()> {
    let raw = value.get();
    match raw.as_bytes().first()? {
        b'[' => {
            let items: Vec<&RawValue> = serde_json::from_str(raw).ok()?;
            out.push('{');
            for (i, item) in items.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                list_text(item, bytes, out)?;
            }
            out.push('}');
        }
        b'n' => out.push_str("NULL"),
        first => {
            let text = if *first == b'"' { serde_json::from_str::<String>(raw).ok()? } else { raw.to_owned() };
            out.push('"');
            if bytes {
                out.push_str("\\\\x");
                for byte in STANDARD.decode(text).ok()? {
                    out.push_str(&format!("{byte:02x}"));
                }
            } else {
                for c in text.chars() {
                    if matches!(c, '"' | '\\') {
                        out.push('\\');
                    }
                    out.push(c);
                }
            }
            out.push('"');
        }
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn field(kind: DataType, logical: &str) -> Field {
        let field = Field::new("c", kind, true);
        if logical.is_empty() {
            field
        } else {
            field.with_metadata(std::collections::HashMap::from([(LOGICAL_TYPE.to_owned(), logical.to_owned())]))
        }
    }

    fn target(oid: u32, category: &str) -> Existing {
        Existing {
            name: "c".into(),
            oid,
            modifier: -1,
            cast: "x".into(),
            native: "x".into(),
            category: category.into(),
            ..Existing::default()
        }
    }

    fn from_text(text: &str) -> Vec<u8> {
        let mut out = BytesMut::new();
        numeric_text(&mut out, text, Fit::Any, true).expect("número");
        out.to_vec()
    }

    #[test]
    fn decimal_tem_a_mesma_forma_pelos_dois_caminhos() {
        for (value, scale, text) in [
            (0_i128, 0, "0"),
            (0, 3, "0.000"),
            (123_456, 2, "1234.56"),
            (-1_000_001, 2, "-10000.01"),
            (5, 8, "0.00000005"),
            (1_200_000_000, 0, "1200000000"),
            (1, 1, "0.1"),
            (10_i128.pow(38) - 1, 1, "9999999999999999999999999999999999999.9"),
            (10_i128.pow(38) - 1, 38, "0.99999999999999999999999999999999999999"),
        ] {
            let mut out = BytesMut::new();
            numeric(&mut out, value < 0, value.unsigned_abs(), scale);
            assert_eq!(out.to_vec(), from_text(text), "{text}");
        }
        assert_eq!(from_text("12e2"), from_text("1200"));
        assert_eq!(from_text("1.5e-3"), from_text("0.0015"));
    }

    #[test]
    fn numero_que_perderia_casas_e_recusado() {
        let mut out = BytesMut::new();
        assert!(numeric_text(&mut out, "1.239", Fit::Scale(2), true).is_err());
        assert!(numeric_text(&mut out, "1.230", Fit::Scale(2), true).is_ok());
        assert!(numeric_text(&mut out, "Infinity", Fit::Any, false).is_err());
        // Com casas demais, o banco recusaria o lote inteiro.
        assert!(numeric_text(&mut out, "1e-16383", Fit::Any, true).is_ok());
        for bad in ["", ".", "1.2.3", "abc", "1e999999999", "--1", "1e-16384"] {
            assert!(numeric_text(&mut out, bad, Fit::Any, true).is_err(), "{bad}");
        }
        assert!(stepped(1_500, Fit::Step(1_000)).is_err());
        assert!(stepped(2_000, Fit::Step(1_000)).is_ok());
    }

    #[test]
    fn par_de_tipos_que_perde_valor_e_erro() {
        assert!(bind(&field(DataType::Int64, ""), &target(701, "N")).is_err(), "bigint em double");
        assert!(bind(&field(DataType::Float64, ""), &target(700, "N")).is_err(), "double em real");
        assert!(bind(&field(DataType::Float32, ""), &target(1700, "N")).is_err(), "real em numeric");
        assert!(bind(&field(DataType::Utf8, ""), &target(1082, "D")).is_err(), "texto em data");
        assert!(bind(&field(DataType::Utf8, ""), &target(19, "S")).is_err(), "texto em name");
        assert!(bind(&field(DataType::Timestamp(TimeUnit::Microsecond, None), ""), &target(1184, "D")).is_err());
        assert!(bind(&field(DataType::Int64, ""), &target(23, "N")).is_ok(), "o banco confere a faixa");
        assert!(bind(&field(DataType::Utf8, "uuid"), &target(2950, "U")).expect("uuid").direct());
        assert!(!bind(&field(DataType::Utf8, ""), &target(869, "I")).expect("inet").direct());
    }

    #[test]
    fn lista_em_json_vira_lista_do_postgres() {
        let list = |json: &str, bytes| {
            let mut out = String::new();
            list_text(serde_json::from_str(json).expect("json"), bytes, &mut out).map(|()| out)
        };
        assert_eq!(
            list(r#"[1.10000000000000000001,null,"a\"b\\"]"#, false).expect("lista"),
            r#"{"1.10000000000000000001",NULL,"a\"b\\"}"#
        );
        assert_eq!(list("[[1,2],[3,4]]", false).expect("lista"), r#"{{"1","2"},{"3","4"}}"#);
        assert_eq!(list(r#"["AP8="]"#, true).expect("lista"), r#"{"\\x00ff"}"#);
        assert_eq!(list(r#"["não é base64"]"#, true), None);
    }
}
