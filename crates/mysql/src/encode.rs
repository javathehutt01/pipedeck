//! Do Arrow para o SQL do destino.
//!
//! Mesmo no modo estrito, o MySQL muda alguns valores sem recusar: arredonda casas de um decimal e de um segundo, corta
//! espaços no fim, troca `24` por `2024` em um `YEAR` e lê um número em texto como a posição de um `ENUM`. Tudo isso é
//! conferido aqui, antes de o banco ver.

use std::io::Write as _;

use arrow::{
    array::{Array, ArrayRef, AsArray, RecordBatch},
    datatypes::{
        DataType, Date32Type, Decimal128Type, Decimal256Type, Field, Float32Type, Float64Type, Int16Type, Int32Type,
        Int64Type, Time64MicrosecondType, TimeUnit, TimestampMicrosecondType, UInt64Type,
    },
};
use chrono::{DateTime, Datelike};
use pipedeck_core::{
    Error, Result,
    change::{LOGICAL_TYPE, NATIVE_TYPE},
    json::label,
};
use serde_json::value::RawValue;

use crate::{
    image::{DAY, span_text},
    types::{Column, Kind},
};

/// Os bytes que um índice do InnoDB aceita.
const INDEX_BYTES: usize = 3_072;

/// O que o servidor sabe fazer, e que muda os tipos de uma tabela nova.
#[derive(Debug, Clone, Copy)]
pub struct Dialect {
    /// `utf8mb4_0900_bin` compara byte a byte, sem ignorar espaços no fim. Existe desde o 8.0.17.
    pub exact_text: bool,
}

impl Dialect {
    pub fn text_key(self) -> &'static str {
        if self.exact_text { "utf8mb4_0900_bin" } else { "utf8mb4_bin" }
    }
}

fn logical(field: &Field) -> &str {
    field.metadata().get(LOGICAL_TYPE).map_or("", String::as_str)
}

fn geometry(field: &Field) -> bool {
    let native = field.metadata().get(NATIVE_TYPE).and_then(|t| t.strip_prefix("mysql:"));
    native.is_some_and(|t| {
        Column::new("", t, true, "", crate::types::Reading::default()).is_ok_and(|c| c.kind == Kind::Geometry)
    })
}

/// O tipo de uma coluna nova. Ele guarda tudo o que o Arrow guarda.
fn create_type(field: &Field) -> Result<&'static str> {
    Ok(match field.data_type() {
        DataType::Boolean => "TINYINT(1)",
        DataType::Int16 => "SMALLINT",
        DataType::Int32 => "INT",
        DataType::Int64 => "BIGINT",
        DataType::UInt64 => "BIGINT UNSIGNED",
        DataType::Float32 => "FLOAT",
        DataType::Float64 => "DOUBLE",
        DataType::Utf8 => match logical(field) {
            "uuid" => "CHAR(36) CHARACTER SET ascii COLLATE ascii_bin",
            "json" => "JSON",
            // O MySQL não tem um decimal sem limite. O texto guarda todos os dígitos.
            _ => "LONGTEXT CHARACTER SET utf8mb4",
        },
        DataType::Binary if geometry(field) => "GEOMETRY",
        DataType::Binary => "LONGBLOB",
        DataType::Date32 => "DATE",
        DataType::Time64(TimeUnit::Microsecond) => "TIME(6)",
        // `TIMESTAMP` só vai de 1970 a 2038. A hora fica em UTC.
        DataType::Timestamp(TimeUnit::Microsecond, _) => "DATETIME(6)",
        other => {
            return Err(Error::invalid(format!(
                "A coluna {} chegou como {other}, e o MySQL não guarda esse tipo.",
                field.name()
            ))
            .with_fix("Converta a coluna para texto em uma etapa."));
        }
    })
}

/// As colunas de uma tabela nova, com o tipo de cada uma. Um texto na chave precisa de um tamanho.
pub fn create_columns(fields: &[&Field], keys: &[String], dialect: Dialect) -> Result<Vec<(String, String)>> {
    let long = |f: &&&Field| {
        keys.contains(f.name())
            && match f.data_type() {
                DataType::Utf8 => logical(f) != "uuid",
                DataType::Binary => true,
                _ => false,
            }
    };
    let texts = fields.iter().filter(long).count();
    // O que as outras colunas da chave ocupam, com folga: 36 bytes de um UUID ou 30 de um decimal grande.
    let room = INDEX_BYTES.saturating_sub((keys.len() - texts.min(keys.len())) * 36) / texts.max(1);
    fields
        .iter()
        .map(|field| {
            let kind = match field.data_type() {
                DataType::Decimal128(p, s) | DataType::Decimal256(p, s) if *p <= 65 && (0..=30).contains(s) => {
                    format!("DECIMAL({p},{s})")
                }
                DataType::Decimal128(..) | DataType::Decimal256(..) if keys.contains(field.name()) => {
                    "VARCHAR(100) CHARACTER SET ascii COLLATE ascii_bin".into()
                }
                DataType::Decimal128(..) | DataType::Decimal256(..) => "LONGTEXT CHARACTER SET utf8mb4".into(),
                DataType::Utf8 if long(&field) => {
                    format!("VARCHAR({}) CHARACTER SET utf8mb4 COLLATE {}", room / 4, dialect.text_key())
                }
                DataType::Binary if long(&field) => format!("VARBINARY({room})"),
                _ => create_type(field)?.to_owned(),
            };
            Ok((field.name().clone(), kind))
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Fit {
    Any,
    /// Dígitos antes e depois da vírgula. O MySQL arredonda o que passa das casas.
    Digits(u8, u8),
    /// Casas de um `FLOAT(M,D)` ou `DOUBLE(M,D)`. O MySQL arredonda o que passa delas.
    Places(usize),
    /// A hora precisa ser múltipla deste passo, em microssegundos.
    Step(i64),
    Year,
    /// Um número negativo viraria outro.
    Natural,
    /// Letras que cabem. `true`: a coluna também corta os espaços do fim.
    Letters(usize, bool),
    /// Bytes exatos: o MySQL completa com zeros.
    Exact(usize),
    /// Um dos nomes, com as mesmas letras. `true`: vários, separados por vírgula.
    Names(std::sync::Arc<[String]>, bool),
    /// Bytes que cabem em um `TEXT`. O MySQL corta sem erro os espaços que passam disto.
    Bytes(usize),
    /// Um JSON sem número que um ponto flutuante mudaria.
    Json,
}

/// O caminho de uma coluna do lote até a tabela.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bound {
    pub name: String,
    fit: Fit,
    /// A coluna não aceita vazio.
    required: bool,
}

/// O número entre parênteses do tipo, como `6` em `datetime(6)`.
fn size(native: &str) -> Option<usize> {
    native.split_once('(')?.1.split_once(')')?.0.parse().ok()
}

/// Liga uma coluna do lote a uma coluna que existe. Um par que perderia valor é erro.
pub fn bind(field: &Field, target: &Column) -> Result<Bound> {
    let native = target.native.to_ascii_lowercase();
    let kind = &target.kind;
    let whole = matches!(
        kind,
        Kind::Bool | Kind::TinyInt(_) | Kind::SmallInt(_) | Kind::MediumInt(_) | Kind::Int(_) | Kind::BigInt(_)
    );
    let letters = || match (size(&native), native.as_str()) {
        (Some(n), _) => Fit::Letters(n, native.starts_with("char")),
        (None, "tinytext") => Fit::Bytes(255),
        (None, "text") => Fit::Bytes(65_535),
        (None, "mediumtext") => Fit::Bytes(16_777_215),
        _ => Fit::Bytes(u32::MAX as usize),
    };
    let step = || match size(&native).unwrap_or(0) {
        6.. => Fit::Any,
        kept => Fit::Step(10_i64.pow(6 - kept as u32)),
    };
    let digits = || match kind {
        Kind::Decimal { precision, scale } => Fit::Digits(precision.saturating_sub(*scale), *scale),
        _ => Fit::Digits(20, 0),
    };
    let places = || {
        let places = native.split_once(',').and_then(|(_, rest)| rest.split_once(')')?.0.trim().parse().ok());
        places.map_or(Fit::Any, Fit::Places)
    };
    let decimal = matches!(kind, Kind::Decimal { .. });
    let text = *kind == Kind::Text;
    let fit = match field.data_type() {
        DataType::Boolean if whole || matches!(kind, Kind::Bit(_)) => Some(Fit::Any),
        DataType::Boolean if text => Some(letters()),
        DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::UInt64 => match kind {
            // `TINYINT(1)` guarda qualquer número de um byte. O nome é só um costume.
            _ if whole || decimal => Some(Fit::Any),
            Kind::Year => Some(Fit::Year),
            Kind::Bit(_) => Some(Fit::Natural),
            Kind::Double if matches!(field.data_type(), DataType::Int16 | DataType::Int32) => Some(Fit::Any),
            Kind::Float if *field.data_type() == DataType::Int16 => Some(Fit::Any),
            Kind::Text => Some(letters()),
            _ => None,
        },
        DataType::Float32 if matches!(kind, Kind::Float | Kind::Double) => Some(places()),
        DataType::Float64 if *kind == Kind::Double => Some(places()),
        DataType::Float32 | DataType::Float64 if text => Some(letters()),
        DataType::Decimal128(..) | DataType::Decimal256(..) if decimal || whole => Some(digits()),
        DataType::Decimal128(..) | DataType::Decimal256(..) if text => Some(letters()),
        DataType::Utf8 => match (logical(field), kind) {
            ("decimal", _) if decimal || whole => Some(digits()),
            (_, Kind::Text) => Some(letters()),
            ("json" | "", Kind::Json) => Some(Fit::Json),
            ("", Kind::Enum(names)) => Some(Fit::Names(names.clone(), false)),
            ("", Kind::Set(names)) => Some(Fit::Names(names.clone(), true)),
            _ => None,
        },
        DataType::Binary => match kind {
            Kind::Binary(0) | Kind::Vector => Some(Fit::Any),
            Kind::Binary(size) => Some(Fit::Exact(*size)),
            Kind::Geometry if geometry(field) => Some(Fit::Any),
            _ => None,
        },
        DataType::Date32 if matches!(kind, Kind::Date | Kind::DateTime) => Some(Fit::Any),
        DataType::Date32 if text => Some(letters()),
        DataType::Time64(TimeUnit::Microsecond) if *kind == Kind::Time => Some(step()),
        DataType::Time64(TimeUnit::Microsecond) if text => Some(letters()),
        // Uma hora sem fuso em `TIMESTAMP` mudaria de sentido, porque essa coluna guarda um instante.
        DataType::Timestamp(TimeUnit::Microsecond, None) if *kind == Kind::DateTime => Some(step()),
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) if matches!(kind, Kind::DateTime | Kind::Timestamp) => {
            Some(step())
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) if text => Some(letters()),
        _ => None,
    };
    let Some(fit) = fit else {
        if !matches!(field.data_type(), DataType::Decimal128(..) | DataType::Decimal256(..)) {
            create_type(field)?;
        }
        return Err(Error::invalid(format!(
            "A coluna {} do destino é {} e recebe {}.",
            target.name,
            target.native,
            label(field)
        ))
        .with_fix("Converta a coluna em uma etapa, troque o tipo dela no destino, ou use outra tabela."));
    };
    Ok(Bound { name: target.name.clone(), fit, required: !target.nullable })
}

/// Linhas prontas para um `VALUES`.
#[derive(Debug, Default)]
pub struct Encoded {
    buffer: Vec<u8>,
    /// A linha do lote e onde ela está em `buffer`.
    pub rows: Vec<(usize, std::ops::Range<usize>)>,
    /// Linha e motivo.
    pub refused: Vec<(usize, String)>,
}

impl Encoded {
    /// O comando com estas linhas entre `head` e `tail`.
    pub fn statement(&self, head: &str, rows: &[(usize, std::ops::Range<usize>)], tail: &str) -> Vec<u8> {
        let mut out = Vec::with_capacity(head.len() + tail.len() + rows.iter().map(|r| r.1.len() + 1).sum::<usize>());
        out.extend_from_slice(head.as_bytes());
        for (i, (_, range)) in rows.iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }
            out.extend_from_slice(&self.buffer[range.clone()]);
        }
        out.extend_from_slice(tail.as_bytes());
        out
    }

    /// Junta as linhas em grupos de perto de `goal` bytes. Uma linha maior que `packet` não passa e é recusada.
    pub fn chunks(&mut self, packet: usize, goal: usize) -> Vec<std::ops::Range<usize>> {
        let refused = &mut self.refused;
        self.rows.retain(|(row, range)| {
            let fits = range.len() < packet;
            if !fits {
                refused.push((*row, "A linha é maior que max_allowed_packet no destino.".into()));
            }
            fits
        });
        let mut out = Vec::new();
        let (mut start, mut bytes) = (0, 0);
        for (i, (_, range)) in self.rows.iter().enumerate() {
            if i > start && bytes + range.len() + 1 > goal.min(packet) {
                out.push(start..i);
                (start, bytes) = (i, 0);
            }
            bytes += range.len() + 1;
        }
        if start < self.rows.len() {
            out.push(start..self.rows.len());
        }
        out
    }
}

/// Escreve as linhas. `stage`: o número do lote na tabela de passagem, e aí cada linha começa com ele, com o número dela
/// e com o sinal de exclusão. Uma exclusão só leva as colunas de `keys`.
pub fn encode(
    rows: &RecordBatch,
    columns: &[Bound],
    keys: &[String],
    deletes: &[bool],
    stage: Option<usize>,
    load: Option<i64>,
) -> Result<Encoded> {
    let mut out = Encoded::default();
    let arrays = columns
        .iter()
        .map(|c| {
            rows.column_by_name(&c.name).ok_or_else(|| Error::internal(format!("a coluna {} saiu do lote", c.name)))
        })
        .collect::<Result<Vec<_>>>()?;
    let is_key: Vec<bool> = columns.iter().map(|c| keys.contains(&c.name)).collect();
    for (row, &delete) in deletes.iter().enumerate() {
        let start = out.buffer.len();
        out.buffer.push(b'(');
        if let Some(batch) = stage {
            // Gravar em um `Vec` não falha.
            _ = write!(out.buffer, "{batch},{row},{},", u8::from(delete));
        }
        let mut refused = None;
        for ((column, array), key) in columns.iter().zip(&arrays).zip(&is_key) {
            if array.is_null(row) || (delete && !key) {
                if *key {
                    refused = Some(format!("A chave {} veio vazia.", column.name));
                    break;
                }
                // O MySQL troca o vazio por um número novo em `AUTO_INCREMENT`, e pela hora de agora em um `TIMESTAMP`.
                if column.required && !delete {
                    refused = Some(format!("Um valor obrigatório veio vazio na coluna {}.", column.name));
                    break;
                }
                out.buffer.extend_from_slice(b"NULL,");
                continue;
            }
            if let Err(reason) = value(&mut out.buffer, array, row, &column.fit) {
                refused = Some(format!("Na coluna {}, {reason}.", column.name));
                break;
            }
            out.buffer.push(b',');
        }
        if let Some(reason) = refused {
            out.buffer.truncate(start);
            out.refused.push((row, reason));
            continue;
        }
        match load {
            Some(load) => _ = write!(out.buffer, "{load}"),
            // Troca a última vírgula. Sempre há uma, porque uma tabela tem ao menos uma coluna.
            None => _ = out.buffer.pop(),
        }
        out.buffer.push(b')');
        out.rows.push((row, start..out.buffer.len()));
    }
    Ok(out)
}

const PLACES: &str = "o número tem mais casas do que a coluna do destino guarda";
const RANGE: &str = "a data está fora da faixa do MySQL, que vai do ano 1 ao 9999";

fn value(out: &mut Vec<u8>, array: &ArrayRef, row: usize, fit: &Fit) -> Result<(), &'static str> {
    macro_rules! whole {
        ($t:ty) => {{
            let v = array.as_primitive::<$t>().value(row);
            match fit {
                Fit::Year if v != 0 && !(1901..=2155).contains(&v) => {
                    return Err("o ano está fora da faixa de YEAR, de 1901 a 2155");
                }
                Fit::Natural if v < 0 => return Err("o número é negativo, e BIT não guarda sinal"),
                Fit::Letters(..) | Fit::Bytes(_) => return text(out, &v.to_string(), fit),
                _ => _ = write!(out, "{v}"),
            }
        }};
    }
    match array.data_type() {
        DataType::Boolean => {
            let v = array.as_boolean().value(row);
            match fit {
                Fit::Letters(..) | Fit::Bytes(_) => return text(out, if v { "true" } else { "false" }, fit),
                _ => out.push(if v { b'1' } else { b'0' }),
            }
        }
        DataType::Int16 => whole!(Int16Type),
        DataType::Int32 => whole!(Int32Type),
        DataType::Int64 => whole!(Int64Type),
        DataType::UInt64 => {
            let v = array.as_primitive::<UInt64Type>().value(row);
            match fit {
                Fit::Year if v != 0 && !(1901..=2155).contains(&v) => {
                    return Err("o ano está fora da faixa de YEAR, de 1901 a 2155");
                }
                Fit::Letters(..) | Fit::Bytes(_) => return text(out, &v.to_string(), fit),
                _ => _ = write!(out, "{v}"),
            }
        }
        // O número vai com precisão dupla: o servidor lê assim e só depois encurta, e o resultado é o mesmo número.
        DataType::Float32 => {
            let v = array.as_primitive::<Float32Type>().value(row);
            let same = |places: usize| format!("{v:.places$}").parse() == Ok(v);
            return float(out, v.into(), || format!("{v:?}"), same, fit);
        }
        DataType::Float64 => {
            let v = array.as_primitive::<Float64Type>().value(row);
            let same = |places: usize| format!("{v:.places$}").parse() == Ok(v);
            return float(out, v, || format!("{v:?}"), same, fit);
        }
        DataType::Decimal128(..) | DataType::Decimal256(..) => {
            let digits = match array.data_type() {
                DataType::Decimal128(..) => array.as_primitive::<Decimal128Type>().value_as_string(row),
                _ => array.as_primitive::<Decimal256Type>().value_as_string(row),
            };
            match fit {
                Fit::Digits(whole, places) => number(out, &digits, *whole, *places)?,
                _ => return text(out, &digits, fit),
            }
        }
        DataType::Utf8 => {
            let v = array.as_string::<i32>().value(row);
            match fit {
                Fit::Digits(whole, places) => number(out, v, *whole, *places)?,
                Fit::Json => {
                    exact_json(v)?;
                    quoted(out, v.as_bytes());
                }
                _ => return text(out, v, fit),
            }
        }
        DataType::Binary => {
            let v = array.as_binary::<i32>().value(row);
            if let Fit::Exact(size) = fit
                && v.len() != *size
            {
                return Err("os bytes não têm o tamanho exato da coluna, e o MySQL completaria com zeros");
            }
            // Os bytes vão crus. Em hexadecimal, eles ocupariam o dobro do pacote.
            out.extend_from_slice(b"_binary");
            quoted(out, v);
        }
        DataType::Date32 => {
            let v = moment(i64::from(array.as_primitive::<Date32Type>().value(row)) * DAY).ok_or(RANGE)?;
            let v = v.format("%Y-%m-%d").to_string();
            return text(out, &v, fit);
        }
        DataType::Time64(_) => {
            let v = array.as_primitive::<Time64MicrosecondType>().value(row);
            stepped(v, fit)?;
            return text(out, &span_text(v, true), fit);
        }
        DataType::Timestamp(..) => {
            let v = array.as_primitive::<TimestampMicrosecondType>().value(row);
            stepped(v, fit)?;
            let v = moment(v).ok_or(RANGE)?.format("%Y-%m-%d %H:%M:%S%.6f").to_string();
            return text(out, &v, fit);
        }
        _ => return Err("o tipo do valor não tem lugar no MySQL"),
    }
    Ok(())
}

fn moment(micros: i64) -> Option<chrono::NaiveDateTime> {
    DateTime::from_timestamp_micros(micros).map(|t| t.naive_utc()).filter(|t| (1..=9999).contains(&t.year()))
}

fn stepped(micros: i64, fit: &Fit) -> Result<(), &'static str> {
    match fit {
        Fit::Step(step) if micros % step != 0 => {
            Err("a hora tem mais casas de segundo do que a coluna do destino guarda")
        }
        _ => Ok(()),
    }
}

/// `same`: o número continua o mesmo com só estas casas.
fn float(
    out: &mut Vec<u8>,
    value: f64,
    short: impl Fn() -> String,
    same: impl Fn(usize) -> bool,
    fit: &Fit,
) -> Result<(), &'static str> {
    if matches!(fit, Fit::Letters(..) | Fit::Bytes(_)) {
        return text(out, &short(), fit);
    }
    if !value.is_finite() {
        return Err("o número é infinito ou não é um número, e o MySQL não guarda isso");
    }
    if matches!(fit, Fit::Places(places) if !same(*places)) {
        return Err(PLACES);
    }
    // Sem o expoente, o servidor leria um decimal, que tem limite de dígitos.
    _ = write!(out, "{value:e}");
    Ok(())
}

/// Um decimal em texto, sem casas que a coluna arredondaria.
fn number(out: &mut Vec<u8>, digits: &str, most: u8, places: u8) -> Result<(), &'static str> {
    let plain = digits.strip_prefix(['-', '+']).unwrap_or(digits);
    let (whole, fraction) = plain.split_once('.').unwrap_or((plain, ""));
    if whole.len() + fraction.len() == 0 || !whole.bytes().chain(fraction.bytes()).all(|b| b.is_ascii_digit()) {
        return Err("o valor não é um número que o MySQL guarda");
    }
    if fraction.bytes().skip(places.into()).any(|b| b != b'0') {
        return Err(PLACES);
    }
    let sign = if digits.starts_with('-') { "-" } else { "" };
    let whole = whole.trim_start_matches('0');
    if whole.len() > most.into() {
        return Err("o número é maior do que a coluna do destino guarda");
    }
    let fraction = &fraction[..fraction.len().min(places.into())];
    _ = write!(
        out,
        "{sign}{}{}{fraction}",
        if whole.is_empty() { "0" } else { whole },
        if fraction.is_empty() { "" } else { "." }
    );
    Ok(())
}

fn text(out: &mut Vec<u8>, value: &str, fit: &Fit) -> Result<(), &'static str> {
    match fit {
        Fit::Letters(_, true) if value.ends_with(' ') => {
            return Err("o texto termina com espaço, e uma coluna CHAR perde esse espaço");
        }
        Fit::Letters(most, _) if value.len() > *most && value.chars().count() > *most => {
            return Err("o texto é maior que o limite da coluna");
        }
        Fit::Bytes(most) if value.len() > *most => return Err("o texto é maior que o limite da coluna"),
        Fit::Names(names, false) if !names.iter().any(|n| n == value) => {
            return Err("o texto não está na lista da coluna");
        }
        Fit::Names(names, true) if !value.is_empty() && value.split(',').any(|v| !names.iter().any(|n| n == v)) => {
            return Err("o texto não está na lista da coluna");
        }
        _ => {}
    }
    quoted(out, value.as_bytes());
    Ok(())
}

/// A sessão está em `utf8mb4` e sem `NO_BACKSLASH_ESCAPES`, então só estes dois caracteres saem das aspas.
fn quoted(out: &mut Vec<u8>, value: &[u8]) {
    out.push(b'\'');
    for &byte in value {
        if matches!(byte, b'\'' | b'\\') {
            out.push(b'\\');
        }
        out.push(byte);
    }
    out.push(b'\'');
}

/// Confere que nenhum número do documento muda quando o MySQL lê. Ele guarda inteiros de 64 bits e, no resto, precisão
/// dupla. O servidor ainda confere se o texto é um JSON.
fn exact_json(text: &str) -> Result<(), &'static str> {
    let Ok(raw) = serde_json::from_str::<&RawValue>(text) else { return Err("o valor não é um JSON") };
    let bytes = raw.get().as_bytes();
    let mut at = 0;
    while at < bytes.len() {
        match bytes[at] {
            b'"' => {
                at += 1;
                while bytes[at] != b'"' {
                    at += if bytes[at] == b'\\' { 2 } else { 1 };
                }
                at += 1;
            }
            b'-' | b'0'..=b'9' => {
                let end = bytes[at..].iter().position(|b| !matches!(b, b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9'));
                let end = end.map_or(bytes.len(), |e| at + e);
                // O trecho só tem caracteres ASCII, porque o documento já foi conferido.
                let number = std::str::from_utf8(&bytes[at..end]).unwrap_or_default();
                let whole = number.parse::<i64>().is_ok() || number.parse::<u64>().is_ok();
                // O número é o mesmo quando a precisão dupla, escrita com o mesmo tanto de dígitos, dá ele de volta.
                let same = || {
                    let exact = digits(number);
                    let places = exact.1.len().saturating_sub(1);
                    let back = |v: f64| {
                        let written = |text: String| digits(&text) == exact;
                        // Em um empate, cada programa escolhe um dos dois vizinhos, e os dois são o mesmo número.
                        v.is_finite() && places < 17 && (written(format!("{v:.places$e}")) || written(format!("{v:e}")))
                    };
                    number.parse::<f64>().is_ok_and(back)
                };
                if !whole && !same() {
                    return Err("o JSON tem um número com mais dígitos do que o MySQL guarda");
                }
                at = end;
            }
            _ => at += 1,
        }
    }
    Ok(())
}

/// Os dígitos que contam e a posição da vírgula, para comparar `1.50` com `15e-1`.
fn digits(number: &str) -> (bool, String, i64) {
    let (negative, number) = number.strip_prefix('-').map_or((false, number), |n| (true, n));
    let (number, power) = number.split_once(['e', 'E']).unwrap_or((number, "0"));
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    let all = format!("{whole}{fraction}");
    let kept = all.trim_start_matches('0');
    let zeros = all.len() - kept.len();
    let point = whole.len() as i64 - zeros as i64 + power.parse::<i64>().unwrap_or(i64::MAX / 2);
    let kept = kept.trim_end_matches('0');
    if kept.is_empty() { (false, String::new(), 0) } else { (negative, kept.to_owned(), point) }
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{
        BinaryArray, BooleanArray, Float32Array, Float64Array, Int64Array, StringArray, TimestampMicrosecondArray,
    };

    use super::*;
    use crate::types::Reading;

    fn column(native: &str) -> Column {
        Column::new("c", native, true, "utf8mb4", Reading::default()).expect("tipo")
    }

    fn typed(array: &ArrayRef, kind: &str) -> Field {
        let field = Field::new("c", array.data_type().clone(), true);
        if kind.is_empty() { field } else { field.with_metadata([(LOGICAL_TYPE.to_owned(), kind.to_owned())]) }
    }

    /// O SQL do valor, ou o motivo da recusa. O erro de par de tipos também vem como motivo.
    fn sql(array: impl Array + 'static, kind: &str, native: &str) -> Result<String, String> {
        let array: ArrayRef = Arc::new(array);
        let bound = bind(&typed(&array, kind), &column(native)).map_err(|e| e.message)?;
        let mut out = Vec::new();
        value(&mut out, &array, 0, &bound.fit).map_err(str::to_owned)?;
        Ok(String::from_utf8(out).expect("texto"))
    }

    fn text_of(v: &str) -> StringArray {
        StringArray::from(vec![v])
    }

    #[test]
    fn valor_que_o_mysql_mudaria_em_silencio_e_recusado() {
        assert!(sql(text_of("a "), "", "char(5)").is_err());
        assert_eq!(sql(text_of("a "), "", "varchar(5)").expect("cabe"), "'a '");
        assert!(sql(text_of("ab   "), "", "varchar(2)").is_err(), "o MySQL cortaria os espaços");
        assert!(sql(text_of("ááá"), "", "varchar(3)").is_ok(), "o limite é em letras");
        assert!(sql(text_of("1"), "", "enum('a','b')").is_err(), "seria a posição 1");
        assert!(sql(text_of("A"), "", "enum('a','b')").is_err());
        assert!(sql(text_of("b,a"), "", "set('a','b')").is_ok());
        assert!(sql(text_of("c"), "", "set('a','b')").is_err());
        assert!(sql(Int64Array::from(vec![24]), "", "year").is_err());
        assert!(sql(Int64Array::from(vec![2024]), "", "year").is_ok());
        assert!(sql(Int64Array::from(vec![-1]), "", "bit(64)").is_err());
        assert!(sql(BinaryArray::from(vec![&b"ab"[..]]), "", "binary(4)").is_err());
        assert!(sql(TimestampMicrosecondArray::from(vec![1_500]), "", "datetime(3)").is_err());
        assert_eq!(
            sql(TimestampMicrosecondArray::from(vec![2_000]), "", "datetime(3)").expect("cabe"),
            "'1970-01-01 00:00:00.002000'"
        );
        assert!(sql(Float64Array::from(vec![f64::NAN]), "", "double").is_err());
        assert!(sql(Float64Array::from(vec![1.239]), "", "double(9,2)").is_err());
        assert!(sql(Float64Array::from(vec![1.23]), "", "double(9,2) unsigned").is_ok());
        assert!(sql(Float32Array::from(vec![0.1]), "", "double(9,1)").is_ok(), "é o mesmo número em precisão simples");
        assert!(sql(Float32Array::from(vec![0.12]), "", "float(9,1)").is_err());
        assert!(sql(text_of("1.239"), "decimal", "decimal(9,2)").is_err());
        assert_eq!(sql(text_of("-01.230"), "decimal", "decimal(9,2)").expect("cabe"), "-1.23");
    }

    #[test]
    fn par_de_tipos_que_perde_valor_e_erro() {
        assert!(sql(Int64Array::from(vec![1]), "", "double").is_err());
        assert!(sql(Int64Array::from(vec![1]), "", "enum('a')").is_err());
        assert!(sql(Float64Array::from(vec![1.0]), "", "float").is_err());
        assert!(sql(Float64Array::from(vec![1.0]), "", "decimal(9,2)").is_err());
        assert!(sql(TimestampMicrosecondArray::from(vec![0]), "", "timestamp").is_err());
        assert!(sql(text_of("2024-01-01"), "", "date").is_err());
        assert!(sql(BooleanArray::from(vec![true]), "", "tinyint").is_ok());
    }

    #[test]
    fn numero_curto_vai_com_todos_os_digitos() {
        assert_eq!(sql(Float32Array::from(vec![0.1]), "", "float").expect("sql"), "1.0000000149011612e-1");
        assert_eq!(sql(Float64Array::from(vec![0.1]), "", "double").expect("sql"), "1e-1");
    }

    #[test]
    fn json_com_numero_que_mudaria_e_recusado() {
        for good in [
            "1",
            "18446744073709551615",
            // O valor está bem no meio de dois números de 17 dígitos, e cada programa escreve um deles.
            "-2231950654864265.2",
            "-2.2319506548642653e15",
            "[1.50, -0.0, 1e2, \"9.99999999999999999999\"]",
            "{\"a\\\"1.123456789012345678901\": 0.1}",
        ] {
            assert_eq!(exact_json(good), Ok(()), "{good}");
        }
        for bad in ["18446744073709551616", "[0.1234567890123456789]", "1e999", "{", "nada"] {
            assert!(exact_json(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn texto_nao_sai_das_aspas() {
        let mut out = Vec::new();
        quoted(&mut out, b"a'; DROP -- \\");
        assert_eq!(out, b"'a\\'; DROP -- \\\\'");
    }

    #[test]
    fn chave_de_texto_cabe_no_indice() {
        let field = |name: &str, kind: DataType| Field::new(name, kind, false);
        let fields = [
            field("a", DataType::Utf8),
            field("b", DataType::Utf8),
            field("n", DataType::Int64),
            field("t", DataType::Utf8),
        ];
        let fields: Vec<&Field> = fields.iter().collect();
        let made = create_columns(&fields, &["a".into(), "b".into(), "n".into()], Dialect { exact_text: true })
            .expect("tipos");
        assert_eq!(made[0].1, "VARCHAR(379) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin");
        assert_eq!(made[3].1, "LONGTEXT CHARACTER SET utf8mb4");
        let made = create_columns(&fields, &["a".into()], Dialect { exact_text: true }).expect("tipos");
        assert!(made[0].1.starts_with("VARCHAR(768)"));
    }

    #[test]
    fn linhas_se_juntam_ate_o_tamanho_do_pacote() {
        let rows = RecordBatch::try_from_iter([(
            "c",
            Arc::new(StringArray::from(vec![Some("a"), Some("bb"), None, Some("x".repeat(99).as_str())])) as ArrayRef,
        )])
        .expect("lote");
        let bound = [bind(rows.schema_ref().field(0), &column("text")).expect("liga")];
        let mut made = encode(&rows, &bound, &[], &[false; 4], None, Some(7)).expect("escreve");
        let chunks = made.chunks(20, 100);
        assert_eq!(made.refused.len(), 1, "a linha maior que o pacote");
        assert_eq!(chunks, [0..2, 2..3]);
        assert_eq!(made.statement("I ", &made.rows[chunks[0].clone()], "!"), b"I ('a',7),('bb',7)!");
        let keyed = encode(&rows, &bound, &["c".into()], &[true; 4], Some(5), None).expect("escreve");
        assert_eq!((keyed.refused.len(), keyed.refused[0].0), (1, 2), "a chave vazia");
        assert_eq!(keyed.statement("", &keyed.rows[..1], ""), b"(5,0,1,'a')");
    }
}
