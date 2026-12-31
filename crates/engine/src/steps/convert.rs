//! Conversão exata entre os tipos da convenção de `pipedeck_core::change`.
//!
//! A conversão devolve as linhas que não couberam. Nenhum valor é cortado nem arredondado, a menos que quem chama peça.

use std::sync::Arc;

use arrow::{
    array::{
        Array, ArrayRef, AsArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int32Array, Int64Array,
        StringArray, TimestampMicrosecondArray,
    },
    compute::cast,
    datatypes::{
        DataType, Date32Type, Decimal128Type, Decimal256Type, Field, Float32Type, Float64Type, Int64Type,
        Time64MicrosecondType, TimeUnit, TimestampMicrosecondType,
    },
};
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, SecondsFormat};
use pipedeck_core::{
    Error, Result,
    change::LOGICAL_TYPE,
    json::{is_json, json_field},
};
use serde_json::Value;

/// Uma linha que não coube, pela posição no lote, com o motivo sem o valor.
pub type Failures = Vec<(usize, String)>;

/// A unidade de uma data que chega como número.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unit {
    /// Decide pela ordem de grandeza.
    Guess,
    Seconds,
    Millis,
    Micros,
    Nanos,
}

/// O tipo que a pessoa escolhe em uma etapa.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Text,
    Int32,
    Int64,
    Double,
    Boolean,
    Decimal(u8),
    Timestamp(Unit),
    Date(Unit),
    Json,
}

impl Kind {
    pub const CHOICES: [(&'static str, &'static str); 11] = [
        ("string", "Texto"),
        ("int32", "Inteiro (até 2 bilhões)"),
        ("int64", "Inteiro grande"),
        ("double", "Número com casas"),
        ("boolean", "Sim ou não"),
        ("decimal(2)", "Decimal exato, 2 casas"),
        ("timestamp", "Data e hora"),
        ("date", "Data"),
        ("timestamp(ms)", "Data e hora, de número em ms"),
        ("date(ms)", "Data, de número em ms"),
        ("json", "JSON"),
    ];

    pub fn parse(s: &str) -> Option<Self> {
        let s = s.trim();
        let (name, argument) = match s.strip_suffix(')').and_then(|s| s.split_once('(')) {
            Some((name, argument)) => (name, Some(argument.trim())),
            None => (s, None),
        };
        let unit = match argument {
            None => Some(Unit::Guess),
            Some("s") => Some(Unit::Seconds),
            Some("ms") => Some(Unit::Millis),
            Some("us") => Some(Unit::Micros),
            Some("ns") => Some(Unit::Nanos),
            Some(_) => None,
        };
        match (name, argument) {
            ("string", None) => Some(Self::Text),
            ("int32", None) => Some(Self::Int32),
            ("int64", None) => Some(Self::Int64),
            ("double", None) => Some(Self::Double),
            ("boolean", None) => Some(Self::Boolean),
            ("json", None) => Some(Self::Json),
            ("decimal", Some(scale)) => scale.parse().ok().filter(|s| *s <= 38).map(Self::Decimal),
            ("timestamp", _) => unit.map(Self::Timestamp),
            ("date", _) => unit.map(Self::Date),
            _ => None,
        }
    }

    pub fn field(self, name: &str) -> Field {
        let data_type = match self {
            Self::Json => return json_field(name, true),
            Self::Text => DataType::Utf8,
            Self::Int32 => DataType::Int32,
            Self::Int64 => DataType::Int64,
            Self::Double => DataType::Float64,
            Self::Boolean => DataType::Boolean,
            // A escala nunca passa de 38, conferida em `parse`.
            Self::Decimal(scale) => DataType::Decimal128(38, scale.cast_signed()),
            Self::Timestamp(_) => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            Self::Date(_) => DataType::Date32,
        };
        Field::new(name, data_type, true)
    }

    /// A coluna que sai da conversão de uma coluna do tipo `from`. Uma data e hora sem fuso continua sem fuso.
    pub fn field_from(self, name: &str, from: &DataType) -> Field {
        match (self, from) {
            (Self::Timestamp(_), DataType::Timestamp(TimeUnit::Microsecond, None)) => {
                Field::new(name, from.clone(), true)
            }
            _ => self.field(name),
        }
    }

    fn expected(self) -> &'static str {
        match self {
            Self::Text => "um texto",
            Self::Int32 | Self::Int64 => "um número inteiro",
            Self::Double | Self::Decimal(_) => "um número",
            Self::Boolean => "sim ou não",
            Self::Timestamp(_) => "uma data e hora",
            Self::Date(_) => "uma data",
            Self::Json => "um JSON válido",
        }
    }
}

/// Um número decimal exato: `sinal × dígitos × 10^-scale`, sem zeros sobrando.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Number {
    negative: bool,
    digits: String,
    scale: i32,
}

impl Number {
    fn parse(text: &str) -> Option<Self> {
        let text = text.trim();
        if text.is_empty() || text.len() > 400 {
            return None;
        }
        let (negative, body) = match text.as_bytes()[0] {
            b'-' => (true, &text[1..]),
            b'+' => (false, &text[1..]),
            _ => (false, text),
        };
        let (mantissa, exponent) = match body.split_once(['e', 'E']) {
            // Um expoente enorme esgotaria a memória.
            Some((m, e)) => (m, e.parse::<i32>().ok().filter(|e| e.abs() <= 400)?),
            None => (body, 0),
        };
        let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        let numeric = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
        if whole.len() + fraction.len() == 0 || !numeric(whole) || !numeric(fraction) {
            return None;
        }
        let mut digits = format!("{whole}{fraction}").trim_start_matches('0').to_owned();
        let mut scale = i32::try_from(fraction.len()).ok()? - exponent;
        while digits.ends_with('0') {
            digits.pop();
            scale -= 1;
        }
        if digits.is_empty() {
            return Some(Self { negative: false, digits: "0".into(), scale: 0 });
        }
        Some(Self { negative, digits, scale })
    }

    /// O valor vezes `10^scale`, quando ele é inteiro e cabe em 38 dígitos.
    fn scaled(&self, scale: i32) -> Option<i128> {
        let zeros = usize::try_from(scale - self.scale).ok()?;
        if self.digits == "0" {
            return Some(0);
        }
        if self.digits.len() + zeros > 38 {
            return None;
        }
        let value: i128 = format!("{}{}", self.digits, "0".repeat(zeros)).parse().ok()?;
        Some(if self.negative { -value } else { value })
    }

    /// Arredonda para `scale` casas, com o meio para longe do zero.
    fn round(&self, scale: i32) -> Self {
        let extra = self.scale - scale;
        let Ok(extra) = usize::try_from(extra) else { return self.clone() };
        if extra == 0 {
            return self.clone();
        }
        if extra > self.digits.len() {
            return Self { negative: false, digits: "0".into(), scale: 0 };
        }
        let (kept, dropped) = self.digits.split_at(self.digits.len() - extra);
        let mut digits: Vec<u8> = format!("0{kept}").into_bytes();
        if dropped.as_bytes()[0] >= b'5' {
            for d in digits.iter_mut().rev() {
                if *d == b'9' {
                    *d = b'0';
                } else {
                    *d += 1;
                    break;
                }
            }
        }
        let sign = if self.negative { "-" } else { "" };
        let text = format!("{sign}{}e{}", String::from_utf8_lossy(&digits), -scale);
        Self::parse(&text).unwrap_or_else(|| self.clone())
    }

    /// O valor em ponto flutuante, quando ele volta ao mesmo número decimal.
    fn double(&self) -> Option<f64> {
        let sign = if self.negative { "-" } else { "" };
        let value: f64 = format!("{sign}{}e{}", self.digits, -self.scale).parse().ok()?;
        let back = value.is_finite().then(|| Self::parse(&format!("{value:e}"))).flatten()?;
        // Dezessete dígitos bastam para qualquer `f64`: um texto maior só serve quando o valor exato é o mesmo.
        (back == *self).then_some(value)
    }
}

/// O texto de cada valor, na mesma forma que `pipedeck_core::json` usa, sem as aspas. Um JSON que é só um texto vira
/// esse texto.
pub fn texts(array: &ArrayRef, field: &Field) -> Result<StringArray> {
    Ok(match array.data_type() {
        DataType::Utf8 if is_json(field) => array.as_string::<i32>().iter().map(|v| v.map(unquote)).collect(),
        DataType::Utf8 => array.as_string::<i32>().clone(),
        DataType::Binary => array.as_binary::<i32>().iter().map(|v| v.map(|b| STANDARD.encode(b))).collect(),
        DataType::Float32 => array.as_primitive::<Float32Type>().iter().map(|v| v.map(|f| format!("{f:?}"))).collect(),
        DataType::Float64 => array.as_primitive::<Float64Type>().iter().map(|v| v.map(|f| format!("{f:?}"))).collect(),
        DataType::Decimal128(..) => {
            let a = array.as_primitive::<Decimal128Type>();
            (0..a.len()).map(|i| a.is_valid(i).then(|| a.value_as_string(i))).collect()
        }
        DataType::Decimal256(..) => {
            let a = array.as_primitive::<Decimal256Type>();
            (0..a.len()).map(|i| a.is_valid(i).then(|| a.value_as_string(i))).collect()
        }
        DataType::Timestamp(TimeUnit::Microsecond, zone) => array
            .as_primitive::<TimestampMicrosecondType>()
            .iter()
            .map(|v| v.map(|v| stamp_text(v, zone.is_some())))
            .collect(),
        DataType::Time64(TimeUnit::Microsecond) => {
            array.as_primitive::<Time64MicrosecondType>().iter().map(|v| v.map(time_text)).collect()
        }
        _ => cast(array, &DataType::Utf8)?.as_string::<i32>().clone(),
    })
}

fn unquote(text: &str) -> String {
    match serde_json::from_str::<String>(text) {
        Ok(inner) => inner,
        Err(_) => text.to_owned(),
    }
}

fn stamp_text(micros: i64, zoned: bool) -> String {
    match DateTime::from_timestamp_micros(micros) {
        Some(t) if zoned => t.to_rfc3339_opts(SecondsFormat::Micros, true),
        Some(t) => t.naive_utc().format("%Y-%m-%dT%H:%M:%S%.6f").to_string(),
        None => micros.to_string(),
    }
}

fn time_text(micros: i64) -> String {
    let seconds = u32::try_from(micros.div_euclid(1_000_000)).ok();
    let nanos = u32::try_from(micros.rem_euclid(1_000_000) * 1000).ok();
    match seconds.zip(nanos).and_then(|(s, n)| NaiveTime::from_num_seconds_from_midnight_opt(s, n)) {
        Some(t) => t.format("%H:%M:%S%.6f").to_string(),
        None => micros.to_string(),
    }
}

/// Converte uma coluna. `round` arredonda para as casas do decimal pedido, para o resultado de uma conta.
pub fn convert(array: &ArrayRef, field: &Field, to: Kind, round: bool) -> Result<(ArrayRef, Failures)> {
    let target = to.field_from(field.name(), array.data_type());
    let same_logic = field.metadata().get(LOGICAL_TYPE) == target.metadata().get(LOGICAL_TYPE);
    if array.data_type() == target.data_type() && same_logic {
        return Ok((array.clone(), Vec::new()));
    }
    if array.null_count() == array.len() {
        return Ok((arrow::array::new_null_array(target.data_type(), array.len()), Vec::new()));
    }
    // Uma data e hora sem fuso continua sem fuso: inventar um mudaria o instante.
    if matches!((array.data_type(), to), (DataType::Timestamp(TimeUnit::Microsecond, _), Kind::Timestamp(_))) {
        return Ok((array.clone(), Vec::new()));
    }
    if array.data_type().is_integer() && matches!(to, Kind::Int64 | Kind::Int32) {
        return integers(array, field.name(), to);
    }
    let mut cx = Failing { name: field.name(), to, failures: Vec::new() };
    let out: ArrayRef = match to {
        Kind::Text => Arc::new(texts(array, field)?),
        Kind::Json => Arc::new(jsons(array, field, &mut cx)?),
        Kind::Boolean => {
            let values = texts(array, field)?;
            Arc::new(BooleanArray::from(cx.each(&values, |v| boolean(v).ok_or(None))))
        }
        Kind::Int32 | Kind::Int64 => {
            let values = texts(array, field)?;
            let whole = |v: &str| {
                let n = Number::parse(v).ok_or(None)?;
                if n.scale > 0 {
                    return Err(Some("tem casas decimais, e o tipo pedido é inteiro"));
                }
                n.scaled(0).and_then(|n| i64::try_from(n).ok()).ok_or(Some("não cabe no tipo pedido"))
            };
            let values = cx.each(&values, whole);
            if to == Kind::Int64 {
                Arc::new(Int64Array::from(values))
            } else {
                let narrow = |(i, v): (usize, Option<i64>)| {
                    let small = v.and_then(|v| i32::try_from(v).ok());
                    if v.is_some() && small.is_none() {
                        cx.fail(i, Some("não cabe no tipo pedido"));
                    }
                    small
                };
                Arc::new(Int32Array::from(values.into_iter().enumerate().map(narrow).collect::<Vec<_>>()))
            }
        }
        Kind::Double => match array.data_type() {
            DataType::Float32 => cast(array, &DataType::Float64)?,
            _ => {
                let values = texts(array, field)?;
                let double = |v: &str| {
                    Number::parse(v).ok_or(None)?.double().ok_or(Some("perde casas em um número com ponto flutuante"))
                };
                Arc::new(Float64Array::from(cx.each(&values, double)))
            }
        },
        Kind::Decimal(scale) => {
            let values = texts(array, field)?;
            let decimal = |v: &str| {
                let n = Number::parse(v).ok_or(None)?;
                let n = if round { n.round(i32::from(scale)) } else { n };
                if n.scale > i32::from(scale) {
                    return Err(Some("tem mais casas do que o tipo pedido guarda"));
                }
                n.scaled(i32::from(scale)).ok_or(Some("não cabe no tipo pedido"))
            };
            let values = Decimal128Array::from(cx.each(&values, decimal));
            Arc::new(values.with_precision_and_scale(38, scale.cast_signed())?)
        }
        Kind::Timestamp(unit) => {
            Arc::new(TimestampMicrosecondArray::from(instants(array, field, unit, &mut cx)?).with_timezone("UTC"))
        }
        Kind::Date(unit) => {
            let days = instants(array, field, unit, &mut cx)?.into_iter();
            let days = days.map(|v| v.and_then(|v| i32::try_from(v.div_euclid(86_400_000_000)).ok()));
            Arc::new(Date32Array::from(days.collect::<Vec<_>>()))
        }
    };
    let failures = cx.failures;
    Ok((out, failures))
}

struct Failing<'a> {
    name: &'a str,
    to: Kind,
    failures: Failures,
}

impl Failing<'_> {
    fn fail(&mut self, row: usize, why: Option<&str>) {
        let reason = match why {
            Some(why) => format!("O valor da coluna {} {why}.", self.name),
            None => format!("O valor da coluna {} não é {}.", self.name, self.to.expected()),
        };
        self.failures.push((row, reason));
    }

    fn each<T>(&mut self, values: &StringArray, f: impl Fn(&str) -> Result<T, Option<&'static str>>) -> Vec<Option<T>> {
        let mut out = Vec::with_capacity(values.len());
        for (i, value) in values.iter().enumerate() {
            out.push(match value.map(&f) {
                None => None,
                Some(Ok(v)) => Some(v),
                Some(Err(why)) => {
                    self.fail(i, why);
                    None
                }
            });
        }
        out
    }
}

/// O caminho rápido entre inteiros.
fn integers(array: &ArrayRef, name: &str, to: Kind) -> Result<(ArrayRef, Failures)> {
    let out = cast(array, to.field(name).data_type())?; // o que não cabe vira nulo
    let mut cx = Failing { name, to, failures: Vec::new() };
    if out.null_count() != array.null_count() {
        for i in (0..array.len()).filter(|i| array.is_valid(*i) && out.is_null(*i)) {
            cx.fail(i, Some("não cabe no tipo pedido"));
        }
    }
    Ok((out, cx.failures))
}

fn boolean(text: &str) -> Option<bool> {
    match text.trim().to_lowercase().as_str() {
        "true" | "t" | "1" | "1.0" | "sim" | "s" | "yes" | "y" | "verdadeiro" => Some(true),
        "false" | "f" | "0" | "0.0" | "não" | "nao" | "n" | "no" | "falso" => Some(false),
        _ => None,
    }
}

fn jsons(array: &ArrayRef, field: &Field, cx: &mut Failing<'_>) -> Result<StringArray> {
    if array.data_type() == &DataType::Utf8 {
        let valid = |v: &str| {
            let ok = serde_json::from_str::<serde::de::IgnoredAny>(v).is_ok();
            if ok { Ok(v.to_owned()) } else { Err(None) }
        };
        return Ok(cx.each(array.as_string::<i32>(), valid).into_iter().collect());
    }
    let values = texts(array, field)?;
    let bare = matches!(array.data_type(), DataType::Boolean) || array.data_type().is_numeric();
    Ok(values
        .iter()
        // `NaN` e infinito não existem como número em JSON.
        .map(|v| v.map(|v| if bare && !v.contains(['N', 'i']) { v.to_owned() } else { Value::from(v).to_string() }))
        .collect())
}

/// Microssegundos desde 1970, em UTC.
fn instants(array: &ArrayRef, field: &Field, unit: Unit, cx: &mut Failing<'_>) -> Result<Vec<Option<i64>>> {
    match array.data_type() {
        DataType::Date32 => {
            let days = array.as_primitive::<Date32Type>();
            Ok(days.iter().map(|d| d.map(|d| i64::from(d) * 86_400_000_000)).collect())
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            Ok(array.as_primitive::<TimestampMicrosecondType>().iter().collect())
        }
        t if t.is_integer() => {
            let (whole, failures) = integers(array, field.name(), Kind::Int64)?;
            let mut out: Vec<Option<i64>> = whole.as_primitive::<Int64Type>().iter().collect();
            for (row, _) in failures {
                cx.fail(row, None);
            }
            for (i, value) in out.iter_mut().enumerate() {
                if let Some(n) = *value {
                    *value = from_number(n, unit);
                    if value.is_none() {
                        cx.fail(i, None);
                    }
                }
            }
            Ok(out)
        }
        DataType::Boolean | DataType::Time64(_) | DataType::Binary => Err(Error::invalid(format!(
            "A coluna {} é do tipo {}, que não vira data.",
            field.name(),
            pipedeck_core::json::label(field)
        ))
        .with_fix("Escolha outra coluna ou outro tipo.")),
        _ => {
            let values = texts(array, field)?;
            let parse = |v: &str| match v.trim().parse::<i64>() {
                Ok(n) => from_number(n, unit).ok_or(None),
                Err(_) => instant(v.trim()),
            };
            Ok(cx.each(&values, parse))
        }
    }
}

/// Um número que se escreve como data, `20260131` ou `20260131093000`. Como contagem de tempo, todos cairiam em 1970.
fn looks_written(n: i64) -> bool {
    matches!(n, 19_000_101..=21_001_231 | 19_000_101_000_000..=21_001_231_235_959)
}

fn written(n: i64) -> Option<i64> {
    let (day, time) = if n < 100_000_000 { (n, 0) } else { (n / 1_000_000, n % 1_000_000) };
    let part = |n: i64| u32::try_from(n).ok();
    let date = NaiveDate::from_ymd_opt(i32::try_from(day / 10_000).ok()?, part(day / 100 % 100)?, part(day % 100)?)?;
    let time = NaiveTime::from_hms_opt(part(time / 10_000)?, part(time / 100 % 100)?, part(time % 100)?)?;
    Some(date.and_time(time).and_utc().timestamp_micros())
}

fn from_number(n: i64, unit: Unit) -> Option<i64> {
    if unit == Unit::Guess && looks_written(n) {
        // O mês 13 é um erro de digitação, e não um instante de 1970.
        return written(n);
    }
    let unit = match (unit, n.unsigned_abs()) {
        // Sem unidade, a grandeza decide: 10^11 segundos é o ano 5138, e 10^11 milissegundos é 1973.
        (Unit::Guess, 0..10_000_000_000) => Unit::Seconds,
        (Unit::Guess, 10_000_000_000..10_000_000_000_000) => Unit::Millis,
        (Unit::Guess, 10_000_000_000_000..10_000_000_000_000_000) => Unit::Micros,
        (Unit::Guess, _) => Unit::Nanos,
        (unit, _) => unit,
    };
    let micros = match unit {
        Unit::Seconds => n.checked_mul(1_000_000),
        Unit::Millis => n.checked_mul(1000),
        Unit::Micros => Some(n),
        // Menos de um microssegundo não cabe no tipo.
        Unit::Nanos | Unit::Guess => (n % 1000 == 0).then_some(n / 1000),
    };
    micros.filter(|m| DateTime::from_timestamp_micros(*m).is_some())
}

fn instant(text: &str) -> Result<i64, Option<&'static str>> {
    let fraction = text.rsplit_once('.').map_or("", |(_, f)| f);
    let end = fraction.find(|c: char| !c.is_ascii_digit()).unwrap_or(fraction.len());
    if fraction[..end].trim_end_matches('0').len() > 6 {
        return Err(Some("tem mais precisão do que um microssegundo"));
    }
    if let Ok(t) =
        DateTime::parse_from_rfc3339(text).or_else(|_| DateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f%#z"))
    {
        return Ok(t.timestamp_micros());
    }
    for format in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M", "%Y-%m-%d %H:%M"] {
        if let Ok(t) = NaiveDateTime::parse_from_str(text, format) {
            return Ok(t.and_utc().timestamp_micros());
        }
    }
    let day = NaiveDate::parse_from_str(text, "%Y-%m-%d").map_err(|_| None)?;
    Ok(day.and_time(NaiveTime::MIN).and_utc().timestamp_micros())
}

/// O tipo da convenção que guarda um tipo do DataFusion sem mudar o valor. Vazio quando não há.
pub fn conventional_type(from: &DataType) -> Option<DataType> {
    Some(match from {
        DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => DataType::Utf8,
        DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_) => DataType::Binary,
        DataType::Int8 | DataType::UInt8 => DataType::Int16,
        DataType::UInt16 => DataType::Int32,
        DataType::UInt32 => DataType::Int64,
        DataType::Float16 => DataType::Float32,
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) => DataType::Decimal128(*p, *s),
        DataType::Date64 => DataType::Date32,
        DataType::Dictionary(_, value) => conventional_type(value)?,
        DataType::Time32(_) | DataType::Time64(_) => DataType::Time64(TimeUnit::Microsecond),
        DataType::Timestamp(_, zone) => DataType::Timestamp(TimeUnit::Microsecond, zone.as_ref().map(|_| "UTC".into())),
        DataType::Boolean
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt64
        | DataType::Float32
        | DataType::Float64
        | DataType::Decimal128(..)
        | DataType::Decimal256(..)
        | DataType::Utf8
        | DataType::Binary
        | DataType::Date32 => from.clone(),
        _ => return None,
    })
}

/// Leva o resultado de uma expressão para o tipo de [`conventional_type`].
pub fn conventional(array: &ArrayRef, name: &str, target: &DataType) -> Result<(ArrayRef, Failures)> {
    let mut failures = Vec::new();
    if array.data_type() == target {
        return Ok((array.clone(), failures));
    }
    let out = cast(array, target)?;
    if matches!(
        array.data_type(),
        DataType::Timestamp(TimeUnit::Nanosecond, _) | DataType::Time64(TimeUnit::Nanosecond)
    ) {
        let back = cast(&out, array.data_type())?;
        for i in (0..array.len()).filter(|i| array.is_valid(*i)) {
            if back.slice(i, 1).as_ref() != array.slice(i, 1).as_ref() {
                failures.push((i, format!("O valor da coluna {name} tem mais precisão do que um microssegundo.")));
            }
        }
    }
    Ok((out, failures))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn from_texts(values: &[&str], to: &str) -> (Vec<Option<String>>, Failures) {
        let array: ArrayRef = Arc::new(StringArray::from(values.to_vec()));
        let kind = Kind::parse(to).expect("tipo");
        let (out, failures) = convert(&array, &Field::new("c", DataType::Utf8, true), kind, false).expect("converte");
        let texts = texts(&out, &kind.field("c")).expect("texto");
        (texts.iter().map(|v| v.map(str::to_owned)).collect(), failures)
    }

    #[test]
    fn conversao_que_perderia_valor_recusa_so_a_linha() {
        for (to, good, bad) in [
            (
                "int64",
                vec!["9007199254740993", " 7 ", "10.0", "1e3"],
                vec!["1.5", "abc", "1/3", "0x10", "99999999999999999999"],
            ),
            ("int32", vec!["2147483647"], vec!["2147483648"]),
            ("decimal(2)", vec!["10.5", "-0.01"], vec!["1.239", "1e400000000", ""]),
            ("double", vec!["0.1", "-1.5e10"], vec!["9007199254740993", "NaN"]),
            ("boolean", vec!["Sim", "0"], vec!["talvez"]),
            ("json", vec!["{\"a\":1}"], vec!["{a:1}"]),
            (
                "timestamp",
                vec!["2026-01-02T03:04:05Z", "2026-01-02 03:04:05.123456", "2026-01-02"],
                vec!["ontem", "2026-01-02T03:04:05.1234567Z"],
            ),
        ] {
            let values: Vec<&str> = good.iter().chain(&bad).copied().collect();
            let (out, failures) = from_texts(&values, to);
            let rows: Vec<usize> = failures.iter().map(|(r, _)| *r).collect();
            assert_eq!(rows, (good.len()..values.len()).collect::<Vec<_>>(), "{to}");
            assert!(out[..good.len()].iter().all(Option::is_some), "{to}");
            assert!(
                failures.iter().all(|(_, why)| bad.iter().all(|b| b.len() < 3 || !why.contains(b))),
                "{failures:?}"
            );
        }
        assert_eq!(from_texts(&["9007199254740993"], "int64").0[0].as_deref(), Some("9007199254740993"));
        assert_eq!(from_texts(&["10.5"], "decimal(2)").0[0].as_deref(), Some("10.50"));
    }

    #[test]
    fn data_em_numero_segue_a_unidade() {
        for (to, given, want) in [
            ("date", "14256000000", "1970-06-15"),
            ("date", "1782432000", "2026-06-26"),
            ("date(ms)", "3456000000", "1970-02-10"),
            ("timestamp(us)", "1500000", "1970-01-01T00:00:01.500000Z"),
            ("timestamp", "-1500", "1969-12-31T23:35:00.000000Z"),
            // Uma data sem separador não é um número de segundos: ela viraria agosto de 1970.
            ("date", "20260131", "2026-01-31"),
            ("timestamp", "19991231", "1999-12-31T00:00:00.000000Z"),
            ("date(s)", "20260131", "1970-08-23"),
            ("timestamp", "20260131093005", "2026-01-31T09:30:05.000000Z"),
        ] {
            assert_eq!(from_texts(&[given], to), (vec![Some(want.to_owned())], vec![]), "{to}");
        }
        for bad in ["20261331", "20260230", "20260131250000"] {
            let (out, failures) = from_texts(&[bad], "timestamp");
            assert_eq!((out, failures.len()), (vec![None], 1), "{bad}");
        }
    }

    #[test]
    fn conta_arredonda_para_as_casas_do_tipo() {
        let array: ArrayRef = Arc::new(Float64Array::from(vec![10.200_000_000_000_001, 0.005, -9.999, 1e-9]));
        let field = Field::new("c", DataType::Float64, true);
        let (out, failures) = convert(&array, &field, Kind::Decimal(2), true).expect("converte");
        assert_eq!(failures, vec![]);
        assert_eq!(out.as_primitive::<Decimal128Type>().values().as_ref(), &[1020, 1, -1000, 0]);
        let (_, failures) = convert(&array, &field, Kind::Decimal(2), false).expect("converte");
        assert_eq!(failures.len(), 4);
    }

    #[test]
    fn inteiro_grande_nao_vira_ponto_flutuante() {
        let array: ArrayRef = Arc::new(Int64Array::from(vec![1 << 53, (1 << 53) + 1]));
        let (_, failures) =
            convert(&array, &Field::new("c", DataType::Int64, true), Kind::Double, false).expect("converte");
        assert_eq!(failures.iter().map(|(r, _)| *r).collect::<Vec<_>>(), vec![1]);
    }
}
