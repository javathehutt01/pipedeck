//! A linha como o binlog manda: um mapa de nulos e os valores na forma do disco.

use std::borrow::Cow;

use pipedeck_core::{Error, Result};

use crate::{
    charset::Charset,
    json,
    types::Kind,
    values::{Cell, Misfit},
};

/// Um dia em microssegundos.
pub const DAY: i64 = 86_400_000_000;

/// Como uma coluna viaja: o tipo do protocolo e os dois bytes que completam o tipo.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Wire {
    pub code: u8,
    pub meta: [u8; 2],
}

pub const TINY: u8 = 1;
pub const SHORT: u8 = 2;
pub const LONG: u8 = 3;
pub const FLOAT: u8 = 4;
pub const DOUBLE: u8 = 5;
pub const LONGLONG: u8 = 8;
pub const INT24: u8 = 9;
pub const DATE: u8 = 10;
pub const YEAR: u8 = 13;
pub const VARCHAR: u8 = 15;
pub const BIT: u8 = 16;
pub const TIMESTAMP2: u8 = 17;
pub const DATETIME2: u8 = 18;
pub const TIME2: u8 = 19;
pub const VECTOR: u8 = 242;
pub const JSON: u8 = 245;
pub const DECIMAL: u8 = 246;
pub const ENUM: u8 = 247;
pub const SET: u8 = 248;
pub const BLOB: u8 = 252;
pub const STRING: u8 = 254;
pub const GEOMETRY: u8 = 255;

impl Wire {
    /// `CHAR`, `ENUM` e `SET` chegam com o mesmo número, e o tipo de verdade vem no complemento.
    pub fn new(code: u8, meta: &[u8]) -> Self {
        let meta = [meta.first().copied().unwrap_or(0), meta.get(1).copied().unwrap_or(0)];
        let code = if code == STRING && matches!(meta[0], ENUM | SET) { meta[0] } else { code };
        Self { code, meta }
    }

    /// Informa se um valor desta forma pode ser de uma coluna deste tipo.
    pub fn fits(self, kind: &Kind) -> bool {
        match kind {
            Kind::Bool | Kind::TinyInt(_) => self.code == TINY,
            Kind::SmallInt(_) => self.code == SHORT,
            Kind::MediumInt(_) => self.code == INT24,
            Kind::Int(_) => self.code == LONG,
            Kind::BigInt(_) => self.code == LONGLONG,
            Kind::Float => self.code == FLOAT,
            Kind::Double => self.code == DOUBLE,
            Kind::Decimal { precision, scale } => self.code == DECIMAL && self.meta == [*precision, *scale],
            Kind::Date => self.code == DATE,
            Kind::DateTime => self.code == DATETIME2,
            Kind::Timestamp => self.code == TIMESTAMP2,
            Kind::Time | Kind::TimeText => self.code == TIME2,
            Kind::Year => self.code == YEAR,
            Kind::Text => matches!(self.code, VARCHAR | STRING | BLOB),
            Kind::Binary(0) => matches!(self.code, VARCHAR | BLOB) || (self.code == STRING && self.length() == 0),
            Kind::Binary(size) => self.code == STRING && self.length() == *size,
            Kind::Enum(_) => self.code == ENUM,
            Kind::Set(_) => self.code == SET,
            Kind::Bit(bits) => self.code == BIT && self.meta[1] * 8 + self.meta[0] == *bits,
            Kind::Json => self.code == JSON,
            Kind::Geometry => self.code == GEOMETRY,
            Kind::Vector => self.code == VECTOR,
        }
    }

    /// O maior tamanho de um `CHAR` ou `BINARY`, em bytes. Dois bits do tamanho moram no byte do tipo, trocados.
    pub fn length(self) -> usize {
        usize::from(self.meta[1]) | (usize::from(!self.meta[0] & 0x30) << 4)
    }

    /// Bytes do tamanho na frente e bytes do valor. `None`: o tipo não é conhecido, ou a linha acabou.
    fn size(self, from: &[u8]) -> Option<(usize, usize)> {
        let prefixed = |bytes: usize| {
            let size = from.get(..bytes)?.iter().rev().fold(0_u64, |v, b| v << 8 | u64::from(*b));
            Some((bytes, usize::try_from(size).ok()?))
        };
        let fraction = usize::from(self.meta[0]).div_ceil(2);
        Some(match self.code {
            TINY | YEAR => (0, 1),
            SHORT => (0, 2),
            INT24 | DATE => (0, 3),
            LONG | FLOAT => (0, 4),
            LONGLONG | DOUBLE => (0, 8),
            TIMESTAMP2 => (0, 4 + fraction),
            DATETIME2 => (0, 5 + fraction),
            TIME2 => (0, 3 + fraction),
            DECIMAL => (0, decimal_size(self.meta[0], self.meta[1])?),
            ENUM | SET => (0, usize::from(self.meta[1])),
            BIT => (0, usize::from(self.meta[1]) + usize::from(self.meta[0] > 0)),
            VARCHAR => return prefixed(if u16::from_le_bytes(self.meta) > 255 { 2 } else { 1 }),
            STRING => return prefixed(if self.length() > 255 { 2 } else { 1 }),
            BLOB | JSON | GEOMETRY | VECTOR if (1..=4).contains(&self.meta[0]) => return prefixed(self.meta[0].into()),
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Raw<'a> {
    Null,
    Value(&'a [u8]),
    /// Só o que mudou em um JSON.
    Patch(&'a [u8]),
}

fn odd() -> Error {
    Error::internal("uma linha do binlog chegou com outra forma")
}

/// Separa os valores da próxima linha e avança `from`. `patches`: a linha pode ter alterações parciais de JSON.
pub fn split<'a>(from: &mut &'a [u8], columns: &[Wire], patches: bool) -> Result<Vec<Raw<'a>>> {
    let mut partial: &[u8] = &[];
    if patches {
        // As opções da linha cabem em um byte. O bit 1 diz que vem o mapa das alterações parciais.
        let (options, rest) = from.split_first().ok_or_else(odd)?;
        *from = rest;
        if options & 1 == 1 {
            let documents = columns.iter().filter(|c| c.code == JSON).count();
            (partial, *from) = from.split_at_checked(documents.div_ceil(8)).ok_or_else(odd)?;
        } else if *options != 0 {
            return Err(odd());
        }
    }
    let (nulls, rest) = from.split_at_checked(columns.len().div_ceil(8)).ok_or_else(odd)?;
    *from = rest;
    let bit = |map: &[u8], at: usize| map.get(at / 8).is_some_and(|b| b >> (at % 8) & 1 == 1);
    let mut document = 0;
    let mut out = Vec::with_capacity(columns.len());
    for (at, column) in columns.iter().enumerate() {
        let patch = column.code == JSON && {
            document += 1;
            bit(partial, document - 1)
        };
        if bit(nulls, at) {
            out.push(Raw::Null);
            continue;
        }
        let (skip, size) = column.size(from).ok_or_else(odd)?;
        let (value, rest) = from[skip..].split_at_checked(size).ok_or_else(odd)?;
        *from = rest;
        out.push(if patch { Raw::Patch(value) } else { Raw::Value(value) });
    }
    Ok(out)
}

fn big(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0, |v, b| v << 8 | u64::from(*b))
}

fn small(bytes: &[u8]) -> u64 {
    bytes.iter().rev().fold(0, |v, b| v << 8 | u64::from(*b))
}

/// O valor de uma coluna. `before` é o valor antigo, sobre o qual uma alteração parcial se aplica.
pub fn cell<'a>(
    raw: Raw<'a>,
    before: Option<Raw<'_>>,
    wire: Wire,
    kind: &Kind,
    charset: &Charset,
) -> Result<Cell<'a>, Misfit> {
    let value = match raw {
        Raw::Null => return Ok(Cell::Null),
        Raw::Patch(changes) => {
            let Some(Raw::Value(old)) = before else { return Err(Misfit::new("", BROKEN_JSON)) };
            let text = json::patched(old, changes).map_err(|_| Misfit::new("", BROKEN_JSON))?;
            return Ok(Cell::Bytes(Cow::Owned(text.into_bytes())));
        }
        Raw::Value(value) => value,
    };
    let signed = |unsigned: bool| {
        let shift = 64 - value.len() * 8;
        if unsigned { Cell::UInt(small(value)) } else { Cell::Int((small(value) << shift).cast_signed() >> shift) }
    };
    // Os segundos quebrados vêm em um a três bytes, em centésimos, décimos de milésimo ou milionésimos.
    let fraction = |bytes: &[u8]| big(bytes).cast_signed() * [1_000_000, 10_000, 100, 1][bytes.len().min(3)];
    Ok(match wire.code {
        TINY | SHORT | INT24 | LONG | LONGLONG => signed(matches!(
            kind,
            Kind::TinyInt(true) | Kind::SmallInt(true) | Kind::MediumInt(true) | Kind::Int(true) | Kind::BigInt(true)
        )),
        FLOAT => Cell::Float(f32::from_bits(small(value) as u32)),
        DOUBLE => Cell::Double(f64::from_bits(small(value))),
        YEAR => Cell::Int(if value[0] == 0 { 0 } else { 1900 + i64::from(value[0]) }),
        DATE => {
            let v = small(value) as u32;
            Cell::Moment { year: (v >> 9) as u16, month: (v >> 5 & 15) as u8, day: (v & 31) as u8, micros: 0 }
        }
        DATETIME2 => {
            let (whole, rest) = value.split_at(5);
            let whole = big(whole).wrapping_sub(0x80_0000_0000);
            moment(whole, fraction(rest))
        }
        TIMESTAMP2 => {
            let (seconds, rest) = value.split_at(4);
            match (big(seconds).cast_signed(), fraction(rest)) {
                // O servidor guarda `0000-00-00` como o segundo zero, que não é um `TIMESTAMP` válido.
                (0, _) => Cell::Moment { year: 0, month: 0, day: 0, micros: 0 },
                (seconds, micros) => Cell::Instant(seconds * 1_000_000 + micros),
            }
        }
        TIME2 => {
            // Um tempo negativo é o complemento do número inteiro, com a parte quebrada junto.
            let bits = value.len() * 8;
            let packed = big(value).cast_signed() - (1 << (bits - 1));
            let shift = bits - 24;
            let (whole, rest) = (packed.unsigned_abs() >> shift, packed.unsigned_abs() & ((1 << shift) - 1));
            let micros = clock(whole) + rest.cast_signed() * [1_000_000, 10_000, 100, 1][(shift / 8).min(3)];
            Cell::Span(if packed < 0 { -micros } else { micros })
        }
        DECIMAL => {
            let text = decimal_text(value, wire.meta[0], wire.meta[1])
                .ok_or(Misfit::new("", "o decimal não está na forma do MySQL"))?;
            Cell::Bytes(Cow::Owned(text.into_bytes()))
        }
        ENUM | SET => Cell::UInt(small(value)),
        BIT => Cell::UInt(big(value)),
        JSON => Cell::Bytes(Cow::Owned(json::text(value).map_err(|_| Misfit::new("", BROKEN_JSON))?.into_bytes())),
        _ => match kind {
            Kind::Text => Cell::Bytes(
                charset
                    .decode(value)
                    .ok_or_else(|| Misfit::new(String::from_utf8_lossy(value), crate::charset::NOT_LETTERS))?,
            ),
            Kind::Binary(size) if value.len() < *size => {
                let mut whole = value.to_vec();
                whole.resize(*size, 0);
                Cell::Bytes(Cow::Owned(whole))
            }
            _ => Cell::Bytes(Cow::Borrowed(value)),
        },
    })
}

const BROKEN_JSON: &str = "o JSON não está na forma que o Pipedeck lê";

/// Hora, minuto e segundo em 10, 6 e 6 bits.
fn clock(packed: u64) -> i64 {
    let part = |shift: u32, mask: u64| (packed >> shift & mask).cast_signed();
    (part(12, 0x3ff) * 3600 + part(6, 63) * 60 + part(0, 63)) * 1_000_000
}

/// Ano, mês e dia em cima de 17 bits de hora.
fn moment(packed: u64, micros: i64) -> Cell<'static> {
    let (days, time) = (packed >> 17, packed & 0x1_ffff);
    let months = days >> 5;
    Cell::Moment {
        year: (months / 13) as u16,
        month: (months % 13) as u8,
        day: (days & 31) as u8,
        micros: clock(time) + micros,
    }
}

/// Uma data dentro de um JSON, com seis casas.
pub fn packed_date(packed: i64) -> String {
    let packed = packed.unsigned_abs();
    match moment(packed >> 24, (packed & 0xff_ffff).cast_signed()) {
        Cell::Moment { year, month, day, micros } => {
            format!("{year:04}-{month:02}-{day:02} {}", span_text(micros, true))
        }
        _ => String::new(),
    }
}

pub fn packed_time(packed: i64) -> String {
    let (sign, packed) = (packed.signum(), packed.unsigned_abs());
    span_text(sign * (clock(packed >> 24) + (packed & 0xff_ffff).cast_signed()), true)
}

/// `-838:59:59.000001`. Sem `full`, uma hora redonda sai sem casas.
pub fn span_text(micros: i64, full: bool) -> String {
    let (sign, micros) = (if micros < 0 { "-" } else { "" }, micros.unsigned_abs());
    let (seconds, rest) = (micros / 1_000_000, micros % 1_000_000);
    let mut text = format!("{sign}{:02}:{:02}:{:02}", seconds / 3600, seconds / 60 % 60, seconds % 60);
    if full || rest != 0 {
        text.push_str(&format!(".{rest:06}"));
    }
    text
}

/// Nove dígitos em quatro bytes. O que sobra em cada lado usa menos.
const DIGIT_BYTES: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];

fn decimal_size(precision: u8, scale: u8) -> Option<usize> {
    let whole = usize::from(precision.checked_sub(scale)?);
    let side = |digits: usize| digits / 9 * 4 + DIGIT_BYTES[digits % 9];
    Some(side(whole) + side(scale.into()))
}

/// Um decimal do disco como texto, com todas as casas da coluna.
pub fn decimal_text(raw: &[u8], precision: u8, scale: u8) -> Option<String> {
    let mut raw = raw.get(..decimal_size(precision, scale)?)?.to_vec();
    // O bit de cima diz o sinal, trocado. Um número negativo tem todos os bits trocados.
    let negative = raw.first()? & 0x80 == 0;
    raw[0] ^= 0x80;
    if negative {
        raw.iter_mut().for_each(|b| *b = !*b);
    }
    let whole = usize::from(precision - scale);
    let mut from = raw.as_slice();
    let mut take = |digits: usize| -> Option<String> {
        let (group, rest) = from.split_at_checked(DIGIT_BYTES[digits])?;
        from = rest;
        let text = format!("{:0digits$}", big(group));
        (text.len() == digits).then_some(text)
    };
    let mut digits = String::with_capacity(usize::from(precision) + 3);
    if whole % 9 > 0 {
        digits.push_str(&take(whole % 9)?);
    }
    for _ in 0..whole / 9 {
        digits.push_str(&take(9)?);
    }
    let shown = digits.trim_start_matches('0');
    let mut out = String::from(if negative { "-" } else { "" });
    out.push_str(if shown.is_empty() { "0" } else { shown });
    if scale > 0 {
        out.push('.');
        for _ in 0..scale / 9 {
            out.push_str(&take(9)?);
        }
        if scale % 9 > 0 {
            out.push_str(&take(usize::from(scale % 9))?);
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(code: u8, meta: [u8; 2], kind: &Kind, raw: &[u8]) -> Cell<'static> {
        let wire = Wire::new(code, &meta);
        let row = [&[0_u8][..], raw].concat();
        let mut from = row.as_slice();
        let parts = split(&mut from, &[wire], false).expect("linha");
        assert!(from.is_empty(), "sobrou {from:?}");
        match cell(parts[0], None, wire, kind, &Charset::Utf8).expect("valor") {
            Cell::Bytes(b) => Cell::Bytes(Cow::Owned(b.into_owned())),
            Cell::Null => Cell::Null,
            Cell::Int(v) => Cell::Int(v),
            Cell::UInt(v) => Cell::UInt(v),
            Cell::Float(v) => Cell::Float(v),
            Cell::Double(v) => Cell::Double(v),
            Cell::Moment { year, month, day, micros } => Cell::Moment { year, month, day, micros },
            Cell::Instant(v) => Cell::Instant(v),
            Cell::Span(v) => Cell::Span(v),
        }
    }

    #[test]
    fn inteiro_respeita_o_sinal_da_coluna() {
        assert_eq!(read(TINY, [0, 0], &Kind::TinyInt(false), &[0xff]), Cell::Int(-1));
        assert_eq!(read(TINY, [0, 0], &Kind::TinyInt(true), &[0xff]), Cell::UInt(255));
        assert_eq!(read(INT24, [0, 0], &Kind::MediumInt(false), &[0, 0, 0x80]), Cell::Int(-8_388_608));
        assert_eq!(read(LONGLONG, [0, 0], &Kind::BigInt(true), &[0xff; 8]), Cell::UInt(u64::MAX));
        assert_eq!(read(YEAR, [0, 0], &Kind::Year, &[0]), Cell::Int(0));
        assert_eq!(read(YEAR, [0, 0], &Kind::Year, &[124]), Cell::Int(2024));
    }

    #[test]
    fn decimal_do_disco_vira_texto() {
        // O exemplo do manual do MySQL: 1234567890.1234 em DECIMAL(14,4).
        let raw = [0x81, 0x0d, 0xfb, 0x38, 0xd2, 0x04, 0xd2];
        assert_eq!(decimal_text(&raw, 14, 4).expect("decimal"), "1234567890.1234");
        let negative: Vec<u8> = raw.iter().map(|b| !b).collect();
        assert_eq!(decimal_text(&negative, 14, 4).expect("decimal"), "-1234567890.1234");
        assert_eq!(decimal_text(&[0x80, 0x00], 3, 2).expect("decimal"), "0.00");
        assert_eq!(decimal_text(&[0x80], 14, 4), None);
    }

    #[test]
    fn tempo_negativo_com_casas() {
        // -00:00:00.01 em TIME(2), do comentário do código do servidor.
        assert_eq!(read(TIME2, [2, 0], &Kind::Time, &[0x7f, 0xff, 0xff, 0xff]), Cell::Span(-10_000));
        assert_eq!(read(TIME2, [2, 0], &Kind::Time, &[0x7f, 0xff, 0xff, 0x00]), Cell::Span(-1_000_000));
        assert_eq!(read(TIME2, [0, 0], &Kind::Time, &[0x80, 0x00, 0x01]), Cell::Span(1_000_000));
        assert_eq!(span_text(-3_020_399_000_000, false), "-838:59:59");
        assert_eq!(span_text(1, false), "00:00:00.000001");
    }

    #[test]
    fn data_e_instante() {
        // 2024-02-29 12:34:56 em DATETIME.
        let packed: u64 = 0x80_0000_0000 + (((2024 * 13 + 2) << 5 | 29) << 17 | 12 << 12 | 34 << 6 | 56);
        let micros = ((12 * 60 + 34) * 60 + 56) * 1_000_000;
        assert_eq!(
            read(DATETIME2, [0, 0], &Kind::DateTime, &packed.to_be_bytes()[3..]),
            Cell::Moment { year: 2024, month: 2, day: 29, micros }
        );
        assert_eq!(read(TIMESTAMP2, [3, 0], &Kind::Timestamp, &[0, 0, 0, 1, 0, 50]), Cell::Instant(1_005_000));
        assert_eq!(
            read(TIMESTAMP2, [0, 0], &Kind::Timestamp, &[0; 4]),
            Cell::Moment { year: 0, month: 0, day: 0, micros: 0 }
        );
        assert_eq!(read(DATE, [0, 0], &Kind::Date, &[0, 0, 0]), Cell::Moment { year: 0, month: 0, day: 0, micros: 0 });
    }

    #[test]
    fn binario_de_tamanho_fixo_recupera_os_zeros() {
        assert_eq!(read(STRING, [STRING, 4], &Kind::Binary(4), &[2, 1, 2]), Cell::Bytes(Cow::Owned(vec![1, 2, 0, 0])));
        // CHAR de 1020 bytes: dois bits do tamanho vêm no byte do tipo.
        let wire = Wire::new(STRING, &[0xce, 0xfc]);
        assert_eq!(wire.length(), 1020);
        assert_eq!(read(STRING, [0xce, 0xfc], &Kind::Text, &[1, 0, b'a']), Cell::Bytes(Cow::Owned(b"a".to_vec())));
        assert_eq!(read(BIT, [2, 1], &Kind::Bit(10), &[3, 0xff]), Cell::UInt(1023));
    }

    #[test]
    fn linha_cortada_e_erro() {
        let columns = [Wire::new(LONG, &[]), Wire::new(VARCHAR, &[10, 0])];
        let row = [0, 1, 0, 0, 0, 2, b'a', b'b'];
        for end in 0..row.len() {
            assert!(split(&mut &row[..end], &columns, false).is_err(), "{end}");
        }
        let nulls = [0b10, 1, 0, 0, 0];
        assert_eq!(split(&mut &nulls[..], &columns, false).expect("linha")[1], Raw::Null);
    }
}
