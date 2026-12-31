//! Datas do Postgres: do texto dele para números e de volta, com `BC` e `infinity`.

pub const DAY: i64 = 86_400_000_000;
/// Dias entre 1970 e 2000.
pub const DAYS_2000: i32 = 10_957;
/// Os limites que o `chrono` mostra. Fora deles, um valor não teria como aparecer na tela nem em JSON.
const MIN_MICROS: i64 = -8_334_601_228_800_000_000;
const MAX_MICROS: i64 = 8_210_266_876_799_999_999;

/// Dias desde 1970 no calendário gregoriano. O ano 0 é 1 a.C.
pub fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719_468
}

pub fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(month <= 2), month, doy - (153 * mp + 2) / 5 + 1)
}

fn number(text: &str) -> Option<i64> {
    (!text.is_empty() && text.bytes().all(|b| b.is_ascii_digit())).then(|| text.parse().ok())?
}

fn split_era(text: &str) -> (&str, bool) {
    text.strip_suffix(" BC").map_or((text, false), |t| (t, true))
}

fn civil(text: &str, before_christ: bool) -> Option<i64> {
    let mut parts = text.split('-');
    let (year, month, day) = (number(parts.next()?)?, number(parts.next()?)?, number(parts.next()?)?);
    let valid = parts.next().is_none() && (1..=12).contains(&month) && (1..=31).contains(&day);
    valid.then(|| days_from_civil(if before_christ { 1 - year } else { year }, month, day))
}

/// `2024-02-29` ou `0044-03-15 BC`, em dias desde 1970.
pub fn parse_date(text: &str) -> Option<i32> {
    let (text, bc) = split_era(text);
    i32::try_from(civil(text, bc)?).ok()
}

/// `23:59:59.999999`, em microssegundos.
pub fn parse_time(text: &str) -> Option<i64> {
    let (clock, fraction) = text.split_once('.').unwrap_or((text, ""));
    let mut parts = clock.split(':');
    let (h, m, s) = (number(parts.next()?)?, number(parts.next()?)?, number(parts.next()?)?);
    if parts.next().is_some() || fraction.len() > 6 || h > 24 || m > 59 || s > 60 {
        return None;
    }
    let micros = if fraction.is_empty() { 0 } else { number(fraction)? * 10_i64.pow(6 - fraction.len() as u32) };
    Some((h * 3600 + m * 60 + s) * 1_000_000 + micros)
}

/// `2024-02-29 12:00:00.5` ou `2024-02-29 12:00:00+00`, em microssegundos desde 1970.
pub fn parse_timestamp(text: &str, zoned: bool) -> Option<i64> {
    let (text, bc) = split_era(text);
    let (date, clock) = text.split_once(' ')?;
    let (clock, offset) = match clock.find(['+', '-']) {
        Some(at) if zoned => (&clock[..at], parse_offset(&clock[at..])?),
        None if !zoned => (clock, 0),
        _ => return None,
    };
    civil(date, bc)?.checked_mul(DAY)?.checked_add(parse_time(clock)?)?.checked_sub(offset)
}

fn parse_offset(text: &str) -> Option<i64> {
    let sign = if text.starts_with('-') { -1 } else { 1 };
    let mut seconds = 0;
    for (part, unit) in text[1..].split(':').zip([3600, 60, 1]) {
        seconds += number(part)? * unit;
    }
    Some(sign * seconds * 1_000_000)
}

pub fn date_text(days: i32) -> String {
    let (year, month, day) = civil_from_days(i64::from(days));
    let era = if year <= 0 { " BC" } else { "" };
    format!("{:04}-{month:02}-{day:02}{era}", if year <= 0 { 1 - year } else { year })
}

pub fn time_text(micros: i64) -> String {
    let seconds = micros / 1_000_000;
    format!("{:02}:{:02}:{:02}.{:06}", seconds / 3600, seconds / 60 % 60, seconds % 60, micros % 1_000_000)
}

/// A forma que o Postgres lê de volta, sem perder um microssegundo.
pub fn timestamp_text(micros: i64, zoned: bool) -> String {
    let days = date_text(i32::try_from(micros.div_euclid(DAY)).unwrap_or(i32::MAX));
    let (days, era) = days.strip_suffix(" BC").map_or((days.as_str(), ""), |d| (d, " BC"));
    format!("{days} {}{}{era}", time_text(micros.rem_euclid(DAY)), if zoned { "+00" } else { "" })
}

/// Informa se o Arrow e o JSON mostram este instante.
pub fn shown(micros: i64) -> bool {
    (MIN_MICROS..=MAX_MICROS).contains(&micros)
}

#[cfg(test)]
mod tests {
    use chrono::DateTime;

    use super::*;

    #[test]
    fn data_vai_e_volta() {
        for (text, days) in [
            ("1970-01-01", 0),
            ("2000-01-01", DAYS_2000),
            ("2024-02-29", 19_782),
            ("1969-12-31", -1),
            ("0001-01-01", -719_162),
            ("0001-12-31 BC", -719_163),
        ] {
            assert_eq!(parse_date(text), Some(days), "{text}");
            assert_eq!(date_text(days), text);
        }
        for days in (-3_000_000..3_000_000).step_by(997) {
            assert_eq!(parse_date(&date_text(days)), Some(days));
        }
        assert_eq!(parse_date("infinity"), None);
    }

    #[test]
    fn instante_vai_e_volta() {
        assert_eq!(parse_timestamp("1970-01-01 00:00:00.5", false), Some(500_000));
        assert_eq!(parse_timestamp("1970-01-01 03:00:00+03", true), Some(0));
        assert_eq!(parse_timestamp("1970-01-01 00:00:00", true), None);
        for micros in [0, -1, 1_798_677_542_448_123, -99_999_999_999_999_999] {
            for zoned in [false, true] {
                assert_eq!(parse_timestamp(&timestamp_text(micros, zoned), zoned), Some(micros));
            }
        }
        assert_eq!(parse_time("24:00:00"), Some(DAY));
    }

    #[test]
    fn limites_sao_os_do_chrono() {
        assert!(DateTime::from_timestamp_micros(MIN_MICROS).is_some());
        assert!(DateTime::from_timestamp_micros(MAX_MICROS).is_some());
        assert!(DateTime::from_timestamp_micros(MIN_MICROS - DAY).is_none());
        assert!(DateTime::from_timestamp_micros(MAX_MICROS + DAY).is_none());
    }
}
