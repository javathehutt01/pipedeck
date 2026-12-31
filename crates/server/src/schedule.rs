//! Os horários das cargas em `batch`: cron de cinco campos, com fuso.
//!
//! O horário é o do relógio da pessoa. "Todo dia às 2h" continua às 2h depois do horário de verão. Uma hora que some
//! roda logo depois do salto, e uma hora que se repete roda uma vez só.

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use croner::{
    Cron,
    parser::{CronParser, FixedTimeRule, Seconds, Year},
};
use pipedeck_core::{Error, Result, api::SchedulePreview, model::PipelineSpec, model::SyncMode};

/// O menor intervalo entre duas cargas, em minutos. Para menos que isso existe o modo contínuo.
pub const MIN_GAP_MINUTES: i64 = 5;

struct Field {
    label: &'static str,
    min: u32,
    max: u32,
    names: &'static [&'static str],
}

const FIELDS: [Field; 5] = [
    Field { label: "minuto", min: 0, max: 59, names: &[] },
    Field { label: "hora", min: 0, max: 23, names: &[] },
    Field { label: "dia do mês", min: 1, max: 31, names: &[] },
    Field {
        label: "mês",
        min: 1,
        max: 12,
        names: &["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"],
    },
    Field { label: "dia da semana", min: 0, max: 7, names: &["sun", "mon", "tue", "wed", "thu", "fri", "sat"] },
];

const MONTHS: [&str; 12] = [
    "janeiro",
    "fevereiro",
    "março",
    "abril",
    "maio",
    "junho",
    "julho",
    "agosto",
    "setembro",
    "outubro",
    "novembro",
    "dezembro",
];
const WEEKDAYS: [&str; 7] = ["domingo", "segunda", "terça", "quarta", "quinta", "sexta", "sábado"];

#[derive(Debug, Clone)]
pub struct Schedule {
    /// Os valores aceitos de cada campo. `None`: qualquer um.
    fields: [Option<Vec<u32>>; 5],
    /// `*/6` na hora ou no minuto, para a frase ficar curta.
    steps: [Option<u32>; 2],
    cron: Cron,
    zone: Tz,
}

impl Schedule {
    pub fn parse(expression: &str, timezone: Option<&str>) -> Result<Self> {
        let zone = match timezone.map(str::trim).filter(|z| !z.is_empty()) {
            None => Tz::UTC,
            Some(name) => name.parse().map_err(|_| {
                Error::invalid("Este fuso horário não existe.").with_fix("Use um nome como America/Sao_Paulo.")
            })?,
        };
        let expression = match expression.trim().to_ascii_lowercase().as_str() {
            "@hourly" => "0 * * * *".to_owned(),
            "@daily" | "@midnight" => "0 0 * * *".to_owned(),
            "@weekly" => "0 0 * * 0".to_owned(),
            "@monthly" => "0 0 1 * *".to_owned(),
            other => other.to_owned(),
        };
        let parts: Vec<&str> = expression.split_whitespace().collect();
        let parts: [&str; 5] = parts.try_into().map_err(|_| {
            Error::invalid("O agendamento precisa de cinco campos.")
                .with_fix("Escreva minuto, hora, dia do mês, mês e dia da semana, como 0 2 * * *.")
        })?;
        let mut fields: [Option<Vec<u32>>; 5] = Default::default();
        for ((slot, field), text) in fields.iter_mut().zip(&FIELDS).zip(parts) {
            *slot = field.parse(text)?;
        }
        if let Some(days) = &mut fields[4] {
            // O cron aceita 0 e 7 para o domingo.
            days.iter_mut().for_each(|d| *d %= 7);
            days.sort_unstable();
            days.dedup();
        }
        let step = |text: &str| text.strip_prefix("*/").and_then(|n| n.parse().ok());
        let steps = [step(parts[0]), step(parts[1])];
        check_gap(&fields)?;
        // O croner recebe a expressão já aberta em listas. Assim, a leitura do texto acontece em um lugar só.
        let open: Vec<String> = fields
            .iter()
            .map(|f| match f {
                None => "*".to_owned(),
                Some(v) => v.iter().map(u32::to_string).collect::<Vec<_>>().join(","),
            })
            .collect();
        let cron = CronParser::builder()
            .seconds(Seconds::Disallowed)
            .year(Year::Disallowed)
            .fixed_time_rule(FixedTimeRule::All)
            .build()
            .parse(&open.join(" "))
            .map_err(|_| Error::invalid("O agendamento não vale."))?;
        let schedule = Self { fields, steps, cron, zone };
        if schedule.next(Utc::now()).is_none() {
            return Err(Error::invalid("Este horário nunca acontece.").with_fix("Confira o dia e o mês."));
        }
        Ok(schedule)
    }

    /// O primeiro horário depois de `after`.
    pub fn next(&self, after: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let next = self.cron.find_next_occurrence(&after.with_timezone(&self.zone), false).ok()?.with_timezone(&Utc);
        (next > after).then_some(next)
    }

    pub fn preview(&self, after: DateTime<Utc>, count: usize) -> SchedulePreview {
        let next = std::iter::successors(self.next(after), |t| self.next(*t)).take(count).collect();
        SchedulePreview { text: self.text(), next }
    }

    /// A expressão em português, como "Todo dia às 02:00".
    pub fn text(&self) -> String {
        let [minutes, hours, days, months, weekdays] = &self.fields;
        let when = match (days, weekdays) {
            (None, None) => None,
            (Some(d), None) => Some(month_days(d)),
            (None, Some(w)) => Some(week_days(w)),
            (Some(d), Some(w)) => Some(format!("{} ou {}", month_days(d), lower(&week_days(w)))),
        };
        let time = match (minutes, hours) {
            (Some(m), Some(h)) if self.steps[1].is_none() && m.len() * h.len() <= 6 => {
                let times: Vec<String> =
                    h.iter().flat_map(|h| m.iter().map(move |m| format!("{h:02}:{m:02}"))).collect();
                let at = if times[0].starts_with("01") { "à" } else { "às" };
                return match when {
                    None => format!("Todo dia {at} {}", join(&times)),
                    Some(when) => format!("{when} {at} {}", join(&times)),
                } + &in_months(months);
            }
            (m, None) => match (self.steps[0], m.as_deref()) {
                (Some(n), _) => format!("A cada {n} minutos"),
                (None, Some([0])) => "A cada hora".to_owned(),
                (None, Some(m)) => format!("Toda hora, {}", minute_list(m)),
                (None, None) => "A cada minuto".to_owned(),
            },
            (m, Some(h)) => {
                let minutes = match (self.steps[0], m.as_deref()) {
                    (_, Some([0])) => String::new(),
                    (Some(n), _) => format!(", de {n} em {n} minutos"),
                    (None, Some(m)) => format!(", {}", minute_list(m)),
                    (None, None) => ", a cada minuto".to_owned(),
                };
                match self.steps[1] {
                    Some(n) => format!("A cada {n} horas{minutes}"),
                    None => format!("Às {}{minutes}", join(&h.iter().map(|h| format!("{h}h")).collect::<Vec<_>>())),
                }
            }
        };
        let when = when.map(|w| format!(", {}", lower(&w))).unwrap_or_default();
        format!("{time}{when}{}", in_months(months))
    }
}

/// O próximo horário de um pipeline, ou vazio quando ele não tem agenda. Vale o intervalo mínimo desde `now`.
pub fn next_run(spec: &PipelineSpec, now: DateTime<Utc>, started: bool) -> Result<Option<DateTime<Utc>>> {
    let Some(expression) = spec.sync.schedule.as_deref().filter(|e| !e.trim().is_empty()) else { return Ok(None) };
    if spec.sync.mode != SyncMode::Batch {
        return Ok(None);
    }
    let schedule = Schedule::parse(expression, spec.sync.timezone.as_deref())?;
    if !started {
        return Ok(schedule.next(now));
    }
    // Uma carga atrasada começa agora. O horário seguinte só vale se der o intervalo mínimo, contado do minuto em que
    // ela começou: o laço da agenda vê o horário um pouco depois dele, e estes segundos não podem custar a próxima.
    let minute = now - chrono::TimeDelta::milliseconds(now.timestamp_millis().rem_euclid(60_000));
    Ok(schedule.next(minute + chrono::TimeDelta::minutes(MIN_GAP_MINUTES) - chrono::TimeDelta::milliseconds(1)))
}

impl Field {
    fn parse(&self, text: &str) -> Result<Option<Vec<u32>>> {
        if text == "*" {
            return Ok(None);
        }
        let mut accepted = std::collections::BTreeSet::new();
        for part in text.split(',') {
            let (span, step) = match part.split_once('/') {
                None => (part, None),
                Some((span, step)) => {
                    let n = step
                        .parse::<u32>()
                        .ok()
                        .filter(|n| *n > 0)
                        .ok_or_else(|| Error::invalid(format!("O passo não vale no campo {}.", self.label)))?;
                    (span, Some(n))
                }
            };
            let (from, to) = match span.split_once('-') {
                _ if span == "*" => (self.min, if self.max == 7 { 6 } else { self.max }),
                Some((a, b)) => (self.value(a)?, self.value(b)?),
                // "5/15" começa no 5 e vai até o fim.
                None => (self.value(span)?, if step.is_some() { self.max } else { self.value(span)? }),
            };
            if from > to {
                return Err(Error::invalid(format!("O intervalo do campo {} está de trás para a frente.", self.label)));
            }
            accepted.extend((from..=to).step_by(step.unwrap_or(1) as usize));
        }
        Ok(Some(accepted.into_iter().collect()))
    }

    fn value(&self, text: &str) -> Result<u32> {
        if let Some(i) = self.names.iter().position(|n| *n == text) {
            return Ok(u32::try_from(i).unwrap_or(0) + self.min);
        }
        text.parse().ok().filter(|n| (self.min..=self.max).contains(n)).ok_or_else(|| {
            Error::invalid(format!("Há um valor que não vale no campo {}.", self.label))
                .with_fix(format!("Use de {} a {}.", self.min, self.max))
        })
    }
}

fn check_gap(fields: &[Option<Vec<u32>>; 5]) -> Result<()> {
    let every: Vec<u32> = (0..60).collect();
    let minutes = fields[0].as_ref().unwrap_or(&every);
    let gap = MIN_GAP_MINUTES as u32;
    let inside = minutes.windows(2).any(|w| w[1] - w[0] < gap);
    let next_hour = match &fields[1] {
        None => true,
        Some(h) => h.windows(2).any(|w| w[1] - w[0] == 1) || (h.contains(&0) && h.contains(&23)),
    };
    let around = match (minutes.first(), minutes.last()) {
        (Some(first), Some(last)) => next_hour && 60 - last + first < gap,
        _ => false,
    };
    if inside || around {
        return Err(Error::invalid(format!("O intervalo mínimo entre cargas é de {MIN_GAP_MINUTES} minutos."))
            .with_fix("Para menos que isso, use o modo contínuo."));
    }
    Ok(())
}

fn join(items: &[String]) -> String {
    match items {
        [] => String::new(),
        [one] => one.clone(),
        [start @ .., last] => format!("{} e {last}", start.join(", ")),
    }
}

fn lower(text: &str) -> String {
    let mut chars = text.chars();
    chars.next().map(|c| c.to_lowercase().chain(chars).collect()).unwrap_or_default()
}

fn minute_list(minutes: &[u32]) -> String {
    let list = join(&minutes.iter().map(u32::to_string).collect::<Vec<_>>());
    if minutes.len() == 1 { format!("no minuto {list}") } else { format!("nos minutos {list}") }
}

fn month_days(days: &[u32]) -> String {
    let list = join(&days.iter().map(u32::to_string).collect::<Vec<_>>());
    if days.len() == 1 { format!("No dia {list} de cada mês") } else { format!("Nos dias {list} de cada mês") }
}

fn week_days(days: &[u32]) -> String {
    match days {
        [1, 2, 3, 4, 5] => "De segunda a sexta".to_owned(),
        [0, 6] => "Todo sábado e domingo".to_owned(),
        [0..=6, ..] if days.len() == 7 => "Todo dia".to_owned(),
        _ => {
            let names: Vec<String> =
                days.iter().filter_map(|d| WEEKDAYS.get(*d as usize)).map(|d| (*d).to_owned()).collect();
            let every = if matches!(days.first(), Some(0 | 6)) { "Todo" } else { "Toda" };
            format!("{every} {}", join(&names))
        }
    }
}

fn in_months(months: &Option<Vec<u32>>) -> String {
    let Some(months) = months else { return String::new() };
    let names: Vec<String> =
        months.iter().filter_map(|m| MONTHS.get(*m as usize - 1)).map(|m| (*m).to_owned()).collect();
    format!(", em {}", join(&names))
}

#[cfg(test)]
mod tests {
    use chrono::{NaiveDateTime, TimeZone};

    use super::*;

    const SP: &str = "America/Sao_Paulo";
    const NY: &str = "America/New_York";

    fn at(zone: &str, text: &str) -> DateTime<Utc> {
        let zone: Tz = zone.parse().expect("fuso");
        let naive = NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M").expect("data");
        zone.from_local_datetime(&naive).earliest().expect("hora").with_timezone(&Utc)
    }

    #[test]
    fn acha_o_proximo_horario() {
        for (name, expression, from, want) in [
            ("todo dia, hoje ainda", "0 2 * * *", "2026-12-27 01:59", "2026-12-27 02:00"),
            ("na hora exata, só amanhã", "0 2 * * *", "2026-12-27 02:00", "2026-12-28 02:00"),
            ("vira o ano", "30 23 * * *", "2026-12-31 23:30", "2027-01-01 23:30"),
            ("a cada seis horas", "0 */6 * * *", "2026-12-27 06:01", "2026-12-27 12:00"),
            ("segunda a sexta", "0 8 * * mon-fri", "2026-12-25 08:00", "2026-12-28 08:00"),
            ("domingo é 0 e 7", "0 8 * * 7", "2026-12-28 08:00", "2027-01-03 08:00"),
            ("dia do mês", "0 0 1,15 * *", "2026-12-15 00:00", "2027-01-01 00:00"),
            ("dia do mês ou da semana", "0 0 13 * 5", "2026-12-27 00:00", "2027-01-01 00:00"),
            ("29 de fevereiro", "0 0 29 2 *", "2026-12-27 00:00", "2028-02-29 00:00"),
            ("passo com começo", "5/20 * * * *", "2026-12-27 10:06", "2026-12-27 10:25"),
            ("atalho", "@weekly", "2026-12-28 00:00", "2027-01-03 00:00"),
        ] {
            let schedule = Schedule::parse(expression, Some(SP)).expect(name);
            assert_eq!(schedule.next(at(SP, from)), Some(at(SP, want)), "{name}");
        }
    }

    #[test]
    fn horario_de_verao_nao_perde_nem_repete_carga() {
        // Em 14/03/2027, o relógio de Nova York pula das 2h para as 3h. Em 07/11/2027, a 1h acontece duas vezes.
        let two = Schedule::parse("30 2 * * *", Some(NY)).expect("agenda");
        let runs = two.preview(at(NY, "2027-03-13 03:00"), 2).next;
        assert_eq!(runs, vec![at(NY, "2027-03-14 03:00"), at(NY, "2027-03-15 02:30")]);
        let one = Schedule::parse("30 1 * * *", Some(NY)).expect("agenda");
        let runs = one.preview(at(NY, "2027-11-07 00:00"), 2).next;
        assert_eq!(runs, vec![at(NY, "2027-11-07 01:30"), at(NY, "2027-11-08 01:30")]);
    }

    /// Os horários do dia, contados minuto a minuto no relógio da pessoa, sem a biblioteca de cron.
    fn by_hand(schedule: &Schedule, from: DateTime<Utc>, days: i64) -> std::collections::BTreeSet<DateTime<Utc>> {
        use chrono::{Datelike, TimeDelta, Timelike};
        let accepts = |i: usize, n: u32| schedule.fields[i].as_ref().is_none_or(|v| v.contains(&n));
        let first = from.with_timezone(&schedule.zone).naive_local() - TimeDelta::days(1);
        (0..(days + 2) * 1440)
            .map(|n| first.with_second(0).expect("segundo") + TimeDelta::minutes(n))
            .filter(|t| {
                let (day, week) = (accepts(2, t.day()), accepts(4, t.weekday().num_days_from_sunday()));
                let both = schedule.fields[2].is_some() && schedule.fields[4].is_some();
                let date = if both { day || week } else { day && week };
                accepts(0, t.minute()) && accepts(1, t.hour()) && accepts(3, t.month()) && date
            })
            .filter_map(|t| {
                // Uma hora repetida vale na primeira vez. Uma hora que sumiu vale logo depois do salto.
                (0..=1440).find_map(|n| schedule.zone.from_local_datetime(&(t + TimeDelta::minutes(n))).earliest())
            })
            .map(|t| t.with_timezone(&Utc))
            .filter(|t| *t > from)
            .collect()
    }

    #[test]
    fn a_agenda_confere_com_a_conta_feita_a_mao_em_cada_mudanca_de_relogio() {
        let expressions = [
            "*/5 * * * *",
            "0 * * * *",
            "30 * * * *",
            "0 0 * * *",
            "30 0 * * *",
            "30 1 * * *",
            "15 2 * * *",
            "0 3 * * *",
            "*/15 1-3 * * *",
            "0 */6 * * *",
            "0 0 * * mon-fri",
            "0 0 1 * 0",
            "59 23 * * *",
        ];
        for (zone, from) in [
            (NY, "2027-03-12 12:00"),
            (NY, "2027-11-05 12:00"),
            // A meia-noite que não existiu, e a que aconteceu duas vezes.
            (SP, "2018-11-02 12:00"),
            (SP, "2018-02-16 12:00"),
            ("Europe/Lisbon", "2027-03-26 12:00"),
            ("Europe/Lisbon", "2027-10-29 12:00"),
            // O salto é de 30 minutos.
            ("Australia/Lord_Howe", "2027-10-01 12:00"),
            ("Australia/Lord_Howe", "2027-04-02 12:00"),
            ("Africa/Cairo", "2027-04-28 12:00"),
        ] {
            for expression in expressions {
                let schedule = Schedule::parse(expression, Some(zone)).expect(expression);
                let mut now = at(zone, from);
                let end = now + chrono::TimeDelta::days(4);
                for want in by_hand(&schedule, now, 5).into_iter().take_while(|t| *t < end) {
                    assert_eq!(schedule.next(now), Some(want), "{expression} em {zone}, depois de {now}");
                    now = want;
                }
            }
        }
    }

    #[test]
    fn a_carga_que_comecou_na_hora_nao_pula_o_horario_seguinte() {
        let mut spec: PipelineSpec = serde_json::from_value(serde_json::json!({
            "name": "x", "source_id": "a", "destination_id": "b", "streams": []
        }))
        .expect("especificação");
        spec.sync.mode = SyncMode::Batch;
        spec.sync.schedule = Some("*/5 * * * *".into());
        let next = |now: &str| {
            let now: DateTime<Utc> = now.parse().expect("hora");
            next_run(&spec, now, true).expect("agenda").expect("próximo").format("%H:%M:%S").to_string()
        };
        // O laço da agenda vê o horário um pouco depois dele.
        assert_eq!(next("2027-01-10T02:00:00.700Z"), "02:05:00");
        assert_eq!(next("2027-01-10T02:00:00Z"), "02:05:00");
        // Uma carga atrasada ainda deixa cinco minutos até a próxima.
        assert_eq!(next("2027-01-10T02:02:10Z"), "02:10:00");
        assert_eq!(next("2027-01-10T02:04:59Z"), "02:10:00");
    }

    #[test]
    fn recusa_o_que_nao_vale() {
        for (expression, want) in [
            ("", "cinco campos"),
            ("0 2 * *", "cinco campos"),
            ("61 * * * *", "minuto"),
            ("0 24 * * *", "hora"),
            ("0 0 0 * *", "dia do mês"),
            ("0 0 * * xyz", "dia da semana"),
            ("0 9-8 * * *", "de trás para a frente"),
            ("*/0 * * * *", "passo"),
            ("0 0 31 2 *", "nunca acontece"),
            ("* * * * *", "intervalo mínimo"),
            ("0,3 * * * *", "intervalo mínimo"),
            ("58,0 * * * *", "intervalo mínimo"),
            ("-1 * * * *", "minuto"),
            ("0 0 * * 1-2-3", "dia da semana"),
        ] {
            let e = Schedule::parse(expression, None).expect_err(expression);
            assert!(e.message.contains(want), "{expression}: {}", e.message);
        }
        for zone in ["Marte/Olimpo", "Local", "../etc/passwd"] {
            assert!(Schedule::parse("0 2 * * *", Some(zone)).is_err(), "{zone}");
        }
    }

    #[test]
    fn escreve_a_agenda_em_portugues() {
        for (expression, want) in [
            ("0 2 * * *", "Todo dia às 02:00"),
            ("0 1 * * *", "Todo dia à 01:00"),
            ("30 8,18 * * mon-fri", "De segunda a sexta às 08:30 e 18:30"),
            ("0 9 * * 1,3", "Toda segunda e quarta às 09:00"),
            ("0 9 * * 0", "Todo domingo às 09:00"),
            ("0 0 1,15 * *", "Nos dias 1 e 15 de cada mês às 00:00"),
            ("0 0 1 1,7 *", "No dia 1 de cada mês às 00:00, em janeiro e julho"),
            ("0 0 13 * 5", "No dia 13 de cada mês ou toda sexta às 00:00"),
            ("*/15 * * * *", "A cada 15 minutos"),
            ("0 * * * *", "A cada hora"),
            ("20 * * * *", "Toda hora, no minuto 20"),
            ("0 */6 * * *", "A cada 6 horas"),
            ("30 */6 * * mon-fri", "A cada 6 horas, no minuto 30, de segunda a sexta"),
            ("0 8-18 * * *", "Às 8h, 9h, 10h, 11h, 12h, 13h, 14h, 15h, 16h, 17h e 18h"),
        ] {
            assert_eq!(Schedule::parse(expression, None).expect(expression).text(), want, "{expression}");
        }
    }
}
