//! O que a execução conta para a tela e para as métricas.

use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
    time::{Duration, Instant},
};

use chrono::{DateTime, Utc};
use pipedeck_core::{
    change::Totals,
    driver::{Reading, SourceLag},
    model::{Part, PartState, Phase, RecordPair, StreamStatus},
};
use tokio::sync::watch;

use super::{envelope::Counts, feed::Shared, settle::RECENT};
use crate::{Cleaned, RunReport};

/// Sem nada novo por este tempo, a parte aparece como pronta e sem trabalho.
const QUIET: Duration = Duration::from_secs(3);

pub struct Reporter {
    out: watch::Sender<RunReport>,
    now: RunReport,
    pipeline: String,
    batch: bool,
    /// A limpeza do destino ainda vai ser decidida. Até lá, a carga não terminou.
    pub cleaning: bool,
    last_read: Option<Instant>,
    last_write: Option<Instant>,
}

impl Reporter {
    pub fn new(out: watch::Sender<RunReport>, pipeline: String, batch: bool) -> Self {
        let mut now = RunReport { phase: Phase::Starting, ..RunReport::default() };
        now.message = "Abre a entrada e a saída.".into();
        let starting = || Part { state: PartState::Starting, message: String::new() };
        now.parts = pipedeck_core::model::Parts { source: starting(), transform: starting(), destination: starting() };
        let reporter = Self { out, now, pipeline, batch, cleaning: false, last_read: None, last_write: None };
        reporter.publish();
        reporter
    }

    pub fn publish(&self) {
        self.out.send_replace(self.now.clone());
    }

    /// As contas de onde a execução continua.
    pub fn resume(
        &mut self,
        totals: Totals,
        load_start: Option<Totals>,
        streams: Vec<StreamStatus>,
        sweep: Option<Cleaned>,
    ) {
        self.now.streams = streams;
        self.now.sweep = sweep;
        self.totals(totals, load_start);
        self.reading(self.next_reading());
        self.now.parts.destination = Part { state: PartState::Idle, message: "Pronta para gravar.".into() };
        self.now.parts.transform = Part { state: PartState::Idle, message: String::new() };
        self.publish();
    }

    fn next_reading(&self) -> Reading {
        let copied = self.now.streams.iter().all(|s| s.copied);
        if copied && !self.batch && !self.cleaning { Reading::Follow } else { Reading::Copy }
    }

    fn totals(&mut self, totals: Totals, load_start: Option<Totals>) {
        let start = load_start.unwrap_or_default();
        self.now.totals = totals;
        self.now.load_totals = Totals {
            read: totals.read.saturating_sub(start.read),
            delivered: totals.delivered.saturating_sub(start.delivered),
            filtered: totals.filtered.saturating_sub(start.filtered),
            duplicated: totals.duplicated.saturating_sub(start.duplicated),
            rejected: totals.rejected.saturating_sub(start.rejected),
            resent: totals.resent.saturating_sub(start.resent),
            read_bytes: totals.read_bytes.saturating_sub(start.read_bytes),
            written_bytes: totals.written_bytes.saturating_sub(start.written_bytes),
        };
    }

    fn reading(&mut self, reading: Reading) {
        // Uma origem pode seguir um objeto enquanto copia outro.
        let reading = if self.cleaning { Reading::Copy } else { reading };
        let (phase, message) = match reading {
            Reading::Copy => {
                let next = self.now.streams.iter().find(|s| !s.copied).map(|s| s.name.as_str());
                (Phase::Copying, next.map_or("Termina a cópia.".into(), |name| format!("Copia {name}.")))
            }
            Reading::Follow if self.batch => (Phase::Copying, "Lê os dados desta carga.".to_owned()),
            Reading::Follow => (Phase::Running, "Segue as mudanças.".to_owned()),
        };
        self.now.phase = phase;
        self.now.message.clone_from(&message);
        self.now.parts.source.message = message;
    }

    /// Um passo saiu das etapas.
    pub fn read(&mut self, reading: Reading, took: Duration) {
        self.last_read = Some(Instant::now());
        self.reading(reading);
        self.phase("transform", took);
    }

    fn phase(&self, phase: &'static str, took: Duration) {
        metrics::histogram!("pipedeck_phase_seconds", "pipeline" => self.pipeline.clone(), "phase" => phase)
            .record(took.as_secs_f64());
    }

    /// Uma entrega se confirmou. `delta` é só dela.
    pub fn delivered(&mut self, delta: &Totals, totals: Totals, load_start: Option<Totals>, took: Option<Duration>) {
        self.totals(totals, load_start);
        self.now.last_delivery_at = Some(Utc::now());
        if let Some(took) = took {
            self.last_write = Some(Instant::now());
            self.phase("write", took);
        }
        for (outcome, count) in [
            ("read", delta.read),
            ("delivered", delta.delivered),
            ("filtered", delta.filtered),
            ("duplicated", delta.duplicated),
            ("rejected", delta.rejected),
        ] {
            metrics::counter!("pipedeck_records_total", "pipeline" => self.pipeline.clone(), "outcome" => outcome)
                .increment(count);
        }
        for (direction, count) in [("read", delta.read_bytes), ("written", delta.written_bytes)] {
            metrics::counter!("pipedeck_bytes_total", "pipeline" => self.pipeline.clone(), "direction" => direction)
                .increment(count);
        }
    }

    pub fn recent(&mut self, new: Vec<RecordPair>) {
        if new.is_empty() {
            return;
        }
        let mut recent = VecDeque::from(new);
        recent.extend(self.now.recent.iter().take(RECENT - recent.len().min(RECENT)).cloned());
        self.now.recent = Arc::new(recent);
    }

    pub fn streams(&mut self, counts: &BTreeMap<String, Counts>) {
        for stream in &mut self.now.streams {
            if let Some(c) = counts.get(&stream.name) {
                (stream.read, stream.delivered, stream.rejected, stream.copied) =
                    (c.read, c.delivered, c.rejected, c.copied);
            }
        }
        // A origem pode ficar parada depois da cópia. O fim dela aparece aqui, e não na próxima mudança.
        if self.now.phase == Phase::Copying {
            self.reading(self.next_reading());
        }
    }

    /// O motor começou a apagar do destino o que a carga não trouxe.
    pub fn sweeping(&mut self) {
        self.now.message = "Apaga do destino o que a carga não trouxe.".into();
        self.now.parts.destination.message.clone_from(&self.now.message);
        self.publish();
    }

    /// A limpeza foi decidida, e a carga terminou.
    pub fn swept(&mut self, done: Cleaned) {
        self.cleaning = false;
        self.now.sweep = Some(done);
        self.reading(self.next_reading());
        self.publish();
    }

    pub fn expected(&mut self, rows: &BTreeMap<String, u64>) {
        for stream in &mut self.now.streams {
            stream.expected = rows.get(&stream.name).copied();
        }
    }

    pub fn behind(&mut self, lag: &SourceLag) {
        self.now.lag.rows = lag.rows;
        self.now.lag.bytes = lag.bytes;
    }

    /// Refaz o que muda só com o tempo.
    pub fn tick(&mut self, oldest: Option<DateTime<Utc>>, shared: &Shared) {
        let age = |at: DateTime<Utc>| (Utc::now() - at).as_seconds_f64().max(0.0);
        self.now.lag.seconds = match oldest {
            Some(at) => Some(age(at)),
            None => (self.now.phase == Phase::Running).then_some(0.0),
        };
        if let Some(seconds) = self.now.lag.seconds {
            metrics::gauge!("pipedeck_lag_seconds", "pipeline" => self.pipeline.clone()).set(seconds);
        }
        let state = |last: Option<Instant>| match last {
            Some(at) if at.elapsed() < QUIET => PartState::Running,
            _ => PartState::Idle,
        };
        let parts = &mut self.now.parts;
        parts.source.state = state(self.last_read);
        parts.transform.state = state(self.last_read);
        parts.destination.state = state(self.last_write);
        parts.destination.message.clear();
        let mut notes = Vec::new();
        for note in shared.streams.iter().flat_map(|s| s.program.notes()) {
            if !notes.contains(&note) {
                notes.push(note);
            }
        }
        parts.transform.message = notes.join(" ");
        self.publish();
    }
}
