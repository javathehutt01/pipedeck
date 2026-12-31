//! Um passo da origem depois das etapas, e o grupo de passos que vira uma entrega.

use std::{
    collections::VecDeque,
    sync::{Arc, OnceLock},
    time::Duration,
};

use pipedeck_core::{
    Position, Result,
    driver::{Reading, SourceLag, SourceReject, Tuning},
};

use crate::{
    dedup::{Marks, Repeated},
    keys::short,
    steps::{Applied, frame::Paths},
};

/// Um lote de um objeto depois das etapas.
pub struct Piece {
    /// A posição do objeto em `PipelineSpec::streams`.
    pub stream: usize,
    pub applied: Applied,
    pub marks: Vec<Marks>,
    /// Os campos de documento que o objeto já mostrou, com os deste lote.
    pub paths: Arc<Paths>,
    /// Linhas que a deduplicação tirou.
    pub repeated: Vec<Repeated>,
    hashes: OnceLock<Vec<Option<i64>>>,
}

impl Piece {
    pub fn new(stream: usize, applied: Applied, marks: Vec<Marks>, paths: Arc<Paths>) -> Self {
        Self { stream, applied, marks, paths, repeated: Vec::new(), hashes: OnceLock::new() }
    }

    /// O código da chave de cada linha da origem. Só é calculado quando a fila de erros precisa dele.
    pub fn hashes(&self) -> Result<&[Option<i64>]> {
        if let Some(hashes) = self.hashes.get() {
            return Ok(hashes);
        }
        let hashes = self.applied.key_hashes()?.iter().map(|h| h.as_ref().map(short)).collect();
        Ok(self.hashes.get_or_init(|| hashes))
    }
}

pub struct Unit {
    /// Ordem de leitura. Só cresce dentro de uma execução.
    pub ticket: u64,
    pub pieces: Vec<Piece>,
    pub rejects: Vec<SourceReject>,
    /// O objeto e o código da chave de cada recusado da origem, quando o registro trouxe a chave.
    pub reject_keys: Vec<Option<(usize, i64)>>,
    /// Vazia em um reenvio, que não anda na origem.
    pub position: Option<Position>,
    pub bytes: u64,
    pub reading: Reading,
    /// As posições dos objetos cuja cópia terminou.
    pub copied: Vec<usize>,
    pub lag: SourceLag,
    /// O registro da fila de erros que este passo reenvia.
    pub replay: Option<String>,
    /// Quanto as etapas demoraram.
    pub took: Duration,
}

impl Unit {
    /// Linhas lidas neste passo.
    pub fn rows(&self) -> usize {
        self.pieces.iter().map(|p| p.applied.source.len()).sum::<usize>() + self.rejects.len()
    }
    fn weight(&self) -> usize {
        self.pieces.iter().map(|p| p.applied.batch.bytes()).sum()
    }
}

/// Os passos de uma entrega. Um passo entra inteiro ou não entra.
#[derive(Default)]
pub struct Group {
    pub units: Vec<Unit>,
    pub rows: usize,
    bytes: usize,
    /// A última posição dos passos.
    pub position: Option<Position>,
}

impl Group {
    pub fn fits(&self, unit: &Unit, tuning: &Tuning) -> bool {
        self.rows == 0 || self.rows + unit.rows() <= tuning.rows && self.bytes + unit.weight() <= tuning.bytes
    }

    pub fn push(&mut self, unit: Unit) {
        self.rows += unit.rows();
        self.bytes += unit.weight();
        if unit.position.is_some() {
            self.position.clone_from(&unit.position);
        }
        // Passos vazios só andam a posição. Juntar todos em um evita uma lista sem fim enquanto nada muda.
        match self.units.last_mut() {
            Some(last) if last.rows() == 0 && unit.rows() == 0 => {
                last.ticket = unit.ticket;
                last.bytes += unit.bytes;
                last.reading = unit.reading;
                last.copied.extend(unit.copied);
                last.lag = unit.lag;
            }
            _ => self.units.push(unit),
        }
    }

    pub fn full(&self, tuning: &Tuning) -> bool {
        self.rows >= tuning.rows || self.bytes >= tuning.bytes
    }
    pub fn is_empty(&self) -> bool {
        self.units.is_empty()
    }
    pub fn pieces(&self) -> impl DoubleEndedIterator<Item = &Piece> {
        self.units.iter().flat_map(|u| &u.pieces)
    }
    pub fn copied(&self) -> impl Iterator<Item = usize> {
        self.units.iter().flat_map(|u| u.copied.iter().copied())
    }
}

/// A hora de cada passo lido e ainda não entregue, do mais velho para o mais novo.
#[derive(Default)]
pub struct Undelivered(VecDeque<(u64, chrono::DateTime<chrono::Utc>)>);

impl Undelivered {
    pub fn read(&mut self, ticket: u64, at: chrono::DateTime<chrono::Utc>) {
        self.0.push_back((ticket, at));
    }
    pub fn delivered(&mut self, ticket: u64) {
        while self.0.front().is_some_and(|(t, _)| *t <= ticket) {
            self.0.pop_front();
        }
    }
    pub fn oldest(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        self.0.front().map(|(_, at)| *at)
    }
}
