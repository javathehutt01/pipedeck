//! As contas de uma entrega: onde cada linha terminou, quem vai para a fila de erros e quem sai dela.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    sync::Arc,
};

use chrono::Utc;
use pipedeck_core::{
    Error, Result,
    change::Totals,
    driver::TableChanges,
    json::{encode_row, encode_rows},
    model::{Outcome, RecordPair, RejectedBy},
    state::{DeadLetterChanges, Rejection},
};

use super::{
    envelope::Counts,
    feed::Shared,
    unit::{Group, Piece},
};
use crate::{
    dedup::Repeated,
    steps::{config::StepConfig, frame::RowError},
};

/// Quantos registros a tela mostra.
pub const RECENT: usize = 50;

/// Uma linha da origem dentro do grupo: o lote, na ordem de [`Group::pieces`], e a posição nele.
pub type At = (usize, u32);
/// Um objeto e o código de uma chave.
pub type Key = (usize, i64);
/// As linhas que o destino recusou, com o motivo.
pub type Refused = BTreeMap<At, String>;

/// Colunas que a origem não mandou em uma linha, ou que faltam em todas as linhas de um conjunto.
type Lacking = Arc<BTreeSet<String>>;

/// As chaves com registros na fila de erros.
#[derive(Clone, Default)]
pub struct Waiting {
    /// As colunas que faltam em todos os recusados da chave. Vazio: um deles está completo, ou não se sabe.
    pub open: HashMap<Key, Lacking>,
    /// As que o destino recusou nesta execução. Uma repetição delas não chegou ao destino e não supera ninguém.
    pub by_destination: HashSet<Key>,
}

const HELD: &str = "Esta mudança não traz todas as colunas, e um registro recusado antes dela, na mesma linha, pode ter o \
                    que falta. Reenvie o mais antigo primeiro.";

/// O resultado das contas de uma entrega.
#[derive(Default)]
pub struct Settled {
    /// Só desta entrega.
    pub totals: Totals,
    pub counts: BTreeMap<usize, Counts>,
    /// Linhas que uma etapa tirou sem mandar apagar no destino, porque a pessoa escolheu assim.
    pub kept: u64,
    /// Linhas que a deduplicação tirou porque outra chave trouxe o mesmo evento antes.
    pub others: u64,
    pub changes: DeadLetterChanges,
    /// Chaves que saíram da fila porque uma versão mais nova passou.
    pub superseded: HashSet<Key>,
    /// Chaves com um recusado novo à espera, com o que falta em todos eles.
    pub opened: HashMap<Key, Lacking>,
    /// Chaves que chegaram ao destino, para esquecer uma recusa antiga dele.
    passed: HashSet<Key>,
    /// Recusados desta entrega que uma versão mais nova já superou.
    stale: HashSet<At>,
    /// O mesmo para os recusados da origem: o passo e a posição em [`super::unit::Unit::rejects`].
    stale_source: HashSet<(usize, usize)>,
}

/// Tudo o que uma entrega precisa, calculado fora das threads do tokio.
pub struct Prepared {
    pub group: Arc<Group>,
    /// Linhas que [`hold`] tirou da entrega, com o lote.
    pub held: Vec<At>,
    pub tables: Vec<TableChanges>,
    /// Por tabela e lote da entrega, o lote do grupo.
    pub places: Vec<Vec<usize>>,
    pub settled: Settled,
    pub rejections: Vec<Rejection>,
    pub recent: Vec<(Option<At>, RecordPair)>,
}

pub fn prepare(mut group: Group, shared: &Shared, waiting: &Waiting) -> Result<Prepared> {
    let held = hold(&mut group, waiting)?;
    let settled = settle(&group, shared, waiting, &Refused::new())?;
    let (tables, places) = tables(&group, shared);
    let rejections = rejections(&group, shared, &Refused::new(), &settled)?;
    let recent = recent(&group, shared)?;
    Ok(Prepared { group: Arc::new(group), held, tables, places, rejections, recent, settled })
}

/// Recusa uma mudança incompleta quando a fila de erros tem uma versão anterior da mesma linha que pode ter o que falta
/// nela.
///
/// A origem não manda uma coluna grande que não mudou. Se ela mudou na versão recusada, a mudança seguinte não a traz.
/// Entregar essa mudança daria como superado o único registro que tem o valor, e o destino ficaria com o antigo.
fn hold(group: &mut Group, waiting: &Waiting) -> Result<Vec<At>> {
    let partial = group.pieces().any(|p| !p.applied.batch.unset.is_empty());
    let rejected =
        group.pieces().any(|p| !p.applied.rejects.is_empty()) || group.units.iter().any(|u| !u.rejects.is_empty());
    if !partial || waiting.open.is_empty() && !rejected || group.units.iter().any(|u| u.replay.is_some()) {
        return Ok(Vec::new());
    }
    let mut open = waiting.open.clone();
    let mut held = Vec::new();
    let mut place = 0;
    for unit in &mut group.units {
        // A ordem entre os recusados da origem e os lotes do mesmo passo não é conhecida. Eles contam como anteriores.
        for key in unit.reject_keys.iter().flatten() {
            open.insert(*key, Lacking::default());
        }
        for piece in &mut unit.pieces {
            let lacking: Lacking = Arc::new(piece.applied.batch.unset.iter().cloned().collect());
            let hashes = piece.hashes()?.to_vec();
            let mut keep = vec![true; piece.applied.index.len()];
            let mut rejects = piece.applied.rejects.iter().map(|r| r.row).peekable();
            let mut late = Vec::new();
            for (at, row) in piece.applied.index.iter().enumerate() {
                while let Some(row) = rejects.next_if(|r| r < row) {
                    hashes[row as usize].iter().for_each(|h| add(&mut open, (piece.stream, *h), &lacking));
                }
                let Some(key) = hashes[*row as usize].map(|h| (piece.stream, h)) else { continue };
                let whole = lacking.is_empty() || piece.applied.batch.op(at)? == pipedeck_core::Op::Delete;
                if whole || open.get(&key).is_none_or(|missing| lacking.is_subset(missing)) {
                    open.remove(&key);
                    continue;
                }
                add(&mut open, key, &lacking);
                keep[at] = false;
                late.push(*row);
            }
            for row in rejects {
                hashes[row as usize].iter().for_each(|h| add(&mut open, (piece.stream, *h), &lacking));
            }
            if !late.is_empty() {
                piece.applied.retain(&keep)?;
                let new = late.iter().map(|row| RowError { row: *row, step: None, reason: HELD.into() });
                piece.applied.rejects.extend(new);
                piece.applied.rejects.sort_by_key(|r| r.row);
                held.extend(late.into_iter().map(|row| (place, row)));
            }
            place += 1;
        }
    }
    Ok(held)
}

/// As mudanças incompletas que [`hold`] teria segurado se já se soubesse o que o destino ia recusar.
///
/// O destino as aplica, porque já as recebeu. Elas entram na fila mesmo assim: quem reenvia a versão recusada passa por
/// cima delas, e elas precisam ir de novo depois.
pub fn follow(group: &Group, refused: &mut Refused) -> Result<()> {
    if group.pieces().all(|p| p.applied.batch.unset.is_empty()) || group.units.iter().any(|u| u.replay.is_some()) {
        return Ok(());
    }
    let mut open = HashMap::new();
    for (i, piece) in group.pieces().enumerate() {
        let lacking: Lacking = Arc::new(piece.applied.batch.unset.iter().cloned().collect());
        let hashes = piece.hashes()?;
        for (at, row) in piece.applied.index.iter().enumerate() {
            let Some(key) = hashes[*row as usize].map(|h| (piece.stream, h)) else { continue };
            if refused.contains_key(&(i, *row)) {
                add(&mut open, key, &lacking);
                continue;
            }
            let whole = lacking.is_empty() || piece.applied.batch.op(at)? == pipedeck_core::Op::Delete;
            if whole || open.get(&key).is_none_or(|missing| lacking.is_subset(missing)) {
                open.remove(&key);
                continue;
            }
            add(&mut open, key, &lacking);
            refused.insert((i, *row), HELD.to_owned());
        }
    }
    Ok(())
}

/// Mais um recusado da chave: agora só falta em todos o que também falta nele.
fn add(open: &mut HashMap<Key, Lacking>, key: Key, lacking: &Lacking) {
    match open.get_mut(&key) {
        Some(known) if known.is_subset(lacking) => {}
        Some(known) => *known = Arc::new(known.intersection(lacking).cloned().collect()),
        None => _ = open.insert(key, lacking.clone()),
    }
}

fn tables(group: &Group, shared: &Shared) -> (Vec<TableChanges>, Vec<Vec<usize>>) {
    let (mut tables, mut places) = (Vec::<TableChanges>::new(), Vec::<Vec<usize>>::new());
    for (i, piece) in group.pieces().enumerate() {
        if piece.applied.batch.is_empty() {
            continue;
        }
        let spec = &shared.streams[piece.stream].spec;
        let at = tables.iter().position(|t| *t.target == spec.target && t.keys == spec.keys).unwrap_or_else(|| {
            let target = spec.target.as_str().into();
            tables.push(TableChanges { target, keys: spec.keys.clone(), batches: Vec::new() });
            places.push(Vec::new());
            tables.len() - 1
        });
        tables[at].batches.push(piece.applied.batch.clone());
        places[at].push(i);
    }
    (tables, places)
}

/// Fecha as contas do grupo. `refused` tem o que o destino recusou até agora.
pub fn settle(group: &Group, shared: &Shared, waiting: &Waiting, refused: &Refused) -> Result<Settled> {
    let mut out = Settled::default();
    if let Some(id) = group.units.iter().find_map(|u| u.replay.as_ref()) {
        // Um reenvio já contou como recusado quando chegou.
        let step = group.pieces().flat_map(|p| &p.applied.rejects).map(|r| &r.reason).next();
        match step.or_else(|| refused.values().next()) {
            Some(reason) => out.changes.refused.push((id.clone(), reason.clone())),
            None => {
                out.changes.resent.push(id.clone());
                out.totals.resent = 1;
            }
        }
        return Ok(out);
    }
    for unit in &group.units {
        out.totals.read_bytes += unit.bytes;
        for reject in &unit.rejects {
            let counts = out.counts.entry(shared.index(&reject.stream).unwrap_or_default()).or_default();
            counts.read += 1;
            counts.rejected += 1;
        }
    }
    for (i, piece) in group.pieces().enumerate() {
        let applied = &piece.applied;
        let counts = out.counts.entry(piece.stream).or_default();
        counts.read += applied.source.len() as u64;
        counts.rejected += applied.rejects.len() as u64;
        out.totals.filtered += applied.dropped.len() as u64;
        out.totals.duplicated += piece.repeated.len() as u64;
        out.kept += applied.dropped.iter().filter(|(_, step)| step.is_some()).count() as u64;
        out.others += piece.repeated.iter().filter(|r| r.other).count() as u64;
        for (row, filtered) in applied.index.iter().zip(&applied.filtered) {
            if refused.contains_key(&(i, *row)) {
                counts.rejected += 1;
            } else if filtered.is_some() {
                out.totals.filtered += 1;
            } else {
                counts.delivered += 1;
            }
        }
    }
    for counts in out.counts.values() {
        out.totals.read += counts.read;
        out.totals.delivered += counts.delivered;
        out.totals.rejected += counts.rejected;
    }
    if out.totals.rejected > 0 || !waiting.open.is_empty() || !waiting.by_destination.is_empty() {
        supersede(group, shared, waiting, refused, &mut out)?;
    }
    Ok(out)
}

#[derive(Clone, Copy, PartialEq)]
enum End {
    Passed,
    /// Igual à última versão que passou.
    Repeated,
    /// Um evento repetido não diz nada sobre a versão atual da chave.
    Unrelated,
    Rejected,
}

/// Acha os recusados que uma versão mais nova da mesma chave superou, de trás para a frente.
fn supersede(group: &Group, shared: &Shared, waiting: &Waiting, refused: &Refused, out: &mut Settled) -> Result<()> {
    let pieces: Vec<&Piece> = group.pieces().collect();
    let mut place = pieces.len();
    let mut unsure = waiting.by_destination.clone();
    for (i, row) in refused.keys() {
        unsure.extend(pieces[*i].hashes()?[*row as usize].map(|h| (pieces[*i].stream, h)));
    }
    let complete = Lacking::default();
    // As versões mais novas que passaram, com as colunas que nenhuma delas trouxe.
    let mut newer: HashMap<Key, Lacking> = HashMap::new();
    for (u, unit) in group.units.iter().enumerate().rev() {
        // Só um passo seguinte é mais novo com certeza: dentro do mesmo, a origem não diz a ordem.
        for (r, key) in unit.reject_keys.iter().enumerate() {
            let Some(key) = key else { continue };
            if newer.get(key).is_some_and(|missing| missing.is_empty()) {
                out.stale_source.insert((u, r));
            } else {
                out.opened.insert(*key, Lacking::default());
            }
        }
        for piece in unit.pieces.iter().rev() {
            place -= 1;
            let i = place;
            let lacking: Lacking = Arc::new(piece.applied.batch.unset.iter().cloned().collect());
            let steps = shared.streams[piece.stream].program.steps();
            // Uma exclusão, também a que o filtro cria, diz tudo sobre a linha.
            let deleted = piece.applied.batch.ops.values().iter().zip(&piece.applied.index);
            let deleted = deleted.filter(|(op, _)| **op == pipedeck_core::Op::Delete as u8);
            let gone: HashSet<usize> = deleted.map(|(_, row)| *row as usize).collect();
            let mut ends = vec![End::Passed; piece.applied.source.len()];
            for Repeated { row, step, .. } in &piece.repeated {
                let by_event = matches!(&steps[*step].config, StepConfig::Dedup(d) if !d.event.is_empty());
                ends[*row as usize] = if by_event { End::Unrelated } else { End::Repeated };
            }
            piece.applied.rejects.iter().for_each(|r| ends[r.row as usize] = End::Rejected);
            refused.range((i, 0)..=(i, u32::MAX)).for_each(|((_, row), _)| ends[*row as usize] = End::Rejected);
            for (row, (end, hash)) in ends.iter().zip(piece.hashes()?).enumerate().rev() {
                let Some(key) = hash.map(|h| (piece.stream, h)) else { continue };
                match end {
                    End::Passed => {
                        add(&mut newer, key, if gone.contains(&row) { &complete } else { &lacking });
                        out.passed.insert(key);
                    }
                    End::Repeated if !unsure.contains(&key) => add(&mut newer, key, &complete),
                    End::Repeated | End::Unrelated => {}
                    End::Rejected if newer.get(&key).is_some_and(|missing| missing.is_subset(&lacking)) => {
                        _ = out.stale.insert((i, u32::try_from(row).unwrap_or(u32::MAX)))
                    }
                    End::Rejected => add(&mut out.opened, key, &lacking),
                }
            }
        }
    }
    let passed = |(key, held): &(&Key, &Lacking)| newer.get(key).is_some_and(|missing| missing.is_subset(held));
    out.superseded = waiting.open.iter().filter(passed).map(|(key, _)| *key).collect();
    let name = |(stream, hash): &Key| (shared.streams[*stream].spec.source.clone(), *hash);
    out.changes.superseded = out.superseded.iter().map(name).collect();
    Ok(())
}

impl Settled {
    /// Uma confirmação que só mexe na fila de erros.
    pub fn only(changes: DeadLetterChanges) -> Self {
        Self { changes, ..Self::default() }
    }
}

impl Waiting {
    /// As chaves que o estado diz que ainda esperam. O que esta execução sabe sobre elas continua valendo.
    pub fn refresh(&mut self, open: impl IntoIterator<Item = Key>) {
        let mut known = std::mem::take(&mut self.open);
        self.open = open.into_iter().map(|key| (key, known.remove(&key).unwrap_or_default())).collect();
        self.by_destination.retain(|key| self.open.contains_key(key));
    }

    /// Anota o que uma entrega confirmada mudou.
    pub fn update(&mut self, settled: &Settled, refused: &Refused, group: &Group) -> Result<()> {
        self.open.retain(|k, _| !settled.superseded.contains(k));
        settled.opened.iter().for_each(|(key, lacking)| add(&mut self.open, *key, lacking));
        self.by_destination.retain(|k| !settled.passed.contains(k));
        if !refused.is_empty() {
            let pieces: Vec<&Piece> = group.pieces().collect();
            for at in refused.keys().filter(|at| !settled.stale.contains(at)) {
                let piece = pieces[at.0];
                self.by_destination.extend(piece.hashes()?[at.1 as usize].map(|h| (piece.stream, h)));
            }
        }
        Ok(())
    }
}

/// Todos os recusados da entrega, na ordem da origem. A fila guarda essa ordem, e um reenvio a segue.
pub fn rejections(group: &Group, shared: &Shared, refused: &Refused, settled: &Settled) -> Result<Vec<Rejection>> {
    let mut out = Vec::new();
    if group.units.iter().any(|u| u.replay.is_some()) {
        return Ok(out);
    }
    let mut i = 0;
    for (u, unit) in group.units.iter().enumerate() {
        for (r, reject) in unit.rejects.iter().enumerate() {
            out.push(Rejection {
                stream: reject.stream.to_string(),
                op: reject.op,
                record: reject.record.clone(),
                key_hash: unit.reject_keys[r].map(|(_, hash)| hash),
                reason: reject.reason.clone(),
                rejected_by: RejectedBy::Source,
                step_id: None,
                origin: reject.origin.clone(),
                at: Utc::now(),
                superseded: settled.stale_source.contains(&(u, r)),
            });
        }
        for piece in &unit.pieces {
            let steps = shared.streams[piece.stream].program.steps();
            let by_step = piece
                .applied
                .rejects
                .iter()
                .map(|r| (r.row, r.reason.as_str(), RejectedBy::Transform, r.step.map(|s| steps[s].id.clone())));
            let by_destination = refused
                .range((i, 0)..=(i, u32::MAX))
                .map(|((_, row), reason)| (*row, reason.as_str(), RejectedBy::Destination, None));
            let mut rows: Vec<_> = by_step.chain(by_destination).collect();
            rows.sort_by_key(|(row, ..)| *row);
            for (row, reason, by, step) in rows {
                out.push(rejection(piece, (i, row), reason, by, step, settled)?);
            }
            i += 1;
        }
    }
    Ok(out)
}

fn rejection(
    piece: &Piece,
    at: At,
    reason: &str,
    rejected_by: RejectedBy,
    step_id: Option<String>,
    settled: &Settled,
) -> Result<Rejection> {
    let (source, row) = (&piece.applied.source, at.1 as usize);
    Ok(Rejection {
        stream: source.stream.to_string(),
        op: source.op(row)?,
        record: encode_row(&source.rows, row)?,
        key_hash: piece.hashes()?[row],
        reason: reason.to_owned(),
        rejected_by,
        step_id,
        origin: source.origin.to_string(),
        at: Utc::now(),
        superseded: settled.stale.contains(&at),
    })
}

/// Acha no grupo as linhas que o destino apontou.
pub fn locate(
    group: &Group,
    places: &[Vec<usize>],
    rows: Vec<pipedeck_core::driver::RowReject>,
) -> Result<Vec<(At, String)>> {
    let pieces: Vec<&Piece> = group.pieces().collect();
    rows.into_iter()
        .map(|r| {
            let piece = places.get(r.table).and_then(|t| t.get(r.batch)).copied();
            let row = piece.and_then(|p| pieces[p].applied.index.get(r.row).map(|row| (p, *row)));
            row.map(|at| (at, r.reason)).ok_or_else(|| Error::internal("o destino recusou uma linha que não recebeu"))
        })
        .collect()
}

/// Os últimos registros do grupo, do mais novo para o mais antigo.
fn recent(group: &Group, shared: &Shared) -> Result<Vec<(Option<At>, RecordPair)>> {
    let at = Utc::now();
    let mut out = Vec::new();
    let mut first = group.pieces().count();
    for unit in group.units.iter().rev() {
        first -= unit.pieces.len();
        for reject in unit.rejects.iter().rev().take(RECENT - out.len()) {
            let pair = RecordPair {
                stream: reject.stream.to_string(),
                op: reject.op,
                before: reject.record.clone(),
                after: None,
                outcome: Outcome::Rejected,
                reason: reject.reason.clone(),
                at,
            };
            out.push((None, pair));
        }
        for (i, piece) in unit.pieces.iter().enumerate().rev() {
            let room = RECENT - out.len();
            if room == 0 {
                return Ok(out);
            }
            out.extend(pairs(piece, first + i, room, shared, at)?);
        }
    }
    Ok(out)
}

fn pairs(
    piece: &Piece,
    place: usize,
    room: usize,
    shared: &Shared,
    at: chrono::DateTime<Utc>,
) -> Result<Vec<(Option<At>, RecordPair)>> {
    let applied = &piece.applied;
    let steps = shared.streams[piece.stream].program.steps();
    let total = applied.source.len();
    let start = total.saturating_sub(room);
    let shown = |row: &u32| *row as usize >= start;
    let mut ends: HashMap<u32, (Outcome, String)> = HashMap::new();
    for Repeated { row, step, .. } in piece.repeated.iter().filter(|r| shown(&r.row)) {
        ends.insert(*row, (Outcome::Duplicated, format!("Repetido na {}.", steps[*step].label)));
    }
    for (row, step) in applied.dropped.iter().filter(|(r, _)| shown(r)) {
        let reason = step.map_or_else(
            || "O destino não apaga registros.".to_owned(),
            |s| format!("Não atende à condição da {}.", steps[s].label),
        );
        ends.insert(*row, (Outcome::Filtered, reason));
    }
    for reject in applied.rejects.iter().filter(|r| shown(&r.row)) {
        ends.insert(reject.row, (Outcome::Rejected, reject.reason.clone()));
    }
    let kept: Vec<usize> = (0..applied.index.len()).filter(|i| shown(&applied.index[*i])).collect();
    let mut after = HashMap::new();
    for (i, value) in kept.iter().zip(encode_rows(&applied.batch.rows, kept.iter().copied())?) {
        match applied.filtered[*i] {
            Some(step) => {
                let reason = format!("Não atende à condição da {} e saiu do destino.", steps[step].label);
                ends.insert(applied.index[*i], (Outcome::Filtered, reason));
            }
            None => _ = after.insert(applied.index[*i], value),
        }
    }
    let before = encode_rows(&applied.source.rows, start..total)?;
    let mut out = Vec::with_capacity(before.len());
    for (row, before) in (start..total).zip(before).rev() {
        let key = u32::try_from(row).unwrap_or(u32::MAX);
        let (outcome, reason) = ends.remove(&key).unwrap_or((Outcome::Delivered, String::new()));
        let pair = RecordPair {
            stream: applied.source.stream.to_string(),
            op: applied.source.op(row)?,
            before,
            after: after.remove(&key),
            outcome,
            reason,
            at,
        };
        out.push((Some((place, key)), pair));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn um_reenvio_nao_esquece_o_que_o_destino_recusou() {
        let lacking: Lacking = Arc::new(BTreeSet::from(["grande".to_owned()]));
        let mut waiting = Waiting {
            open: HashMap::from([((0, 1), lacking.clone()), ((0, 2), Lacking::default())]),
            by_destination: HashSet::from([(0, 1), (0, 2)]),
        };
        waiting.refresh([(0, 1), (0, 3)]);
        assert_eq!(waiting.open, HashMap::from([((0, 1), lacking), ((0, 3), Lacking::default())]));
        assert_eq!(waiting.by_destination, HashSet::from([(0, 1)]), "uma repetição dela superaria quem ainda espera");
    }
}
