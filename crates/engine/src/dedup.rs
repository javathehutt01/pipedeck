//! A memória da deduplicação.
//!
//! O que um lote muda é provisório até a entrega dele se confirmar. Cada lote guarda como desfazer o que fez, e quem
//! para no meio desfaz do mais novo para o mais antigo.

use std::collections::{HashMap, VecDeque};

use ahash::RandomState;
use bytes::Bytes;
use pipedeck_core::{Op, Result};

use crate::{
    keys::{Hash, hash},
    steps::{Applied, Program, config::StepConfig},
};

/// Quantas chaves a memória guarda. Passou disso, as mais antigas são esquecidas, e uma repetição delas passa.
pub const LIMIT: usize = 500_000;
const VERSION: u8 = 1;
const ENTRY: usize = 40;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Entry {
    content: Hash,
    /// Milissegundos desde 1970.
    at: i64,
    /// Ordem de chegada. Diz se o item da fila ainda é o atual.
    turn: u64,
}

/// Os códigos de cada linha de um lote em uma etapa, prontos para comparar.
pub struct Marks {
    step: usize,
    window: i64,
    by_event: bool,
    ids: Vec<Option<Hash>>,
    content: Option<Vec<Option<Hash>>>,
}

/// Prepara as marcas de um lote. É a parte cara, e roda em paralelo.
///
/// O número da carga entra no código: uma carga nova copia tudo de novo de propósito, e a memória da anterior não pode
/// chamar as linhas dela de repetidas.
pub fn marks(program: &Program, applied: &Applied, load: i64) -> Result<Vec<Marks>> {
    let mut out = Vec::new();
    let mut keys = Vec::new();
    for print in &applied.prints {
        let step = &program.steps()[print.step];
        let StepConfig::Dedup(config) = &step.config else { continue };
        // Uma configuração nova não usa a memória da antiga.
        let salt = format!("{}|{:?}|{:?}|{load}|{}", step.id, config.event, config.ignore, applied.source.stream);
        if keys.is_empty() {
            keys = applied.key_hashes()?;
        }
        let inner = print.event.as_ref().unwrap_or(&keys);
        let ids = inner.iter().map(|id| id.map(|id| hash(salt.as_bytes(), [id.as_slice()]))).collect();
        let window = i64::try_from(program.dedup_window(print.step).as_millis()).unwrap_or(i64::MAX);
        out.push(Marks {
            step: print.step,
            window,
            by_event: print.event.is_some(),
            ids,
            // De um evento, a memória guarda a chave da linha que o trouxe.
            content: if print.event.is_some() { Some(keys.clone()) } else { print.content.clone() },
        });
    }
    Ok(out)
}

/// Uma linha que a deduplicação tirou.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Repeated {
    /// A posição no lote da origem.
    pub row: u32,
    pub step: usize,
    /// O mesmo evento veio antes com outra chave, ou não se sabe com qual. A linha desta chave não foi ao destino.
    pub other: bool,
}

/// As chaves que um lote mudou, com o valor anterior.
type Undo = Vec<(Hash, Option<Entry>)>;

pub struct Memory {
    entries: HashMap<Hash, Entry, RandomState>,
    order: VecDeque<(Hash, u64)>,
    turn: u64,
    limit: usize,
    /// O que cada lote ainda não confirmado mudou, com o valor anterior.
    undo: VecDeque<(u64, Undo)>,
    dirty: bool,
}

impl Memory {
    pub fn new(limit: usize) -> Self {
        let entries = HashMap::default();
        Self { entries, order: VecDeque::new(), turn: 0, limit, undo: VecDeque::new(), dirty: false }
    }

    /// Lê a memória gravada. Um formato que este programa não conhece conta como memória vazia.
    pub fn decode(limit: usize, bytes: &[u8]) -> Self {
        let mut memory = Self::new(limit);
        let Some((&VERSION, body)) = bytes.split_first() else { return memory };
        if body.len() % ENTRY != 0 {
            return memory;
        }
        for item in body.as_chunks::<ENTRY>().0 {
            let (mut id, mut content, mut at) = (Hash::default(), Hash::default(), [0; 8]);
            id.copy_from_slice(&item[..16]);
            content.copy_from_slice(&item[16..32]);
            at.copy_from_slice(&item[32..]);
            memory.set(id, content, i64::from_le_bytes(at));
        }
        memory.dirty = false;
        memory
    }

    /// A memória confirmada. Só chame sem nada provisório, depois de [`Memory::rollback`].
    pub fn encode(&mut self) -> Bytes {
        self.compact();
        let mut out = Vec::with_capacity(1 + self.order.len() * ENTRY);
        out.push(VERSION);
        for (id, _) in &self.order {
            if let Some(entry) = self.entries.get(id) {
                out.extend_from_slice(id);
                out.extend_from_slice(&entry.content);
                out.extend_from_slice(&entry.at.to_le_bytes());
            }
        }
        self.dirty = false;
        out.into()
    }

    /// Mudou desde a última gravação, e não há nada provisório.
    pub fn worth_saving(&self) -> bool {
        self.dirty && self.settled()
    }

    /// Não há nada provisório.
    pub fn settled(&self) -> bool {
        self.undo.is_empty()
    }

    fn set(&mut self, id: Hash, content: Hash, at: i64) -> Option<Entry> {
        self.turn += 1;
        self.dirty = true;
        self.order.push_back((id, self.turn));
        let old = self.entries.insert(id, Entry { content, at, turn: self.turn });
        while self.entries.len() > self.limit {
            let Some((oldest, turn)) = self.order.pop_front() else { break };
            if self.entries.get(&oldest).is_some_and(|e| e.turn == turn) {
                self.entries.remove(&oldest);
            }
        }
        if self.order.len() > 2 * self.entries.len() + 1024 {
            self.compact();
        }
        old
    }

    fn compact(&mut self) {
        let entries = &self.entries;
        self.order.retain(|(id, turn)| entries.get(id).is_some_and(|e| e.turn == *turn));
    }

    fn forget(&mut self, id: &Hash) -> Option<Entry> {
        self.dirty = true;
        self.entries.remove(id)
    }

    /// Tira de `applied` as linhas repetidas e devolve quais são, com a etapa. `replay` nunca é repetido: a pessoa pediu
    /// o reenvio.
    pub fn resolve(
        &mut self,
        ticket: u64,
        applied: &mut Applied,
        marks: &[Marks],
        replay: bool,
    ) -> Result<Vec<Repeated>> {
        if marks.is_empty() {
            return Ok(Vec::new());
        }
        let at = applied.source.at.unwrap_or_else(chrono::Utc::now).timestamp_millis();
        let mut undo = Vec::new();
        let mut repeated = Vec::new();
        let mut keep = vec![true; applied.index.len()];
        for (position, row) in applied.index.iter().enumerate() {
            let i = *row as usize;
            let ids = || marks.iter().filter_map(|m| m.ids.get(i).copied().flatten().map(|id| (m, id)));
            let deleted = applied.batch.op(position)? == Op::Delete;
            if deleted || replay {
                // A linha saiu ou mudou por fora: a próxima versão nunca é repetida.
                for (m, id) in ids() {
                    if !m.by_event {
                        undo.push((id, self.forget(&id)));
                    } else if !deleted {
                        // O reenvio entrega o evento, e uma cópia dele que chegue depois é repetida.
                        undo.push((id, self.set(id, key(m, i), at)));
                    }
                }
                continue;
            }
            let content = |m: &Marks| {
                if m.by_event { Some(key(m, i)) } else { m.content.as_ref().and_then(|c| c[i]) }
            };
            let same = |(m, id): &(&Marks, Hash)| {
                self.entries.get(id).is_some_and(|e| {
                    (m.by_event || Some(e.content) == content(m))
                        && at.saturating_sub(e.at).saturating_abs() <= m.window
                })
            };
            if let Some((m, id)) = ids().find(same) {
                let first = self.entries.get(&id).map(|e| e.content);
                let other = m.by_event && (first != Some(key(m, i)) || first == Some(Hash::default()));
                repeated.push(Repeated { row: *row, step: m.step, other });
                keep[position] = false;
                continue;
            }
            for (m, id) in ids() {
                let old = match content(m) {
                    Some(content) => self.set(id, content, at),
                    None => self.forget(&id),
                };
                undo.push((id, old));
            }
        }
        self.undo.push_back((ticket, undo));
        applied.retain(&keep)?;
        Ok(repeated)
    }

    /// A entrega com estes lotes se confirmou.
    pub fn confirm(&mut self, ticket: u64) {
        while self.undo.front().is_some_and(|(t, _)| *t <= ticket) {
            self.undo.pop_front();
        }
    }

    /// O destino recusou linhas. Elas não chegaram, e a próxima versão igual precisa passar.
    pub fn refuse(&mut self, marks: &[Marks], rows: &[u32]) {
        for id in marks.iter().flat_map(|m| rows.iter().filter_map(|r| m.ids.get(*r as usize).copied().flatten())) {
            self.forget(&id);
            // Desfazer um lote seguinte não pode trazer de volta o que foi recusado.
            for (_, undo) in &mut self.undo {
                undo.iter_mut().filter(|(i, _)| *i == id).for_each(|(_, old)| *old = None);
            }
        }
    }

    /// Desfaz tudo o que não se confirmou.
    pub fn rollback(&mut self) {
        while let Some((_, undo)) = self.undo.pop_back() {
            for (id, old) in undo.into_iter().rev() {
                match old {
                    Some(old) => _ = self.set(id, old.content, old.at),
                    None => _ = self.forget(&id),
                }
            }
        }
    }
}

/// O código da chave de uma linha. Uma linha sem chave tem o código vazio.
fn key(marks: &Marks, row: usize) -> Hash {
    marks.content.as_ref().and_then(|c| c[row]).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(n: u8) -> Hash {
        [n; 16]
    }

    #[test]
    fn a_memoria_gravada_volta_igual_e_a_mais_antiga_sai_primeiro() {
        let mut memory = Memory::new(3);
        for n in 1..=3 {
            memory.set(id(n), id(n), i64::from(n));
        }
        memory.set(id(1), id(9), 9); // a 1 ficou nova de novo
        memory.set(id(4), id(4), 4);
        assert!(!memory.entries.contains_key(&id(2)));
        let mut back = Memory::decode(3, &memory.encode());
        assert_eq!(back.entries.len(), 3);
        assert_eq!(back.entries[&id(1)].content, id(9));
        back.set(id(5), id(5), 5);
        assert!(!back.entries.contains_key(&id(3)), "a ordem também volta");
        assert!(Memory::decode(3, b"").entries.is_empty());
        assert!(Memory::decode(3, &[7; 41]).entries.is_empty());
    }

    #[test]
    fn a_fila_nao_cresce_com_a_mesma_chave() {
        let mut memory = Memory::new(10);
        for n in 0..100_000 {
            memory.set(id(1), id(1), n);
        }
        assert!(memory.order.len() < 2000);
    }
}
