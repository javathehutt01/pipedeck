//! As chaves vivas de um histórico de mudanças, com memória limitada.
//!
//! Um tópico ou uma pasta repete a mesma chave a cada mudança, e o destino guarda uma linha só. Para comparar os dois
//! lados, quem lê precisa saber quais chaves existem no fim. Quando elas não cabem na memória, a leitura se repete:
//! cada volta olha só uma faixa dos códigos das chaves.

use std::collections::HashSet;

use ahash::RandomState;

/// Quanto a tabela gasta por chave, além do texto dela.
const OVERHEAD: usize = 40;

pub struct LiveKeys {
    limit: usize,
    /// A faixa desta volta, com as pontas.
    low: u64,
    high: u64,
    bytes: usize,
    keys: HashSet<Box<[u8]>, RandomState>,
}

impl LiveKeys {
    /// `limit` é a memória que as chaves podem usar, em bytes.
    pub fn new(limit: usize) -> Self {
        // Sementes fixas: a mesma chave precisa cair na mesma faixa em todas as voltas.
        let state = RandomState::with_seeds(0x7069_7065, 0x6465_636b, 0x6b65_7973, 0x6c69_7665);
        Self { limit, low: 0, high: u64::MAX, bytes: 0, keys: HashSet::with_hasher(state) }
    }

    /// Conta uma mudança, na ordem do histórico. `live` é falso para uma exclusão.
    pub fn set(&mut self, key: &[u8], live: bool) {
        let hash = self.keys.hasher().hash_one(key);
        if hash < self.low || hash > self.high {
            return;
        }
        if !live {
            if self.keys.remove(key) {
                self.bytes -= key.len() + OVERHEAD;
            }
            return;
        }
        if self.keys.contains(key) {
            return;
        }
        self.keys.insert(key.into());
        self.bytes += key.len() + OVERHEAD;
        while self.bytes > self.limit && self.keys.len() > 1 && self.high > self.low {
            self.high = self.low + (self.high - self.low) / 2;
            let (state, high) = (self.keys.hasher().clone(), self.high);
            self.keys.retain(|k| state.hash_one(&**k) <= high);
            self.bytes = self.keys.iter().map(|k| k.len() + OVERHEAD).sum();
        }
    }

    /// Fecha a volta e devolve as chaves dela. O segundo valor diz se falta outra volta pelo histórico inteiro.
    pub fn finish(&mut self) -> (Vec<Box<[u8]>>, bool) {
        let done = self.keys.drain().collect();
        self.bytes = 0;
        if self.high == u64::MAX {
            return (done, false);
        }
        let width = self.high - self.low;
        self.low = self.high + 1;
        self.high = self.low.saturating_add(width);
        (done, true)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn poucas_chaves_saem_em_uma_volta() {
        let mut live = LiveKeys::new(1 << 20);
        for (key, on) in [("a", true), ("b", true), ("a", true), ("b", false), ("c", false), ("d", true)] {
            live.set(key.as_bytes(), on);
        }
        let (keys, more) = live.finish();
        assert_eq!(keys.into_iter().collect::<BTreeSet<_>>(), [b"a"[..].into(), b"d"[..].into()].into());
        assert!(!more);
    }

    #[test]
    fn memoria_pequena_da_o_mesmo_resultado_em_mais_voltas() {
        let mut live = LiveKeys::new(100 * (4 + OVERHEAD));
        let (mut seen, mut rounds) = (Vec::new(), 0);
        loop {
            for i in 0..5000_u32 {
                live.set(&i.to_le_bytes(), true);
                live.set(&(i / 2).to_le_bytes(), i % 2 == 0);
                assert!(live.bytes <= live.limit);
            }
            let (keys, more) = live.finish();
            seen.extend(keys);
            rounds += 1;
            if !more {
                break;
            }
        }
        let mut expected = LiveKeys::new(usize::MAX);
        for i in 0..5000_u32 {
            expected.set(&i.to_le_bytes(), true);
            expected.set(&(i / 2).to_le_bytes(), i % 2 == 0);
        }
        let expected: BTreeSet<_> = expected.finish().0.into_iter().collect();
        assert!(rounds > 10);
        assert_eq!(seen.len(), expected.len(), "uma chave saiu em duas voltas");
        assert_eq!(seen.into_iter().collect::<BTreeSet<_>>(), expected);
    }
}
