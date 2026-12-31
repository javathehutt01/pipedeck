//! O que o motor guarda no lugar da posição.
//!
//! O destino grava só um [`Commit`]. Quando o worker cai antes do `save_commit`, é dele que o motor tira o resto: as
//! contas desta carga e o que mudou na fila de erros. Por isso tudo vai junto com a posição da origem.

use std::collections::{BTreeMap, BTreeSet};

use pipedeck_core::{Error, Position, Result, change::Totals, state::DeadLetterChanges};
use serde::{Deserialize, Serialize};

use crate::{Cleaned, steps::frame::Paths};

const VERSION: u32 = 1;

/// As contas de um objeto nesta carga.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Counts {
    pub read: u64,
    pub delivered: u64,
    pub rejected: u64,
    #[serde(default)]
    pub copied: bool,
}

/// O que decide se esta carga pode limpar o destino, e como a limpeza terminou.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cleaning {
    /// Todas as execuções desta carga gravaram o número dela nas linhas. Sem isso, uma linha que a carga trouxe parece
    /// velha. Uma posição de antes deste campo não diz, e conta como não.
    #[serde(default)]
    pub marked: bool,
    /// Pode haver no destino linhas deste pipeline sem número nenhum, e a limpeza não as acha.
    #[serde(default)]
    pub unmarked: bool,
    /// Os destinos que já se sabe se tinham linhas antes deste pipeline. Vazio: uma carga sem a limpeza, ou de antes deste
    /// campo, já gravou neles, e perguntar agora acharia as linhas dela.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asked: Option<BTreeSet<String>>,
    /// Os que tinham. O número da carga recomeça em um pipeline novo, e o destas linhas pode ser qualquer um.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub occupied: BTreeSet<String>,
    /// Ver [`super::settle::Settled::kept`].
    #[serde(default)]
    pub kept: u64,
    /// Ver [`super::settle::Settled::others`].
    #[serde(default)]
    pub others: u64,
    /// No contínuo, a decisão. Ela vale para a carga inteira: depois da cópia, a proporção entre linhas novas e velhas
    /// muda, e uma limpeza segurada passaria sozinha mais tarde.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub done: Option<Cleaned>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Envelope {
    pipedeck: u32,
    /// A posição da origem. Vazia: a carga ainda não entregou nada.
    pub source: Option<Position>,
    /// A última entrega desta carga que foi ao destino. Uma posição que só andou não vai.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub written: Option<u64>,
    /// As contas do pipeline quando esta carga começou. Vazia: não se sabe, e a limpeza não roda.
    pub load_start: Option<Totals>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub streams: BTreeMap<String, Counts>,
    /// As colunas que a máscara já cobriu, por objeto. Uma que some depois disso pode ter mudado de nome.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub masked: BTreeMap<String, BTreeSet<String>>,
    /// Os campos de documento que já viraram coluna no destino, por objeto.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub paths: BTreeMap<String, Paths>,
    #[serde(default)]
    pub cleaning: Cleaning,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    resent: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    superseded: Vec<(String, i64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    refused: Vec<(String, String)>,
}

impl Envelope {
    pub fn new(load_start: Totals) -> Self {
        Self { pipedeck: VERSION, load_start: Some(load_start), ..Self::default() }
    }

    /// Uma carga nova por cima de `old`: o destino ainda tem as colunas e as linhas da anterior.
    pub fn after(old: Self, load_start: Totals) -> Self {
        // A ressalva só sai depois que uma limpeza rodou e a pessoa a leu.
        let told = old.cleaning.done.is_some_and(|d| d.removed.is_some());
        let unmarked = !old.cleaning.marked || old.cleaning.unmarked && !told;
        let occupied = if told { BTreeSet::new() } else { old.cleaning.occupied };
        let cleaning = Cleaning { unmarked, asked: old.cleaning.asked, occupied, ..Cleaning::default() };
        Self { masked: old.masked, paths: old.paths, cleaning, ..Self::new(load_start) }
    }

    pub fn open(position: &Position) -> Result<Self> {
        match position.0.get("pipedeck") {
            // Uma posição que o motor não embrulhou continua valendo como posição da origem.
            None if position.0.is_null() => Ok(Self { pipedeck: VERSION, ..Self::default() }),
            None => Ok(Self { pipedeck: VERSION, source: Some(position.clone()), ..Self::default() }),
            Some(version) if version == VERSION => position.decode(),
            Some(_) => {
                Err(Error::invalid("A posição deste pipeline foi gravada por uma versão mais nova do Pipedeck.")
                    .with_fix("Use a versão mais nova, ou refaça a carga."))
            }
        }
    }

    /// Fecha com o que mudou na fila de erros nesta entrega.
    pub fn seal(&self, changes: &DeadLetterChanges) -> Result<Position> {
        Position::encode(&Self {
            resent: changes.resent.clone(),
            superseded: changes.superseded.clone(),
            refused: changes.refused.clone(),
            ..self.clone()
        })
    }

    /// O mesmo, sem as mudanças da fila de erros.
    pub fn settled(self) -> Self {
        Self { resent: Vec::new(), superseded: Vec::new(), refused: Vec::new(), ..self }
    }

    pub fn changes(&self) -> DeadLetterChanges {
        DeadLetterChanges {
            resent: self.resent.clone(),
            superseded: self.superseded.clone(),
            refused: self.refused.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_posicao_volta_como_a_origem_a_escreveu() {
        let mut envelope = Envelope::new(Totals { read: 3, delivered: 3, ..Totals::default() });
        envelope.source = Some(Position(json!({"lsn": "0/16"})));
        envelope.streams.insert("orders".into(), Counts { read: 3, delivered: 3, rejected: 0, copied: true });
        let changes = DeadLetterChanges { superseded: vec![("orders".into(), 7)], ..DeadLetterChanges::default() };
        let back = Envelope::open(&envelope.seal(&changes).unwrap()).unwrap();
        assert_eq!((back.source.clone(), back.load_start), (envelope.source.clone(), envelope.load_start));
        assert_eq!(back.streams, envelope.streams);
        assert_eq!(back.changes().superseded, changes.superseded);
    }

    #[test]
    fn uma_posicao_sem_embrulho_ainda_vale() {
        let raw = Position(json!({"lsn": "0/16"}));
        let envelope = Envelope::open(&raw).unwrap();
        assert_eq!((envelope.source, envelope.load_start), (Some(raw), None));
        assert!(Envelope::open(&Position(json!({"pipedeck": 2}))).is_err());
    }
}
