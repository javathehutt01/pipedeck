//! Até onde a leitura chegou em cada partição.

use std::collections::BTreeMap;

use pipedeck_core::{Position, Result, learn::Learner};
use serde::{Deserialize, Serialize};

use crate::decode::Raw;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reached {
    /// O identificador do cluster. Outro cluster tem outros números para as mesmas mensagens.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster: Option<String>,
    pub topics: BTreeMap<String, TopicReached>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicReached {
    /// O próximo número a ler, por partição.
    pub next: BTreeMap<i32, i64>,
    /// O fim de cada partição quando a carga começou. Uma partição sai daqui quando a leitura chega lá.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub until: BTreeMap<i32, i64>,
    /// Uma mensagem que já foi lida, para notar um tópico apagado e criado de novo com o mesmo nome.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mark: Option<Mark>,
    /// As colunas, no formato JSON.
    #[serde(default)]
    pub learned: Learner,
}

/// O lugar e a hora de uma mensagem que o Pipedeck leu ou gravou. Outro tópico com o mesmo nome tem outra hora neste lugar. O cliente em Rust não mostra
/// o identificador do tópico, que seria a prova direta.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mark {
    pub partition: i32,
    pub offset: i64,
    /// Milissegundos desde 1970.
    pub at: i64,
}

impl Mark {
    pub fn of(raw: &Raw) -> Option<Self> {
        Some(Self { partition: raw.partition, offset: raw.offset, at: raw.at? })
    }

    /// Informa se `found`, a primeira mensagem a partir deste lugar, prova que o tópico é outro. Um número maior só diz que
    /// a mensagem marcada saiu por retenção ou compactação.
    pub fn denied_by(self, found: Self) -> bool {
        found.offset < self.offset || (found.offset == self.offset && found.at != self.at)
    }
}

impl Reached {
    pub fn read(position: &Position) -> Result<Self> {
        position.decode()
    }
    pub fn write(&self) -> Result<Position> {
        Position::encode(self)
    }
}

#[cfg(test)]
mod tests {
    use pipedeck_core::ErrorKind;
    use serde_json::json;

    use super::*;

    #[test]
    fn posicao_vai_e_volta() {
        let topic =
            TopicReached { next: [(0, 7), (12, 1 << 40)].into(), until: [(12, 1 << 41)].into(), ..Default::default() };
        let reached = Reached { cluster: Some("abc".into()), topics: [("orders".to_owned(), topic)].into() };
        let position = reached.write().expect("grava");
        assert_eq!(position.0["topics"]["orders"]["next"]["12"], json!(1_u64 << 40));
        // O estado guarda a posição em texto.
        let text = position.0.to_string();
        let back = Position(serde_json::from_str(&text).expect("json"));
        assert_eq!(Reached::read(&back).expect("lê"), reached);
    }

    #[test]
    fn a_marca_so_acusa_o_que_prova() {
        let mark = Mark { partition: 0, offset: 9, at: 100 };
        assert!(!mark.denied_by(mark));
        assert!(mark.denied_by(Mark { at: 101, ..mark }));
        // O tópico novo é mais curto, e a leitura voltou para o começo dele.
        assert!(mark.denied_by(Mark { offset: 0, ..mark }));
        assert!(!mark.denied_by(Mark { offset: 12, at: 300, ..mark }));
    }

    #[test]
    fn posicao_de_outro_conector_pede_carga_nova() {
        assert_eq!(
            Reached::read(&Position(json!({"lsn": "0/1"}))).expect_err("estranha").kind,
            ErrorKind::PositionLost
        );
    }
}
