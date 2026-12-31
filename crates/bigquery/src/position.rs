//! A posição da leitura.
//!
//! No modo contínuo, cada volta relê uma janela antes da última posição, para achar linhas que chegaram atrasadas. As
//! linhas que já saíram dessa janela ficam na memória pelo código do conteúdo delas.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use base64::{Engine, engine::general_purpose::STANDARD};
use pipedeck_core::{Position, Result};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};
use sha2::{Digest, Sha256};

/// Com 12 bytes, a chance de duas linhas diferentes terem o mesmo código não conta.
type Code = [u8; 12];

/// Os códigos das linhas de uma janela.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Rows(BTreeSet<Code>);

impl Rows {
    pub fn len(&self) -> usize {
        self.0.len()
    }
}

impl Serialize for Rows {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&STANDARD.encode(self.0.iter().flatten().copied().collect::<Vec<u8>>()))
    }
}

impl<'de> Deserialize<'de> for Rows {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let bytes = STANDARD.decode(String::deserialize(d)?).map_err(|_| D::Error::custom("a lista de linhas"))?;
        let (codes, rest) = bytes.as_chunks::<12>();
        if !rest.is_empty() {
            return Err(D::Error::custom("a lista de linhas"));
        }
        Ok(Self(codes.iter().copied().collect()))
    }
}

/// Uma consulta em andamento. O BigQuery guarda o resultado, e a leitura continua na linha em que parou.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Round {
    pub job: String,
    pub offset: u64,
    /// O maior valor do cursor que esta volta lê.
    pub top: Option<i64>,
    pub fresh: Rows,
    /// O começo da janela que `fresh` lembra. A opção pode mudar no meio de uma volta, e a memória não muda com ela.
    #[serde(default)]
    pub low: Option<i64>,
    /// As chaves que receberam uma linha atrasada nesta volta.
    #[serde(default)]
    pub late: Rows,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Reached {
    /// O nome completo da tabela. Um projeto é único no Google inteiro, então o endereço do serviço não conta.
    pub table: String,
    /// A coluna e o tipo do cursor. Com outra coluna, `at` não significa nada.
    pub cursor: Option<(String, String)>,
    /// Até onde a leitura foi, em um número inteiro.
    pub at: Option<i64>,
    pub seen: Rows,
    /// O começo da janela que `seen` lembra. A leitura nunca volta mais que isto: o que saiu antes foi esquecido.
    pub low: Option<i64>,
    pub copied: bool,
    pub round: Option<Round>,
}

pub type Tables = BTreeMap<String, Reached>;

pub fn read(position: &Position) -> Result<Tables> {
    position.decode()
}

/// Separa, em uma volta, o que é novo do que já saiu.
pub struct Sieve {
    pub seen: Rows,
    pub fresh: Rows,
    /// Até onde a volta anterior foi.
    pub at: Option<i64>,
    /// O começo da janela que a próxima volta vai reler.
    pub low: i64,
    /// As chaves que receberam uma linha atrasada. Ver [`Sieve::takes`].
    pub late: Rows,
    /// Quantas linhas iguais já passaram. Só acelera: a resposta está em `fresh`.
    counts: HashMap<Code, u32>,
}

impl Sieve {
    pub fn new(seen: Rows, fresh: Rows, at: Option<i64>, low: i64) -> Self {
        Self { seen, fresh, at, low, late: Rows::default(), counts: HashMap::new() }
    }

    /// Informa se a linha sai nesta volta. `key` é a chave dela, quando há uma.
    ///
    /// Uma versão atrasada de uma chave entraria no destino por cima de uma mais nova, que já saiu. Então as linhas
    /// seguintes da mesma chave saem de novo, na ordem do cursor, e a mais nova fica por último.
    pub fn takes(&mut self, text: &[u8], at: Option<i64>, key: Option<&[u8]>) -> bool {
        let new = self.is_new(text, at);
        let reread = at.is_some_and(|at| self.at.is_some_and(|old| at <= old));
        let Some(key) = key.filter(|_| reread) else { return new };
        let mut code = Code::default();
        code.copy_from_slice(&Sha256::digest(key)[..12]);
        if new {
            self.late.0.insert(code);
        }
        new || self.late.0.contains(&code)
    }

    /// Informa se a linha é nova. `text` é o conteúdo dela, e `at` é o cursor.
    pub fn is_new(&mut self, text: &[u8], at: Option<i64>) -> bool {
        // Uma linha sem cursor só aparece na primeira cópia.
        let Some(at) = at else { return true };
        let reread = self.at.is_some_and(|old| at <= old);
        if !reread && at < self.low {
            return true;
        }
        let base = Sha256::digest(text);
        let mut head = Code::default();
        head.copy_from_slice(&base[..12]);
        // Duas linhas iguais são duas linhas: a segunda tem outro código.
        let count = self.counts.entry(head).or_default();
        let code = loop {
            let full = Sha256::new().chain_update(base).chain_update(count.to_be_bytes()).finalize();
            let mut code = Code::default();
            code.copy_from_slice(&full[..12]);
            *count += 1;
            if self.fresh.0.insert(code) {
                break code;
            }
        };
        !(reread && self.seen.0.contains(&code))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn posicao_volta_igual() {
        let mut sieve = Sieve::new(Rows::default(), Rows::default(), None, 0);
        assert!(sieve.is_new(b"a", Some(1)) && sieve.is_new(b"b", Some(2)));
        let reached = Reached {
            table: "p.d.t".into(),
            cursor: Some(("em".into(), "TIMESTAMP".into())),
            at: Some(-5),
            seen: sieve.fresh.clone(),
            low: Some(-9),
            copied: true,
            round: Some(Round {
                job: "j".into(),
                offset: 9,
                top: Some(2),
                fresh: sieve.fresh,
                low: Some(1),
                late: Rows::default(),
            }),
        };
        let tables = Tables::from([("pedidos".to_owned(), reached)]);
        let position = Position::encode(&tables).expect("grava");
        assert_eq!(read(&position).expect("lê"), tables);
        assert!(position.0.to_string().len() < 290);
        assert!(read(&Position(serde_json::json!({"x": {"seen": "AA=="}}))).is_err());
    }

    /// Passa as linhas por uma volta e devolve as novas, com uma queda depois de `cut` linhas.
    fn round(seen: &Rows, at: Option<i64>, low: i64, rows: &[(&str, i64)], cut: usize) -> (Vec<usize>, Rows) {
        let mut sieve = Sieve::new(seen.clone(), Rows::default(), at, low);
        let mut new = Vec::new();
        for (i, (text, at)) in rows.iter().enumerate() {
            if i == cut {
                sieve = Sieve::new(sieve.seen, sieve.fresh, sieve.at, low);
            }
            if sieve.is_new(text.as_bytes(), Some(*at)) {
                new.push(i);
            }
        }
        (new, sieve.fresh)
    }

    #[test]
    fn janela_relida_so_entrega_o_que_e_novo() {
        for cut in 0..6 {
            let first = [("a", 1), ("b", 8), ("c", 9), ("c", 9), ("d", 10)];
            let (new, seen) = round(&Rows::default(), None, 8, &first, cut);
            assert_eq!(new, [0, 1, 2, 3, 4], "duas linhas iguais são duas");
            assert_eq!(seen.len(), 4, "só a janela fica na memória");
            // `e` chegou atrasada, `b` mudou, e apareceu mais um `c`.
            let second = [("e", 8), ("b2", 8), ("c", 9), ("c", 9), ("c", 9), ("d", 10), ("f", 11)];
            let (new, seen) = round(&seen, Some(10), 9, &second, cut);
            assert_eq!(new, [0, 1, 4, 6], "queda em {cut}");
            let (new, _) = round(&seen, Some(11), 9, &second[2..], cut);
            assert!(new.is_empty(), "nada mudou");
        }
    }
}
