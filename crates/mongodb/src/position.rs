//! Até onde a leitura chegou.

use std::collections::BTreeMap;

use mongodb::{
    bson::{Bson, Document, RawDocument, Timestamp, doc},
    change_stream::event::ResumeToken,
};
use pipedeck_core::{Error, Position, Result};
use serde::{Deserialize, Serialize};

use crate::learn::Learned;

/// O que fica gravado depois de cada passo.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reached {
    /// Vazio no batch, que não segue as mudanças.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log: Option<Log>,
    /// O replica set de onde a posição veio. Junto com o `uuid` das coleções, diz se o endereço leva ao mesmo lugar.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub place: Option<String>,
    pub collections: BTreeMap<String, Copied>,
}

/// O ponto do change stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Log {
    /// Tudo a partir desta hora do banco. É o ponto guardado antes da cópia.
    Time { t: u32, i: u32 },
    /// Tudo depois deste evento, na forma que o servidor entende.
    Token(serde_json::Value),
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Copied {
    #[serde(default)]
    pub done: bool,
    /// Muda quando alguém apaga e cria a coleção de novo.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uuid: Option<String>,
    /// O último `_id` que passou. A cópia segue a ordem dele, então retomar daqui não repete nem perde documento.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<Key>,
    /// As colunas. Vazio enquanto a coleção não teve nenhum documento.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub learned: Option<Learned>,
    /// A hora do banco no fim da cópia, só em um objeto sem chave. Uma mudança até aqui pode já ter vindo na cópia.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until: Option<(u32, u32)>,
}

/// Um `_id` exato, com o tipo dele.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Key(serde_json::Value);

fn odd() -> Error {
    Error::position_lost("A posição gravada tem uma forma desconhecida.").with_fix("Refaça a carga.")
}

fn document(value: &serde_json::Value) -> Result<Document> {
    match Bson::try_from(value.clone()) {
        Ok(Bson::Document(doc)) => Ok(doc),
        _ => Err(odd()),
    }
}

impl Key {
    /// Guarda o `_id` de um documento.
    pub fn of(doc: &RawDocument) -> Option<Self> {
        let id: Bson = doc.get("_id").ok()??.to_raw_bson().try_into().ok()?;
        Some(Self(Bson::Document(doc! { "_id": id }).into_canonical_extjson()))
    }

    /// `{_id: valor}`.
    pub fn document(&self) -> Result<Document> {
        document(&self.0)
    }
}

impl Log {
    pub fn token(token: &ResumeToken) -> Result<Self> {
        let doc = mongodb::bson::to_document(token)
            .map_err(|_| Error::internal("o ponto do change stream mudou de forma"))?;
        Ok(Self::Token(Bson::Document(doc).into_canonical_extjson()))
    }

    /// O `_id` de um evento é o ponto dele.
    pub fn event(id: &RawDocument) -> Result<Self> {
        let doc = Document::try_from(id).map_err(|_| Error::internal("o ponto do change stream mudou de forma"))?;
        Ok(Self::Token(Bson::Document(doc).into_canonical_extjson()))
    }

    pub fn resume(&self) -> Result<Start> {
        Ok(match self {
            Self::Time { t, i } => Start::Time(Timestamp { time: *t, increment: *i }),
            Self::Token(value) => Start::Token(mongodb::bson::from_document(document(value)?).map_err(|_| odd())?),
        })
    }

    /// A hora do banco neste ponto, quando dá para saber. O texto do servidor começa com `82` e a hora em hexadecimal.
    pub fn time(&self) -> Option<Timestamp> {
        match self {
            Self::Time { t, i } => Some(Timestamp { time: *t, increment: *i }),
            Self::Token(value) => {
                let digits = value.get("_data")?.as_str()?.strip_prefix("82")?;
                let number = |range| u32::from_str_radix(digits.get(range)?, 16).ok();
                Some(Timestamp { time: number(0..8)?, increment: number(8..16)? })
            }
        }
    }
}

pub enum Start {
    Time(Timestamp),
    Token(ResumeToken),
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
    use mongodb::bson::{oid::ObjectId, spec::BinarySubtype};
    use pipedeck_core::ErrorKind;

    use super::*;
    use crate::values::tests::raw_doc;

    #[test]
    fn posicao_vai_e_volta() {
        let token = doc! { "_data": "826774A1F0000000022B0229296E04" };
        let reached = Reached {
            log: Some(Log::event(&raw_doc(token.clone())).expect("ponto")),
            place: Some("rs0".into()),
            collections: BTreeMap::from([(
                "a".to_owned(),
                Copied {
                    done: false,
                    uuid: Some("u".into()),
                    after: Key::of(&raw_doc(doc! { "_id": 1.0 })),
                    learned: None,
                    until: Some((7, 1)),
                },
            )]),
        };
        let back = Reached::read(&reached.write().expect("grava")).expect("lê");
        assert_eq!(back, reached);
        let log = back.log.expect("ponto");
        assert_eq!(log.time(), Some(Timestamp { time: 0x6774_A1F0, increment: 2 }));
        let Start::Token(resume) = log.resume().expect("retoma") else { panic!("esperava um evento") };
        assert_eq!(mongodb::bson::to_document(&resume).expect("documento"), token);
        assert_eq!(Log::token(&resume).expect("ponto"), log);
    }

    #[test]
    fn a_ultima_chave_guarda_o_tipo_exato() {
        for id in [
            Bson::Double(1.0),
            Bson::Int64(1),
            Bson::ObjectId(ObjectId::new()),
            Bson::Document(doc! { "b": 1, "a": "x" }),
            Bson::Binary(mongodb::bson::Binary { subtype: BinarySubtype::Uuid, bytes: vec![7; 16] }),
            Bson::Null,
        ] {
            let key = Key::of(&raw_doc(doc! { "_id": id.clone() })).expect("chave");
            assert_eq!(key.document().expect("lê").get("_id"), Some(&id));
        }
    }

    #[test]
    fn posicao_estranha_pede_carga_nova() {
        let error = Reached::read(&Position(serde_json::json!({"lsn": "0/1"}))).expect_err("estranha");
        assert_eq!(error.kind, ErrorKind::PositionLost);
    }
}
