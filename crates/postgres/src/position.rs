//! Até onde a leitura chegou.

use std::{
    collections::BTreeMap,
    io::{Read, Write},
    sync::Arc,
};

use base64::{Engine, engine::general_purpose::STANDARD_NO_PAD};
use flate2::{Compression, read::DeflateDecoder, write::DeflateEncoder};
use pipedeck_core::{Error, Position, Result};
use serde::{Deserialize, Deserializer, Serialize, de::Error as _};

use crate::names::Lsn;

/// O que fica gravado depois de cada passo.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reached {
    /// O `system_identifier` do servidor. Outro servidor tem outro log.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system: Option<String>,
    /// Tudo o que terminou antes deste ponto do log já passou. Vazio no batch, que não lê o log.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lsn: Option<Lsn>,
    /// Uma transação que passou só em parte.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partial: Option<Partial>,
    /// A cópia de cada tabela.
    pub tables: BTreeMap<String, Copied>,
}

/// O servidor manda a transação inteira de novo, sempre na mesma ordem. Pular as primeiras `changes` é exato.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Partial {
    /// O ponto do `COMMIT`, que identifica a transação.
    pub commit: Lsn,
    pub changes: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Copied {
    #[serde(default)]
    pub done: bool,
    /// O número da tabela no Postgres. Uma tabela apagada e criada de novo tem outro, e precisa de outra cópia.
    #[serde(default)]
    pub oid: u32,
    /// O número da tabela dentro da publicação. Quem tira a tabela e põe de novo cria outro, e o log fica com um
    /// buraco no meio. Zero no batch.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub link: u32,
    /// As colunas da chave que ordenam a cópia, com o tipo. Em outra ordem, `after` pularia linhas.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub key: Vec<String>,
    /// A última chave que passou. A cópia segue a ordem da chave, então retomar daqui não repete nem perde linha.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<Vec<String>>,
    /// Uma transação da origem. No batch, uma linha escrita dela em diante pode ter mudado de chave depois de a cópia
    /// passar. No contínuo, uma partição que entrou dela em diante ainda precisa de conferência.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<u64>,
    /// A cópia começou depois deste ponto do log, e já trouxe a tabela como as mudanças de antes a deixaram. Vazio: ela
    /// começou junto com o log.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<Lsn>,
    /// As colunas das linhas que já passaram, com o tipo de cada uma. O log só mostra uma mudança de estrutura junto com a
    /// linha seguinte, e quem começa do zero não teria com o que comparar. Só no contínuo, como os três campos abaixo.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub shape: BTreeMap<String, String>,
    /// O número de cada uma dessas colunas no catálogo. Ele não muda com o nome, e só por ele se sabe que uma coluna é a
    /// mesma com outro nome.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub numbers: BTreeMap<String, i16>,
    /// Os arquivos da tabela com essas colunas. Ver [`crate::tables::files`].
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub files: String,
    /// As partições que a tabela tinha na última conferência. O log não conta quando uma sai.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parts: Option<Parts>,
}

/// Uma partição que guarda linhas.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Part {
    /// O nome completo, para uma mensagem.
    pub name: String,
    /// O número dos arquivos. Ele muda com `TRUNCATE`.
    pub node: u32,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub empty: bool,
    /// As transações que a puseram na tabela. Quem sai e volta tem outras.
    #[serde(default)]
    pub link: String,
}

/// As partições de uma tabela, pelo número de cada uma, em um texto pequeno.
///
/// A posição vai inteira em cada entrega. Mil partições em JSON são uns 80 KB. Quase tudo se repete de uma para a outra:
/// por coluna, com a diferença para a anterior e comprimido, sobram uns poucos KB.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct Parts(Arc<str>);

/// O número, os arquivos, se está vazia, as transações e o nome de cada partição.
type Columns = (Vec<u32>, Vec<i64>, Vec<u8>, Vec<String>, Vec<String>);

impl Parts {
    pub fn pack(parts: &BTreeMap<u32, Part>) -> Result<Self> {
        let mut columns = Columns::default();
        let (mut last, mut transaction) = (0, 0);
        for (oid, part) in parts {
            columns.0.push(oid - last);
            columns.1.push(i64::from(part.node) - i64::from(*oid));
            columns.2.push(part.empty.into());
            // Uma partição dentro de outra tem mais de uma transação, e o texto dela vai como é.
            columns.3.push(match part.link.parse::<i64>() {
                Ok(link) => format!("{:+}", link - std::mem::replace(&mut transaction, link)),
                Err(_) => part.link.clone(),
            });
            columns.4.push(part.name.clone());
            last = *oid;
        }
        let failed =
            |e: &dyn std::fmt::Display| Error::internal(format!("a lista de partições não pôde ser gravada: {e}"));
        let text = serde_json::to_vec(&columns).map_err(|e| failed(&e))?;
        let mut packed = DeflateEncoder::new(Vec::new(), Compression::default());
        packed.write_all(&text).map_err(|e| failed(&e))?;
        Ok(Self(STANDARD_NO_PAD.encode(packed.finish().map_err(|e| failed(&e))?).into()))
    }

    pub fn open(&self) -> Result<BTreeMap<u32, Part>> {
        let broken =
            || Error::position_lost("A lista de partições gravada não pôde ser lida.").with_fix("Refaça a carga.");
        let packed = STANDARD_NO_PAD.decode(&*self.0).map_err(|_| broken())?;
        let mut text = Vec::new();
        DeflateDecoder::new(&*packed).read_to_end(&mut text).map_err(|_| broken())?;
        let (oids, nodes, empty, links, names): Columns = serde_json::from_slice(&text).map_err(|_| broken())?;
        let (mut last, mut transaction) = (0_u32, 0_i64);
        let mut parts = BTreeMap::new();
        for ((((oid, node), empty), link), name) in oids.into_iter().zip(nodes).zip(empty).zip(links).zip(names) {
            last = last.checked_add(oid).ok_or_else(broken)?;
            let node = u32::try_from(i64::from(last) + node).map_err(|_| broken())?;
            let link = match link.strip_prefix('+').or_else(|| link.starts_with('-').then_some(&*link)) {
                Some(step) => {
                    transaction += step.parse::<i64>().map_err(|_| broken())?;
                    transaction.to_string()
                }
                None => link,
            };
            parts.insert(last, Part { name, node, empty: empty == 1, link });
        }
        Ok(parts)
    }
}

impl<'de> Deserialize<'de> for Parts {
    /// A versão anterior gravava o mapa em JSON.
    fn deserialize<D: Deserializer<'de>>(from: D) -> std::result::Result<Self, D::Error> {
        match serde_json::Value::deserialize(from)? {
            serde_json::Value::String(text) => Ok(Self(text.into())),
            old => Self::pack(&serde_json::from_value(old).map_err(D::Error::custom)?).map_err(D::Error::custom),
        }
    }
}

#[allow(clippy::trivially_copy_pass_by_ref)] // A assinatura é do serde.
fn is_zero(n: &u32) -> bool {
    *n == 0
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

    use super::*;

    #[test]
    fn posicao_vai_e_volta() {
        let reached = Reached {
            system: Some("731".into()),
            lsn: Some(Lsn(0x16_0000_0001)),
            partial: Some(Partial { commit: Lsn(9), changes: 3 }),
            tables: BTreeMap::from([
                (
                    "public.a".to_owned(),
                    Copied {
                        done: true,
                        oid: 7,
                        link: 5,
                        shape: BTreeMap::from([("id".to_owned(), "integer".to_owned())]),
                        numbers: BTreeMap::from([("id".to_owned(), 1)]),
                        files: "-3".into(),
                        from: Some(Lsn(12)),
                        parts: Some(Parts::pack(&BTreeMap::new()).expect("grava")),
                        ..Copied::default()
                    },
                ),
                (
                    "public.b".to_owned(),
                    Copied {
                        oid: 8,
                        key: vec!["id integer".into(), "tag text".into()],
                        after: Some(vec!["1".into(), "d'água".into()]),
                        ..Copied::default()
                    },
                ),
            ]),
        };
        let position = reached.write().expect("grava");
        assert_eq!(position.0["lsn"], "16/1");
        assert_eq!(Reached::read(&position).expect("lê"), reached);
    }

    #[test]
    fn particoes_vao_e_voltam_tambem_da_versao_anterior() {
        let part = |name: &str, node, empty, link: &str| Part { name: name.into(), node, empty, link: link.into() };
        let parts = BTreeMap::from([
            (9, part("public.a_1", 11, true, "77")),
            (12, part("public.a\n\"2", 4, false, "4294967295/80")),
            (4_000_000_000, part("public.é", 0, false, "3")),
            (4_000_000_001, part("public.a_4", 4_294_967_295, false, "")),
            (4_000_000_002, part("public.a_5", 5, false, "3")),
        ]);
        let packed = Parts::pack(&parts).expect("grava");
        assert_eq!(packed.open().expect("lê"), parts);
        for text in [serde_json::to_value(&parts), serde_json::to_value(&packed)] {
            assert_eq!(serde_json::from_value::<Parts>(text.expect("JSON")).expect("lê"), packed);
        }
        let error = Parts("não é isto".into()).open().expect_err("estranha");
        assert_eq!(error.kind, ErrorKind::PositionLost);
    }

    #[test]
    fn posicao_estranha_pede_carga_nova() {
        let error = Reached::read(&Position(serde_json::json!({"offset": 3}))).expect_err("estranha");
        assert_eq!(error.kind, ErrorKind::PositionLost);
    }
}
