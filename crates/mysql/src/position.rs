//! Até onde a leitura chegou.

use std::collections::BTreeMap;

use pipedeck_core::{Position, Result};
use serde::{Deserialize, Serialize};

/// O que fica gravado depois de cada passo.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reached {
    /// Vazio no batch, que não lê o binlog.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log: Option<Log>,
    /// Uma transação que passou só em parte.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partial: Option<Partial>,
    /// A cópia de cada tabela.
    pub tables: BTreeMap<String, Copied>,
}

/// Tudo o que terminou antes deste ponto do binlog já passou.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Log {
    /// O `server_uuid`. O arquivo e o byte só valem no mesmo servidor.
    pub server: String,
    /// As transações que já passaram. Com elas, a leitura também continua em outro servidor do mesmo grupo.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gtid: Option<String>,
    pub file: String,
    pub at: u64,
    /// A hora em que o arquivo nasceu, em segundos. Depois de um `RESET BINARY LOGS`, outro arquivo tem o mesmo nome.
    /// Vazio: a posição é de antes deste campo, ou a leitura ainda não viu o começo do arquivo.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub born: Option<u32>,
}

/// O servidor manda a transação inteira de novo, com os mesmos eventos. Pular o que já passou é exato.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Partial {
    /// O número da transação. Outro servidor do grupo pode mandar as transações em outra ordem. Vazio: é a primeira
    /// depois do ponto gravado.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gtid: Option<String>,
    /// Linhas da transação que já passaram, nas tabelas do pipeline.
    pub rows: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Copied {
    #[serde(default)]
    pub done: bool,
    /// Alguma linha já saiu, e a cópia não tem como dizer até onde foi.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub begun: bool,
    /// Resumo das colunas da tabela. Sem os nomes no binlog, só ele diz se a tabela mudou enquanto ninguém lia.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub shape: String,
    /// As colunas da chave que ordenam a cópia, com o tipo e a ordem dos textos. Em outra ordem, `after` pularia linhas.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub key: String,
    /// Só no batch: a hora da última mudança na tabela, antes de a cópia começar. Igual na retomada, nada mudou.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quiet: Option<String>,
    /// A última chave que passou. A cópia segue a ordem da chave, então retomar daqui não repete nem perde linha.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<Vec<String>>,
}

/// Um resumo que não muda entre versões do Pipedeck (FNV-1a). O da biblioteca padrão não promete isso.
pub fn digest<'a>(parts: impl IntoIterator<Item = &'a str>) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    // O separador impede que `ab, c` e `a, bc` deem o mesmo resumo.
    for byte in parts.into_iter().flat_map(|p| p.bytes().chain([0xff])) {
        hash = (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
    }
    hash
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
            log: Some(Log {
                server: "a".into(),
                gtid: Some("x:1-3".into()),
                file: "binlog.000002".into(),
                at: 1 << 33,
                born: Some(1_700_000_000),
            }),
            partial: Some(Partial { gtid: Some("x:4".into()), rows: 3 }),
            tables: BTreeMap::from([
                ("a".to_owned(), Copied { done: true, shape: "9f".into(), ..Copied::default() }),
                (
                    "b".to_owned(),
                    Copied {
                        key: "7a".into(),
                        quiet: Some("2026-01-02 03:04:05".into()),
                        after: Some(vec!["1".into(), "d'água".into()]),
                        ..Copied::default()
                    },
                ),
            ]),
        };
        assert_eq!(Reached::read(&reached.write().expect("grava")).expect("lê"), reached);
    }

    #[test]
    fn resumo_e_estavel_e_separa_as_partes() {
        assert_eq!(digest(["a"]), 0x089b_c907_b544_c769);
        assert_ne!(digest(["ab", "c"]), digest(["a", "bc"]));
    }

    #[test]
    fn posicao_estranha_pede_carga_nova() {
        let error = Reached::read(&Position(serde_json::json!({"lsn": "0/1"}))).expect_err("estranha");
        assert_eq!(error.kind, ErrorKind::PositionLost);
    }

    #[test]
    fn posicao_de_antes_da_hora_do_arquivo_ainda_vale() {
        let old = serde_json::json!({"log": {"server": "a", "file": "binlog.000002", "at": 9}, "tables": {}});
        assert_eq!(Reached::read(&Position(old)).expect("lê").log.expect("binlog").born, None);
    }
}
