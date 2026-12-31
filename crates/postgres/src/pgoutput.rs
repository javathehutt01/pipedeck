//! As mensagens do `pgoutput`, na versão 1 do protocolo, com os valores em texto.

use bytes::{Buf, Bytes};
use pipedeck_core::{Error, Result};

use crate::names::Lsn;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Cell {
    Null,
    /// Um valor grande que não mudou. O servidor não manda de novo.
    Unchanged,
    Text(Bytes),
}

pub type Tuple = Vec<Cell>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Relation {
    pub oid: u32,
    pub schema: String,
    pub name: String,
    pub columns: Vec<RelationColumn>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationColumn {
    pub name: String,
    pub oid: u32,
    pub modifier: i32,
    /// Faz parte da identidade da linha na replicação.
    pub identity: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    /// `commit` é o ponto do `COMMIT` da transação, e `at` são microssegundos desde 2000.
    Begin {
        commit: Lsn,
        at: i64,
    },
    /// `end` é o ponto logo depois da transação.
    Commit {
        end: Lsn,
    },
    Relation(Relation),
    Insert {
        relation: u32,
        new: Tuple,
    },
    /// `old` vem quando a identidade mudou, ou sempre com `REPLICA IDENTITY FULL`.
    Update {
        relation: u32,
        old: Option<Tuple>,
        new: Tuple,
    },
    Delete {
        relation: u32,
        old: Tuple,
    },
    Truncate {
        relations: Vec<u32>,
    },
    /// Origem, tipo e o que uma versão nova criar sem mexer nos dados.
    Other,
}

struct Reader(Bytes);

impl Reader {
    fn need(&self, size: usize) -> Result<()> {
        if self.0.len() < size {
            return Err(Error::internal("uma mensagem da replicação chegou incompleta"));
        }
        Ok(())
    }
    fn u8(&mut self) -> Result<u8> {
        self.need(1)?;
        Ok(self.0.get_u8())
    }
    fn u16(&mut self) -> Result<u16> {
        self.need(2)?;
        Ok(self.0.get_u16())
    }
    fn u32(&mut self) -> Result<u32> {
        self.need(4)?;
        Ok(self.0.get_u32())
    }
    fn u64(&mut self) -> Result<u64> {
        self.need(8)?;
        Ok(self.0.get_u64())
    }
    fn text(&mut self) -> Result<String> {
        let end = self.0.iter().position(|b| *b == 0);
        let end = end.ok_or_else(|| Error::internal("um nome da replicação chegou incompleto"))?;
        let raw = self.0.split_to(end);
        self.0.advance(1);
        Ok(String::from_utf8_lossy(&raw).into_owned())
    }
    fn tuple(&mut self) -> Result<Tuple> {
        (0..self.u16()?)
            .map(|_| match self.u8()? {
                b'n' => Ok(Cell::Null),
                b'u' => Ok(Cell::Unchanged),
                b't' => {
                    let size = usize::try_from(self.u32()?).unwrap_or(usize::MAX);
                    self.need(size)?;
                    Ok(Cell::Text(self.0.split_to(size)))
                }
                kind => {
                    Err(Error::internal(format!("a replicação mandou um valor na forma {kind}, que não foi pedida")))
                }
            })
            .collect()
    }
}

impl Message {
    pub fn parse(data: Bytes) -> Result<Self> {
        let mut r = Reader(data);
        let odd = || Error::internal("uma mudança da replicação chegou com outra forma");
        Ok(match r.u8()? {
            b'B' => {
                let commit = Lsn(r.u64()?);
                Self::Begin { commit, at: r.u64()?.cast_signed() }
            }
            b'C' => {
                r.u8()?;
                r.u64()?;
                Self::Commit { end: Lsn(r.u64()?) }
            }
            b'R' => {
                let (oid, schema, name) = (r.u32()?, r.text()?, r.text()?);
                r.u8()?;
                let columns = (0..r.u16()?)
                    .map(|_| {
                        let identity = r.u8()? & 1 == 1;
                        let (name, oid) = (r.text()?, r.u32()?);
                        Ok(RelationColumn { name, oid, modifier: r.u32()?.cast_signed(), identity })
                    })
                    .collect::<Result<_>>()?;
                // Um esquema vazio quer dizer `pg_catalog`.
                let schema = if schema.is_empty() { "pg_catalog".into() } else { schema };
                Self::Relation(Relation { oid, schema, name, columns })
            }
            b'I' => {
                let relation = r.u32()?;
                if r.u8()? != b'N' {
                    return Err(odd());
                }
                Self::Insert { relation, new: r.tuple()? }
            }
            b'U' => {
                let relation = r.u32()?;
                let mut kind = r.u8()?;
                let mut old = None;
                if matches!(kind, b'K' | b'O') {
                    old = Some(r.tuple()?);
                    kind = r.u8()?;
                }
                if kind != b'N' {
                    return Err(odd());
                }
                Self::Update { relation, old, new: r.tuple()? }
            }
            b'D' => {
                let relation = r.u32()?;
                if !matches!(r.u8()?, b'K' | b'O') {
                    return Err(odd());
                }
                Self::Delete { relation, old: r.tuple()? }
            }
            b'T' => {
                let count = r.u32()?;
                r.u8()?;
                Self::Truncate { relations: (0..count).map(|_| r.u32()).collect::<Result<_>>()? }
            }
            b'O' | b'Y' | b'M' => Self::Other,
            // Uma mensagem desconhecida pode ser um dado. Seguir sem entender perderia a mudança.
            kind => return Err(Error::internal(format!("a replicação mandou uma mensagem desconhecida: {kind}"))),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cell(out: &mut Vec<u8>, text: &str) {
        out.push(b't');
        out.extend((text.len() as u32).to_be_bytes());
        out.extend(text.as_bytes());
    }

    #[test]
    fn le_uma_alteracao_com_chave_antiga_e_valor_ausente() {
        let mut raw = vec![b'U', 0, 0, 0, 7, b'K', 0, 2];
        cell(&mut raw, "1");
        raw.extend([b'n', b'N', 0, 2]);
        cell(&mut raw, "2");
        raw.push(b'u');
        let text = |t: &'static str| Cell::Text(Bytes::from_static(t.as_bytes()));
        assert_eq!(
            Message::parse(raw.clone().into()).expect("mensagem"),
            Message::Update {
                relation: 7,
                old: Some(vec![text("1"), Cell::Null]),
                new: vec![text("2"), Cell::Unchanged]
            }
        );
        for cut in 1..raw.len() {
            assert!(Message::parse(raw[..cut].to_vec().into()).is_err(), "cortada em {cut}");
        }
    }

    #[test]
    fn le_a_estrutura_de_uma_tabela() {
        let mut raw = vec![b'R', 0, 0, 0, 9];
        raw.extend(b"public\0Order Items\0d\0\x01\x01id\0");
        raw.extend(23_u32.to_be_bytes());
        raw.extend((-1_i32).to_be_bytes());
        let Message::Relation(relation) = Message::parse(raw.into()).expect("mensagem") else { panic!("tipo") };
        assert_eq!(relation.name, "Order Items");
        assert_eq!(relation.columns, vec![RelationColumn { name: "id".into(), oid: 23, modifier: -1, identity: true }]);
    }

    #[test]
    fn mensagem_desconhecida_para_a_leitura() {
        assert!(Message::parse(Bytes::from_static(b"Z")).is_err());
    }
}
