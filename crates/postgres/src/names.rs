//! Nomes de objetos em SQL e o endereço de um ponto do log.

use std::{fmt, str::FromStr};

use pipedeck_core::{Error, Result};
use serde::{Deserialize, Serialize};

/// O Postgres corta um nome maior que isto sem avisar, e dois nomes longos viram o mesmo.
pub const MAX_NAME: usize = 63;

/// Um nome entre aspas: aceita maiúscula, espaço e aspas.
pub fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Um texto entre apóstrofos. A sessão usa `standard_conforming_strings`, então a barra invertida é um caractere comum.
pub fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

pub fn check_name(name: &str) -> Result<()> {
    if name.is_empty() || name.contains('\0') {
        return Err(Error::invalid("Um nome de tabela ou coluna está vazio.").with_fix("Preencha o nome."));
    }
    if name.len() > MAX_NAME {
        return Err(Error::invalid(format!("O nome {name} passa de {MAX_NAME} bytes, o limite do Postgres."))
            .with_fix("Use um nome mais curto."));
    }
    Ok(())
}

/// Uma tabela com o esquema dela.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TableName {
    pub schema: String,
    pub name: String,
}

impl TableName {
    pub fn new(schema: impl Into<String>, name: impl Into<String>) -> Self {
        Self { schema: schema.into(), name: name.into() }
    }

    /// Lê `esquema.tabela` ou `tabela`. O primeiro ponto separa as partes, e aspas protegem um ponto no nome.
    pub fn parse(text: &str, default_schema: &str) -> Result<Self> {
        let text = text.trim();
        let (first, rest) = take_part(text)?;
        let table = match rest {
            Some(rest) => {
                let name = match take_part(rest)? {
                    (part, None) => part,
                    // Sem aspas, os outros pontos fazem parte do nome da tabela.
                    _ => rest.to_owned(),
                };
                Self::new(first, name)
            }
            None => Self::new(default_schema, first),
        };
        check_name(&table.schema)?;
        check_name(&table.name)?;
        Ok(table)
    }

    pub fn sql(&self) -> String {
        format!("{}.{}", ident(&self.schema), ident(&self.name))
    }
}

/// Uma parte do nome e o que vem depois do ponto.
fn take_part(text: &str) -> Result<(String, Option<&str>)> {
    let Some(quoted) = text.strip_prefix('"') else {
        return Ok(match text.split_once('.') {
            Some((a, b)) => (a.to_owned(), Some(b)),
            None => (text.to_owned(), None),
        });
    };
    let mut part = String::new();
    let mut chars = quoted.char_indices().peekable();
    while let Some((at, c)) = chars.next() {
        if c != '"' {
            part.push(c);
        } else if chars.next_if(|(_, next)| *next == '"').is_some() {
            part.push('"');
        } else {
            let rest = &quoted[at + 1..];
            return match rest.strip_prefix('.') {
                Some(rest) => Ok((part, Some(rest))),
                None if rest.is_empty() => Ok((part, None)),
                None => Err(Error::invalid(format!("O nome {text} tem texto depois das aspas."))),
            };
        }
    }
    Err(Error::invalid(format!("O nome {text} abre aspas e não fecha.")))
}

/// A forma que a tela mostra e que [`TableName::parse`] lê de volta.
impl fmt::Display for TableName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.schema.contains(['.', '"']) {
            f.write_str(&ident(&self.schema))?
        } else {
            f.write_str(&self.schema)?
        }
        f.write_str(".")?;
        if self.name.starts_with('"') { f.write_str(&ident(&self.name)) } else { f.write_str(&self.name) }
    }
}

/// Um ponto do log do Postgres.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Lsn(pub u64);

impl fmt::Display for Lsn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:X}/{:X}", self.0 >> 32, self.0 & 0xFFFF_FFFF)
    }
}

impl FromStr for Lsn {
    type Err = Error;
    fn from_str(text: &str) -> Result<Self> {
        let parts = text
            .split_once('/')
            .and_then(|(high, low)| Some((u32::from_str_radix(high, 16).ok()?, u32::from_str_radix(low, 16).ok()?)));
        let (high, low) = parts.ok_or_else(|| Error::internal(format!("o ponto do log {text} não é válido")))?;
        Ok(Self(u64::from(high) << 32 | u64::from(low)))
    }
}

impl Serialize for Lsn {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Lsn {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        String::deserialize(d)?.parse().map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nome_vai_e_volta() {
        for (schema, name) in [
            ("public", "orders"),
            ("public", "Order Items"),
            ("a.b", "c"),
            ("public", "a.b"),
            ("x\"y", "\"z\""),
            ("p", "\""),
        ] {
            let table = TableName::new(schema, name);
            assert_eq!(TableName::parse(&table.to_string(), "outro").expect("nome"), table, "{table}");
        }
        assert_eq!(TableName::parse("orders", "loja").expect("nome"), TableName::new("loja", "orders"));
        assert_eq!(TableName::parse("\"a.b\"", "loja").expect("nome"), TableName::new("loja", "a.b"));
    }

    #[test]
    fn nome_ruim_e_erro() {
        for text in ["", "a.", ".b", "\"a", "\"a\"b", &"x".repeat(64)] {
            assert!(TableName::parse(text, "public").is_err(), "{text}");
        }
    }

    #[test]
    fn aspas_nao_escapam_do_sql() {
        assert_eq!(TableName::new("public", "a\"; DROP TABLE x; --").sql(), "\"public\".\"a\"\"; DROP TABLE x; --\"");
        assert_eq!(literal("d'água \\"), "'d''água \\'");
    }

    #[test]
    fn ponto_do_log_vai_e_volta() {
        let lsn: Lsn = "16/B374D848".parse().expect("lsn");
        assert_eq!(lsn.0, 0x16_B374_D848);
        assert_eq!(lsn.to_string(), "16/B374D848");
        assert!("16".parse::<Lsn>().is_err());
    }
}
