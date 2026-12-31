//! Nomes de tabelas e valores em SQL.

use std::fmt;

use pipedeck_core::{Error, Result};

/// O MySQL recusa um nome maior que isto, em caracteres.
pub const MAX_NAME: usize = 64;

/// Um nome entre crases: aceita maiúscula, espaço e crase.
pub fn ident(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

pub fn idents(names: &[String]) -> String {
    names.iter().map(|n| ident(n)).collect::<Vec<_>>().join(", ")
}

/// Um texto em SQL. A forma hexadecimal não depende de `NO_BACKSLASH_ESCAPES` e não tem como escapar das aspas.
pub fn literal(text: &str) -> String {
    format!("_utf8mb4 X'{}'", hex(text.as_bytes()))
}

pub fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(DIGITS[usize::from(b >> 4)].into());
        out.push(DIGITS[usize::from(b & 15)].into());
    }
    out
}

pub fn check_name(name: &str) -> Result<()> {
    if name.is_empty() || name.contains('\0') {
        return Err(Error::invalid("Um nome de tabela ou coluna está vazio.").with_fix("Preencha o nome."));
    }
    if name.chars().count() > MAX_NAME {
        return Err(Error::invalid(format!("O nome {name} passa de {MAX_NAME} caracteres, o limite do MySQL."))
            .with_fix("Use um nome mais curto."));
    }
    if name.ends_with(' ') {
        return Err(Error::invalid(format!("O nome \"{name}\" termina com espaço, e o MySQL não aceita."))
            .with_fix("Tire o espaço do fim."));
    }
    Ok(())
}

/// Uma tabela com o banco dela.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TableName {
    pub database: String,
    pub name: String,
}

impl TableName {
    pub fn new(database: impl Into<String>, name: impl Into<String>) -> Self {
        Self { database: database.into(), name: name.into() }
    }

    /// Lê `tabela` ou `banco.tabela`. O primeiro ponto separa as partes.
    pub fn parse(text: &str, default_database: &str) -> Result<Self> {
        let text = text.trim();
        let table = match text.split_once('.') {
            Some((database, name)) => Self::new(database, name),
            None => Self::new(default_database, text),
        };
        check_name(&table.database)?;
        check_name(&table.name)?;
        Ok(table)
    }

    pub fn sql(&self) -> String {
        format!("{}.{}", ident(&self.database), ident(&self.name))
    }

    /// O nome como a pessoa escreve quando o banco é o do conector.
    pub fn short(&self, database: &str) -> String {
        if self.database == database && !self.name.contains('.') { self.name.clone() } else { self.to_string() }
    }
}

impl fmt::Display for TableName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.database, self.name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nome_vai_e_volta() {
        let table = TableName::parse("Pedidos", "loja").expect("nome");
        assert_eq!(table, TableName::new("loja", "Pedidos"));
        assert_eq!(table.short("loja"), "Pedidos");
        assert_eq!(table.short("outro"), "loja.Pedidos");
        let dotted = TableName::new("loja", "a.b");
        assert_eq!(TableName::parse(&dotted.short("loja"), "loja").expect("nome"), dotted);
        assert_eq!(TableName::new("l`x", "t").sql(), "`l``x`.`t`");
        assert!(TableName::parse("", "loja").is_err());
        assert!(TableName::parse(&"ã".repeat(65), "loja").is_err());
        assert!(TableName::parse(&"ã".repeat(64), "loja").is_ok());
    }

    #[test]
    fn texto_nao_escapa_das_aspas() {
        assert_eq!(literal("a'\\"), "_utf8mb4 X'61275C'");
    }
}
