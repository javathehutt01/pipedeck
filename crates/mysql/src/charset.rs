//! Do conjunto de caracteres da coluna para UTF-8.
//!
//! Um `SELECT` já chega em UTF-8. O binlog manda os bytes da coluna, como estão no disco.

use std::{
    borrow::Cow,
    collections::HashMap,
    sync::{Arc, Mutex, PoisonError},
};

use pipedeck_core::{Error, Result};

use crate::{conn::Session, names::hex};

#[derive(Debug, Clone)]
pub enum Charset {
    Utf8,
    /// Um byte por letra, com a tabela que o próprio servidor deu. `None`: o byte não é uma letra.
    Single(Arc<[Option<char>]>),
    /// `true`: o byte menor vem primeiro.
    Utf16(bool),
    Utf32,
}

impl Charset {
    /// `None`: os bytes não são um texto neste conjunto.
    pub fn decode<'a>(&self, raw: &'a [u8]) -> Option<Cow<'a, [u8]>> {
        match self {
            Self::Utf8 => std::str::from_utf8(raw).ok().map(|_| Cow::Borrowed(raw)),
            Self::Single(_) if raw.is_ascii() => Some(Cow::Borrowed(raw)),
            Self::Single(table) => {
                let text: Option<String> = raw.iter().map(|b| table[usize::from(*b)]).collect();
                text.map(|t| Cow::Owned(t.into_bytes()))
            }
            Self::Utf16(little) => {
                let (pairs, rest) = raw.as_chunks::<2>();
                let units = pairs.iter().map(|p| if *little { u16::from_le_bytes(*p) } else { u16::from_be_bytes(*p) });
                let text: Option<String> = char::decode_utf16(units).map(Result::ok).collect();
                text.filter(|_| rest.is_empty()).map(|t| Cow::Owned(t.into_bytes()))
            }
            Self::Utf32 => {
                let (words, rest) = raw.as_chunks::<4>();
                let text: Option<String> = words.iter().map(|w| char::from_u32(u32::from_be_bytes(*w))).collect();
                text.filter(|_| rest.is_empty()).map(|t| Cow::Owned(t.into_bytes()))
            }
        }
    }
}

pub const NOT_LETTERS: &str = "o texto tem bytes que não são letras no conjunto de caracteres da coluna";

/// Conjuntos em que um byte guardado pode não ser uma letra. O `latin1` do MySQL tem uma letra para cada byte, e os
/// outros são conferidos na gravação.
pub fn lossy(name: &str) -> bool {
    !matches!(name, "" | "utf8mb4" | "utf8mb3" | "utf8" | "binary" | "latin1" | "utf16" | "utf16le" | "utf32" | "ucs2")
}

/// Conjuntos com um número variável de bytes por letra. As tabelas deles não cabem aqui.
pub fn supported(name: &str) -> bool {
    !matches!(name, "big5" | "cp932" | "eucjpms" | "euckr" | "gb18030" | "gb2312" | "gbk" | "sjis" | "ujis")
}

/// Os conjuntos que o servidor já explicou.
#[derive(Default)]
pub struct Charsets(Mutex<HashMap<String, Charset>>);

impl Charsets {
    pub async fn get(&self, session: &mut Session, name: &str) -> Result<Charset> {
        match name {
            "" | "utf8mb4" | "utf8mb3" | "utf8" | "ascii" | "binary" => return Ok(Charset::Utf8),
            "utf16" | "ucs2" => return Ok(Charset::Utf16(false)),
            "utf16le" => return Ok(Charset::Utf16(true)),
            "utf32" => return Ok(Charset::Utf32),
            _ if !supported(name) => {
                return Err(Error::invalid(format!("O modo contínuo não lê o conjunto de caracteres {name}."))
                    .with_fix("Converta as colunas para utf8mb4, ou use o modo batch."));
            }
            _ => {}
        }
        if let Some(known) = self.0.lock().unwrap_or_else(PoisonError::into_inner).get(name) {
            return Ok(known.clone());
        }
        const WHAT: &str = "ler um conjunto de caracteres";
        let odd = || {
            Error::invalid(format!("O servidor não explicou o conjunto de caracteres {name}."))
                .with_fix("Converta as colunas para utf8mb4, ou use o modo batch.")
        };
        if !name.bytes().all(|b| b.is_ascii_alphanumeric()) {
            return Err(odd());
        }
        let all: Vec<u8> = (0..=255).collect();
        let sql = format!("SELECT CONVERT(CONVERT(X'{}' USING {name}) USING utf8mb4)", hex(&all));
        let text: Option<String> = session.value(WHAT, &sql, ()).await?;
        // O servidor troca por `?` o que não é uma letra. A interrogação de verdade é uma só.
        let table: Vec<Option<char>> = text
            .unwrap_or_default()
            .chars()
            .enumerate()
            .map(|(i, c)| (c != '?' || i == usize::from(b'?')).then_some(c))
            .collect();
        // Um conjunto em que os 128 primeiros não são ASCII não usa o caminho curto de `decode`.
        let ascii = table.iter().take(128).enumerate().all(|(i, c)| c.is_some_and(|c| c as usize == i));
        if table.len() != 256 || !ascii {
            return Err(odd());
        }
        let charset = Charset::Single(table.into());
        self.0.lock().unwrap_or_else(PoisonError::into_inner).insert(name.to_owned(), charset.clone());
        Ok(charset)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(charset: &Charset, raw: &[u8]) -> Option<String> {
        charset.decode(raw).map(|t| String::from_utf8(t.into_owned()).expect("utf-8"))
    }

    #[test]
    fn cada_conjunto_vira_utf8_ou_recusa() {
        let mut table: Vec<Option<char>> = (0..=255_u8).map(|b| Some(char::from(b))).collect();
        table[0x81] = None;
        let latin = Charset::Single(table.into());
        assert_eq!(read(&latin, b"ol\xe1").as_deref(), Some("olá"));
        assert_eq!(read(&latin, b"\x81"), None);
        assert_eq!(read(&Charset::Utf16(false), &[0, b'a', 0xd8, 0x3d, 0xde, 0x00]).as_deref(), Some("a😀"));
        assert_eq!(read(&Charset::Utf16(true), &[b'a', 0]).as_deref(), Some("a"));
        assert_eq!(read(&Charset::Utf16(false), &[0]), None);
        assert_eq!(read(&Charset::Utf32, &[0, 1, 0xf6, 0]).as_deref(), Some("😀"));
        assert_eq!(read(&Charset::Utf8, b"\xff"), None);
    }
}
