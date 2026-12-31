//! Leitura de JSON sem passar por ponto flutuante: um número sai com os mesmos dígitos que entrou.

use std::collections::BTreeMap;

use serde_json::value::RawValue;

type Object<'a> = BTreeMap<String, &'a RawValue>;

/// O texto de um valor. Um texto sai sem as aspas, um nulo não sai, e o resto sai como está escrito.
fn plain(raw: &str) -> Option<String> {
    match raw.as_bytes().first() {
        Some(b'"') => serde_json::from_str(raw).ok(),
        Some(b'n') | None => None,
        _ => Some(raw.to_owned()),
    }
}

/// O valor em um caminho com pontos. Um número escolhe um item de uma lista, a partir de zero.
pub fn lookup(document: &str, path: &str) -> Result<Option<String>, ()> {
    let mut raw: &RawValue = serde_json::from_str(document).map_err(|_| ())?;
    for part in path.split('.') {
        let next = match raw.get().as_bytes().first() {
            Some(b'{') => serde_json::from_str::<Object<'_>>(raw.get()).map_err(|_| ())?.remove(part),
            Some(b'[') => {
                let items: Vec<&RawValue> = serde_json::from_str(raw.get()).map_err(|_| ())?;
                part.parse::<usize>().ok().and_then(|i| items.get(i).copied())
            }
            _ => None,
        };
        let Some(next) = next else { return Ok(None) };
        raw = next;
    }
    Ok(plain(raw.get()))
}

/// Quantos níveis um documento pode ter. Cada nível usa a pilha, e um documento sem fim derrubaria o processo inteiro.
pub const DEEPEST: usize = 100;

/// Por que um documento não se abre.
#[derive(Debug, PartialEq, Eq)]
pub enum Closed {
    Invalid,
    TooDeep,
}

/// Visita cada campo do documento, com o nome já junto. Uma lista e um documento vazio contam como um valor só, para
/// nada sumir.
pub fn walk(name: &str, separator: &str, document: &str, visit: &mut impl FnMut(&str, String)) -> Result<(), Closed> {
    let raw: &RawValue = serde_json::from_str(document).map_err(|_| Closed::Invalid)?;
    branch(name, separator, raw, DEEPEST, visit)
}

fn branch(
    name: &str,
    separator: &str,
    raw: &RawValue,
    left: usize,
    visit: &mut impl FnMut(&str, String),
) -> Result<(), Closed> {
    if raw.get().starts_with('{') {
        let object: Object<'_> = serde_json::from_str(raw.get()).map_err(|_| Closed::Invalid)?;
        if !object.is_empty() {
            let left = left.checked_sub(1).ok_or(Closed::TooDeep)?;
            for (key, value) in object {
                branch(&format!("{name}{separator}{key}"), separator, value, left, visit)?;
            }
            return Ok(());
        }
    }
    if let Some(text) = plain(raw.get()) {
        visit(name, text);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numero_sai_com_os_mesmos_digitos() {
        let document = r#"{"a":{"b":1.10000000000000000001},"l":[{"x":"oi"},null]}"#;
        assert_eq!(lookup(document, "a.b"), Ok(Some("1.10000000000000000001".into())));
        assert_eq!(lookup(document, "l.0.x"), Ok(Some("oi".into())));
        assert_eq!(lookup(document, "l.1"), Ok(None));
        assert_eq!(lookup(document, "a.z.k"), Ok(None));
        assert_eq!(lookup("{", "a"), Err(()));
    }

    #[test]
    fn desaninhar_nao_perde_nada() {
        let mut seen = Vec::new();
        let document = r#"{"cidade":"Recife","geo":{"lat":-8.05,"extra":{}},"tags":[1,2],"n":null}"#;
        walk("e", "_", document, &mut |name, value| seen.push(format!("{name}={value}"))).expect("lê");
        assert_eq!(seen, ["e_cidade=Recife", "e_geo_extra={}", "e_geo_lat=-8.05", "e_tags=[1,2]"]);
    }
}
