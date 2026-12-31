//! O JSON binário do MySQL.
//!
//! O binlog manda um documento na forma em que o servidor guarda. Aqui ele vira o mesmo texto que um `SELECT` dá: uma
//! linha copiada e depois alterada não pode mudar de forma no destino. Uma alteração parcial traz só o que mudou, e
//! ela é aplicada sobre o documento de antes.

use std::fmt::Write as _;

use base64::{Engine, engine::general_purpose::STANDARD};

use crate::image::{decimal_text, packed_date, packed_time};

/// A forma do documento não é a que o servidor escreve.
#[derive(Debug, PartialEq, Eq)]
pub struct Broken;

type Read<T> = Result<T, Broken>;

#[derive(Debug, Clone, PartialEq)]
enum Node {
    /// Número, `true`, `false` ou `null`, já em texto.
    Plain(String),
    Text(String),
    List(Vec<Node>),
    /// Na ordem do servidor: pelo tamanho do nome e depois pelos bytes.
    Object(Vec<(String, Node)>),
}

/// O texto de um documento.
pub fn text(raw: &[u8]) -> Read<String> {
    // O servidor guarda um documento vazio em uma coluna que nunca recebeu valor.
    let node = if raw.is_empty() { Node::Plain("null".into()) } else { Node::read(raw)? };
    let mut out = String::with_capacity(raw.len() + raw.len() / 4);
    node.write(&mut out);
    Ok(out)
}

/// O texto do documento de antes com as alterações aplicadas em ordem.
pub fn patched(before: &[u8], mut changes: &[u8]) -> Read<String> {
    let mut node = Node::read(before)?;
    while let Some((operation, rest)) = changes.split_first() {
        changes = rest;
        let path = std::str::from_utf8(sized(&mut changes)?).map_err(|_| Broken)?;
        let value = if *operation == 2 { None } else { Some(Node::read(sized(&mut changes)?)?) };
        node.change(&legs(path)?, *operation, value)?;
    }
    let mut out = String::new();
    node.write(&mut out);
    Ok(out)
}

/// Um trecho com o tamanho na frente, na forma compacta do protocolo.
fn sized<'a>(from: &mut &'a [u8]) -> Read<&'a [u8]> {
    let (first, rest) = from.split_first().ok_or(Broken)?;
    let extra = match first {
        0..=250 => 0,
        252 => 2,
        253 => 3,
        254 => 8,
        _ => return Err(Broken),
    };
    let (size, rest) = rest.split_at_checked(extra).ok_or(Broken)?;
    let size = if extra == 0 { u64::from(*first) } else { little(size) };
    let (value, rest) = rest.split_at_checked(usize::try_from(size).map_err(|_| Broken)?).ok_or(Broken)?;
    *from = rest;
    Ok(value)
}

fn little(bytes: &[u8]) -> u64 {
    bytes.iter().rev().fold(0, |v, b| v << 8 | u64::from(*b))
}

#[derive(Debug, PartialEq, Eq)]
enum Leg {
    Key(String),
    At(usize),
}

/// `$.a."b c"[2]` em partes.
fn legs(path: &str) -> Read<Vec<Leg>> {
    let mut rest = path.trim_start().strip_prefix('$').ok_or(Broken)?;
    let mut out = Vec::new();
    while !rest.is_empty() {
        if let Some(tail) = rest.strip_prefix('[') {
            let (at, tail) = tail.split_once(']').ok_or(Broken)?;
            out.push(Leg::At(at.trim().parse().map_err(|_| Broken)?));
            rest = tail;
            continue;
        }
        let tail = rest.strip_prefix('.').ok_or(Broken)?;
        let end = if tail.starts_with('"') {
            let mut escaped = false;
            let close = tail.char_indices().skip(1).find(|(_, c)| {
                let ends = *c == '"' && !escaped;
                escaped = *c == '\\' && !escaped;
                ends
            });
            close.ok_or(Broken)?.0 + 1
        } else {
            tail.find(['.', '[']).unwrap_or(tail.len())
        };
        let (key, after) = tail.split_at(end);
        out.push(Leg::Key(if key.starts_with('"') {
            serde_json::from_str(key).map_err(|_| Broken)?
        } else {
            key.to_owned()
        }));
        rest = after;
    }
    Ok(out)
}

impl Node {
    fn read(raw: &[u8]) -> Read<Self> {
        let (kind, body) = raw.split_first().ok_or(Broken)?;
        Self::value(*kind, body, 0)
    }

    fn value(kind: u8, body: &[u8], depth: usize) -> Read<Self> {
        // O servidor recusa documentos com mais de 100 níveis.
        if depth > 128 {
            return Err(Broken);
        }
        macro_rules! number {
            ($t:ty) => {
                <$t>::from_le_bytes(*body.first_chunk().ok_or(Broken)?)
            };
        }
        Ok(match kind {
            0x00..=0x03 => return Self::container(kind & 2 == 0, kind & 1 == 1, body, depth),
            0x04 => Self::Plain(
                match body.first().ok_or(Broken)? {
                    0 => "null",
                    1 => "true",
                    2 => "false",
                    _ => return Err(Broken),
                }
                .into(),
            ),
            0x05 => Self::Plain(number!(i16).to_string()),
            0x06 => Self::Plain(number!(u16).to_string()),
            0x07 => Self::Plain(number!(i32).to_string()),
            0x08 => Self::Plain(number!(u32).to_string()),
            0x09 => Self::Plain(number!(i64).to_string()),
            0x0a => Self::Plain(number!(u64).to_string()),
            0x0b => Self::Plain(double(number!(f64))),
            0x0c => Self::Text(String::from_utf8(variable(body)?.to_vec()).map_err(|_| Broken)?),
            0x0f => {
                let (kind, body) = body.split_first().ok_or(Broken)?;
                opaque(*kind, variable(body)?)?
            }
            _ => return Err(Broken),
        })
    }

    fn container(object: bool, large: bool, body: &[u8], depth: usize) -> Read<Self> {
        let wide = if large { 4 } else { 2 };
        let number = |at: usize, size: usize| -> Read<usize> {
            let bytes = body.get(at..at + size).ok_or(Broken)?;
            usize::try_from(little(bytes)).map_err(|_| Broken)
        };
        let count = number(0, wide)?;
        // Cada item ocupa bytes na tabela: um número maior que o documento é lixo, e não um pedido de memória.
        if count > body.len() {
            return Err(Broken);
        }
        let keys = wide * 2;
        let values = keys + if object { count * (wide + 2) } else { 0 };
        let item = |i: usize| -> Read<Self> {
            let at = values + i * (wide + 1);
            let kind = *body.get(at).ok_or(Broken)?;
            // Um valor pequeno mora na própria tabela.
            let inline = matches!(kind, 0x04..=0x06) || (large && matches!(kind, 0x07 | 0x08));
            let start = if inline { at + 1 } else { number(at + 1, wide)? };
            Self::value(kind, body.get(start..).ok_or(Broken)?, depth + 1)
        };
        if !object {
            return Ok(Self::List((0..count).map(item).collect::<Read<_>>()?));
        }
        let member = |i: usize| -> Read<(String, Self)> {
            let at = keys + i * (wide + 2);
            let (start, size) = (number(at, wide)?, number(at + wide, 2)?);
            let name = body.get(start..start + size).ok_or(Broken)?;
            Ok((String::from_utf8(name.to_vec()).map_err(|_| Broken)?, item(i)?))
        };
        Ok(Self::Object((0..count).map(member).collect::<Read<_>>()?))
    }

    fn change(&mut self, path: &[Leg], operation: u8, value: Option<Self>) -> Read<()> {
        let Some((last, parents)) = path.split_last() else {
            *self = value.ok_or(Broken)?;
            return Ok(());
        };
        let mut place = self;
        for leg in parents {
            place = match (place, leg) {
                (Self::Object(members), Leg::Key(key)) => {
                    &mut members.iter_mut().find(|m| m.0 == *key).ok_or(Broken)?.1
                }
                (Self::List(items), Leg::At(at)) => items.get_mut(*at).ok_or(Broken)?,
                _ => return Err(Broken),
            };
        }
        match (place, last, operation, value) {
            (Self::Object(members), Leg::Key(key), 0, Some(value)) => {
                members.iter_mut().find(|m| m.0 == *key).ok_or(Broken)?.1 = value;
            }
            (Self::Object(members), Leg::Key(key), 1, Some(value)) => {
                let order = |k: &String| (k.len(), k.as_bytes().to_vec());
                let at = members.partition_point(|m| order(&m.0) < order(key));
                members.insert(at, (key.clone(), value));
            }
            (Self::Object(members), Leg::Key(key), 2, None) => {
                members.remove(members.iter().position(|m| m.0 == *key).ok_or(Broken)?);
            }
            (Self::List(items), Leg::At(at), 0, Some(value)) => *items.get_mut(*at).ok_or(Broken)? = value,
            (Self::List(items), Leg::At(at), 1, Some(value)) if *at <= items.len() => items.insert(*at, value),
            (Self::List(items), Leg::At(at), 2, None) if *at < items.len() => _ = items.remove(*at),
            _ => return Err(Broken),
        }
        Ok(())
    }

    fn write(&self, out: &mut String) {
        match self {
            Self::Plain(text) => out.push_str(text),
            Self::Text(text) => quote(text, out),
            Self::List(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    item.write(out);
                }
                out.push(']');
            }
            Self::Object(members) => {
                out.push('{');
                for (i, (name, value)) in members.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    quote(name, out);
                    out.push_str(": ");
                    value.write(out);
                }
                out.push('}');
            }
        }
    }
}

fn quote(text: &str, out: &mut String) {
    // `serde_json` escapa os mesmos caracteres que o servidor.
    match serde_json::to_string(text) {
        Ok(quoted) => out.push_str(&quoted),
        Err(_) => out.push_str("\"\""),
    }
}

/// Um texto com o tamanho em grupos de sete bits na frente.
fn variable(body: &[u8]) -> Read<&[u8]> {
    let mut size = 0_usize;
    for (i, byte) in body.iter().take(5).enumerate() {
        size |= usize::from(byte & 0x7f) << (7 * i);
        if byte & 0x80 == 0 {
            return body.get(i + 1..i + 1 + size).ok_or(Broken);
        }
    }
    Err(Broken)
}

/// A regra do servidor: os dígitos mais curtos, com expoente só para números muito grandes ou muito pequenos.
fn double(value: f64) -> String {
    let short = shortest(value);
    let Some((digits, power)) = short.split_once('e') else { return short };
    let power: i32 = power.parse().unwrap_or(0);
    let places = digits.bytes().filter(u8::is_ascii_digit).count() as i32 - 1 - power;
    // Na casa de 1e15, o servidor só usa o expoente quando não há parte quebrada.
    if (-15..15).contains(&power) || (power == 15 && places > 0) {
        format!("{value:.*}", places.max(1) as usize)
    } else {
        format!("{digits}e{power}")
    }
}

/// Os dígitos mais curtos que devolvem o mesmo número, com expoente. Entre dois textos à mesma distância, o servidor
/// fica com o dígito par e o Rust fica com o de cima. A cópia traz o texto do servidor, e o log precisa dar o mesmo.
fn shortest(value: f64) -> String {
    let short = format!("{value:e}");
    let places = short.bytes().take_while(|b| *b != b'e').filter(u8::is_ascii_digit).count().saturating_sub(1);
    let even = format!("{value:.places$e}");
    if even.parse() == Ok(value) { even } else { short }
}

/// Um valor de um tipo do SQL dentro do documento.
fn opaque(kind: u8, data: &[u8]) -> Read<Node> {
    let packed = || data.first_chunk().map(|b| i64::from_le_bytes(*b)).ok_or(Broken);
    Ok(match kind {
        246 => {
            let [precision, scale, digits @ ..] = data else { return Err(Broken) };
            Node::Plain(decimal_text(digits, *precision, *scale).ok_or(Broken)?)
        }
        10 => Node::Text(packed_date(packed()?).chars().take(10).collect()),
        7 | 12 => Node::Text(packed_date(packed()?)),
        11 => Node::Text(packed_time(packed()?)),
        _ => {
            let mut text = format!("base64:type{kind}:");
            // O servidor quebra a linha a cada 76 letras.
            for (i, part) in STANDARD.encode(data).as_bytes().chunks(76).enumerate() {
                _ = write!(text, "{}{}", if i > 0 { "\n" } else { "" }, String::from_utf8_lossy(part));
            }
            Node::Text(text)
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `{"a": [1, "x"], "bb": null}` como o servidor guarda.
    fn sample() -> Vec<u8> {
        let list = [2, 0, 12, 0, 0x05, 1, 0, 0x0c, 10, 0, 1, b'x'];
        let mut body = vec![2, 0, 0, 0];
        // Nomes em 18 e 19, valores depois deles.
        body.extend([18, 0, 1, 0, 19, 0, 2, 0]);
        body.extend([0x02, 21, 0, 0x04, 0, 0]);
        body.extend(b"abb");
        body.extend(list);
        body[2] = body.len() as u8;
        [vec![0x00], body].concat()
    }

    fn diff(operation: u8, path: &str, value: &[u8]) -> Vec<u8> {
        let mut out = vec![operation, path.len() as u8];
        out.extend(path.as_bytes());
        if operation != 2 {
            out.push(value.len() as u8);
            out.extend(value);
        }
        out
    }

    #[test]
    fn documento_vira_o_texto_do_servidor() {
        assert_eq!(text(&sample()).expect("json"), r#"{"a": [1, "x"], "bb": null}"#);
        assert_eq!(text(&[]).expect("vazio"), "null");
        assert_eq!(text(&[0x0c, 3, b'"', b'\n', 1]).expect("texto"), r#""\"\n\u0001""#);
    }

    #[test]
    fn documento_quebrado_e_erro_e_nao_panico() {
        let good = sample();
        for end in 1..good.len() {
            assert_eq!(text(&good[..end]), Err(Broken), "{end}");
        }
        for at in 0..good.len() {
            for byte in [0, 1, 0x7f, 0xff] {
                let mut bad = good.clone();
                bad[at] = byte;
                _ = text(&bad);
            }
        }
    }

    #[test]
    fn alteracao_parcial_muda_so_o_caminho() {
        let seven = [0x05, 7, 0];
        let changes =
            [diff(0, "$.a[0]", &seven), diff(1, "$.a[2]", &seven), diff(1, "$.\"z z\"", &seven), diff(2, "$.bb", &[])]
                .concat();
        assert_eq!(patched(&sample(), &changes).expect("json"), r#"{"a": [7, "x", 7], "z z": 7}"#);
        assert_eq!(
            patched(&sample(), &diff(1, "$.b", &seven)).expect("json"),
            r#"{"a": [1, "x"], "b": 7, "bb": null}"#
        );
        assert_eq!(patched(&sample(), &diff(0, "$.c", &seven)), Err(Broken));
    }

    #[test]
    fn caminho_com_aspas() {
        assert_eq!(
            legs(r#"$.a."b\".c"[12]"#).expect("caminho"),
            [Leg::Key("a".into()), Leg::Key("b\".c".into()), Leg::At(12)]
        );
        assert!(legs("$.a[").is_err() && legs("a").is_err());
    }

    #[test]
    fn numero_quebrado_segue_a_regra_do_servidor() {
        for (value, text) in [
            (1.0, "1.0"),
            (0.1, "0.1"),
            (-2.5, "-2.5"),
            (1e14, "100000000000000.0"),
            (1e15, "1e15"),
            (1.5e100, "1.5e100"),
            (1e-15, "0.000000000000001"),
            (1e-16, "1e-16"),
            // Empates: o dígito par, e não o de cima.
            (213_962_481_556_425.0 + 0.625, "213962481556425.62"),
            (-2_231_950_654_864_265.0 - 0.25, "-2231950654864265.2"),
            (3_556_161_409_761_907.0, "3.556161409761907e15"),
            (2.251_799_813_685_248e15, "2.251799813685248e15"),
            (5e-324, "5e-324"),
            (f64::MAX, "1.7976931348623157e308"),
        ] {
            assert_eq!(double(value), text);
        }
    }
}
