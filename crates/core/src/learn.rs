//! JSON em texto vira valores com tipo, sem perder dígitos, e o esquema aprende com o começo da leitura.
//!
//! Serve a quem lê texto sem esquema, como uma mensagem do Kafka ou uma linha de um arquivo. O `serde_json` guarda um
//! número com casas em um `f64` e arredonda o que não cabe. Aqui um número assim vira [`Kind::Decimal`], em texto.

use std::{collections::HashSet, fmt};

use serde::{
    Deserialize, Deserializer, Serialize,
    de::{MapAccess, Visitor},
};
use serde_json::{Map, Value, value::RawValue};

use crate::infer::{Cell, Inferred, Kind};

/// Os campos de um registro, na ordem em que vieram.
pub type Cells = Vec<(String, Cell)>;

/// Até aqui, um campo novo ainda vira coluna. Depois, ele vai para `_extra`.
const LEARNING: u64 = 1000;

struct Fields<'a>(Vec<(String, &'a RawValue)>);

impl<'de: 'a, 'a> Deserialize<'de> for Fields<'a> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Seen;
        impl<'de> Visitor<'de> for Seen {
            type Value = Fields<'de>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("um objeto")
            }
            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut fields = Vec::with_capacity(map.size_hint().unwrap_or(16));
                while let Some(field) = map.next_entry()? {
                    fields.push(field);
                }
                Ok(Fields(fields))
            }
        }
        d.deserialize_map(Seen)
    }
}

/// Lê um objeto JSON. O erro é o motivo da recusa, em português e sem o valor.
pub fn cells(text: &[u8]) -> Result<Cells, String> {
    let Fields(fields) = serde_json::from_slice(text).map_err(|e| match e.classify() {
        serde_json::error::Category::Data => "O registro não é um objeto JSON.".to_owned(),
        _ => format!("O registro não é um JSON válido, na coluna {} do texto.", e.column()),
    })?;
    fields
        .into_iter()
        .map(|(name, raw)| match cell(raw) {
            Ok(cell) => Ok((name, cell)),
            Err(reason) => Err(format!("O campo {name} {reason}")),
        })
        .collect()
}

/// Um valor JSON solto, como a chave de uma mensagem. `None`: o texto não é JSON.
pub fn scalar(text: &[u8]) -> Option<Cell> {
    cell(serde_json::from_slice(text).ok()?).ok()
}

fn cell(raw: &RawValue) -> Result<Cell, String> {
    let text = raw.get();
    Ok(match text.as_bytes().first() {
        // Um número fora do alcance do `f64` também não é exato.
        Some(b'-' | b'0'..=b'9') if !exact(text) => Cell::new(Kind::Decimal, text),
        // Um documento fica como veio: ele pode ter números longos por dentro.
        Some(b'{' | b'[') => Cell::raw_json(raw.to_owned()),
        // Aqui só falha um texto com um código Unicode pela metade.
        _ => Cell::from(&serde_json::from_str::<Value>(text).map_err(|_| "não é um JSON válido.".to_owned())?),
    })
}

/// Informa se o número passa por um inteiro de 64 bits ou por um `f64` e volta com os mesmos dígitos.
///
/// Um `f64` a meio caminho entre dois textos curtos pode ser escrito dos dois jeitos: o Rust e o `serde_json` escolhem
/// jeitos diferentes. Os dois são o mesmo valor, e quem manda pode usar qualquer um.
fn exact(number: &str) -> bool {
    if number.parse::<i64>().is_ok() || number.parse::<u64>().is_ok() {
        return true;
    }
    let Some(f) = number.parse::<f64>().ok().filter(|f| f.is_finite()) else { return false };
    let given = digits(number);
    given == digits(&format!("{f:e}")) || given == digits(&Value::from(f).to_string())
}

/// Os dígitos que contam e o expoente deles. `1.50` e `15e-1` são iguais.
fn digits(number: &str) -> Option<(String, i64)> {
    let (mantissa, exponent) =
        number.trim_start_matches('-').split_once(['e', 'E']).unwrap_or((number.trim_start_matches('-'), "0"));
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let exponent: i64 = exponent.parse().ok()?;
    let all = format!("{whole}{fraction}");
    let short = all.trim_end_matches('0');
    let dropped = i64::try_from(all.len() - short.len()).ok()?;
    let short = short.trim_start_matches('0').to_owned();
    if short.is_empty() {
        return Some((short, 0));
    }
    Some((short, exponent.checked_sub(i64::try_from(fraction.len()).ok()?)?.checked_add(dropped)?))
}

/// Os campos de volta em um objeto, para a fila de erros. Um número longo e um documento saem como texto, com todos os
/// dígitos.
pub fn record(cells: &Cells) -> Value {
    Value::Object(cells.iter().map(|(name, cell)| (name.clone(), cell.value.clone())).collect::<Map<_, _>>())
}

/// O esquema de um objeto e quanto dele já se viu. Vai dentro da posição, e a retomada continua com o mesmo.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Learner {
    pub inferred: Inferred,
    seen: u64,
}

impl Learner {
    /// Aprende com as primeiras linhas. As do primeiro lote escolhem os tipos. Nas seguintes só entram campos novos,
    /// porque o destino já criou as colunas. As chaves ficam com o primeiro tipo que apareceu.
    pub fn observe<'a>(&mut self, rows: impl Iterator<Item = &'a Cells>, keys: &[String]) {
        if self.seen >= LEARNING {
            return;
        }
        let known: HashSet<String> = self.inferred.schema().fields().iter().map(|f| f.name().clone()).collect();
        let mut pinned: HashSet<&str> = HashSet::new();
        for row in rows {
            self.seen += 1;
            for (name, cell) in row {
                if known.contains(name) || cell.kind == Kind::Null || pinned.contains(name.as_str()) {
                    continue;
                }
                match keys.iter().find(|k| *k == name) {
                    Some(key) => {
                        self.inferred.pin(name, cell.kind);
                        pinned.insert(key);
                    }
                    None => self.inferred.observe_kind(name, cell.kind),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use serde_json::json;

    use super::*;

    fn read(text: &str) -> Cells {
        cells(text.as_bytes()).expect("lê")
    }

    #[test]
    fn numero_longo_vira_decimal_com_todos_os_digitos() {
        let row = read(
            r#"{"a": 1.10000000000000000001, "b": 123456789012345678901234567890, "c": 1.50, "d": -0.1, "e": 1e400, "f": 7}"#,
        );
        let kinds: Vec<Kind> = row.iter().map(|(_, c)| c.kind).collect();
        assert_eq!(kinds, [Kind::Decimal, Kind::Decimal, Kind::Float, Kind::Float, Kind::Decimal, Kind::Int]);
        assert_eq!(row[0].1.value, json!("1.10000000000000000001"));
        assert_eq!(row[1].1.value, json!("123456789012345678901234567890"));
        assert_eq!(row[4].1.value, json!("1e400"));
    }

    #[test]
    fn numero_a_meio_caminho_vale_dos_dois_jeitos() {
        // O `f64` é 2029675407511568,25.
        assert!(exact("2029675407511568.2") && exact("2029675407511568.3"));
        // Este não volta com os mesmos dígitos, e segue como decimal.
        assert!(!exact("2029675407511568.31"));
    }

    #[test]
    fn documento_guarda_todos_os_digitos() {
        let mut learner = Learner::default();
        let row = read(r#"{"id": 1, "doc": {"n": [1.10000000000000000001]}}"#);
        learner.observe([&row].into_iter(), &[]);
        assert_eq!(record(&row)["doc"], json!(r#"{"n": [1.10000000000000000001]}"#));
        let batch = learner.inferred.decode_cells([Ok(row)]).expect("lote").batch;
        let line = crate::json::encode_row(&batch, 0).expect("linha");
        assert_eq!(line["doc"], json!(r#"{"n": [1.10000000000000000001]}"#));
    }

    #[test]
    fn texto_quebrado_tem_motivo_sem_o_valor() {
        for text in ["{\"cpf\": \"529", "[1]", "529", "", "{\"a\": 529982}x"] {
            let reason = cells(text.as_bytes()).expect_err(text);
            assert!(!reason.contains("529"), "{reason}");
        }
    }

    #[test]
    fn campo_repetido_nao_some() {
        assert_eq!(read(r#"{"a": 1, "a": 2}"#).len(), 2);
    }

    #[test]
    fn depois_do_primeiro_lote_so_entram_campos_novos() {
        let mut learner = Learner::default();
        let keys = ["id".to_owned()];
        learner.observe([read(r#"{"id": 1, "a": 1}"#), read(r#"{"id": "x", "a": 1.5}"#)].iter(), &keys);
        let first = learner.inferred.schema();
        learner.observe([read(r#"{"id": 2, "a": "texto", "b": true}"#)].iter(), &keys);
        let second = learner.inferred.schema();
        for name in ["id", "a"] {
            assert_eq!(first.field_with_name(name).expect(name), second.field_with_name(name).expect(name));
        }
        assert!(second.field_with_name("b").is_ok());
        assert_eq!(second.field_with_name("id").expect("id").data_type(), &arrow::datatypes::DataType::Int64);
        let many: Vec<Cells> = (0..LEARNING).map(|_| read(r#"{"id": 1}"#)).collect();
        learner.observe(many.iter(), &keys);
        learner.observe([read(r#"{"c": 1}"#)].iter(), &keys);
        assert!(learner.inferred.schema().field_with_name("c").is_err());
    }

    proptest! {
        #[test]
        fn todo_f64_e_exato(f in any::<f64>().prop_filter("finito", |f| f.is_finite())) {
            prop_assert!(exact(&serde_json::to_string(&f).expect("texto")));
        }

        #[test]
        fn digitos_nao_dependem_da_forma(n in 1_u64..1_000_000, zeros in 0_usize..5) {
            let plain = format!("{n}.{}", "0".repeat(zeros + 1));
            prop_assert_eq!(digits(&plain), digits(&format!("{n}e0")));
        }
    }
}
