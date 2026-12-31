//! Uma entrega vira, no máximo, uma linha por chave.
//!
//! Um `MERGE` custa segundos, então cada tabela tem um só por entrega. As mudanças de uma chave se juntam aqui, na ordem:
//! se a mais nova não trouxe uma coluna, o valor vem da mudança anterior ou, na falta dela, continua o do destino.

use std::collections::HashMap;

use pipedeck_core::{ChangeBatch, Op, Result, driver::RowReject};
use serde_json::Value;

use crate::{dest::ROW, encode::Slot};

/// Por que uma linha grande demais fica de fora.
pub const LARGE: &str = "A linha passa de 90 MB, e o BigQuery não a recebe.";

/// O lugar de uma linha na entrega: o lote e a posição.
type Place = (usize, usize);

/// Um lote com o caminho de cada coluna até o destino.
pub struct Bound {
    pub batch: ChangeBatch,
    /// Para cada coluna do destino, na ordem de `slots`: a coluna do lote e a ligação dela.
    pub columns: Vec<Option<(usize, Slot)>>,
    /// As colunas que a origem não mandou, na ordem de `slots`.
    pub unset: Vec<bool>,
}

impl Bound {
    fn complete(&self) -> bool {
        self.batch.unset.is_empty()
    }
}

/// O estado final de uma chave.
pub struct Final {
    pub delete: bool,
    /// A chave foi apagada antes nesta mesma entrega: nada do que o destino tem vale mais.
    replaced: bool,
    /// Só vale se a linha já existe no destino: falta um valor que a origem não mandou.
    pub partial: bool,
    /// As mudanças que formam a linha, da mais nova para a mais velha.
    pub parts: Vec<Place>,
}

pub struct Folded {
    pub rows: Vec<Final>,
    pub refused: Vec<RowReject>,
}

/// Confere cada valor e junta as mudanças. `keys` tem as posições das chaves em `slots`, e `lost` é uma coluna obrigatória
/// do destino que nenhum lote trouxe.
pub fn fold(table: usize, batches: &[Bound], keys: &[usize], slots: &[Slot], lost: Option<&str>) -> Result<Folded> {
    let width = slots.len();
    let mut rows: Vec<Final> = Vec::new();
    let mut refused = Vec::new();
    let mut known: HashMap<String, usize> = HashMap::new();
    for (b, bound) in batches.iter().enumerate() {
        for r in 0..bound.batch.len() {
            let mut refuse = |reason: String| refused.push(RowReject { table, batch: b, row: r, reason });
            let delete = bound.batch.op(r)? == Op::Delete;
            let key = match key(bound, keys, r).and_then(|k| check(bound, delete, r).map(|()| k)) {
                Ok(key) => key,
                Err(reason) => {
                    refuse(reason);
                    continue;
                }
            };
            if keys.is_empty() {
                if delete || !bound.complete() {
                    refuse("Sem chave, não há como achar no destino a linha que mudou.".into());
                } else if let Some(name) = needed(batches, &[(b, r)], slots, lost) {
                    refuse(short(name));
                } else {
                    rows.push(Final { delete, replaced: true, partial: false, parts: vec![(b, r)] });
                }
                continue;
            }
            let old = known.get(&key).copied();
            let mut new = Final { delete, replaced: false, partial: false, parts: vec![(b, r)] };
            if !delete {
                match old.map(|i| &rows[i]) {
                    Some(old) if old.delete => new.replaced = true,
                    Some(old) => {
                        new.replaced = old.replaced;
                        if bound.columns.iter().any(Option::is_none) {
                            new.parts.extend(&old.parts);
                        }
                    }
                    None => {}
                }
                let based = new.replaced || new.parts.iter().any(|(b, _)| batches[*b].complete());
                let lacks = |c| missing(batches, &new.parts, c) && new.parts.iter().any(|(b, _)| batches[*b].unset[c]);
                new.partial = !based && (0..width).any(lacks);
                let gone = old.is_some_and(|i| rows[i].delete);
                if gone && !bound.complete() {
                    refuse(absent(bound));
                    continue;
                }
                // Sem uma coluna obrigatória, só dá para mudar uma linha que já existe. Uma linha nova faria o BigQuery
                // recusar a entrega inteira.
                if let Some(name) = needed(batches, &new.parts, slots, lost) {
                    if new.replaced {
                        refuse(short(name));
                        continue;
                    }
                    new.partial = true;
                }
            }
            match old {
                Some(i) => rows[i] = new,
                None => {
                    known.insert(key, rows.len());
                    rows.push(new);
                }
            }
        }
    }
    Ok(Folded { rows, refused })
}

/// Por que uma linha que só servia para mudar outra ficou sem par no destino.
pub fn orphan(batches: &[Bound], row: &Final, slots: &[Slot], lost: Option<&str>, batch: usize) -> String {
    needed(batches, &row.parts, slots, lost).map_or_else(|| absent(&batches[batch]), short)
}

fn short(name: &str) -> String {
    format!("A coluna {name} é obrigatória no destino, não veio nesta linha, e a linha não existe lá.")
}

/// A coluna obrigatória que nenhuma mudança da linha trouxe.
fn needed<'a>(batches: &[Bound], parts: &[Place], slots: &'a [Slot], lost: Option<&'a str>) -> Option<&'a str> {
    let found = slots.iter().enumerate().find(|(c, s)| s.required && missing(batches, parts, *c));
    found.map(|(_, s)| s.name.as_str()).or(lost)
}

/// Por que uma linha incompleta não entra quando o destino não tem o resto dela.
pub fn absent(bound: &Bound) -> String {
    format!(
        "A origem não mandou {}, que não mudou, e a linha não existe no destino. Use REPLICA IDENTITY FULL na tabela de \
         origem.",
        bound.batch.unset.join(", ")
    )
}

fn missing(batches: &[Bound], parts: &[Place], column: usize) -> bool {
    parts.iter().all(|(b, _)| batches[*b].columns[column].is_none())
}

fn key(bound: &Bound, keys: &[usize], row: usize) -> Result<String, String> {
    let mut text = String::new();
    for k in keys {
        let Some((at, slot)) = &bound.columns[*k] else {
            return Err("A mudança veio sem uma coluna da chave.".into());
        };
        let part = slot.key(bound.batch.rows.column(*at), row)?;
        // O tamanho na frente separa ("a", "bc") de ("ab", "c").
        text.push_str(&part.len().to_string());
        text.push(':');
        text.push_str(&part);
    }
    Ok(text)
}

fn check(bound: &Bound, delete: bool, row: usize) -> Result<(), String> {
    // De uma exclusão só a chave tem valor garantido, e ela já foi conferida.
    if delete {
        return Ok(());
    }
    let mut size = 0;
    for (at, slot) in bound.columns.iter().flatten() {
        let array = bound.batch.rows.column(*at);
        if !array.is_null(row) {
            let text = slot.text(array, row)?;
            // Um caractere de controle vira seis no arquivo. Contar cada um só vale a pena perto do limite.
            size += if text.len() > ROW / 64 { escaped(&text) } else { text.len() };
        } else if slot.required {
            return Err(format!("A coluna {} é obrigatória no destino e veio vazia.", slot.name));
        }
    }
    // Recusada aqui, a linha não toma o lugar da versão anterior da mesma chave, que cabe.
    if size > ROW { Err(LARGE.into()) } else { Ok(()) }
}

/// O tamanho de um texto dentro de um JSON.
fn escaped(text: &str) -> usize {
    let size = |b: u8| match b {
        b'"' | b'\\' | b'\n' | b'\r' | b'\t' | 8 | 12 => 2,
        0..32 => 6,
        _ => 1,
    };
    text.bytes().map(size).sum()
}

impl Folded {
    /// Escreve uma linha da tabela de apoio: `n` é o número dela, `d` é uma exclusão, `p` é uma linha incompleta, `k` são
    /// as colunas em que vale o que o destino já tem, e `c0`, `c1`... são os valores.
    pub fn line(&self, n: usize, batches: &[Bound], keys: &[usize], width: usize, out: &mut Vec<u8>) {
        use std::io::Write;
        let row = &self.rows[n];
        // Gravar em um `Vec` não falha.
        _ = write!(out, "{{\"n\":{n},\"d\":{},\"p\":{}", row.delete, row.partial);
        let mut kept = Vec::new();
        for c in 0..width {
            if row.delete && !keys.contains(&c) {
                continue;
            }
            let found =
                row.parts.iter().find_map(|(b, r)| batches[*b].columns[c].as_ref().map(|(at, s)| (*b, *r, *at, s)));
            let Some((b, r, at, slot)) = found else {
                if !row.replaced {
                    kept.push(c);
                }
                continue;
            };
            let array = batches[b].batch.rows.column(at);
            // `fold` já recusou as linhas com um valor ruim.
            if let Some(Ok(text)) = (!arrow::array::Array::is_null(array, r)).then(|| slot.text(array, r)) {
                _ = write!(out, ",\"c{c}\":");
                _ = serde_json::to_writer(&mut *out, &*text);
            }
        }
        if !kept.is_empty() {
            _ = write!(out, ",\"k\":{}", Value::from(kept));
        }
        out.extend_from_slice(b"}\n");
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::{
        array::{ArrayRef, Int64Array, RecordBatch, StringArray, UInt8Array},
        datatypes::{DataType, Field, Schema},
    };
    use serde_json::json;

    use super::*;
    use crate::{encode::bind, types::Column};

    /// Um lote de `id, a, b`. `None` na lista de nomes tira a coluna, e `unset` diz se a origem avisou.
    fn batch(rows: &[(i64, u8, &str)], b: Option<&str>, unset: bool) -> Bound {
        let slot = |name: &str, kind: &str, t: DataType| {
            bind(&Field::new(name, t, true), &Column { name: name.into(), kind: kind.into(), ..Column::default() }, "t")
                .expect("liga")
        };
        let mut fields = vec![Field::new("id", DataType::Int64, false), Field::new("a", DataType::Utf8, true)];
        let mut arrays: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.2))),
        ];
        let mut columns =
            vec![Some((0, slot("id", "INT64", DataType::Int64))), Some((1, slot("a", "STRING", DataType::Utf8))), None];
        if let Some(b) = b {
            fields.push(Field::new("b", DataType::Utf8, true));
            arrays.push(Arc::new(StringArray::from(vec![b; rows.len()])));
            columns[2] = Some((2, slot("b", "STRING", DataType::Utf8)));
        }
        let rows_batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("lote");
        let ops = UInt8Array::from_iter_values(rows.iter().map(|r| r.1));
        let mut batch = ChangeBatch::new("t", rows_batch, ops, "teste").expect("lote");
        if unset {
            batch.unset = Arc::from(["b".to_owned()]);
        }
        Bound { batch, columns, unset: vec![false, false, unset] }
    }

    fn lines(batches: &[Bound], keys: &[usize]) -> (Vec<Value>, Vec<(usize, usize)>) {
        let slot = |name: &str, required| {
            let mode = if required { "REQUIRED" } else { "" };
            let column = Column { name: name.into(), kind: "STRING".into(), mode: mode.into(), ..Column::default() };
            bind(&Field::new(name, DataType::Utf8, true), &column, "t").expect("liga")
        };
        let slots = [slot("id", true), slot("a", false), slot("b", false)];
        let folded = fold(0, batches, keys, &slots, None).expect("junta");
        let lines = (0..folded.rows.len())
            .map(|n| {
                let mut out = Vec::new();
                folded.line(n, batches, keys, 3, &mut out);
                serde_json::from_slice(&out).expect("linha")
            })
            .collect();
        (lines, folded.refused.iter().map(|r| (r.batch, r.row)).collect())
    }

    #[test]
    fn fica_o_estado_final_de_cada_chave() {
        let batches =
            [batch(&[(1, 0, "x"), (2, 0, "y"), (1, 1, "z")], Some("b"), false), batch(&[(2, 2, "")], None, false)];
        let (lines, refused) = lines(&batches, &[0]);
        assert!(refused.is_empty());
        assert_eq!(
            lines,
            [
                json!({"n": 0, "d": false, "p": false, "c0": "1", "c1": "z", "c2": "b"}),
                json!({"n": 1, "d": true, "p": false, "c0": "2"})
            ]
        );
    }

    #[test]
    fn coluna_que_nao_veio_usa_a_mudanca_anterior_ou_o_destino() {
        // A linha 1 tem o valor de `b` nesta entrega. A linha 2 só tem o do destino.
        let batches = [batch(&[(1, 0, "x")], Some("grande"), false), batch(&[(1, 1, "z"), (2, 1, "w")], None, true)];
        let (lines, _) = lines(&batches, &[0]);
        assert_eq!(lines[0], json!({"n": 0, "d": false, "p": false, "c0": "1", "c1": "z", "c2": "grande"}));
        assert_eq!(lines[1], json!({"n": 1, "d": false, "p": true, "c0": "2", "c1": "w", "k": [2]}));
    }

    #[test]
    fn coluna_nova_nao_exige_a_linha_no_destino() {
        // O segundo lote é de antes de a coluna existir: a linha pode ser nova.
        let (lines, _) = lines(&[batch(&[(1, 0, "x")], None, false)], &[0]);
        assert_eq!(lines, [json!({"n": 0, "d": false, "p": false, "c0": "1", "c1": "x", "k": [2]})]);
    }

    #[test]
    fn linha_apagada_e_criada_de_novo_nao_herda_nada() {
        let batches = [
            batch(&[(1, 2, "")], None, false),
            batch(&[(1, 0, "novo")], None, false),
            batch(&[(1, 1, "y")], None, true),
        ];
        let (lines, refused) = lines(&batches, &[0]);
        assert_eq!(lines, [json!({"n": 0, "d": false, "p": false, "c0": "1", "c1": "y"})]);
        assert!(refused.is_empty());
        let batches = [batch(&[(1, 2, "")], None, false), batch(&[(1, 1, "y")], None, true)];
        let (lines, refused) = super::tests::lines(&batches, &[0]);
        assert_eq!((lines[0]["d"].clone(), refused), (json!(true), vec![(1, 0)]));
    }

    #[test]
    fn sem_chave_tudo_entra_e_o_que_precisa_de_chave_e_recusado() {
        let batches =
            [batch(&[(1, 0, "x"), (1, 0, "x"), (1, 2, "")], Some("b"), false), batch(&[(1, 1, "y")], None, true)];
        let (lines, refused) = lines(&batches, &[]);
        assert_eq!((lines.len(), refused), (2, vec![(0, 2), (1, 0)]));
    }
}
