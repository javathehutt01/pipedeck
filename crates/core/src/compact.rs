//! Compactação de um lote por chave: só a última mudança de cada chave precisa chegar ao destino.

use std::collections::HashMap;

use ahash::RandomState;
use arrow::{
    array::{ArrayRef, UInt32Array},
    row::{OwnedRow, RowConverter, SortField},
};

use crate::{ChangeBatch, Error, Result};

/// As chaves de um lote em forma comparável. Duas linhas com a mesma chave têm os mesmos bytes.
pub fn key_rows(batch: &ChangeBatch, keys: &[String]) -> Result<(RowConverter, arrow::row::Rows)> {
    let columns: Vec<ArrayRef> = keys
        .iter()
        .map(|k| {
            batch.column(k).cloned().ok_or_else(|| {
                Error::invalid(format!("A chave {k} não existe em {}.", batch.stream))
                    .with_fix("Escolha outra chave ou mantenha esta coluna nas etapas.")
            })
        })
        .collect::<Result<_>>()?;
    let fields = columns.iter().map(|c| SortField::new(c.data_type().clone())).collect();
    let converter = RowConverter::new(fields)?;
    let rows = converter.convert_columns(&columns)?;
    Ok((converter, rows))
}

/// Junta os lotes de uma mesma tabela e devolve só a última mudança de cada chave, na ordem em que ela apareceu.
///
/// Um lote com colunas ausentes (`unset`) não se junta aos outros: a mudança anterior da mesma chave pode ter o
/// valor que falta nele. Nesse caso, a função fecha o grupo e começa outro. Por isso o resultado é uma lista, e o
/// destino aplica os itens em ordem. Dentro de um item, cada chave aparece uma vez.
pub fn last_per_key(batches: &[ChangeBatch], keys: &[String]) -> Result<Vec<ChangeBatch>> {
    if keys.is_empty() {
        return Ok(batches.iter().filter(|b| !b.is_empty()).cloned().collect());
    }
    let mut out = Vec::new();
    let mut start = 0;
    while start < batches.len() {
        let head = &batches[start];
        let same = |b: &ChangeBatch| b.unset.is_empty() && b.schema() == head.schema();
        let mut end = start + 1;
        if head.unset.is_empty() {
            while end < batches.len() && same(&batches[end]) {
                end += 1;
            }
        }
        compact_group(&batches[start..end], keys, &mut out)?;
        start = end;
    }
    Ok(out)
}

fn compact_group(group: &[ChangeBatch], keys: &[String], out: &mut Vec<ChangeBatch>) -> Result<()> {
    let mut last: HashMap<OwnedRow, (usize, u32), RandomState> = HashMap::default();
    let mut converter: Option<RowConverter> = None;
    for (b, batch) in group.iter().enumerate() {
        if batch.is_empty() {
            continue;
        }
        let rows = match &converter {
            Some(c) => {
                let columns: Vec<ArrayRef> = keys.iter().filter_map(|k| batch.column(k).cloned()).collect();
                c.convert_columns(&columns)?
            }
            None => {
                let (c, rows) = key_rows(batch, keys)?;
                converter = Some(c);
                rows
            }
        };
        for (r, row) in rows.iter().enumerate() {
            let r = u32::try_from(r).map_err(|_| Error::internal("um lote passou de 4 bilhões de linhas"))?;
            last.insert(row.owned(), (b, r));
        }
    }
    let mut kept: Vec<Vec<u32>> = vec![Vec::new(); group.len()];
    for (b, r) in last.into_values() {
        kept[b].push(r);
    }
    for (batch, mut rows) in group.iter().zip(kept) {
        if rows.is_empty() {
            continue;
        }
        rows.sort_unstable();
        out.push(if rows.len() == batch.len() { batch.clone() } else { batch.take(&UInt32Array::from(rows))? });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::{
        array::{Array, Int64Array, RecordBatch, StringArray, UInt8Array},
        datatypes::{DataType, Field, Schema},
    };

    use super::*;

    fn batch(ids: &[i64], names: &[&str], ops: &[u8]) -> ChangeBatch {
        let schema =
            Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("name", DataType::Utf8, true)]);
        let rows = RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(Int64Array::from(ids.to_vec())), Arc::new(StringArray::from(names.to_vec()))],
        )
        .expect("lote");
        ChangeBatch::new("t", rows, UInt8Array::from(ops.to_vec()), "teste").expect("lote")
    }

    fn seen(batches: &[ChangeBatch]) -> Vec<(i64, String, u8)> {
        let mut out = Vec::new();
        for b in batches {
            let ids = b.rows.column(0).as_any().downcast_ref::<Int64Array>().expect("id");
            let names = b.rows.column(1).as_any().downcast_ref::<StringArray>().expect("name");
            for i in 0..b.len() {
                out.push((ids.value(i), names.value(i).to_owned(), b.ops.value(i)));
            }
        }
        out
    }

    #[test]
    fn fica_a_ultima_mudanca_de_cada_chave() {
        let batches = [batch(&[1, 2, 1], &["a", "b", "c"], &[0, 0, 1]), batch(&[2, 3], &["", "d"], &[2, 0])];
        let out = last_per_key(&batches, &["id".into()]).expect("compacta");
        assert_eq!(seen(&out), vec![(1, "c".into(), 1), (2, String::new(), 2), (3, "d".into(), 0)]);
    }

    #[test]
    fn lote_com_coluna_ausente_nao_apaga_o_valor_anterior() {
        let mut partial = batch(&[1], &["x"], &[1]);
        partial.unset = Arc::from(["body".to_owned()]);
        let out = last_per_key(&[batch(&[1], &["a"], &[0]), partial], &["id".into()]).expect("compacta");
        assert_eq!(out.len(), 2);
    }

    #[test]
    fn sem_chave_nada_some() {
        let out = last_per_key(&[batch(&[1, 1], &["a", "a"], &[0, 0])], &[]).expect("compacta");
        assert_eq!(seen(&out).len(), 2);
    }

    #[test]
    fn chave_ausente_e_erro() {
        assert!(last_per_key(&[batch(&[1], &["a"], &[0])], &["cpf".into()]).is_err());
    }
}
