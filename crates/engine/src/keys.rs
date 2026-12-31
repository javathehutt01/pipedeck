//! Identidade de uma chave: o mesmo valor dá o mesmo código, em qualquer tipo que o guarde.

use arrow::{
    array::{Array, ArrayRef, StringArray},
    datatypes::{DataType, Field},
};
use pipedeck_core::{Result, change::LOGICAL_TYPE};
use sha2::{Digest, Sha256};

use crate::steps::convert::texts;

pub type Hash = [u8; 16];

/// O texto de cada valor da chave. `1`, `1.0` e `1.00` são a mesma chave quando a coluna é numérica, porque o destino
/// pode guardar a chave em outro tipo.
pub fn canonical(array: &ArrayRef, field: &Field) -> Result<StringArray> {
    let values = texts(array, field)?;
    let logical = field.metadata().get(LOGICAL_TYPE).map(String::as_str);
    let numeric = matches!(
        array.data_type(),
        DataType::Decimal128(..) | DataType::Decimal256(..) | DataType::Float32 | DataType::Float64
    ) || logical == Some("decimal");
    if numeric {
        let short = |v: &str| match v.split_once('.') {
            Some((whole, fraction)) if !v.contains('e') => match fraction.trim_end_matches('0') {
                "" => whole.to_owned(),
                fraction => format!("{whole}.{fraction}"),
            },
            _ => v.to_owned(),
        };
        return Ok(values.iter().map(|v| v.map(short)).collect());
    }
    if matches!(array.data_type(), DataType::Timestamp(..)) {
        return Ok(values.iter().map(|v| v.map(|v| v.trim_end_matches('Z').to_owned())).collect());
    }
    if logical == Some("uuid") {
        return Ok(values.iter().map(|v| v.map(str::to_lowercase)).collect());
    }
    Ok(values)
}

/// O código de uma sequência de partes. O tamanho separa `ab, c` de `a, bc`.
pub fn hash<'a>(salt: &[u8], parts: impl IntoIterator<Item = &'a [u8]>) -> Hash {
    let mut hasher = Sha256::new();
    hasher.update((salt.len() as u64).to_le_bytes());
    hasher.update(salt);
    for part in parts {
        hasher.update((part.len() as u64).to_le_bytes());
        hasher.update(part);
    }
    let full = hasher.finalize();
    let mut out = Hash::default();
    out.copy_from_slice(&full[..16]);
    out
}

/// O código de cada linha. Vazio quando uma parte da chave está vazia.
pub fn hash_rows(salt: &[u8], columns: &[StringArray], rows: usize) -> Vec<Option<Hash>> {
    let one = |row: usize| {
        let complete = !columns.is_empty() && columns.iter().all(|c| c.is_valid(row));
        complete.then(|| hash(salt, columns.iter().map(|c| c.value(row).as_bytes())))
    };
    (0..rows).map(one).collect()
}

/// O código que o estado guarda em `Rejection::key_hash`.
pub fn short(hash: &Hash) -> i64 {
    let mut first = [0; 8];
    first.copy_from_slice(&hash[..8]);
    i64::from_le_bytes(first)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Decimal128Array, Int64Array};

    use super::*;

    #[test]
    fn a_mesma_chave_em_outro_tipo_tem_o_mesmo_codigo() {
        let int: ArrayRef = Arc::new(Int64Array::from(vec![Some(10), None]));
        let decimal: ArrayRef =
            Arc::new(Decimal128Array::from(vec![1000, 1050]).with_precision_and_scale(10, 2).expect("decimal"));
        let a = canonical(&int, &Field::new("k", DataType::Int64, true)).expect("texto");
        let b = canonical(&decimal, &Field::new("k", decimal.data_type().clone(), true)).expect("texto");
        let (a, b) = (hash_rows(b"", &[a], 2), hash_rows(b"", &[b], 2));
        assert_eq!(a[0], b[0]);
        assert_eq!(a[1], None);
        assert_ne!(b[0], b[1]);
        assert_ne!(hash(b"", [b"ab".as_slice(), b"c"]), hash(b"", [b"a".as_slice(), b"bc"]));
    }
}
