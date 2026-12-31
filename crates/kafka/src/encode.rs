//! Linhas em mensagens do Kafka.

use arrow::{
    array::{Array, AsArray, RecordBatch},
    datatypes::DataType,
};
use pipedeck_core::{
    ChangeBatch, Error, Result,
    change::{NATIVE_TYPE, RESERVED_PREFIX},
    infer::EXTRA_COLUMN,
    json::RowWriter,
    model::Op,
};

use crate::decode::{Format, KEY, NATIVE_KEY, NATIVE_VALUE, VALUE};

/// O que o formato de uma mensagem gasta além da chave e do valor. O número certo muda com os cabeçalhos do lote.
const ENVELOPE: usize = 512;
/// O maior texto que o cliente aceita, antes da compressão.
pub const LARGEST: usize = 50 << 20;

/// O formato em que as mensagens saem. Fora do JSON, as colunas vieram de um tópico em texto ou em bytes e ninguém mexeu
/// nelas: a chave e o valor saem como entraram.
pub fn format(rows: &RecordBatch) -> Format {
    let schema = rows.schema();
    let native = |name: &str, native: &str| {
        let field = schema.field_with_name(name).ok()?;
        match field.data_type() {
            _ if field.metadata().get(NATIVE_TYPE).is_none_or(|n| n != native) => None,
            DataType::Utf8 => Some(Format::Text),
            DataType::Binary => Some(Format::Binary),
            _ => None,
        }
    };
    match (native(KEY, NATIVE_KEY), native(VALUE, NATIVE_VALUE)) {
        (Some(key), Some(_)) if schema.fields().len() == 2 => key,
        _ => Format::Json,
    }
}

fn bytes(column: &dyn Array, row: usize) -> Option<&[u8]> {
    if column.is_null(row) {
        return None;
    }
    match column.data_type() {
        DataType::Utf8 => Some(column.as_string::<i32>().value(row).as_bytes()),
        _ => Some(column.as_binary::<i32>().value(row)),
    }
}

/// O tamanho que o tópico aceita e se a mensagem vai comprimida.
#[derive(Debug, Clone, Copy)]
pub struct Limit {
    pub bytes: usize,
    pub zstd: bool,
}

impl Limit {
    fn fits(self, key: Option<&[u8]>, value: &[u8]) -> bool {
        let size = key.map_or(0, <[u8]>::len) + value.len() + ENVELOPE;
        if size <= self.bytes {
            return true;
        }
        if !self.zstd || size > LARGEST {
            return false;
        }
        // Uma mensagem maior que o lote vai sozinha, e o servidor mede o lote comprimido. O nível é o do cliente.
        let packed = zstd::bulk::compress(value, zstd::DEFAULT_COMPRESSION_LEVEL).map_or(size, |p| p.len());
        key.map_or(0, <[u8]>::len) + packed + packed / 50 + ENVELOPE <= self.bytes
    }
}

/// Passa cada linha a `send` como chave e valor. Devolve as que o tópico não aceita, com o motivo.
pub fn messages(
    batch: &ChangeBatch,
    keys: &[String],
    limit: Limit,
    mut send: impl FnMut(Option<&[u8]>, Option<&[u8]>) -> Result<()>,
) -> Result<Vec<(usize, String)>> {
    let mut refused = Vec::new();
    let schema = batch.rows.schema();
    let raw = (format(&batch.rows) != Format::Json).then(|| (&batch.rows[KEY], &batch.rows[VALUE]));
    let indexes = keys
        .iter()
        .map(|k| schema.index_of(k).map_err(|_| Error::invalid(format!("A saída não tem a coluna {k} da chave."))))
        .collect::<Result<Vec<_>>>()?;
    // Um `_extra` sem nada só faria barulho em cada mensagem.
    let useful = |at: &usize| {
        let name = schema.field(*at).name();
        !name.starts_with(RESERVED_PREFIX)
            && (name != EXTRA_COLUMN || batch.rows.column(*at).null_count() < batch.len())
    };
    let columns: Vec<usize> = (0..schema.fields().len()).filter(useful).collect();
    let (key_rows, value_rows) = (batch.rows.project(&indexes)?, batch.rows.project(&columns)?);
    let (key_writer, value_writer) = (RowWriter::new(&key_rows)?, RowWriter::new(&value_rows)?);
    let (mut key, mut value) = (Vec::new(), Vec::new());
    for row in 0..batch.len() {
        let delete = batch.op(row)? == Op::Delete;
        if !delete && !batch.unset.is_empty() {
            refused.push((
                row,
                format!(
                    "A origem não mandou o valor de {}, que não mudou, e uma mensagem precisa da linha inteira. No \
                     Postgres, use REPLICA IDENTITY FULL nesta tabela.",
                    batch.unset.join(", ")
                ),
            ));
            continue;
        }
        let (k, v) = match raw {
            Some((k, v)) => (bytes(k, row), bytes(v, row).filter(|_| !delete)),
            None => {
                key.clear();
                value.clear();
                key_writer.write(row, &mut key);
                if !delete {
                    value_writer.write(row, &mut value);
                }
                ((!keys.is_empty()).then_some(&key[..]), (!delete).then_some(&value[..]))
            }
        };
        if delete && k.is_none() {
            refused.push((row, "Uma exclusão precisa de chave.".into()));
        } else if !limit.fits(k, v.unwrap_or_default()) {
            refused.push((
                row,
                format!("A mensagem passa de {} bytes, o limite do tópico (max.message.bytes).", limit.bytes),
            ));
        } else {
            send(k, v)?;
        }
    }
    Ok(refused)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::{
        array::{ArrayRef, Int64Array, StringArray, UInt8Array},
        datatypes::{Field, Schema},
    };

    use super::*;

    const WIDE: Limit = Limit { bytes: 1 << 20, zstd: true };

    fn batch(ops: &[u8], names: &[&str]) -> ChangeBatch {
        let id: ArrayRef = Arc::new(Int64Array::from_iter_values(1..=ops.len() as i64));
        let name: ArrayRef = Arc::new(StringArray::from_iter_values(names));
        let rows = RecordBatch::try_from_iter([("id", id), ("nome", name)]).expect("lote");
        ChangeBatch::new("t", rows, UInt8Array::from(ops.to_vec()), "x").expect("lote")
    }
    type Sent = Vec<(Option<String>, Option<String>)>;
    fn run(batch: &ChangeBatch, keys: &[&str], limit: Limit) -> (Sent, Vec<(usize, String)>) {
        let keys: Vec<String> = keys.iter().map(|k| (*k).to_owned()).collect();
        let text = |b: Option<&[u8]>| b.map(|b| String::from_utf8_lossy(b).into_owned());
        let mut sent = Vec::new();
        let refused = messages(batch, &keys, limit, |k, v| {
            sent.push((text(k), text(v)));
            Ok(())
        });
        (sent, refused.expect("mensagens"))
    }

    #[test]
    fn exclusao_vira_mensagem_sem_corpo() {
        let (sent, refused) = run(&batch(&[0, 2], &["Ana", ""]), &["id"], WIDE);
        assert_eq!(sent[0], (Some(r#"{"id":1}"#.into()), Some(r#"{"id":1,"nome":"Ana"}"#.into())));
        assert_eq!(sent[1], (Some(r#"{"id":2}"#.into()), None));
        assert!(refused.is_empty());
    }

    #[test]
    fn sem_chave_a_mensagem_sai_sem_chave() {
        assert_eq!(run(&batch(&[0], &["Ana"]), &[], WIDE).0[0].0, None);
    }

    #[test]
    fn mensagem_grande_so_passa_se_couber_comprimida() {
        let noise: String =
            (0_u64..40_000).map(|i| char::from(b'a' + (i.wrapping_mul(i ^ 0x9e37_79b9) >> 7) as u8 % 26)).collect();
        let long = "a".repeat(noise.len());
        let rows = batch(&[0, 0, 0], &["Ana", &long, &noise]);
        let refused = |zstd| run(&rows, &["id"], Limit { bytes: 8000, zstd }).1.iter().map(|r| r.0).collect::<Vec<_>>();
        assert_eq!(refused(true), [2]);
        assert_eq!(refused(false), [1, 2]);
    }

    #[test]
    fn valor_que_a_origem_nao_mandou_nao_vira_campo_que_some() {
        let mut rows = batch(&[1, 2], &["Ana", ""]);
        rows.unset = Arc::from(["foto".to_owned()]);
        let (sent, refused) = run(&rows, &["id"], WIDE);
        assert_eq!((sent.len(), refused.len()), (1, 1));
        assert!(refused[0].1.contains("foto"));
    }

    #[test]
    fn topico_copiado_sai_com_os_mesmos_bytes() {
        let field = |name: &str, native: &str| {
            Field::new(name, DataType::Utf8, true).with_metadata([(NATIVE_TYPE.to_owned(), native.to_owned())])
        };
        let schema = Schema::new(vec![field(KEY, NATIVE_KEY), field(VALUE, NATIVE_VALUE)]);
        let column = |v: Vec<Option<&str>>| -> ArrayRef { Arc::new(StringArray::from(v)) };
        let columns = vec![column(vec![Some("k"), None]), column(vec![Some(" {} "), None])];
        let rows = ChangeBatch::inserts("t", RecordBatch::try_new(Arc::new(schema), columns).expect("lote"), "x");
        assert_eq!(run(&rows, &[], WIDE).0, [(Some("k".into()), Some(" {} ".into())), (None, None)]);
    }
}
