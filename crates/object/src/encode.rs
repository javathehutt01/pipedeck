//! As linhas de uma tabela em um arquivo.

use std::{collections::HashMap, io::Write, sync::Arc};

use arrow::{
    array::{ArrayRef, BooleanArray, RecordBatch, StringArray, TimestampMicrosecondArray, new_null_array},
    compute::{concat_batches, filter_record_batch},
    datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit},
};
use chrono::{DateTime, Utc};
use parquet::{
    arrow::ArrowWriter,
    basic::{Compression, GzipLevel, ZstdLevel},
    file::properties::WriterProperties,
};
use pipedeck_core::{
    ChangeBatch, Error, Result,
    change::LOGICAL_TYPE,
    driver::TableChanges,
    json::{RowWriter, encode_rows},
    model::Op,
};
use serde_json::Value;

use crate::{
    columns::{AT, OP, op_name},
    format::{Format, Packing},
};

/// Um arquivo pronto.
pub struct Encoded {
    pub bytes: Vec<u8>,
    /// O fim do nome, como `.jsonl.gz`.
    pub suffix: &'static str,
}

/// Uma linha recusada: o lote, a linha e o motivo.
pub type Refused = (usize, usize, String);

/// O lote com a operação e a hora de cada linha, sem as linhas a que falta um valor.
fn prepare(batch: &ChangeBatch, at: usize, now: DateTime<Utc>, refused: &mut Vec<Refused>) -> Result<RecordBatch> {
    let ops = (0..batch.len()).map(|row| batch.op(row)).collect::<Result<Vec<Op>>>()?;
    let names: ArrayRef = Arc::new(ops.iter().map(|op| Some(op_name(*op))).collect::<StringArray>());
    let when = batch.at.unwrap_or(now).timestamp_micros();
    let when: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![when; batch.len()]).with_timezone("UTC"));
    let mut fields: Vec<Arc<Field>> = batch.schema().fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new(OP, DataType::Utf8, false)));
    fields.push(Arc::new(Field::new(AT, DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false)));
    let columns = batch.rows.columns().iter().cloned().chain([names, when]).collect();
    let rows = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?;
    if batch.unset.is_empty() {
        return Ok(rows);
    }
    let missing = batch.unset.join(", ");
    refused.extend(ops.iter().enumerate().filter(|(_, op)| **op != Op::Delete).map(|(row, _)| {
        let reason = format!(
            "A origem não mandou o valor de {missing}, que não mudou, e um arquivo precisa da linha inteira. No Postgres, \
             use REPLICA IDENTITY FULL nesta tabela."
        );
        (at, row, reason)
    }));
    let good: BooleanArray = ops.iter().map(|op| Some(*op == Op::Delete)).collect();
    Ok(filter_record_batch(&rows, &good)?)
}

/// As colunas dos dois lados, quando uma mesma coluna não muda de tipo.
fn union(a: &Schema, b: &Schema) -> Option<Schema> {
    // `json` e texto usam a mesma coluna do Arrow. Juntos, o texto "123" viraria o número 123.
    let same = |a: &Field, b: &Field| {
        a.data_type() == b.data_type() && a.metadata().get(LOGICAL_TYPE) == b.metadata().get(LOGICAL_TYPE)
    };
    let mut fields: Vec<Arc<Field>> = Vec::with_capacity(a.fields().len());
    for field in a.fields() {
        match b.field_with_name(field.name()) {
            Ok(other) if !same(field, other) => return None,
            Ok(other) => {
                fields.push(Arc::new(field.as_ref().clone().with_nullable(field.is_nullable() || other.is_nullable())));
            }
            Err(_) => fields.push(Arc::new(field.as_ref().clone().with_nullable(true))),
        }
    }
    let new = b.fields().iter().filter(|f| a.field_with_name(f.name()).is_err());
    fields.extend(new.map(|f| Arc::new(f.as_ref().clone().with_nullable(true))));
    // As colunas de controle ficam no fim.
    fields.sort_by_key(|f| f.name() == OP || f.name() == AT);
    Some(Schema::new(fields))
}

fn widen(rows: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let columns = schema.fields().iter().map(|f| {
        rows.column_by_name(f.name()).cloned().unwrap_or_else(|| new_null_array(f.data_type(), rows.num_rows()))
    });
    Ok(RecordBatch::try_new(Arc::clone(schema), columns.collect())?)
}

/// Junta os lotes de uma tabela em um arquivo. Quando uma coluna muda de tipo no meio, começa outro.
pub fn encode(
    changes: &TableChanges,
    now: DateTime<Utc>,
    format: Format,
    packing: Packing,
) -> Result<(Vec<Encoded>, Vec<Refused>)> {
    let mut refused = Vec::new();
    let mut groups: Vec<(Schema, Vec<RecordBatch>)> = Vec::new();
    for (at, batch) in changes.batches.iter().enumerate() {
        let rows = prepare(batch, at, now, &mut refused)?;
        if rows.num_rows() == 0 {
            continue;
        }
        let joined = groups.last().and_then(|(schema, _)| union(schema, &rows.schema()));
        match (joined, groups.last_mut()) {
            (Some(schema), Some(group)) => {
                group.0 = schema;
                group.1.push(rows);
            }
            _ => groups.push((rows.schema().as_ref().clone(), vec![rows])),
        }
    }
    let mut files = Vec::with_capacity(groups.len());
    for (schema, batches) in groups {
        let schema = Arc::new(schema);
        let batches = batches.iter().map(|b| widen(b, &schema)).collect::<Result<Vec<_>>>()?;
        files.push(match format {
            Format::Parquet => parquet(&schema, &batches, packing)?,
            Format::Jsonl => Encoded {
                bytes: pack(packing, |out| jsonl(&batches, out))?,
                suffix: [".jsonl", ".jsonl.gz", ".jsonl.zst"][index(packing)],
            },
            Format::Csv => Encoded {
                bytes: pack(packing, |out| csv(&concat_batches(&schema, &batches)?, out))?,
                suffix: [".csv", ".csv.gz", ".csv.zst"][index(packing)],
            },
        });
    }
    Ok((files, refused))
}

fn index(packing: Packing) -> usize {
    match packing {
        Packing::None => 0,
        Packing::Gzip => 1,
        Packing::Zstd => 2,
    }
}

fn parquet(schema: &SchemaRef, batches: &[RecordBatch], packing: Packing) -> Result<Encoded> {
    // O texto do erro pode citar um valor.
    let broken = |_: parquet::errors::ParquetError| Error::internal("não foi possível montar o Parquet");
    let compression = match packing {
        Packing::None => Compression::UNCOMPRESSED,
        Packing::Gzip => Compression::GZIP(GzipLevel::default()),
        Packing::Zstd => Compression::ZSTD(ZstdLevel::default()),
    };
    let properties = WriterProperties::builder().set_compression(compression).set_created_by("pipedeck".into()).build();
    // O esquema do Arrow vai junto e guarda os tipos lógicos, como `json` e `uuid`.
    let mut writer = ArrowWriter::try_new(Vec::new(), Arc::clone(schema), Some(properties)).map_err(broken)?;
    for batch in batches {
        writer.write(batch).map_err(broken)?;
    }
    Ok(Encoded { bytes: writer.into_inner().map_err(broken)?, suffix: ".parquet" })
}

fn full(e: std::io::Error) -> Error {
    Error::internal(format!("não foi possível comprimir o arquivo: {e}"))
}

fn pack(packing: Packing, write: impl FnOnce(&mut dyn Write) -> Result<()>) -> Result<Vec<u8>> {
    match packing {
        Packing::None => {
            let mut out = Vec::new();
            write(&mut out)?;
            Ok(out)
        }
        Packing::Gzip => {
            let mut out = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            write(&mut out)?;
            out.finish().map_err(full)
        }
        Packing::Zstd => {
            let mut out = zstd::stream::write::Encoder::new(Vec::new(), 0).map_err(full)?;
            write(&mut out)?;
            out.finish().map_err(full)
        }
    }
}

fn jsonl(batches: &[RecordBatch], out: &mut dyn Write) -> Result<()> {
    let mut line = Vec::new();
    for batch in batches {
        let writer = RowWriter::new(batch)?;
        for row in 0..batch.num_rows() {
            line.clear();
            writer.write(row, &mut line);
            line.push(b'\n');
            out.write_all(&line).map_err(full)?;
        }
    }
    Ok(())
}

/// Um nulo é um campo vazio, e um texto vazio são duas aspas. O `csv` do Rust não separa os dois.
fn csv(rows: &RecordBatch, out: &mut dyn Write) -> Result<()> {
    let mut line = String::new();
    let quote = |line: &mut String, text: &str| {
        if text.is_empty() || text.contains([',', '"', '\n', '\r']) {
            line.push('"');
            line.push_str(&text.replace('"', "\"\""));
            line.push('"');
        } else {
            line.push_str(text);
        }
    };
    let schema = rows.schema();
    for (at, field) in schema.fields().iter().enumerate() {
        if at > 0 {
            line.push(',');
        }
        quote(&mut line, field.name());
    }
    line.push('\n');
    out.write_all(line.as_bytes()).map_err(full)?;
    const CHUNK: usize = 4096;
    let places: HashMap<&str, usize> =
        schema.fields().iter().enumerate().map(|(i, f)| (f.name().as_str(), i)).collect();
    for start in (0..rows.num_rows()).step_by(CHUNK) {
        let end = (start + CHUNK).min(rows.num_rows());
        for value in encode_rows(rows, start..end)? {
            let mut cells: Vec<Option<String>> = vec![None; places.len()];
            if let Value::Object(fields) = value {
                for (name, value) in fields {
                    let text = match value {
                        Value::Null => None,
                        Value::String(text) => Some(text),
                        value => Some(value.to_string()),
                    };
                    if let Some(place) = places.get(name.as_str()) {
                        cells[*place] = text;
                    }
                }
            }
            line.clear();
            for (at, cell) in cells.iter().enumerate() {
                if at > 0 {
                    line.push(',');
                }
                if let Some(text) = cell {
                    quote(&mut line, text);
                }
            }
            line.push('\n');
            out.write_all(line.as_bytes()).map_err(full)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use arrow::array::{Int32Array, Int64Array};

    use super::*;

    fn changes(batches: Vec<RecordBatch>) -> TableChanges {
        let batches = batches.into_iter().map(|b| ChangeBatch::inserts("t", b, "x")).collect();
        TableChanges { target: "t".into(), keys: vec!["id".into()], batches }
    }
    fn rows(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        RecordBatch::try_from_iter(columns).expect("lote")
    }
    fn now() -> DateTime<Utc> {
        DateTime::from_timestamp_millis(1_700_000_000_000).expect("data")
    }

    #[test]
    fn csv_separa_nulo_de_texto_vazio() {
        let text: ArrayRef = Arc::new(StringArray::from(vec![Some("a,\"b\"\n"), Some(""), None]));
        let (files, _) =
            encode(&changes(vec![rows(vec![("t", text)])]), now(), Format::Csv, Packing::None).expect("csv");
        let text = String::from_utf8(files[0].bytes.clone()).expect("texto");
        let at = "2023-11-14T22:13:20.000000Z";
        assert_eq!(text, format!("t,{OP},{AT}\n\"a,\"\"b\"\"\n\",insert,{at}\n\"\",insert,{at}\n,insert,{at}\n"));
    }

    #[test]
    fn coluna_nova_entra_no_mesmo_arquivo_e_tipo_novo_abre_outro() {
        let id = |v: i64| -> ArrayRef { Arc::new(Int64Array::from(vec![v])) };
        let text: ArrayRef = Arc::new(StringArray::from(vec!["x"]));
        let small: ArrayRef = Arc::new(Int32Array::from(vec![3]));
        let batches =
            vec![rows(vec![("id", id(1))]), rows(vec![("id", id(2)), ("novo", text)]), rows(vec![("id", small)])];
        let (files, _) = encode(&changes(batches), now(), Format::Jsonl, Packing::None).expect("jsonl");
        let lines: Vec<usize> = files.iter().map(|f| f.bytes.iter().filter(|b| **b == b'\n').count()).collect();
        assert_eq!(lines, [2, 1]);
        assert!(String::from_utf8_lossy(&files[0].bytes).starts_with(r#"{"id":1,"novo":null,"_pipedeck_op":"insert""#));
    }

    #[test]
    fn linha_incompleta_e_recusada_e_a_exclusao_passa() {
        let id: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        let mut changes = changes(vec![rows(vec![("id", id)])]);
        changes.batches[0].ops = vec![Op::Update as u8, Op::Delete as u8].into();
        changes.batches[0].unset = Arc::from(["foto".to_owned()]);
        let (files, refused) = encode(&changes, now(), Format::Jsonl, Packing::None).expect("jsonl");
        assert_eq!((refused.len(), refused[0].1), (1, 0));
        assert!(String::from_utf8_lossy(&files[0].bytes).starts_with(r#"{"id":2,"_pipedeck_op":"delete""#));
    }
}
