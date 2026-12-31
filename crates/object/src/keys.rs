//! As chaves que existem em uma pasta depois de todas as mudanças, para a verificação.

use std::sync::Arc;

use arrow::{
    array::{ArrayRef, RecordBatch, StringArray},
    datatypes::{DataType, Field, Schema, SchemaRef},
};
use pipedeck_core::{
    Config, Error, Result,
    driver::Tuning,
    json::{decode_rows, encode_rows},
    learn::Learner,
    live::LiveKeys,
    model::Op,
};
use serde_json::{Map, Value};
use tokio::sync::mpsc;

use crate::{
    conn::Store,
    folder::{Folder, label, list},
    format::Choice,
    read::{Event, start},
    source::one_piece,
};

/// Memória para as chaves de uma volta.
const MEMORY: usize = 64 << 20;
const BATCH: usize = 65_536;

pub async fn scan(
    store: &Store,
    options: &Config,
    name: &str,
    keys: &[String],
    out: &mpsc::Sender<RecordBatch>,
) -> Result<()> {
    if keys.is_empty() {
        return Err(Error::invalid("A verificação compara pela chave, e esta pasta não tem uma.")
            .with_fix("Escolha a chave no pipeline."));
    }
    let stream: Arc<str> = name.into();
    let choice = Choice::new(options)?;
    let mut live = LiveKeys::new(MEMORY);
    let mut schema: Option<SchemaRef> = None;
    let names: Arc<[String]> = keys.into();
    let mut first = true;
    loop {
        let (mut folder, mut learned, mut nulls) = (Folder::default(), Learner::default(), 0);
        loop {
            let listing = list(store, name, &folder).await?;
            for file in listing.files {
                let mut events =
                    start(store, file.clone(), 0, choice.unless_ours(file.path.as_ref()), Tuning::default());
                loop {
                    let event = events.recv().await;
                    let piece =
                        match event.ok_or_else(|| Error::internal("a leitura de um arquivo parou sem avisar"))?? {
                            Event::Piece(piece) => piece,
                            // As chaves da versão velha que já contaram continuam: é o que o pipeline entregou.
                            Event::Changed(_) => continue,
                            Event::Gone | Event::End => break,
                        };
                    let (stream, path, keys) = (Arc::clone(&stream), label(&file.path), Arc::clone(&names));
                    let work = move || -> Result<_> {
                        let (batch, refused) = one_piece(&stream, path, piece.body, &mut learned)?;
                        // Uma linha que o pipeline recusou também está na pasta e não está no destino.
                        let mut lost = refused + piece.broken.len();
                        if let Some(batch) = batch {
                            lost += count(&batch, &keys, &mut schema, &mut live)?;
                        }
                        Ok((learned, schema, live, lost))
                    };
                    let lost;
                    (learned, schema, live, lost) = pipedeck_core::blocking("a conta das chaves", work).await?;
                    nulls += lost;
                    if out.is_closed() {
                        return Ok(());
                    }
                }
                folder.finish(&file);
            }
            if !listing.more {
                break;
            }
        }
        let (found, more) = live.finish();
        for chunk in found.chunks(BATCH) {
            let Some(schema) = &schema else { break };
            if out.send(decode(chunk, keys, schema)?).await.is_err() {
                return Ok(());
            }
        }
        if std::mem::take(&mut first) && nulls > 0 {
            let empty = keys.iter().map(|_| -> ArrayRef { Arc::new(StringArray::new_null(nulls)) }).collect();
            let schema = Schema::new(keys.iter().map(|k| Field::new(k, DataType::Utf8, true)).collect::<Vec<_>>());
            if out.send(RecordBatch::try_new(Arc::new(schema), empty)?).await.is_err() {
                return Ok(());
            }
        }
        if !more {
            return Ok(());
        }
    }
}

/// Conta as chaves de um lote. Devolve quantas linhas estão sem a chave inteira.
fn count(
    batch: &pipedeck_core::ChangeBatch,
    keys: &[String],
    schema: &mut Option<SchemaRef>,
    live: &mut LiveKeys,
) -> Result<usize> {
    let all = batch.schema();
    let Ok(places) = keys.iter().map(|k| all.index_of(k)).collect::<Result<Vec<_>, _>>() else {
        return Ok(batch.len());
    };
    let rows = batch.rows.project(&places)?;
    schema.get_or_insert_with(|| {
        let fields = rows.schema().fields().iter().map(|f| f.as_ref().clone().with_nullable(true)).collect::<Vec<_>>();
        Arc::new(Schema::new(fields))
    });
    let mut nulls = 0;
    for (row, value) in encode_rows(&rows, 0..rows.num_rows())?.into_iter().enumerate() {
        let values: Vec<&Value> = keys.iter().map(|k| &value[k]).collect();
        if values.iter().any(|v| v.is_null()) {
            nulls += 1;
            continue;
        }
        let key = serde_json::to_vec(&values).map_err(|_| Error::internal("uma chave não virou JSON"))?;
        live.set(&key, batch.op(row)? != Op::Delete);
    }
    Ok(nulls)
}

fn decode(found: &[Box<[u8]>], keys: &[String], schema: &SchemaRef) -> Result<RecordBatch> {
    let rows = found
        .iter()
        .map(|key| {
            let values: Vec<Value> =
                serde_json::from_slice(key).map_err(|_| Error::internal("uma chave guardada perdeu a forma"))?;
            Ok(Value::Object(keys.iter().cloned().zip(values).collect::<Map<_, _>>()))
        })
        .collect::<Result<Vec<_>>>()?;
    let (batch, _, rejects) = decode_rows(&rows, schema)?;
    if !rejects.is_empty() {
        return Err(Error::data("Uma coluna da chave tem tipos diferentes entre os arquivos desta pasta."));
    }
    Ok(batch)
}
