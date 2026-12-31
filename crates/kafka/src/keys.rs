//! As chaves que existem em um tópico depois de todas as mudanças, para a verificação.

use std::{collections::BTreeMap, sync::Arc};

use arrow::{
    array::{ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray},
    datatypes::{DataType, Field, Schema},
};
use pipedeck_core::{
    Config, Error, Result,
    infer::{Cell, Inferred, Kind},
    learn,
    live::LiveKeys,
};
use rdkafka::{Message, message::BorrowedMessage};
use serde_json::Value;
use tokio::{runtime::Handle, sync::mpsc};

use crate::{
    cluster::{Bounds, read_range, topic_bounds},
    commits,
    conn::Settings,
    decode::{Decoder, Format, KEY, META, META_KEY, VALUE, key_cells},
};

/// Memória para as chaves de uma volta.
const MEMORY: usize = 64 << 20;
const BATCH: usize = 65_536;

/// Lê o tópico inteiro. Um tópico guarda a mesma chave muitas vezes, e o destino tem uma linha só. Bloqueia a thread.
/// `options` são as da leitura do pipeline: em texto, um corpo que parece JSON continua sendo só um texto. No destino elas
/// vêm vazias.
pub fn scan(
    settings: &Settings,
    options: &Config,
    topic: &str,
    keys: &[String],
    out: &mpsc::Sender<RecordBatch>,
) -> Result<()> {
    if keys.is_empty() {
        return Err(Error::invalid("A verificação compara pela chave, e este tópico não tem uma.")
            .with_fix("Escolha a chave no pipeline."));
    }
    let Decoder { mut format, metadata } = Decoder::new(options)?;
    let bounds = topic_bounds(&settings.consumer("chaves", &[])?, topic)?;
    // Sem a opção, isto é um destino ou uma entrada no padrão, que é JSON. O formato só muda a resposta para uma coluna
    // chamada `key`: as outras não existem fora do JSON.
    if options.get("format").is_none() && keys.iter().any(|k| k == KEY) {
        format = commits::format_of(settings, topic)?.unwrap_or(format);
    }
    // Na saída, uma coluna com este nome guarda o lugar da mensagem na origem, e quem responde é o corpo.
    if metadata && (keys == [META[2], META[3]] || keys == [META[3], META[2]]) {
        return places(settings, topic, keys, &bounds, out);
    }
    let handle = Handle::current();
    let send = |batch: RecordBatch| handle.block_on(out.send(batch)).is_ok();
    let mut live = LiveKeys::new(MEMORY);
    let mut first = true;
    loop {
        let mut nulls = 0;
        // As linhas dizem se a coluna é de texto. A chave solta de uma exclusão não diz.
        let mut text = false;
        read_range(settings, topic, &bounds, |message| {
            let seen = Seen::new(message);
            let row = seen.value.is_some() || !format.deletes(keys);
            let cells = match format {
                Format::Json => json_key(metadata.then_some(topic), keys, &seen, &mut text),
                Format::Text | Format::Binary => plain_key(format, topic, keys, &seen),
            };
            match cells {
                Some(cells) => {
                    let key: Vec<(Kind, Value)> = cells.into_iter().map(|c| (c.kind, c.value)).collect();
                    let key = serde_json::to_vec(&key).map_err(|_| Error::internal("uma chave não virou JSON"))?;
                    live.set(&key, row);
                }
                None if row => nulls += 1,
                None => {}
            }
            Ok(!out.is_closed())
        })?;
        if out.is_closed() {
            return Ok(());
        }
        let (found, more) = live.finish();
        for chunk in found.chunks(BATCH) {
            if !send(typed(keys, chunk)?) {
                return Ok(());
            }
        }
        if first && nulls > 0 {
            let empty: Vec<ArrayRef> =
                keys.iter().map(|_| -> ArrayRef { Arc::new(StringArray::new_null(nulls)) }).collect();
            let schema = Schema::new(keys.iter().map(|k| Field::new(k, DataType::Utf8, true)).collect::<Vec<_>>());
            if !send(RecordBatch::try_new(Arc::new(schema), empty)?) {
                return Ok(());
            }
        }
        first = false;
        if !more {
            return Ok(());
        }
    }
}

/// O que uma mensagem diz sobre a chave da linha.
struct Seen<'a> {
    partition: i32,
    offset: i64,
    key: Option<&'a [u8]>,
    value: Option<&'a [u8]>,
}

impl<'a> Seen<'a> {
    fn new(message: &'a BorrowedMessage<'_>) -> Self {
        Self { partition: message.partition(), offset: message.offset(), key: message.key(), value: message.payload() }
    }
}

/// O valor de cada coluna da chave nos formatos sem esquema, em que a mensagem passa sem mudança. `None`: falta uma, ou
/// a leitura do pipeline recusou a mensagem.
fn plain_key(format: Format, topic: &str, keys: &[String], seen: &Seen<'_>) -> Option<Vec<Cell>> {
    let odd = |bytes: Option<&[u8]>| bytes.is_some_and(|b| std::str::from_utf8(b).is_err());
    if format == Format::Text && (odd(seen.key) || odd(seen.value)) {
        return None;
    }
    let cell = |bytes: &[u8]| match format {
        Format::Text => Some(Cell::new(Kind::Text, std::str::from_utf8(bytes).ok()?)),
        _ => Some(binary(bytes)),
    };
    keys.iter()
        .map(|name| match name.as_str() {
            KEY => cell(seen.key?),
            VALUE => cell(seen.value?),
            name if name == META[1] => Some(Cell::new(Kind::Text, topic)),
            name if name == META[2] => Some(Cell::new(Kind::Int, seen.partition)),
            name if name == META[3] => Some(Cell::new(Kind::Int, seen.offset)),
            _ => None,
        })
        .collect()
}

fn binary(bytes: &[u8]) -> Cell {
    Cell::new(Kind::Binary, base64::Engine::encode(&base64::engine::general_purpose::STANDARD, bytes))
}

/// O valor de cada coluna da chave no formato JSON, na ordem de `keys`. `topic` só vem quando o pipeline traz os dados do
/// Kafka, que entram como colunas. A chave da mensagem só vale para uma exclusão, que não tem corpo.
fn json_key(topic: Option<&str>, keys: &[String], seen: &Seen<'_>, text: &mut bool) -> Option<Vec<Cell>> {
    let pick = |cells: learn::Cells| -> Option<Vec<Cell>> {
        keys.iter()
            .map(|k| cells.iter().rev().find(|(n, c)| n == k && c.kind != Kind::Null).map(|(_, c)| c.clone()))
            .collect()
    };
    let mut cells = match seen.value {
        Some(body) => learn::cells(body).ok()?,
        None if topic.is_some() && keys == [META_KEY] => learn::Cells::new(),
        None => return key_cells(keys, seen.key, |_| *text).and_then(pick),
    };
    if let Some(topic) = topic {
        if let Some(key) = seen.key {
            // A leitura recusa uma chave em bytes.
            cells.push((META_KEY.into(), Cell::new(Kind::Text, std::str::from_utf8(key).ok()?)));
        }
        cells.push((META[1].into(), Cell::new(Kind::Text, topic)));
        cells.push((META[2].into(), Cell::new(Kind::Int, seen.partition)));
        cells.push((META[3].into(), Cell::new(Kind::Int, seen.offset)));
    }
    let found = pick(cells)?;
    *text = found.iter().all(|c| c.kind == Kind::Text);
    Some(found)
}

fn typed(keys: &[String], found: &[Box<[u8]>]) -> Result<RecordBatch> {
    let mut inferred = Inferred::default();
    let rows = found
        .iter()
        .map(|key| {
            let values: Vec<(Kind, Value)> =
                serde_json::from_slice(key).map_err(|_| Error::internal("uma chave guardada perdeu a forma"))?;
            Ok(keys.iter().cloned().zip(values.into_iter().map(|(k, v)| Cell::new(k, v))).collect::<learn::Cells>())
        })
        .collect::<Result<Vec<_>>>()?;
    for (name, cell) in rows.iter().flatten() {
        inferred.observe_kind(name, cell.kind);
    }
    let decoded = inferred.decode_cells(rows.into_iter().map(Ok))?;
    if !decoded.rejects.is_empty() {
        return Err(Error::data("O tópico tem uma chave que o Pipedeck não consegue comparar."));
    }
    let schema = decoded.batch.schema();
    let order = keys.iter().map(|k| schema.index_of(k)).collect::<Result<Vec<_>, _>>()?;
    Ok(decoded.batch.project(&order)?)
}

/// A chave é o lugar da mensagem: nada se repete e nada sai.
fn places(
    settings: &Settings,
    topic: &str,
    keys: &[String],
    bounds: &BTreeMap<i32, Bounds>,
    out: &mpsc::Sender<RecordBatch>,
) -> Result<()> {
    let handle = Handle::current();
    let mut rows: Vec<(i32, i64)> = Vec::new();
    let send = |rows: &mut Vec<(i32, i64)>| -> Result<bool> {
        let partition: ArrayRef = Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.0)));
        let offset: ArrayRef = Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1)));
        rows.clear();
        let columns = keys.iter().map(|k| (k, if k == META[2] { partition.clone() } else { offset.clone() }));
        Ok(handle.block_on(out.send(RecordBatch::try_from_iter(columns)?)).is_ok())
    };
    read_range(settings, topic, bounds, |message| {
        rows.push((message.partition(), message.offset()));
        if rows.len() >= BATCH { send(&mut rows) } else { Ok(true) }
    })?;
    if !rows.is_empty() {
        send(&mut rows)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn seen<'a>(key: Option<&'a [u8]>, value: Option<&'a [u8]>) -> Seen<'a> {
        Seen { partition: 2, offset: 40, key, value }
    }

    fn names(keys: &[&str]) -> Vec<String> {
        keys.iter().map(|k| (*k).to_owned()).collect()
    }

    #[test]
    fn o_formato_da_leitura_diz_onde_esta_a_chave() {
        let own =
            |cells: Option<Vec<Cell>>| cells.map(|c| c.into_iter().map(|c| (c.kind, c.value)).collect::<Vec<_>>());
        let plain = |format, keys: &[&str], message: &Seen<'_>| own(plain_key(format, "t", &names(keys), message));
        // O corpo tem um campo com o nome da coluna. Em texto, ele é só uma parte do valor.
        let body = br#"{"key": "do corpo", "id": 7}"#;
        let message = seen(Some(b"da mensagem"), Some(body));
        assert_eq!(plain(Format::Text, &["key"], &message), Some(vec![(Kind::Text, json!("da mensagem"))]));
        assert_eq!(
            own(json_key(None, &names(&["key"]), &message, &mut false)),
            Some(vec![(Kind::Text, json!("do corpo"))])
        );
        let text = String::from_utf8_lossy(body);
        assert_eq!(
            plain(Format::Text, &["value", "kafka_partition"], &message),
            Some(vec![(Kind::Text, json!(text)), (Kind::Int, json!(2))])
        );
        assert_eq!(
            plain(Format::Binary, &["key"], &seen(Some(b"\xff"), None)),
            Some(vec![(Kind::Binary, json!("/w=="))])
        );
        // O pipeline recusou esta mensagem inteira, e a linha dela falta no destino.
        assert_eq!(plain(Format::Text, &["key"], &seen(Some(b"a"), Some(b"\xff"))), None);
        assert_eq!(plain(Format::Text, &["key"], &seen(None, Some(body))), None);
        // Os dados do Kafka só são colunas quando o pipeline os traz.
        let json = |topic, message: &Seen<'_>| own(json_key(topic, &names(&["kafka_key"]), message, &mut false));
        assert_eq!(json(Some("t"), &message), Some(vec![(Kind::Text, json!("da mensagem"))]));
        assert_eq!(json(None, &message), None);
        let gone = seen(Some(br#"{"kafka_key":"a"}"#), None);
        assert_eq!(json(None, &gone), Some(vec![(Kind::Text, json!("a"))]));
    }
}
