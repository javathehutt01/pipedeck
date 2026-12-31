//! Mensagens do Kafka em linhas, nos três formatos.

use std::{
    collections::{BTreeMap, HashSet},
    sync::Arc,
};

use arrow::{
    array::{
        ArrayRef, BinaryArray, Int32Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray, UInt8Array,
    },
    datatypes::{DataType, Field, Schema, TimeUnit},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::DateTime;
use pipedeck_core::{
    ChangeBatch, Config, Error, Result,
    change::NATIVE_TYPE,
    driver::SourceReject,
    infer::{Cell, Kind},
    json::DecodeReject,
    learn::{self, Cells, Learner},
    model::Op,
};
use rdkafka::{Message, message::BorrowedMessage};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// As duas colunas dos formatos `text` e `binary`.
pub const KEY: &str = "key";
pub const VALUE: &str = "value";
pub const NATIVE_KEY: &str = "kafka:key";
pub const NATIVE_VALUE: &str = "kafka:value";

/// As colunas opcionais.
pub const META_KEY: &str = "kafka_key";
pub const META: [&str; 5] = [META_KEY, "kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp"];

pub const FORMATS: [(&str, &str); 3] =
    [("json", "JSON: cada campo vira uma coluna"), ("text", "Texto, sem mexer"), ("binary", "Bytes, sem mexer")];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Format {
    Json,
    Text,
    Binary,
}

/// Uma mensagem fora do cliente.
#[derive(Debug, Clone)]
pub struct Raw {
    pub partition: i32,
    pub offset: i64,
    /// Milissegundos desde 1970, quando o servidor informa.
    pub at: Option<i64>,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
}

impl Raw {
    pub fn new(message: &BorrowedMessage<'_>) -> Self {
        Self {
            partition: message.partition(),
            offset: message.offset(),
            at: message.timestamp().to_millis().filter(|t| *t >= 0),
            key: message.key().map(<[u8]>::to_vec),
            value: message.payload().map(<[u8]>::to_vec),
        }
    }
    pub fn size(&self) -> usize {
        self.key.as_ref().map_or(0, Vec::len) + self.value.as_ref().map_or(0, Vec::len)
    }

    /// Para a fila de erros. O que não é texto sai em base64, com outro nome.
    fn record(&self) -> Value {
        let mut out = Map::new();
        for (name, bytes) in [(KEY, &self.key), (VALUE, &self.value)] {
            match bytes.as_ref().map(|b| (std::str::from_utf8(b), b)) {
                None => out.insert(name.into(), Value::Null),
                Some((Ok(text), _)) => out.insert(name.into(), text.into()),
                Some((Err(_), bytes)) => out.insert(format!("{name}_base64"), STANDARD.encode(bytes).into()),
            };
        }
        Value::Object(out)
    }
}

pub struct Decoded {
    pub batch: Option<ChangeBatch>,
    pub rejects: Vec<SourceReject>,
}

#[derive(Debug, Clone)]
pub struct Decoder {
    pub format: Format,
    pub metadata: bool,
}

/// As colunas, a posição original de cada linha que ficou e as recusadas com o motivo.
type Columns = (RecordBatch, Vec<usize>, Vec<(usize, String)>);
/// A linha, ou o motivo da recusa.
type Row = (Op, Result<Cells, String>);

impl Format {
    pub fn new(options: &Config) -> Result<Self> {
        match options.get_or("format", FORMATS[0].0) {
            "json" => Ok(Self::Json),
            "text" => Ok(Self::Text),
            "binary" => Ok(Self::Binary),
            _ => Err(Error::invalid("O formato das mensagens não é válido.").with_fix("Use JSON, texto ou bytes.")),
        }
    }

    /// Uma mensagem sem corpo apaga a linha da chave. Nos formatos sem esquema, isso só vale quando a chave da mensagem
    /// é a chave do pipeline: sem ela, a mensagem é uma linha como as outras, com o valor nulo.
    pub fn deletes(self, keys: &[String]) -> bool {
        self == Self::Json || keys.iter().any(|k| k == KEY)
    }
}

impl Decoder {
    pub fn new(options: &Config) -> Result<Self> {
        Ok(Self { format: Format::new(options)?, metadata: options.flag("metadata") })
    }

    pub fn decode(&self, topic: &Arc<str>, keys: &[String], raws: &[Raw], learner: &mut Learner) -> Result<Decoded> {
        let (columns, kept, refused) = match self.format {
            Format::Json => self.json(topic, keys, raws, learner)?,
            Format::Text | Format::Binary => self.plain(keys, raws)?,
        };
        let batch = if kept.is_empty() {
            None
        } else {
            let rows = if self.metadata { self.with_metadata(topic, columns, raws, &kept)? } else { columns };
            let ops: UInt8Array = kept.iter().map(|k| self.op(keys, &raws[*k]) as u8).collect();
            let latest = kept.iter().filter_map(|k| raws[*k].at).max();
            let mut batch = ChangeBatch::new(Arc::clone(topic), rows, ops, origin(topic, raws))?;
            batch.at = latest.and_then(DateTime::from_timestamp_millis);
            Some(batch)
        };
        let rejects = refused
            .into_iter()
            .map(|(at, reason)| {
                let raw = &raws[at];
                let record = match (self.format, raw.value.as_deref().map(learn::cells)) {
                    // Um objeto não guarda um campo repetido, e sem a chave em bytes ninguém entenderia a recusa.
                    (Format::Json, Some(Ok(cells))) if !self.odd_key(raw) && !repeats(&cells) => learn::record(&cells),
                    _ => raw.record(),
                };
                SourceReject {
                    stream: Arc::clone(topic),
                    op: self.op(keys, raw),
                    record,
                    reason,
                    origin: format!("{topic}, partição {}, mensagem {}", raw.partition, raw.offset),
                }
            })
            .collect();
        Ok(Decoded { batch, rejects })
    }

    fn op(&self, keys: &[String], raw: &Raw) -> Op {
        if raw.value.is_none() && self.format.deletes(keys) { Op::Delete } else { Op::Insert }
    }

    fn json(&self, topic: &str, keys: &[String], raws: &[Raw], learner: &mut Learner) -> Result<Columns> {
        let mut rows: Vec<Option<Row>> = raws
            .iter()
            .map(|raw| {
                let row = if self.odd_key(raw) {
                    Err(format!(
                        "A chave da mensagem está em bytes, e {META_KEY} é texto. Use o formato de bytes neste tópico, ou \
                         desligue a opção de trazer os dados do Kafka."
                    ))
                } else {
                    cells(raw.value.as_deref()?)
                };
                Some((Op::Insert, row))
            })
            .collect();
        let good = |rows: &[Option<Row>], op: Op| -> Vec<Cells> {
            rows.iter().flatten().filter(|r| r.0 == op).filter_map(|r| r.1.as_ref().ok().cloned()).collect()
        };
        learner.observe(good(&rows, Op::Insert).iter(), keys);
        // A chave solta de uma exclusão não diz se ela é número ou texto. As linhas dizem, e por isso vêm antes.
        for (row, raw) in rows.iter_mut().zip(raws) {
            if row.is_none() {
                *row = Some((Op::Delete, self.tombstone(keys, raw, learner)));
            }
        }
        let known = learner.inferred.schema();
        if keys.iter().any(|k| known.field_with_name(k).is_err()) {
            learner.observe(good(&rows, Op::Delete).iter(), keys);
        }
        let schema = learner.inferred.schema();
        if self.metadata
            && let Some(name) = META.iter().find(|m| schema.field_with_name(m).is_ok())
        {
            return Err(Error::invalid(format!("As mensagens de {topic} já têm o campo {name}."))
                .with_fix("Desligue a opção de trazer os dados do Kafka."));
        }
        let cells = rows
            .into_iter()
            .flatten()
            .map(|(_, row)| row.map_err(|reason| DecodeReject { row: 0, column: String::new(), reason }));
        let decoded = learner.inferred.decode_cells(cells)?;
        let refused = decoded.rejects.into_iter().map(|r| (r.row, r.reason)).collect();
        Ok((decoded.batch, decoded.kept, refused))
    }

    /// Informa se a chave não cabe na coluna que a opção de trazer os dados do Kafka acrescenta.
    fn odd_key(&self, raw: &Raw) -> bool {
        self.metadata && raw.key.as_deref().is_some_and(|k| std::str::from_utf8(k).is_err())
    }

    /// Os campos da chave de uma mensagem sem corpo.
    fn tombstone(&self, keys: &[String], raw: &Raw, learner: &Learner) -> Result<Cells, String> {
        if self.metadata && keys == [META_KEY] && raw.key.is_some() {
            return Ok(Vec::new());
        }
        let schema = learner.inferred.schema();
        let text = |name: &str| schema.field_with_name(name).is_ok_and(|f| *f.data_type() == DataType::Utf8);
        key_cells(keys, raw.key.as_deref(), text)
            .ok_or_else(|| "A mensagem apaga uma linha, e a chave dela não diz qual.".to_owned())
    }

    fn plain(&self, keys: &[String], raws: &[Raw]) -> Result<Columns> {
        let (mut kept, mut refused) = (Vec::with_capacity(raws.len()), Vec::new());
        for (at, raw) in raws.iter().enumerate() {
            let odd = |b: &Option<Vec<u8>>| b.as_ref().is_some_and(|b| std::str::from_utf8(b).is_err());
            if self.format == Format::Text && (odd(&raw.key) || odd(&raw.value)) {
                refused.push((at, "A mensagem não é texto em UTF-8. Use o formato de bytes neste tópico.".to_owned()));
            } else if self.op(keys, raw) == Op::Delete && raw.key.is_none() {
                refused.push((at, "A mensagem apaga uma linha, e ela não tem chave.".to_owned()));
            } else {
                kept.push(at);
            }
        }
        let (data_type, columns): (_, [ArrayRef; 2]) = if self.format == Format::Text {
            // Acima, só passou o que é UTF-8.
            let text =
                |b: &'_ Option<Vec<u8>>| b.as_deref().and_then(|b| std::str::from_utf8(b).ok().map(str::to_owned));
            let column = |of: fn(&Raw) -> &Option<Vec<u8>>| -> ArrayRef {
                Arc::new(kept.iter().map(|k| text(of(&raws[*k]))).collect::<StringArray>())
            };
            (DataType::Utf8, [column(|r| &r.key), column(|r| &r.value)])
        } else {
            let column = |of: fn(&Raw) -> &Option<Vec<u8>>| -> ArrayRef {
                Arc::new(kept.iter().map(|k| of(&raws[*k]).as_deref()).collect::<BinaryArray>())
            };
            (DataType::Binary, [column(|r| &r.key), column(|r| &r.value)])
        };
        let field = |name: &str, native: &str| {
            Field::new(name, data_type.clone(), true).with_metadata([(NATIVE_TYPE.to_owned(), native.to_owned())])
        };
        let schema = Schema::new(vec![field(KEY, NATIVE_KEY), field(VALUE, NATIVE_VALUE)]);
        Ok((RecordBatch::try_new(Arc::new(schema), columns.into())?, kept, refused))
    }

    fn with_metadata(&self, topic: &str, rows: RecordBatch, raws: &[Raw], kept: &[usize]) -> Result<RecordBatch> {
        let of = || kept.iter().map(|k| &raws[*k]);
        let mut fields: Vec<Arc<Field>> = rows.schema().fields().iter().cloned().collect();
        let mut columns = rows.columns().to_vec();
        let mut add = |field: Field, column: ArrayRef| {
            fields.push(Arc::new(field));
            columns.push(column);
        };
        if self.format == Format::Json {
            // Uma chave em bytes já foi recusada.
            let text = of().map(|r| r.key.as_deref().and_then(|k| std::str::from_utf8(k).ok()));
            add(Field::new(META_KEY, DataType::Utf8, true), Arc::new(text.collect::<StringArray>()));
        }
        let utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        add(Field::new(META[1], DataType::Utf8, false), Arc::new(of().map(|_| Some(topic)).collect::<StringArray>()));
        add(Field::new(META[2], DataType::Int32, false), Arc::new(of().map(|r| r.partition).collect::<Int32Array>()));
        add(Field::new(META[3], DataType::Int64, false), Arc::new(of().map(|r| r.offset).collect::<Int64Array>()));
        let at: TimestampMicrosecondArray = of().map(|r| r.at.and_then(|t| t.checked_mul(1000))).collect();
        add(Field::new(META[4], utc, true), Arc::new(at.with_timezone("UTC")));
        Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
    }
}

fn repeats(cells: &Cells) -> bool {
    let mut seen = HashSet::new();
    !cells.iter().all(|(name, _)| seen.insert(name))
}

/// Lê o corpo de uma mensagem. Quem usa o Schema Registry põe um byte zero e o número do esquema, de quatro bytes, antes dos
/// dados. Nenhum JSON começa com zero.
fn cells(value: &[u8]) -> Result<Cells, String> {
    if value.len() > 5 && value[0] == 0 {
        return Err(
            "A mensagem usa o Schema Registry (Avro, Protobuf ou JSON Schema), e o Pipedeck não lê esse formato. \
                    Use o formato de bytes para copiar as mensagens como estão, ou publique em JSON sem o registro."
                .into(),
        );
    }
    learn::cells(value)
}

/// As colunas da chave que a chave da mensagem diz. Ela pode ser um objeto, ou um valor solto quando a chave tem uma
/// coluna só. `text` informa se a coluna já é de texto: nesse caso `123` é o texto, e não o número.
pub fn key_cells(keys: &[String], bytes: Option<&[u8]>, text: impl Fn(&str) -> bool) -> Option<Cells> {
    let bytes = bytes?;
    if bytes.first() == Some(&b'{')
        && let Ok(cells) = learn::cells(bytes)
    {
        let complete =
            !keys.is_empty() && keys.iter().all(|k| cells.iter().any(|(n, c)| n == k && c.kind != Kind::Null));
        return complete.then(|| cells.into_iter().filter(|(n, _)| keys.contains(n)).collect());
    }
    let [key] = keys else { return None };
    let plain = std::str::from_utf8(bytes).ok()?;
    let cell = match learn::scalar(bytes) {
        Some(cell) if cell.kind == Kind::Text || !text(key) => cell,
        _ => Cell::new(Kind::Text, plain),
    };
    (cell.kind != Kind::Null).then(|| vec![(key.clone(), cell)])
}

/// `pedidos, partição 0 de 10 a 20, partição 1 de 7 a 9`, com no máximo três partições.
fn origin(topic: &str, raws: &[Raw]) -> String {
    let mut spans: BTreeMap<i32, (i64, i64)> = BTreeMap::new();
    for raw in raws {
        let span = spans.entry(raw.partition).or_insert((raw.offset, raw.offset));
        *span = (span.0.min(raw.offset), span.1.max(raw.offset));
    }
    let shown: Vec<String> = spans.iter().take(3).map(|(p, (a, b))| format!("partição {p} de {a} a {b}")).collect();
    let more = if spans.len() > 3 { format!(" e mais {} partições", spans.len() - 3) } else { String::new() };
    format!("{topic}, {}{more}", shown.join(", "))
}

#[cfg(test)]
mod tests {
    use arrow::array::AsArray;
    use pipedeck_core::json::encode_rows;
    use serde_json::json;

    use super::*;

    fn raw(offset: i64, key: Option<&str>, value: Option<&str>) -> Raw {
        let bytes = |t: &str| t.as_bytes().to_vec();
        Raw { partition: 0, offset, at: Some(1_700_000_000_123), key: key.map(bytes), value: value.map(bytes) }
    }
    fn decoder(format: &str, metadata: bool) -> Decoder {
        let flag = if metadata { "true" } else { "false" };
        Decoder::new(&Config::from_values([("format", format), ("metadata", flag)])).expect("opções")
    }
    fn id() -> Vec<String> {
        vec!["id".into()]
    }
    fn ops(batch: &ChangeBatch) -> Vec<u8> {
        batch.ops.values().to_vec()
    }

    #[test]
    fn exclusao_acha_a_linha_pela_chave_da_mensagem() {
        let rows = [
            raw(0, Some("1"), None),
            raw(1, Some("1"), Some(r#"{"id": 1, "nome": "Ana"}"#)),
            raw(2, Some(r#"{"id": 2}"#), None),
            raw(3, None, None),
            raw(4, Some(r#"{"outra": 2}"#), None),
        ];
        let mut learner = Learner::default();
        let done = decoder("json", false).decode(&"t".into(), &id(), &rows, &mut learner).expect("lê");
        let batch = done.batch.expect("lote");
        assert_eq!(ops(&batch), [2, 0, 2]);
        assert_eq!(batch.rows["id"].as_primitive::<arrow::datatypes::Int64Type>().values(), &[1, 1, 2]);
        assert_eq!(done.rejects.len(), 2);
        assert!(done.rejects.iter().all(|r| r.op == Op::Delete && r.origin.contains("partição 0")));
    }

    #[test]
    fn chave_solta_segue_o_tipo_das_linhas() {
        let rows = [raw(0, Some("7"), None), raw(1, Some("7"), Some(r#"{"id": "7"}"#))];
        let done = decoder("json", false).decode(&"t".into(), &id(), &rows, &mut Learner::default()).expect("lê");
        assert!(done.rejects.is_empty());
        let lines = encode_rows(&done.batch.expect("lote").rows, 0..2).expect("linhas");
        assert_eq!((&lines[0]["id"], &lines[1]["id"]), (&json!("7"), &json!("7")));
    }

    #[test]
    fn mensagem_quebrada_e_recusada_com_o_texto_dela_so_no_registro() {
        let rows = [raw(5, None, Some("{\"cpf\": \"529")), raw(6, None, Some(r#"{"id": 1}"#))];
        let done = decoder("json", false).decode(&"t".into(), &id(), &rows, &mut Learner::default()).expect("lê");
        assert_eq!(done.batch.expect("a outra passou").len(), 1);
        assert!(!done.rejects[0].reason.contains("529"));
        assert_eq!(done.rejects[0].record[VALUE], json!("{\"cpf\": \"529"));
    }

    #[test]
    fn chave_em_bytes_recusa_so_a_mensagem_dela() {
        let mut odd = raw(1, None, Some(r#"{"id": 2}"#));
        odd.key = Some(vec![0xff, 0]);
        let rows = [raw(0, Some("k"), Some(r#"{"id": 1}"#)), odd, raw(2, None, Some(r#"{"id": 3}"#))];
        let done = decoder("json", true).decode(&"t".into(), &id(), &rows, &mut Learner::default()).expect("lê");
        assert_eq!((done.batch.expect("as outras passam").len(), done.rejects.len()), (2, 1));
        assert_eq!(done.rejects[0].record, json!({"key_base64": "/wA=", "value": r#"{"id": 2}"#}));
    }

    #[test]
    fn campo_repetido_chega_inteiro_na_fila_de_erros() {
        let rows = [raw(0, None, Some(r#"{"id": 1, "valor": 10, "valor": 20}"#))];
        let done = decoder("json", false).decode(&"t".into(), &id(), &rows, &mut Learner::default()).expect("lê");
        assert!(done.batch.is_none());
        assert_eq!(done.rejects[0].record[VALUE], json!(r#"{"id": 1, "valor": 10, "valor": 20}"#));
    }

    #[test]
    fn schema_registry_tem_um_motivo_proprio() {
        let mut avro = raw(0, None, None);
        avro.value = Some(vec![0, 0, 0, 0, 7, 2, 6, b'A', b'n', b'a']);
        let done = decoder("json", false).decode(&"t".into(), &id(), &[avro], &mut Learner::default()).expect("lê");
        assert!(done.rejects[0].reason.contains("Schema Registry"), "{}", done.rejects[0].reason);
    }

    #[test]
    fn texto_e_bytes_passam_sem_mexer() {
        let mut odd = raw(1, Some("k"), None);
        odd.value = Some(vec![0xff, 0]);
        let rows = [raw(0, Some("k"), Some(" {\"a\": 1.0} ")), odd, raw(2, Some("k"), None)];
        let text = decoder("text", false).decode(&"t".into(), &[], &rows, &mut Learner::default()).expect("lê");
        let batch = text.batch.expect("lote");
        assert_eq!(batch.rows[VALUE].as_string::<i32>().value(0), " {\"a\": 1.0} ");
        assert_eq!((ops(&batch), text.rejects.len()), (vec![0, 0], 1));
        let bytes =
            decoder("binary", false).decode(&"t".into(), &[KEY.into()], &rows, &mut Learner::default()).expect("lê");
        let batch = bytes.batch.expect("lote");
        assert_eq!(batch.rows[VALUE].as_binary::<i32>().value(1), [0xff, 0]);
        assert_eq!(ops(&batch), [0, 0, 2]);
    }

    #[test]
    fn dados_do_kafka_entram_como_colunas() {
        let rows = [raw(9, Some("k"), Some(r#"{"id": 1}"#))];
        let done = decoder("json", true).decode(&"t".into(), &id(), &rows, &mut Learner::default()).expect("lê");
        let line = &encode_rows(&done.batch.expect("lote").rows, [0]).expect("linha")[0];
        assert_eq!(
            (&line["kafka_key"], &line["kafka_topic"], &line["kafka_offset"]),
            (&json!("k"), &json!("t"), &json!(9))
        );
        assert_eq!(line["kafka_timestamp"], json!("2023-11-14T22:13:20.123000Z"));
        let rows = [raw(9, None, Some(r#"{"kafka_topic": 1}"#))];
        assert!(decoder("json", true).decode(&"t".into(), &[], &rows, &mut Learner::default()).is_err());
    }
}
