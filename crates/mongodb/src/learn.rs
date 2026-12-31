//! As colunas de uma coleção, que não tem esquema.
//!
//! No começo da carga, o Pipedeck lê uma amostra e escolhe o tipo de cada campo. A escolha vai dentro da posição e não
//! muda até a próxima carga. O que não cabe nela vai para `_extra` ou recusa a linha, com o motivo.
//!
//! O `_id` é a chave, e por isso tem regra própria: dois tipos diferentes não podem virar o mesmo texto.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use arrow::{
    array::{RecordBatch, UInt8Array},
    datatypes::Schema,
};
use chrono::{DateTime, Utc};
use mongodb::{
    Cursor,
    bson::{Document, RawBsonRef, RawDocument, RawDocumentBuf, doc},
};
use pipedeck_core::{
    ChangeBatch, Config, Error, Op, Result,
    change::NATIVE_TYPE,
    driver::SourceReject,
    infer::{Cell, EXTRA_COLUMN, Inferred, Kind},
    json::DecodeReject,
};
use serde::{Deserialize, Serialize};
use tokio::time::timeout;

use crate::{
    collections::Found,
    problem::{explain, slow, within},
    values::{self, Broken, Style, cell, kind, uuid_text, whole},
};

/// A opção do pipeline que escolhe entre uma coluna por campo e o documento inteiro.
pub const SHAPE: &str = "shape";
/// A coluna com o documento inteiro.
pub const DOCUMENT: &str = "document";
/// O tipo desta coluna na origem. Um destino MongoDB guarda os tipos originais dela.
pub const NATIVE_DOCUMENT: &str = "mongodb:document";
/// Documentos da amostra do começo de uma carga.
pub const SAMPLE: u32 = 1_000;
const SLOW: Duration = Duration::from_secs(5 * 60);

pub fn whole_document(options: &Config) -> bool {
    options.get(SHAPE) == Some(DOCUMENT)
}

/// Os tipos de `_id` da coleção.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IdKind {
    ObjectId,
    Text,
    Int,
    Date,
    Uuid,
    /// Mais de um tipo, ou um que não tem coluna própria. Vira o Extended JSON em texto, em que `"1"` e `1` são
    /// diferentes.
    Mixed,
}

impl IdKind {
    fn of(value: RawBsonRef<'_>) -> Self {
        match value {
            RawBsonRef::ObjectId(_) => Self::ObjectId,
            RawBsonRef::String(_) => Self::Text,
            RawBsonRef::DateTime(_) => Self::Date,
            RawBsonRef::Binary(b) if uuid_text(b).is_some() => Self::Uuid,
            value if integer(value).is_some() => Self::Int,
            _ => Self::Mixed,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::ObjectId => "ObjectId",
            Self::Text => "texto",
            Self::Int => "inteiro",
            Self::Date => "data e hora",
            Self::Uuid => "UUID",
            Self::Mixed => "outro tipo",
        }
    }

    fn column(self) -> Kind {
        match self {
            Self::ObjectId | Self::Text | Self::Mixed => Kind::Text,
            Self::Int => Kind::Int,
            Self::Date => Kind::Timestamp,
            Self::Uuid => Kind::Uuid,
        }
    }

    fn cell(self, value: RawBsonRef<'_>) -> Result<Cell, Broken> {
        if self == Self::Mixed {
            return Ok(Cell::new(Kind::Text, values::json(value, Style::Extended)?));
        }
        let found = Self::of(value);
        if found != self {
            return Err(format!(
                "O _id é {} neste pipeline, e veio como {}. Refaça a carga para o tipo ser lido de novo.",
                self.label(),
                found.label()
            ));
        }
        match integer(value) {
            Some(number) => Ok(Cell::new(Kind::Int, number)),
            None => cell(value),
        }
    }
}

/// O inteiro que o MongoDB vê neste número. Para ele, `1`, `1.0` e o decimal `1` são o mesmo `_id`.
fn integer(value: RawBsonRef<'_>) -> Option<i64> {
    const SAFE: f64 = 9_007_199_254_740_992.0;
    match value {
        RawBsonRef::Int32(v) => Some(v.into()),
        RawBsonRef::Int64(v) => Some(v),
        RawBsonRef::Double(v) if v.fract() == 0.0 && v.abs() <= SAFE => Some(v as i64),
        RawBsonRef::Decimal128(v) => {
            let text = values::plain_decimal(&v.to_string());
            let (whole, fraction) = text.split_once('.').unwrap_or((&text, ""));
            if fraction.bytes().all(|b| b == b'0') { whole.parse().ok() } else { None }
        }
        _ => None,
    }
}

/// O grupo de tipos de um valor de chave. Dentro de um grupo, valores diferentes continuam diferentes na coluna. Entre
/// dois, não: o número 1 e o texto "1" virariam a mesma chave, e um documento apagaria o outro no destino.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Family {
    Number,
    Text,
    ObjectId,
    Date,
    Uuid,
    Other,
}

impl Family {
    /// `None`: um valor vazio não é uma chave.
    fn of(value: RawBsonRef<'_>) -> Option<Self> {
        Some(match value {
            RawBsonRef::ObjectId(_) => Self::ObjectId,
            value => match kind(value) {
                Kind::Null => return None,
                Kind::Int | Kind::BigInt | Kind::Float | Kind::Decimal => Self::Number,
                Kind::Text => Self::Text,
                Kind::Timestamp => Self::Date,
                Kind::Uuid => Self::Uuid,
                Kind::Bool | Kind::Json | Kind::Binary => Self::Other,
            },
        })
    }

    fn label(self) -> &'static str {
        match self {
            Self::Number => "número",
            Self::Text => "texto",
            Self::ObjectId => "ObjectId",
            Self::Date => "data e hora",
            Self::Uuid => "UUID",
            Self::Other => "outro tipo",
        }
    }
}

/// Uma linha para virar coluna. Em uma exclusão, só o `_id` importa.
pub struct Row {
    pub op: Op,
    pub doc: RawDocumentBuf,
}

/// O que se sabe de uma coleção.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Learned {
    /// Vazio em uma visão, onde o `_id` é um campo como os outros.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    id: Option<IdKind>,
    /// Vazio quando a pessoa quer o documento inteiro em uma coluna.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fields: Option<Inferred>,
    /// Os tipos das chaves do pipeline que não são o `_id` de uma coleção.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    keys: BTreeMap<String, Family>,
}

/// Olha documentos sem guardar nenhum.
pub struct Observer {
    seen: u64,
    /// Uma visão pode não ter `_id`, e nela ele é um campo como os outros.
    keyed: bool,
    id: Option<IdKind>,
    fields: Option<Inferred>,
    /// As chaves do pipeline, com os tipos que apareceram.
    keys: BTreeMap<String, Vec<Family>>,
}

impl Observer {
    pub fn new(document: bool, keyed: bool) -> Self {
        let mut fields = Inferred::default();
        if keyed {
            // Guarda o primeiro lugar. O tipo certo entra no fim.
            fields.pin("_id", Kind::Text);
        }
        Self { seen: 0, keyed, id: None, fields: (!document).then_some(fields), keys: BTreeMap::new() }
    }

    /// Acompanha também as chaves do pipeline. O `_id` de uma coleção já tem a regra dele.
    pub fn with_keys(mut self, keys: &[String]) -> Self {
        if self.fields.is_some() {
            let ours = keys.iter().filter(|k| !(self.keyed && *k == "_id"));
            self.keys = ours.map(|k| (k.clone(), Vec::new())).collect();
        }
        self
    }

    pub fn see(&mut self, doc: &RawDocument) {
        self.seen += 1;
        self.see_key(doc);
        let Some(fields) = &mut self.fields else { return };
        for (name, value) in doc.iter().filter_map(std::result::Result::ok) {
            fields.observe_kind(name, kind(value));
            if let Some(seen) = self.keys.get_mut(name)
                && let Some(family) = Family::of(value).filter(|f| !seen.contains(f))
            {
                seen.push(family);
            }
        }
    }

    /// A chave que juntaria documentos diferentes em uma linha só.
    fn mixed(&self) -> Option<(&str, Family, Family)> {
        self.keys.iter().find_map(|(name, seen)| match seen.as_slice() {
            [first, second, ..] => Some((name.as_str(), *first, *second)),
            _ => None,
        })
    }

    /// Uma exclusão só mostra o `_id`.
    pub fn see_key(&mut self, doc: &RawDocument) {
        let Some(id) = doc.get("_id").ok().flatten().filter(|_| self.keyed) else { return };
        let found = IdKind::of(id);
        self.id = Some(match self.id {
            Some(old) if old != found => IdKind::Mixed,
            _ => found,
        });
    }

    /// `None`: nenhum documento inteiro passou.
    pub fn learned(self) -> Option<Learned> {
        if self.seen == 0 { None } else { Some(self.guess()) }
    }

    /// O que dá para dizer mesmo sem ter visto um documento inteiro.
    pub fn guess(mut self) -> Learned {
        if let Some((fields, id)) = self.fields.as_mut().zip(self.id) {
            fields.pin("_id", id.column());
        }
        let keys = self.keys.into_iter().filter_map(|(name, seen)| Some((name, *seen.first()?))).collect();
        Learned { id: self.id, fields: self.fields, keys }
    }
}

/// Linhas prontas e as que não couberam.
pub struct Decoded {
    pub batch: ChangeBatch,
    pub rejects: Vec<SourceReject>,
}

impl Learned {
    pub fn columns(&self) -> Result<Arc<Schema>> {
        Ok(self.decode_rows(&[])?.0.schema())
    }

    /// O campo existe na origem com este nome.
    pub fn has(&self, name: &str) -> bool {
        self.columns().is_ok_and(|s| s.field_with_name(name).is_ok())
    }

    fn cells(&self, row: &Row) -> Result<Vec<(String, Cell)>, Broken> {
        let mut out = Vec::new();
        for element in &row.doc {
            let (name, value) = whole(element)?;
            match self.id {
                Some(id) if name == "_id" => out.push((name.to_owned(), id.cell(value)?)),
                _ if row.op == Op::Delete || self.fields.is_none() => {}
                _ => {
                    if let Some(known) = self.keys.get(name)
                        && let Some(found) = Family::of(value).filter(|f| f != known)
                    {
                        return Err(format!(
                            "A chave {name} é {} neste pipeline, e veio como {}. Os dois poderiam virar a mesma linha.",
                            known.label(),
                            found.label()
                        ));
                    }
                    let value = cell(value).map_err(|reason| format!("No campo {name}: {reason}"))?;
                    out.push((name.to_owned(), value));
                }
            }
        }
        if self.fields.is_none() && row.op != Op::Delete {
            out.push((DOCUMENT.to_owned(), values::raw(values::document(&row.doc, Style::Extended)?)?));
        }
        Ok(out)
    }

    fn decode_rows(&self, rows: &[Row]) -> Result<(RecordBatch, Vec<usize>, Vec<DecodeReject>)> {
        let refuse = |reason| DecodeReject { row: 0, column: String::new(), reason };
        let cells = rows.iter().map(|row| self.cells(row).map_err(refuse));
        if let Some(fields) = &self.fields {
            let done = fields.decode_cells(cells)?;
            return Ok((done.batch, done.kept, done.rejects));
        }
        let mut fields = Inferred::default();
        if let Some(id) = self.id {
            fields.pin("_id", id.column());
        }
        fields.observe_kind(DOCUMENT, Kind::Json);
        let done = fields.decode_cells(cells)?;
        // Aqui não existe campo desconhecido, então `_extra` não diz nada.
        let keep: Vec<usize> = (0..done.batch.num_columns())
            .filter(|i| done.batch.schema_ref().field(*i).name() != EXTRA_COLUMN)
            .collect();
        let batch = done.batch.project(&keep)?;
        let native = |f: &Arc<arrow::datatypes::Field>| {
            if f.name() != DOCUMENT {
                return f.clone();
            }
            let mut metadata = f.metadata().clone();
            metadata.insert(NATIVE_TYPE.to_owned(), NATIVE_DOCUMENT.to_owned());
            Arc::new(f.as_ref().clone().with_metadata(metadata))
        };
        let schema = Schema::new(batch.schema_ref().fields().iter().map(native).collect::<Vec<_>>());
        Ok((RecordBatch::try_new(Arc::new(schema), batch.columns().to_vec())?, done.kept, done.rejects))
    }

    /// Transforma documentos em um lote. Usa o processador: chame de `spawn_blocking`.
    pub fn decode(&self, stream: &Arc<str>, rows: &[Row], origin: &str, at: Option<DateTime<Utc>>) -> Result<Decoded> {
        let (batch, kept, refused) = self.decode_rows(rows)?;
        let ops = UInt8Array::from_iter_values(kept.iter().map(|at| rows[*at].op as u8));
        let mut batch = ChangeBatch::new(stream.clone(), batch, ops, origin)?;
        batch.at = at;
        let rejects = refused
            .into_iter()
            .map(|reject| SourceReject {
                stream: stream.clone(),
                op: rows[reject.row].op,
                record: record(&rows[reject.row].doc),
                reason: reject.reason,
                origin: origin.to_owned(),
            })
            .collect();
        Ok(Decoded { batch, rejects })
    }
}

/// O documento recusado, para a fila de erros. O que não vira JSON vai em bytes, para nada se perder.
fn record(doc: &RawDocument) -> serde_json::Value {
    use base64::{Engine, engine::general_purpose::STANDARD};
    values::document(doc, Style::Extended)
        .ok()
        .and_then(|text| serde_json::from_str(&text).ok())
        .unwrap_or_else(|| serde_json::json!({ "bson": STANDARD.encode(doc.as_bytes()) }))
}

async fn watch(observer: &mut Observer, mut cursor: Cursor<RawDocumentBuf>, what: &str) -> Result<()> {
    while timeout(SLOW, cursor.advance()).await.map_err(|_| slow(SLOW, what))?.map_err(|e| explain(&e, what))? {
        observer.see(cursor.current());
    }
    Ok(())
}

/// Lê uma amostra da coleção. `None`: ela está vazia. `keys`: as chaves do pipeline, quando é para uma carga.
pub async fn learn(found: &Found, document: bool, sample: u32, keys: &[String]) -> Result<Option<Learned>> {
    let what = format!("ler uma amostra de {}", found.name);
    let mut observer = Observer::new(document, found.seekable()).with_keys(keys);
    let coll = &found.coll;
    let ends = i64::from(sample / 10).max(1);
    if found.seekable() && found.count().await? > u64::from(sample) {
        // O menor e o maior `_id` dizem se há mais de um tipo: a ordem do MongoDB junta cada tipo.
        for order in [1, -1] {
            let read = coll.find(Document::new()).sort(doc! { "_id": order }).limit(ends);
            watch(&mut observer, within(SLOW, &what, read.into_future()).await?, &what).await?;
        }
        let random = [doc! { "$sample": { "size": sample } }];
        let read = coll.aggregate(random).allow_disk_use(true).with_type::<RawDocumentBuf>();
        watch(&mut observer, within(SLOW, &what, read.into_future()).await?, &what).await?;
    } else {
        // A conta barata pode estar atrasada, e uma visão não tem conta.
        let read = coll.find(Document::new()).limit(i64::from(sample) * 2);
        watch(&mut observer, within(SLOW, &what, read.into_future()).await?, &what).await?;
    }
    if let Some((key, first, second)) = observer.mixed() {
        return Err(Error::invalid(format!(
            "A chave {key} de {} tem valores de tipos diferentes ({} e {}), e dois documentos poderiam virar a mesma linha.",
            found.name,
            first.label(),
            second.label()
        ))
        .with_fix("Escolha outra chave neste objeto, ou deixe o campo com um tipo só na origem."));
    }
    Ok(observer.learned())
}

/// Uma chave que o pipeline pode usar no contínuo. Uma exclusão só traz o `_id`.
pub fn check_keys(name: &str, keys: &[String], learned: &Learned) -> Result<()> {
    // Um nome que a coleção não tem veio de uma etapa, e pode ser o `_id` com outro nome.
    let Some(wrong) = keys.iter().find(|k| *k != "_id" && learned.has(k)) else { return Ok(()) };
    Err(Error::invalid(format!(
        "No contínuo, a chave de {name} precisa ser _id. O MongoDB só diz o _id do documento que saiu, e não {wrong}."
    ))
    .with_fix("Escolha _id como chave deste objeto, ou use o modo batch."))
}

#[cfg(test)]
mod tests {
    use arrow::{array::AsArray, datatypes::Int64Type};
    use mongodb::bson::{Bson, DateTime as BsonDate, oid::ObjectId};

    use super::*;
    use crate::values::tests::{everything, raw_doc};

    fn learned(document: bool, docs: &[Document]) -> Learned {
        let mut observer = Observer::new(document, true);
        docs.iter().for_each(|d| observer.see(&raw_doc(d.clone())));
        observer.learned().expect("viu documentos")
    }

    fn rows(docs: &[Document]) -> Vec<Row> {
        docs.iter().map(|d| Row { op: Op::Insert, doc: raw_doc(d.clone()) }).collect()
    }

    fn ids(docs: &[Document]) -> Decoded {
        learned(false, docs).decode(&"c".into(), &rows(docs), "teste", None).expect("lê")
    }

    #[test]
    fn todos_os_tipos_viram_colunas_e_o_documento_volta_inteiro() {
        let mut all = everything();
        all.insert("_id", 1);
        let docs = [all.clone()];
        let done = learned(false, &docs).decode(&"c".into(), &rows(&docs), "teste", None).expect("lê");
        assert!(done.rejects.is_empty());
        let rows_ = &done.batch.rows;
        assert_eq!(rows_["decimal"].as_string::<i32>().value(0), "1234567890123456789012345678.901230");
        assert_eq!(rows_["big"].as_primitive::<Int64Type>().value(0), i64::MAX);
        assert_eq!(rows_["uuid"].as_string::<i32>().value(0), "00010203-0405-0607-0809-0a0b0c0d0e0f");
        assert_eq!(rows_["bytes"].as_binary::<i32>().value(0), [0, 255]);

        let done = learned(true, &docs).decode(&"c".into(), &rows(&docs), "teste", None).expect("lê");
        let names: Vec<_> = done.batch.schema().fields().iter().map(|f| f.name().clone()).collect();
        assert_eq!(names, ["_id", "document"]);
        let text = done.batch.rows["document"].as_string::<i32>().value(0);
        let back: serde_json::Value = serde_json::from_str(text).expect("json");
        assert_eq!(back, Bson::Document(all).into_relaxed_extjson());
    }

    #[test]
    fn cada_tipo_de_id_vira_uma_coluna_propria() {
        let oid = ObjectId::new();
        let done = ids(&[doc! { "_id": oid }]);
        assert_eq!(done.batch.rows["_id"].as_string::<i32>().value(0), oid.to_hex());
        // O MongoDB vê os três como o mesmo tipo de chave.
        let done =
            ids(&[doc! { "_id": 1 }, doc! { "_id": 2.0 }, doc! { "_id": Bson::Decimal128("3.0".parse().expect("d")) }]);
        assert_eq!(done.batch.rows["_id"].as_primitive::<Int64Type>().values(), &[1, 2, 3]);
        let done = ids(&[doc! { "_id": BsonDate::from_millis(5) }]);
        assert!(matches!(done.batch.rows["_id"].data_type(), arrow::datatypes::DataType::Timestamp(..)));
    }

    #[test]
    fn ids_de_tipos_diferentes_nunca_viram_a_mesma_chave() {
        let oid = ObjectId::parse_str("65a1b2c3d4e5f60718293a4b").expect("id");
        let docs = [
            doc! { "_id": 1 },
            doc! { "_id": "1" },
            doc! { "_id": oid },
            doc! { "_id": oid.to_hex() },
            doc! { "_id": { "a": 1, "b": 2 } },
            doc! { "_id": { "b": 2, "a": 1 } },
        ];
        let done = ids(&docs);
        assert!(done.rejects.is_empty());
        let keys = done.batch.rows["_id"].as_string::<i32>();
        let all: std::collections::HashSet<_> = keys.iter().flatten().collect();
        assert_eq!(all.len(), docs.len(), "{all:?}");
    }

    #[test]
    fn id_de_outro_tipo_depois_da_amostra_recusa_a_linha() {
        let first = learned(false, &[doc! { "_id": ObjectId::new() }]);
        let mut news = rows(&[doc! { "_id": "segredo", "a": 1 }, doc! { "_id": ObjectId::new() }]);
        news.push(Row { op: Op::Delete, doc: raw_doc(doc! { "_id": ObjectId::new() }) });
        let done = first.decode(&"c".into(), &news, "teste", None).expect("lê");
        assert_eq!((done.batch.len(), done.rejects.len()), (2, 1));
        assert_eq!(done.batch.op(1).expect("op"), Op::Delete);
        assert!(!done.rejects[0].reason.contains("segredo"));
        assert_eq!(done.rejects[0].record["_id"], "segredo", "a fila de erros guarda o registro");
    }

    #[test]
    fn campo_novo_vai_para_extra_e_so_o_id_serve_de_chave_no_continuo() {
        let first = learned(false, &[doc! { "_id": 1, "email": "a" }]);
        let done = first.decode(&"c".into(), &rows(&[doc! { "_id": 2, "novo": { "x": 1 } }]), "t", None).expect("lê");
        assert_eq!(done.batch.rows["_extra"].as_string::<i32>().value(0), r#"{"novo":{"x":1}}"#);
        assert!(check_keys("c", &["_id".into()], &first).is_ok());
        assert!(check_keys("c", &["codigo".into()], &first).is_ok(), "nome dado por uma etapa");
        assert!(check_keys("c", &["email".into()], &first).is_err());
    }

    #[test]
    fn chave_de_outro_tipo_depois_da_amostra_recusa_a_linha() {
        let keys = ["code".to_owned()];
        let id = ObjectId::parse_str("65a1b2c3d4e5f60718293a4b").expect("id");
        for (first, second) in [
            (Bson::from("1"), Bson::Int32(1)),
            (Bson::from(id.to_hex()), Bson::ObjectId(id)),
            (Bson::ObjectId(id), Bson::from(id.to_hex())),
        ] {
            let mut observer = Observer::new(false, true).with_keys(&keys);
            observer.see(&raw_doc(doc! { "_id": 1, "code": first.clone() }));
            assert!(observer.mixed().is_none());
            let text = serde_json::to_string(&observer.learned().expect("viu")).expect("grava");
            let known: Learned = serde_json::from_str(&text).expect("lê da posição");
            let news = rows(&[doc! { "_id": 2, "code": second }, doc! { "_id": 3, "code": first }]);
            let done = known.decode(&"c".into(), &news, "teste", None).expect("lê");
            assert_eq!((done.batch.len(), done.rejects.len()), (1, 1));
            assert!(done.rejects[0].reason.contains("code") && !done.rejects[0].reason.contains("65a1"));
        }
        // Todo número é do mesmo grupo, e o `_id` de uma coleção segue a regra dele.
        let mut observer = Observer::new(false, true).with_keys(&["_id".to_owned(), "code".to_owned()]);
        for (id, code) in [(Bson::Int32(1), Bson::Int32(1)), (Bson::from("1"), Bson::Double(1.5))] {
            observer.see(&raw_doc(doc! { "_id": id, "code": code }));
        }
        assert!(observer.mixed().is_none());
    }

    #[test]
    fn o_que_foi_aprendido_volta_igual_da_posicao() {
        let first = learned(false, &[everything()]);
        let text = serde_json::to_string(&first).expect("grava");
        assert_eq!(serde_json::from_str::<Learned>(&text).expect("lê"), first);
    }
}
