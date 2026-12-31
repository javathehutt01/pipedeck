//! Colunas para uma origem que não tem esquema, como documentos e JSON Lines.
//!
//! O uso tem dois tempos. Primeiro a origem mostra uma amostra a [`Inferred::observe`], e cada campo do primeiro nível
//! ganha o tipo mais estreito que guarda tudo o que apareceu. Depois ela para de observar e usa [`Inferred::decode`]
//! em todas as linhas. O esquema vai dentro da posição, e a retomada continua com o mesmo.
//!
//! | O campo teve | Coluna |
//! |---|---|
//! | só inteiros | `Int64` |
//! | inteiros e números com casas | `Float64`, ou decimal em texto quando um inteiro passa de ±2^53 |
//! | números e textos | `Utf8` |
//! | objeto, lista ou outra mistura | `Utf8` com o tipo lógico `json` |
//! | só nulos | nenhuma: um valor que apareça depois vai para `_extra` |
//!
//! Depois da amostra, um campo novo vai para a coluna [`EXTRA_COLUMN`] e um valor que o tipo não guarda recusa a linha.
//! Nada muda de valor e nada some. Uma data em texto continua texto.

use std::{collections::HashMap, sync::Arc};

use arrow::{
    array::RecordBatch,
    datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit},
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, value::RawValue};

use crate::{
    Result,
    change::{LOGICAL_TYPE, RESERVED_PREFIX},
    json::{DecodeReject, decode_rows, json_field},
};

/// A coluna `json` com os campos que o esquema não conhece. Vazia quando a linha não tem nenhum.
pub const EXTRA_COLUMN: &str = "_extra";
/// Um documento com chaves dinâmicas criaria uma coluna por chave. Os campos além deste tanto vão para `_extra`.
pub const MAX_FIELDS: usize = 500;
/// Até aqui, todo inteiro cabe em um `f64` sem mudar.
const SAFE: u64 = 1 << 53;

/// O tipo de um campo. A ordem de alargamento está em [`Kind::widen`].
///
/// O JSON comum só produz os sete primeiros. Os outros existem para quem tem tipos próprios, como o BSON.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    /// Só nulos até agora.
    Null,
    Bool,
    /// Inteiro que também cabe em um `f64`.
    Int,
    /// Inteiro de 64 bits fora de ±2^53.
    BigInt,
    Float,
    Text,
    /// Objeto, lista ou mistura.
    Json,
    /// Número exato em texto.
    Decimal,
    /// Data e hora em UTC. O valor é um texto RFC 3339.
    Timestamp,
    /// O valor é um texto em base64.
    Binary,
    Uuid,
}

impl Kind {
    pub fn of(value: &Value) -> Self {
        match value {
            Value::Null => Self::Null,
            Value::Bool(_) => Self::Bool,
            Value::String(_) => Self::Text,
            Value::Array(_) | Value::Object(_) => Self::Json,
            Value::Number(n) => match (n.as_i64(), n.as_u64()) {
                (Some(v), _) if v.unsigned_abs() <= SAFE => Self::Int,
                (Some(_), _) => Self::BigInt,
                (None, Some(_)) => Self::Decimal,
                (None, None) => Self::Float,
            },
        }
    }

    /// O tipo mais estreito que guarda os dois sem mudar nenhum valor.
    #[must_use]
    pub fn widen(self, other: Self) -> Self {
        use Kind::{BigInt, Binary, Bool, Decimal, Float, Int, Json, Null, Text, Timestamp, Uuid};
        match (self, other) {
            (a, b) if a == b => a,
            (Null, kind) | (kind, Null) => kind,
            (Json | Bool | Binary, _) | (_, Json | Bool | Binary) => Json,
            (Int, BigInt) | (BigInt, Int) => BigInt,
            (Int, Float) | (Float, Int) => Float,
            (Int | BigInt | Float | Decimal, Int | BigInt | Float | Decimal) => Decimal,
            (Timestamp | Uuid, Text) | (Text, Timestamp | Uuid | Int | BigInt | Float | Decimal) => Text,
            (Int | BigInt | Float | Decimal, Text) => Text,
            (Timestamp | Uuid, _) | (_, Timestamp | Uuid) => Json,
            (Text, Text) => Text,
        }
    }

    fn data_type(self) -> DataType {
        match self {
            Self::Bool => DataType::Boolean,
            Self::Int | Self::BigInt => DataType::Int64,
            Self::Float => DataType::Float64,
            Self::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            Self::Binary => DataType::Binary,
            Self::Null | Self::Text | Self::Json | Self::Decimal | Self::Uuid => DataType::Utf8,
        }
    }

    fn logical(self) -> Option<&'static str> {
        match self {
            Self::Json => Some("json"),
            Self::Decimal => Some("decimal"),
            Self::Uuid => Some("uuid"),
            _ => None,
        }
    }

    /// Informa se os dois tipos usam a mesma coluna.
    fn same_column(self, other: Self) -> bool {
        self == other || matches!((self, other), (Self::Int | Self::BigInt, Self::Int | Self::BigInt))
    }

    fn label(self) -> &'static str {
        match self {
            Self::Null => "vazio",
            Self::Bool => "sim ou não",
            Self::Int => "inteiro",
            Self::BigInt => "inteiro grande",
            Self::Float => "número com casas",
            Self::Text => "texto",
            Self::Json => "documento, lista ou mistura",
            Self::Decimal => "decimal",
            Self::Timestamp => "data e hora",
            Self::Binary => "bytes",
            Self::Uuid => "UUID",
        }
    }
}

/// Um valor com o tipo dele, para quem sabe mais do que o JSON diz.
#[derive(Debug, Clone, PartialEq)]
pub struct Cell {
    pub kind: Kind,
    /// Na forma que [`Kind`] descreve.
    pub value: Value,
    /// `value` é o texto de um JSON, e não um texto.
    raw: bool,
}

impl Cell {
    pub fn new(kind: Kind, value: impl Into<Value>) -> Self {
        Self { kind, value: value.into(), raw: false }
    }

    /// Um JSON com o texto da origem. Um [`Value`] arredondaria um número com mais dígitos do que um `f64` guarda.
    pub fn raw_json(text: Box<RawValue>) -> Self {
        Self { kind: Kind::Json, value: Value::String(Box::<str>::from(text).into()), raw: true }
    }

    /// O JSON do valor, em texto.
    fn json(self) -> String {
        match self.value {
            Value::String(text) if self.raw => text,
            value => value.to_string(),
        }
    }
}

impl From<&Value> for Cell {
    fn from(value: &Value) -> Self {
        Self::new(Kind::of(value), value.clone())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Learned {
    name: String,
    kind: Kind,
    /// O tipo foi escolhido e não muda. O campo é obrigatório e só aceita este tipo.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pinned: bool,
}

impl Learned {
    fn accepts(&self, cell: &Cell) -> bool {
        if self.pinned {
            return self.kind.same_column(cell.kind);
        }
        // Muitos programas escrevem um inteiro como `10.0`.
        let whole = || cell.value.as_f64().is_some_and(|f| f.fract() == 0.0 && f.abs() <= SAFE as f64);
        self.kind.widen(cell.kind).same_column(self.kind)
            || (matches!(self.kind, Kind::Int | Kind::BigInt) && cell.kind == Kind::Float && whole())
    }

    /// O valor na forma que [`decode_rows`] lê para esta coluna.
    fn prepare(&self, cell: Cell) -> Value {
        // Sem as aspas, o texto "123" viraria o número 123 dentro da coluna.
        if self.kind == Kind::Json {
            return Value::String(cell.json());
        }
        match (self.kind, cell.value) {
            (Kind::Text | Kind::Decimal, value @ (Value::Number(_) | Value::Bool(_))) => {
                Value::String(value.to_string())
            }
            (_, value) => value,
        }
    }
}

/// O que se sabe dos campos de uma origem sem esquema.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Inferred {
    fields: Vec<Learned>,
}

/// Linhas em colunas, com as que não couberam.
#[derive(Debug, Clone)]
pub struct Decoded {
    pub batch: RecordBatch,
    /// A posição original de cada linha que ficou em `batch`.
    pub kept: Vec<usize>,
    pub rejects: Vec<DecodeReject>,
}

impl Inferred {
    pub fn is_empty(&self) -> bool {
        self.fields.iter().all(|f| f.kind == Kind::Null)
    }

    /// Fixa o tipo de um campo obrigatório, como uma chave. Uma chave não pode alargar: `1` e `"1"` virariam a mesma.
    pub fn pin(&mut self, name: &str, kind: Kind) {
        let learned = Learned { name: name.to_owned(), kind, pinned: true };
        match self.fields.iter_mut().find(|f| f.name == name) {
            Some(field) => *field = learned,
            None => self.fields.push(learned),
        }
    }

    /// Aprende com um objeto. Um valor que não é objeto não ensina nada, e [`Inferred::decode`] o recusa.
    pub fn observe(&mut self, row: &Value) {
        if let Value::Object(row) = row {
            for (name, value) in row {
                self.observe_kind(name, Kind::of(value));
            }
        }
    }

    pub fn observe_kind(&mut self, name: &str, kind: Kind) {
        // Estes nomes não podem ser coluna, então o campo vai para `_extra`.
        if name.is_empty() || name == EXTRA_COLUMN || name.starts_with(RESERVED_PREFIX) {
            return;
        }
        let room = self.fields.len() < MAX_FIELDS;
        match self.fields.iter_mut().find(|f| f.name == name) {
            Some(field) if field.pinned => {}
            Some(field) => field.kind = field.kind.widen(kind),
            None if room => {
                self.fields.push(Learned { name: name.to_owned(), kind, pinned: false });
            }
            None => {}
        }
    }

    fn known(&self) -> impl Iterator<Item = &Learned> {
        self.fields.iter().filter(|f| f.kind != Kind::Null)
    }

    /// As colunas, na ordem em que os campos apareceram, com `_extra` no fim.
    pub fn schema(&self) -> SchemaRef {
        let mut fields: Vec<Field> = self
            .known()
            .map(|f| {
                let field = Field::new(&f.name, f.kind.data_type(), !f.pinned);
                match f.kind.logical() {
                    Some(logical) => field.with_metadata([(LOGICAL_TYPE.to_owned(), logical.to_owned())]),
                    None => field,
                }
            })
            .collect();
        fields.push(json_field(EXTRA_COLUMN, true));
        Arc::new(Schema::new(fields))
    }

    /// Monta um lote com o esquema de agora.
    pub fn decode(&self, rows: &[Value]) -> Result<Decoded> {
        let cells = rows.iter().map(|row| match row {
            Value::Object(row) => Ok(row.iter().map(|(name, value)| (name.clone(), Cell::from(value))).collect()),
            _ => Err(DecodeReject { row: 0, column: String::new(), reason: "O registro não é um objeto.".into() }),
        });
        self.decode_cells(cells)
    }

    /// O mesmo que [`Inferred::decode`], para valores com tipo. Quem chama também pode recusar uma linha: o `row` do
    /// erro é preenchido aqui.
    pub fn decode_cells(
        &self,
        rows: impl IntoIterator<Item = Result<Vec<(String, Cell)>, DecodeReject>>,
    ) -> Result<Decoded> {
        let known: HashMap<&str, &Learned> = self.known().map(|f| (f.name.as_str(), f)).collect();
        let mut good = Vec::new();
        let mut origin = Vec::new();
        let mut rejects = Vec::new();
        for (at, row) in rows.into_iter().enumerate() {
            match row.and_then(|row| arrange(&known, row)) {
                Ok(row) => {
                    good.push(row);
                    origin.push(at);
                }
                Err(reject) => rejects.push(DecodeReject { row: at, ..reject }),
            }
        }
        let (batch, kept, refused) = decode_rows(&good, &self.schema())?;
        rejects.extend(refused.into_iter().map(|r| DecodeReject { row: origin[r.row], ..r }));
        rejects.sort_by_key(|r| r.row);
        Ok(Decoded { batch, kept: kept.into_iter().map(|k| origin[k]).collect(), rejects })
    }
}

/// Separa o que é coluna do que vai para `_extra`.
fn arrange(known: &HashMap<&str, &Learned>, row: Vec<(String, Cell)>) -> Result<Value, DecodeReject> {
    let mut columns = Map::new();
    // Cada valor daqui é o texto de um JSON.
    let mut extra = Map::new();
    for (name, cell) in row {
        // Nulo e ausente são o mesmo em uma coluna.
        if cell.kind == Kind::Null {
            continue;
        }
        let repeated = match known.get(name.as_str()) {
            Some(field) if field.accepts(&cell) => {
                let value = field.prepare(cell);
                columns.insert(name.clone(), value).is_some()
            }
            Some(field) => {
                let reason = format!(
                    "O campo {name} é {} neste pipeline, e veio como {}. Refaça a carga para o tipo ser lido de novo.",
                    field.kind.label(),
                    cell.kind.label()
                );
                return Err(DecodeReject { row: 0, column: name, reason });
            }
            None => extra.insert(name.clone(), Value::String(cell.json())).is_some(),
        };
        if repeated {
            return Err(DecodeReject {
                row: 0,
                reason: format!("O campo {name} aparece duas vezes no registro."),
                column: name,
            });
        }
    }
    if !extra.is_empty() {
        let pairs: Vec<String> = extra
            .iter()
            .map(|(name, text)| format!("{}:{}", Value::from(name.as_str()), text.as_str().unwrap_or("null")))
            .collect();
        columns.insert(EXTRA_COLUMN.to_owned(), Value::String(format!("{{{}}}", pairs.join(","))));
    }
    Ok(Value::Object(columns))
}

#[cfg(test)]
mod tests {
    use arrow::array::{Array, AsArray};
    use arrow::datatypes::{Float64Type, Int64Type};
    use proptest::prelude::*;
    use serde_json::json;

    use super::*;

    fn learned(rows: &[Value]) -> Inferred {
        let mut inferred = Inferred::default();
        rows.iter().for_each(|r| inferred.observe(r));
        inferred
    }

    fn kind(rows: &[Value]) -> Kind {
        learned(rows).fields[0].kind
    }

    fn texts(batch: &RecordBatch, name: &str) -> Vec<Option<String>> {
        batch[name].as_string::<i32>().iter().map(|v| v.map(str::to_owned)).collect()
    }

    #[test]
    fn tipo_so_alarga() {
        assert_eq!(kind(&[json!({"a": 1}), json!({"a": null})]), Kind::Int);
        assert_eq!(kind(&[json!({"a": 1}), json!({"a": 1.5}), json!({"a": 2})]), Kind::Float);
        assert_eq!(kind(&[json!({"a": 1.5}), json!({"a": "x"}), json!({"a": 2})]), Kind::Text);
        assert_eq!(kind(&[json!({"a": 1}), json!({"a": true})]), Kind::Json);
        assert_eq!(kind(&[json!({"a": "x"}), json!({"a": [1]}), json!({"a": "y"})]), Kind::Json);
        assert_eq!(kind(&[json!({"a": "2024-01-01T00:00:00Z"})]), Kind::Text);
    }

    #[test]
    fn inteiro_grande_nao_perde_digitos_ao_lado_de_um_numero_com_casas() {
        let rows = [json!({"a": 9_007_199_254_740_993_i64}), json!({"a": 0.5})];
        let done = learned(&rows).decode(&rows).expect("lê");
        assert_eq!(texts(&done.batch, "a"), [Some("9007199254740993".into()), Some("0.5".into())]);
        // Com o tipo já fixado em número com casas, a linha é recusada.
        let done = learned(&[json!({"a": 0.5})]).decode(&rows).expect("lê");
        assert_eq!(done.kept, [1]);
        assert_eq!(done.rejects[0].row, 0);
        // Sem sinal e acima de 64 bits com sinal.
        let rows = [json!({"a": u64::MAX})];
        assert_eq!(texts(&learned(&rows).decode(&rows).expect("lê").batch, "a"), [Some(u64::MAX.to_string())]);
    }

    #[test]
    fn campo_novo_vai_para_extra_e_valor_que_nao_cabe_recusa_a_linha() {
        let inferred = learned(&[json!({"id": 1, "name": "a", "empty": null})]);
        let rows = [
            json!({"id": 1, "name": "a"}),
            json!({"id": "segredo", "name": "b"}),
            json!({"id": 3, "name": 7, "new": {"x": [1]}, "empty": 5, "_extra": 1, "_pipedeck_load": 2}),
            json!([1]),
            json!({"id": 10.0}),
            json!({"id": 10.5}),
        ];
        let done = inferred.decode(&rows).expect("lê");
        assert_eq!(done.kept, [0, 2, 4]);
        assert_eq!(done.batch["id"].as_primitive::<Int64Type>().values(), &[1, 3, 10]);
        assert_eq!(texts(&done.batch, "name"), [Some("a".into()), Some("7".into()), None]);
        let extra = texts(&done.batch, EXTRA_COLUMN);
        assert_eq!(extra[0], None);
        let extra: Value = serde_json::from_str(extra[1].as_deref().expect("extra")).expect("json");
        assert_eq!(extra, json!({"new": {"x": [1]}, "empty": 5, "_extra": 1, "_pipedeck_load": 2}));
        assert_eq!(done.rejects.iter().map(|r| r.row).collect::<Vec<_>>(), [1, 3, 5]);
        assert!(done.rejects.iter().all(|r| !r.reason.contains("segredo")));
    }

    #[test]
    fn texto_em_coluna_json_continua_texto() {
        let rows = [json!({"a": "123"}), json!({"a": 123}), json!({"a": {"b": 1}}), json!({"a": "null"})];
        let done = learned(&rows).decode(&rows).expect("lê");
        let back: Vec<Value> = texts(&done.batch, "a")
            .iter()
            .map(|t| serde_json::from_str(t.as_deref().expect("texto")).expect("json"))
            .collect();
        assert_eq!(back, [json!("123"), json!(123), json!({"b": 1}), json!("null")]);
    }

    #[test]
    fn chave_fixada_nao_mistura_tipos() {
        let mut inferred = Inferred::default();
        inferred.pin("_id", Kind::Text);
        inferred.observe(&json!({"_id": 1, "a": 1}));
        let done = inferred.decode(&[json!({"_id": "1"}), json!({"_id": 1}), json!({"a": 2})]).expect("lê");
        assert_eq!(done.kept, [0]);
        assert_eq!(done.rejects.len(), 2);
        assert!(!inferred.schema().field(0).is_nullable());
    }

    #[test]
    fn valores_com_tipo_entram_exatos() {
        let row = vec![
            ("d".to_owned(), Cell::new(Kind::Decimal, "1.10")),
            ("t".to_owned(), Cell::new(Kind::Timestamp, "2024-02-29T12:00:00.123Z")),
            ("b".to_owned(), Cell::new(Kind::Binary, "AP8=")),
            ("n".to_owned(), Cell::new(Kind::Float, "NaN")),
            ("i".to_owned(), Cell::new(Kind::Float, "-inf")),
        ];
        let mut inferred = Inferred::default();
        row.iter().for_each(|(name, cell)| inferred.observe_kind(name, cell.kind));
        let done = inferred.decode_cells([Ok(row)]).expect("lê");
        assert_eq!(done.rejects, []);
        assert_eq!(texts(&done.batch, "d"), [Some("1.10".into())]);
        assert_eq!(done.batch["b"].as_binary::<i32>().value(0), [0, 255]);
        assert!(done.batch["n"].as_primitive::<Float64Type>().value(0).is_nan());
        assert_eq!(done.batch["i"].as_primitive::<Float64Type>().value(0), f64::NEG_INFINITY);
        assert_eq!(done.batch["t"].data_type(), &Kind::Timestamp.data_type());
        assert!(done.batch["t"].is_valid(0));
    }

    #[test]
    fn json_cru_guarda_todos_os_digitos() {
        const LONG: &str = r#"{"n":1.10000000000000000001,"t":"a\"b"}"#;
        let raw = || Cell::raw_json(serde_json::from_str(LONG).expect("json"));
        let mut inferred = Inferred::default();
        inferred.observe_kind("doc", Kind::Json);
        inferred.observe_kind("name", Kind::Text);
        let rows = [
            Ok(vec![
                ("doc".to_owned(), raw()),
                ("new \"x\"".to_owned(), raw()),
                ("other".to_owned(), Cell::new(Kind::Text, "1")),
            ]),
            Ok(vec![("name".to_owned(), raw())]),
        ];
        let done = inferred.decode_cells(rows).expect("lê");
        assert_eq!(texts(&done.batch, "doc"), [Some(LONG.to_owned())]);
        let extra = texts(&done.batch, EXTRA_COLUMN)[0].clone().expect("extra");
        assert_eq!(extra, format!(r#"{{"new \"x\"":{LONG},"other":"1"}}"#));
        assert_eq!(
            done.rejects.iter().map(|r| r.row).collect::<Vec<_>>(),
            [1],
            "uma coluna de texto não recebe um documento"
        );
    }

    #[test]
    fn campos_demais_vao_para_extra() {
        let row: Map<String, Value> = (0..MAX_FIELDS + 3).map(|i| (format!("f{i}"), json!(i))).collect();
        let row = Value::Object(row);
        let inferred = learned(std::slice::from_ref(&row));
        assert_eq!(inferred.schema().fields().len(), MAX_FIELDS + 1);
        let done = inferred.decode(&[row]).expect("lê");
        let extra: Value =
            serde_json::from_str(texts(&done.batch, EXTRA_COLUMN)[0].as_deref().expect("extra")).expect("json");
        assert_eq!(extra.as_object().map(Map::len), Some(3));
    }

    fn any_value() -> impl Strategy<Value = Value> {
        let leaf = prop_oneof![
            Just(Value::Null),
            any::<bool>().prop_map(Value::from),
            any::<i64>().prop_map(Value::from),
            any::<u64>().prop_map(Value::from),
            (-100_i64..100).prop_map(Value::from),
            any::<f64>().prop_filter("finito", |f| f.is_finite()).prop_map(Value::from),
            "[a-z0-9.]{0,6}".prop_map(Value::from),
        ];
        leaf.prop_recursive(2, 8, 3, |inner| {
            prop_oneof![
                prop::collection::vec(inner.clone(), 0..3).prop_map(Value::from),
                prop::collection::btree_map("[ab]", inner, 0..3)
                    .prop_map(|m| m.into_iter().collect::<Map<_, _>>().into()),
            ]
        })
    }

    proptest! {
        #[test]
        fn o_que_foi_observado_sempre_cabe(values in prop::collection::vec(any_value(), 1..12)) {
            let rows: Vec<Value> = values.into_iter().map(|v| json!({"a": v})).collect();
            let inferred = learned(&rows);
            let done = inferred.decode(&rows).expect("lê");
            prop_assert_eq!(&done.rejects, &vec![]);
            prop_assert_eq!(done.kept.len(), rows.len());
            // Um inteiro guardado como número com casas volta igual.
            if inferred.fields[0].kind == Kind::Float {
                let column = done.batch["a"].as_primitive::<Float64Type>();
                for (i, row) in rows.iter().enumerate().filter(|(_, r)| !r["a"].is_null()) {
                    prop_assert_eq!(Some(column.value(i)), row["a"].as_f64());
                }
            }
        }

        #[test]
        fn esquema_nao_depende_da_ordem(values in prop::collection::vec(any_value(), 1..8)) {
            let rows: Vec<Value> = values.into_iter().map(|v| json!({"a": v})).collect();
            let back: Vec<Value> = rows.iter().rev().cloned().collect();
            prop_assert_eq!(learned(&rows), learned(&back));
        }

        #[test]
        fn esquema_volta_igual_da_posicao(values in prop::collection::vec(any_value(), 1..8)) {
            let rows: Vec<Value> = values.into_iter().map(|v| json!({"a": v})).collect();
            let inferred = learned(&rows);
            let saved = serde_json::to_string(&inferred).expect("grava");
            prop_assert_eq!(serde_json::from_str::<Inferred>(&saved).expect("lê"), inferred);
        }
    }
}
