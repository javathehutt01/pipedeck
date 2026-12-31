//! Uma etapa ligada a um esquema: o que ela lê, o que ela escreve e como.

use std::sync::Arc;

use arrow::{
    array::{Array, ArrayRef, AsArray, RecordBatch, RecordBatchOptions, new_null_array},
    datatypes::{DataType, Decimal128Type, DecimalType, Field, FieldRef, Schema, SchemaRef, TimeUnit},
};
use datafusion::logical_expr::Expr;
use pipedeck_core::{
    Error, Result,
    change::RESERVED_PREFIX,
    json::{decode_rows, is_json, json_field, label},
};
use serde_json::{Map, Value};

use super::{
    config::{Dedup, Extras, Method, Missing, StepConfig, Test},
    convert::{Failures, Kind, conventional, conventional_type, convert},
    query::SelectQuery,
    shape::{Draft, Shape, Trace},
    sql::{Compiled, column_names, missing_column},
    text::Cleanup,
};

pub const SOURCE_COLUMN: &str = "_pipedeck_source";
pub const TIME_COLUMN: &str = "_pipedeck_ts";
pub const CHECKSUM_COLUMN: &str = "_pipedeck_checksum";
pub const EXTRAS_COLUMN: &str = "_extras";

/// Como uma coluna de saída nasce das colunas de entrada.
#[derive(Debug)]
pub enum Output {
    Pass(usize),
    Null,
    Clean(usize, Cleanup),
    Convert(usize, Kind),
    /// Preenche os vazios de uma coluna com um valor do mesmo tipo.
    Fill(Option<usize>, ArrayRef),
    Mask(usize, Method),
    Expression(Expression),
    Origin,
    Time,
    Checksum(Vec<usize>),
    /// Junta em um JSON as colunas que não estão no esquema.
    Extras(Vec<usize>),
}

/// Uma expressão com o tipo em que o resultado fica.
#[derive(Debug)]
pub struct Expression {
    compiled: Compiled,
    /// Colunas que o lote não tem e que a pessoa mandou tratar como vazias.
    absent: Option<SchemaRef>,
    name: String,
    target: Target,
}

#[derive(Debug)]
enum Target {
    /// O tipo da conta.
    Own(DataType),
    Chosen(Kind),
}

impl Expression {
    pub fn evaluate(&self, rows: &RecordBatch) -> Result<(ArrayRef, Failures)> {
        let wide;
        let batch = match &self.absent {
            None => rows,
            Some(schema) => {
                let mut columns = rows.columns().to_vec();
                let missing = &schema.fields()[columns.len()..];
                columns.extend(missing.iter().map(|f| new_null_array(f.data_type(), rows.num_rows())));
                let options = RecordBatchOptions::new().with_row_count(Some(rows.num_rows()));
                wide = RecordBatch::try_new_with_options(schema.clone(), columns, &options)?;
                &wide
            }
        };
        let (array, mut failures) = self.compiled.evaluate(batch)?;
        // A soma de dois decimais grandes passa das casas do tipo sem falhar.
        if let DataType::Decimal128(precision, scale) = array.data_type() {
            let values = array.as_primitive::<Decimal128Type>();
            let bad = |r: &usize| {
                values.is_valid(*r)
                    && Decimal128Type::validate_decimal_precision(values.value(*r), *precision, *scale).is_err()
            };
            let wide = (0..values.len()).filter(bad).map(|r| (r, "O resultado da conta não cabe no tipo.".to_owned()));
            failures.extend(wide);
        }
        if !failures.is_empty() || !array.data_type().is_floating() {
            return self.finish(&array, failures);
        }
        // Uma divisão por zero em ponto flutuante não falha: ela devolve infinito.
        let finite = super::frame::finite(&array);
        failures.extend(
            finite
                .iter()
                .enumerate()
                .filter(|(_, ok)| !**ok)
                .map(|(i, _)| (i, format!("A conta da coluna {} não tem um número como resultado.", self.name))),
        );
        self.finish(&array, failures)
    }

    fn finish(&self, array: &ArrayRef, mut failures: Failures) -> Result<(ArrayRef, Failures)> {
        let (out, more) = match &self.target {
            Target::Own(t) if array.data_type() == t => (array.clone(), Vec::new()),
            Target::Own(t) => conventional(array, &self.name, t)?,
            Target::Chosen(kind) => {
                // Primeiro o tipo da convenção, porque é dele que a conversão exata parte.
                let own = conventional_type(array.data_type()).unwrap_or(DataType::Utf8);
                let (own, mut first) = conventional(array, &self.name, &own)?;
                let field = Field::new(&self.name, own.data_type().clone(), true);
                let (out, second) = convert(&own, &field, *kind, true)?;
                first.extend(second);
                (out, first)
            }
        };
        failures.extend(more);
        Ok((out, failures))
    }
}

pub struct Rule {
    pub column: usize,
    pub name: String,
    pub test: Test,
}

pub enum Action {
    Map(Vec<Output>),
    Filter {
        predicate: Option<Compiled>,
        absent: Option<SchemaRef>,
        emit_delete: bool,
        outputs: Option<Vec<Output>>,
    },
    Validate(Vec<Rule>),
    /// As colunas do evento, vazias no modo por chave, e as colunas que contam como conteúdo.
    Dedup {
        event: Vec<usize>,
        content: Option<Vec<usize>>,
    },
    Flatten {
        columns: Vec<usize>,
        separator: String,
    },
}

pub struct StepPlan {
    pub out: Arc<Shape>,
    /// Toda linha que não é exclusão é recusada com este motivo.
    pub refuse: Option<String>,
    /// Colunas que não podem ter valor: elas não estão no esquema que a pessoa definiu.
    pub forbidden: Vec<usize>,
    pub action: Action,
    /// O que a pessoa precisa saber e que não impede o trabalho.
    pub notes: Vec<String>,
    /// Colunas a mascarar que não estão neste lote, e as que estão.
    pub unmasked: Vec<String>,
    pub masked: Vec<String>,
}

struct Builder<'a> {
    shape: &'a Arc<Shape>,
    stream: &'a str,
    refuse: Option<String>,
    notes: Vec<String>,
}

impl Builder<'_> {
    /// O lugar de uma coluna que a etapa lê. Uma coluna que a origem não mandou recusa a linha.
    fn read(&mut self, name: &str) -> Option<usize> {
        let index = self.shape.index(name)?;
        if self.shape.unset[index] {
            self.refuse_unset(name);
        }
        Some(index)
    }

    fn refuse_unset(&mut self, name: &str) {
        self.refuse.get_or_insert_with(|| {
            format!(
                "A origem não mandou a coluna {name}, que não mudou, e a etapa precisa dela. \
                 Use REPLICA IDENTITY FULL na tabela {}.",
                self.stream
            )
        });
    }

    /// Como `read`, para uma etapa que só age na coluna: sem ela não há o que fazer, e a pessoa é avisada.
    fn optional(&mut self, name: &str) -> Option<usize> {
        let index = self.read(name);
        if index.is_none() {
            self.notes.push(format!("a coluna {name} não existe em {}", self.stream));
        }
        index
    }

    /// Separa as colunas que faltam e devolve o esquema com elas como nulas, quando a pessoa pediu isso.
    fn absent(&mut self, names: &[String], missing: Missing) -> Option<SchemaRef> {
        let absent: Vec<&String> = names.iter().filter(|n| self.shape.index(n).is_none()).collect();
        let first = absent.first()?;
        if missing == Missing::Reject {
            self.refuse.get_or_insert_with(|| format!("A coluna {first} não existe neste registro."));
        }
        let mut fields: Vec<FieldRef> = self.shape.schema.fields().iter().cloned().collect();
        fields.extend(absent.iter().map(|n| Arc::new(Field::new(n.as_str(), DataType::Null, true))));
        Some(Arc::new(Schema::new(fields)))
    }

    /// Tipa o resultado de uma expressão.
    fn expression(
        &self,
        compiled: Compiled,
        absent: Option<SchemaRef>,
        name: &str,
        kind: Option<Kind>,
    ) -> Result<(Field, Trace, Output)> {
        let trace = self.shape.trace_of(&compiled.reads);
        let own = conventional_type(&compiled.data_type).ok_or_else(|| {
            Error::invalid(format!("A expressão de {name} devolve um tipo que o destino não guarda."))
                .with_fix("Converta o resultado, por exemplo com CAST(... AS VARCHAR).")
        })?;
        // Sem a coluna lida não dá para saber o tipo: a coluna fica de fora deste lote.
        let unknown = kind.is_none() && compiled.data_type == DataType::Null && !compiled.reads.is_empty();
        if unknown {
            return Ok((Field::new(name, DataType::Null, true), trace, Output::Null));
        }
        let field = kind.map_or_else(|| Field::new(name, own.clone(), true), |k| k.field_from(name, &own));
        let target = kind.map_or(Target::Own(own), Target::Chosen);
        Ok((field, trace, Output::Expression(Expression { compiled, absent, name: name.to_owned(), target })))
    }
}

pub fn compile(config: &StepConfig, shape: &Arc<Shape>, stream: &str, has_keys: bool) -> Result<StepPlan> {
    let mut b = Builder { shape, stream, refuse: None, notes: Vec::new() };
    let mut draft = Draft::keeping(shape, Output::Pass);
    let (mut masked, mut unmasked) = (Vec::new(), Vec::new());
    let mut forbidden = Vec::new();
    match config {
        StepConfig::Normalize(columns) => {
            for (name, cleanup) in columns {
                let Some(i) = b.optional(name) else { continue };
                let field = &shape.schema.fields()[i];
                if !matches!(field.data_type(), DataType::Utf8 | DataType::Null) || is_json(field) {
                    return Err(Error::invalid(format!(
                        "A limpeza da coluna {name} exige texto, e o tipo dela é {}.",
                        label(field)
                    ))
                    .with_fix("Converta a coluna para texto antes, com a etapa Converter tipo."));
                }
                draft.set(field.as_ref().clone(), shape.traces[i].clone(), Output::Clean(i, *cleanup));
            }
        }
        StepConfig::Default(columns) => {
            for (name, value) in columns {
                match b.read(name) {
                    Some(i) => {
                        let field = shape.schema.field(i).clone();
                        let fill = default_value(&field, value)?;
                        draft.set(field, shape.traces[i].clone(), Output::Fill(Some(i), fill));
                    }
                    None => {
                        let field = Field::new(name, natural_type(value), true);
                        let fill = default_value(&field, value)?;
                        draft.set(field, Trace::default(), Output::Fill(None, fill));
                    }
                }
            }
        }
        StepConfig::Cast(columns) => {
            for (name, kind) in columns {
                let Some(i) = b.optional(name) else { continue };
                let field = kind.field_from(name, shape.schema.field(i).data_type());
                draft.set(field, shape.traces[i].clone(), Output::Convert(i, *kind));
            }
        }
        StepConfig::Mask { columns, method } => {
            for name in columns {
                let Some(i) = b.optional(name) else {
                    unmasked.push(name.clone());
                    continue;
                };
                masked.push(name.clone());
                let mut trace = shape.traces[i].clone();
                trace.merged |= *method != Method::Hmac;
                draft.set(Field::new(name, DataType::Utf8, true), trace, Output::Mask(i, *method));
            }
        }
        StepConfig::Rename(pairs) => {
            // Troca todos de uma vez. Assim `{a: b, b: a}` funciona.
            for (from, to) in pairs {
                let Some(i) = shape.index(from) else {
                    b.notes.push(format!("a coluna {from} não existe em {stream}"));
                    continue;
                };
                draft.columns[i].0 = Arc::new(shape.schema.field(i).clone().with_name(to));
                draft.removed.insert(from.clone());
            }
        }
        StepConfig::Select { keep, columns } => {
            for name in columns.iter().filter(|n| shape.index(n).is_none()) {
                b.notes.push(format!("a coluna {name} não existe em {stream}"));
            }
            draft.removed.extend(
                shape.schema.fields().iter().map(|f| f.name()).filter(|n| columns.contains(n) != *keep).cloned(),
            );
            draft.columns.retain(|(f, ..)| columns.contains(f.name()) == *keep);
            if draft.columns.is_empty() {
                return Err(
                    Error::invalid("Nenhuma coluna sobrou no registro.").with_fix("Mantenha pelo menos uma coluna.")
                );
            }
        }
        StepConfig::Schema { columns, extras } => {
            draft = Draft::empty(shape);
            let is_extra = |i: &usize| !columns.iter().any(|(n, _)| n == shape.schema.field(*i).name());
            let others: Vec<usize> = (0..shape.traces.len()).filter(is_extra).collect();
            for (name, kind) in columns {
                let index = b.read(name);
                let trace = index.map(|i| shape.traces[i].clone()).unwrap_or_default();
                let field = index
                    .map_or_else(|| kind.field(name), |i| kind.field_from(name, shape.schema.field(i).data_type()));
                draft.set(field, trace, index.map_or(Output::Null, |i| Output::Convert(i, *kind)));
            }
            draft.removed.extend(others.iter().map(|i| shape.schema.field(*i).name().clone()));
            if *extras == Extras::Json {
                // A coluna é uma só no destino, e sairia sem o valor que a origem não mandou.
                for i in others.iter().filter(|i| shape.unset[**i]) {
                    b.refuse_unset(shape.schema.field(*i).name());
                }
                draft.set(json_field(EXTRAS_COLUMN, true), Trace::default(), Output::Extras(others));
            } else {
                forbidden = others;
            }
        }
        StepConfig::Compute { column, kind, expression, missing } => {
            let absent = b.absent(&column_names(expression)?, *missing);
            let compiled = Compiled::parse(expression, absent.as_ref().unwrap_or(&shape.schema))?;
            for name in compiled.reads.iter().filter(|n| shape.is_unset(n)) {
                b.refuse_unset(name);
            }
            let (field, trace, output) = b.expression(compiled, absent, column, *kind)?;
            draft.set(field, trace, output);
        }
        StepConfig::Metadata { source, time, checksum } => {
            if *checksum {
                let data = |i: &usize| !shape.schema.field(*i).name().starts_with(RESERVED_PREFIX);
                let columns: Vec<usize> = (0..shape.traces.len()).filter(data).collect();
                for i in &columns {
                    b.read(shape.schema.field(*i).name());
                }
                draft.set(
                    Field::new(CHECKSUM_COLUMN, DataType::Utf8, true),
                    Trace::default(),
                    Output::Checksum(columns),
                );
            }
            if *source {
                draft.set(Field::new(SOURCE_COLUMN, DataType::Utf8, true), Trace::default(), Output::Origin);
            }
            if *time {
                let stamp = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
                draft.set(Field::new(TIME_COLUMN, stamp, true), Trace::default(), Output::Time);
            }
        }
        StepConfig::Filter { expression, missing, emit_delete } => {
            let absent = b.absent(&column_names(expression)?, *missing);
            let predicate = Compiled::parse(expression, absent.as_ref().unwrap_or(&shape.schema))?;
            check_predicate(&predicate)?;
            for name in predicate.reads.iter().filter(|n| shape.is_unset(n)) {
                b.refuse_unset(name);
            }
            let emit_delete = *emit_delete && has_keys;
            let action = Action::Filter { predicate: Some(predicate), absent, emit_delete, outputs: None };
            return Ok(b.done(shape.clone(), action));
        }
        StepConfig::Validate(rules) => {
            let mut compiled = Vec::with_capacity(rules.len());
            for rule in rules {
                match b.read(&rule.column) {
                    Some(column) => {
                        compiled.push(Rule { column, name: rule.column.clone(), test: rule.test.clone() });
                    }
                    None if matches!(rule.test, Test::Required) => {
                        b.refuse.get_or_insert_with(|| format!("A coluna {} é obrigatória e não veio.", rule.column));
                    }
                    None => b.notes.push(format!("a coluna {} não existe em {stream}", rule.column)),
                }
            }
            return Ok(b.done(shape.clone(), Action::Validate(compiled)));
        }
        StepConfig::Dedup(Dedup { event, ignore, .. }) => {
            let mut columns = Vec::new();
            for name in event {
                match b.read(name) {
                    Some(i) => columns.push(i),
                    None => {
                        b.refuse.get_or_insert_with(|| format!("O identificador {name} não existe neste registro."));
                    }
                }
            }
            let counts = |i: &usize| {
                let name = shape.schema.field(*i).name();
                // A hora e o lugar da leitura mudam a cada vez, e não fazem parte da linha.
                !ignore.contains(name) && name != TIME_COLUMN && name != SOURCE_COLUMN
            };
            let content: Vec<usize> = (0..shape.traces.len()).filter(counts).collect();
            // Falta um pedaço do conteúdo: não dá para dizer que a linha é igual à anterior.
            let content = (!content.iter().any(|i| shape.unset[*i])).then_some(content);
            return Ok(b.done(shape.clone(), Action::Dedup { event: columns, content }));
        }
        StepConfig::Flatten { columns, separator } => {
            let mut chosen = Vec::new();
            if columns.is_empty() {
                chosen.extend((0..shape.traces.len()).filter(|i| is_json(shape.schema.field(*i))));
            }
            for name in columns {
                if let Some(i) = b.optional(name) {
                    let field = shape.schema.field(i);
                    if !matches!(field.data_type(), DataType::Utf8 | DataType::Null) {
                        return Err(Error::invalid(format!(
                            "A coluna {name} não guarda um documento: o tipo dela é {}.",
                            label(field)
                        ))
                        .with_fix("Escolha uma coluna JSON."));
                    }
                    chosen.push(i);
                }
            }
            let action = Action::Flatten { columns: chosen, separator: separator.clone() };
            return Ok(b.done(shape.clone(), action));
        }
        StepConfig::Sql { query, missing, emit_delete } => {
            let query = SelectQuery::parse(query)?;
            let absent = b.absent(&query.names, *missing);
            let planned = query.plan(absent.as_ref().unwrap_or(&shape.schema))?;
            let predicate = planned.filter.map(|f| Compiled::from_expr(f, &planned.schema)).transpose()?;
            if let Some(predicate) = &predicate {
                check_predicate(predicate)?;
                for name in predicate.reads.iter().filter(|n| shape.is_unset(n)) {
                    b.refuse_unset(name);
                }
            }
            let mut draft = Draft::empty(shape);
            draft.removed.extend(shape.schema.fields().iter().map(|f| f.name().clone()));
            for (name, expr) in planned.columns {
                let plain = expr.clone().unalias();
                if let Expr::Column(column) = &plain {
                    // Uma coluna que falta neste lote continua faltando no resultado.
                    let Some(i) = shape.index(&column.name) else { continue };
                    let field = Arc::new(shape.schema.field(i).clone().with_name(&name));
                    draft.columns.push((field, shape.traces[i].clone(), shape.unset[i], Output::Pass(i)));
                    continue;
                }
                let compiled = Compiled::from_expr(plain, &planned.schema)?;
                for name in compiled.reads.iter().filter(|n| shape.is_unset(n)) {
                    b.refuse_unset(name);
                }
                let (field, trace, output) = b.expression(compiled, absent.clone(), &name, None)?;
                draft.set(field, trace, output);
            }
            let (out, outputs) = draft.finish();
            let emit_delete = *emit_delete && has_keys;
            let action = Action::Filter { predicate, absent, emit_delete, outputs: Some(outputs) };
            return Ok(b.done(out, action));
        }
    }
    if let Some(name) = draft.repeated() {
        return Err(Error::invalid(format!("Duas colunas se chamam {name}.")).with_fix("Escolha outro nome."));
    }
    let (out, outputs) = draft.finish();
    let plan = b.done(out, Action::Map(outputs));
    Ok(StepPlan { masked, unmasked, forbidden, ..plan })
}

fn check_predicate(predicate: &Compiled) -> Result<()> {
    if matches!(predicate.data_type, DataType::Boolean | DataType::Null) {
        return Ok(());
    }
    Err(Error::invalid("A condição precisa responder sim ou não.")
        .with_fix("Compare os valores, como em status = 'pago'."))
}

fn natural_type(value: &Value) -> DataType {
    match value {
        Value::Bool(_) => DataType::Boolean,
        Value::Number(n) if n.is_i64() => DataType::Int64,
        Value::Number(_) => DataType::Float64,
        _ => DataType::Utf8,
    }
}

/// O valor padrão no tipo da coluna, como uma coluna de uma linha.
fn default_value(field: &Field, value: &Value) -> Result<ArrayRef> {
    if field.data_type() == &DataType::Null {
        return Ok(new_null_array(&DataType::Null, 1));
    }
    let schema: SchemaRef = Arc::new(Schema::new(vec![field.clone()]));
    let row = Value::Object(Map::from_iter([(field.name().clone(), value.clone())]));
    let (batch, _, rejects) = decode_rows(&[row], &schema)?;
    if rejects.is_empty() && batch.num_rows() == 1 {
        return Ok(batch.column(0).clone());
    }
    Err(Error::invalid(format!("O valor padrão da coluna {} não é {}.", field.name(), label(field)))
        .with_fix("Escreva um valor do tipo da coluna."))
}

impl Builder<'_> {
    fn done(self, out: Arc<Shape>, action: Action) -> StepPlan {
        let (notes, refuse) = (self.notes, self.refuse);
        StepPlan { out, refuse, forbidden: Vec::new(), action, notes, unmasked: Vec::new(), masked: Vec::new() }
    }
}

/// A chave que falta por causa de uma etapa.
pub fn lost_key(name: &str) -> Error {
    let mut error = missing_column(name);
    error.message = format!("A chave {name} não chega ao destino, porque uma etapa tira ou renomeia a coluna.");
    error.with_fix("Mantenha a coluna da chave ou escolha outra chave para a tabela.")
}
