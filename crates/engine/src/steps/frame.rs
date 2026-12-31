//! As linhas de um lote no meio do caminho, e como uma etapa age nelas.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use arrow::{
    array::{
        Array, ArrayRef, AsArray, BooleanArray, RecordBatch, RecordBatchOptions, StringArray, UInt32Array,
        new_null_array,
    },
    compute::{concat, filter_record_batch, nullif, take},
    datatypes::{DataType, Field, Float32Type, Float64Type, SchemaRef},
};
use chrono::{DateTime, Utc};
use hmac::{Hmac, KeyInit, Mac};
use pipedeck_core::{Error, Op, Result, Secret, json::RowWriter};
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};

use super::{
    config::{Method, Test},
    convert::{Failures, convert, texts},
    json,
    plan::{Action, Output, StepPlan},
    shape::{Draft, Shape, Trace},
    text,
};
use crate::keys::{Hash, canonical, hash_rows};

type HmacSha256 = Hmac<Sha256>;

/// Uma linha que uma etapa recusou.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowError {
    /// A posição no lote da origem.
    pub row: u32,
    /// A posição da etapa em [`super::Program::steps`]. Vazio: a recusa é do próprio motor.
    pub step: Option<usize>,
    pub reason: String,
}

/// A impressão de cada linha em uma etapa de deduplicação, pela posição no lote da origem.
#[derive(Debug, Clone)]
pub struct Print {
    pub step: usize,
    /// O identificador do evento. Vazio no modo por chave.
    pub event: Option<Vec<Option<Hash>>>,
    /// Vazio quando não dá para comparar o conteúdo.
    pub content: Option<Vec<Option<Hash>>>,
}

/// Os campos de documento que já viraram coluna: por etapa ([`super::Program::memory_key`]) e por coluna do documento.
///
/// Um campo que sai do documento não aparece no lote seguinte. Sem esta lista, a coluna dele também não apareceria, e o
/// destino guardaria o valor antigo.
pub type Paths = BTreeMap<String, BTreeMap<String, BTreeSet<String>>>;

/// O que vale para o lote inteiro.
pub struct Context<'a> {
    pub origin: &'a str,
    pub at: DateTime<Utc>,
    pub mask_key: &'a Secret,
    /// Quantas linhas o lote da origem tem.
    pub rows: usize,
    pub rejects: Vec<RowError>,
    /// Linhas que um filtro tirou e que não viram exclusão, com a etapa. Sem etapa: uma exclusão que o destino não faz.
    pub dropped: Vec<(u32, Option<usize>)>,
    pub prints: Vec<Print>,
    /// Os campos que os lotes anteriores já mostraram.
    pub paths: &'a Paths,
    /// Os campos que este lote mostrou e que não estavam na lista.
    pub found: Paths,
}

pub struct Frame {
    pub rows: RecordBatch,
    pub shape: Arc<Shape>,
    pub ops: Vec<u8>,
    /// A posição de cada linha no lote da origem.
    pub index: Vec<u32>,
    /// A etapa de filtro que transformou a linha em exclusão.
    pub filtered: Vec<Option<usize>>,
}

/// Quais valores são números de verdade. Um nulo conta como um.
pub fn finite(array: &ArrayRef) -> Vec<bool> {
    match array.data_type() {
        DataType::Float32 => array.as_primitive::<Float32Type>().iter().map(|v| v.is_none_or(f32::is_finite)).collect(),
        DataType::Float64 => array.as_primitive::<Float64Type>().iter().map(|v| v.is_none_or(f64::is_finite)).collect(),
        _ => vec![true; array.len()],
    }
}

fn batch(schema: &SchemaRef, columns: Vec<ArrayRef>, rows: usize) -> Result<RecordBatch> {
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(RecordBatch::try_new_with_options(schema.clone(), columns, &options)?)
}

impl Frame {
    pub fn new(rows: &RecordBatch, shape: Arc<Shape>, ops: Vec<u8>) -> Result<Self> {
        let n = rows.num_rows();
        let mut columns = rows.columns().to_vec();
        columns.extend(shape.schema.fields()[columns.len()..].iter().map(|f| new_null_array(f.data_type(), n)));
        let count = u32::try_from(n).map_err(|_| Error::internal("um lote passou de 4 bilhões de linhas"))?;
        Ok(Self {
            rows: batch(&shape.schema, columns, n)?,
            shape,
            ops,
            index: (0..count).collect(),
            filtered: vec![None; n],
        })
    }

    pub fn len(&self) -> usize {
        self.index.len()
    }
    pub fn deletes(&self, row: usize) -> bool {
        self.ops[row] == Op::Delete as u8
    }

    /// Fica só com as linhas marcadas.
    pub fn retain(&mut self, keep: &[bool]) -> Result<()> {
        if keep.iter().all(|k| *k) {
            return Ok(());
        }
        self.rows = filter_record_batch(&self.rows, &BooleanArray::from(keep.to_vec()))?;
        fn pick<T: Copy>(items: &mut Vec<T>, keep: &[bool]) {
            let mut kept = keep.iter();
            items.retain(|_| kept.next().copied().unwrap_or(false));
        }
        pick(&mut self.ops, keep);
        pick(&mut self.index, keep);
        pick(&mut self.filtered, keep);
        Ok(())
    }

    /// Aplica uma etapa.
    pub fn apply(mut self, step: usize, memory_key: &str, plan: &StepPlan, cx: &mut Context<'_>) -> Result<Self> {
        if let Some(reason) = &plan.refuse {
            let bad: Failures = (0..self.len()).map(|r| (r, reason.clone())).collect();
            self.reject(step, &bad, cx)?;
        }
        for column in &plan.forbidden {
            let array = self.rows.column(*column);
            if array.logical_null_count() < array.len() {
                let nulls = array.logical_nulls();
                let name = self.shape.schema.field(*column).name();
                let reason = format!("A coluna {name} não está no esquema definido.");
                let filled = |r: &usize| nulls.as_ref().is_none_or(|n| n.is_valid(*r));
                let bad: Failures = (0..self.len()).filter(filled).map(|r| (r, reason.clone())).collect();
                self.reject(step, &bad, cx)?;
            }
        }
        match &plan.action {
            Action::Map(outputs) => self.map(step, &plan.out, outputs, cx),
            Action::Filter { predicate, absent, emit_delete, outputs } => {
                if let Some(predicate) = predicate {
                    let wide = widen(&self.rows, absent.as_ref())?;
                    let (answers, failures) = predicate.evaluate(wide.as_ref().unwrap_or(&self.rows))?;
                    self.filter(step, &answers, &failures, *emit_delete, cx)?;
                }
                match outputs {
                    Some(outputs) => self.map(step, &plan.out, outputs, cx),
                    None => Ok(self),
                }
            }
            Action::Validate(rules) => {
                for rule in rules {
                    let field = self.shape.schema.field(rule.column).clone();
                    let bad = check(self.rows.column(rule.column), &field, &rule.name, &rule.test)?;
                    self.reject(step, &bad, cx)?;
                }
                Ok(self)
            }
            Action::Dedup { event, content } => {
                self.print(step, event, content.as_deref(), cx)?;
                Ok(self)
            }
            Action::Flatten { columns, separator } => self.flatten(step, memory_key, columns, separator, cx),
        }
    }

    /// Recusa as linhas da lista. Uma exclusão nunca é recusada aqui: nela só a chave vale.
    fn reject(&mut self, step: usize, bad: &Failures, cx: &mut Context<'_>) -> Result<()> {
        if bad.is_empty() {
            return Ok(());
        }
        let mut keep = vec![true; self.len()];
        for (row, reason) in bad {
            if !self.deletes(*row) && std::mem::replace(&mut keep[*row], false) {
                cx.rejects.push(RowError { row: self.index[*row], step: Some(step), reason: reason.clone() });
            }
        }
        self.retain(&keep)
    }

    fn filter(
        &mut self,
        step: usize,
        answers: &ArrayRef,
        failures: &Failures,
        emit_delete: bool,
        cx: &mut Context<'_>,
    ) -> Result<()> {
        let failed: BTreeSet<usize> = failures.iter().map(|(r, _)| *r).collect();
        let answers = answers.as_boolean_opt();
        let mut keep = vec![true; self.len()];
        for (row, keep) in keep.iter_mut().enumerate() {
            // Um resultado vazio conta como não, como em SQL.
            let passes = answers.is_some_and(|a| a.is_valid(row) && a.value(row));
            if passes || self.deletes(row) || failed.contains(&row) {
                continue;
            }
            if emit_delete {
                self.ops[row] = Op::Delete as u8;
                self.filtered[row] = Some(step);
            } else {
                *keep = false;
                cx.dropped.push((self.index[row], Some(step)));
            }
        }
        // Os recusados saem primeiro, enquanto as posições ainda são as da conta.
        for (row, reason) in failures {
            if !self.deletes(*row) && std::mem::replace(&mut keep[*row], false) {
                cx.rejects.push(RowError { row: self.index[*row], step: Some(step), reason: reason.clone() });
            }
        }
        self.retain(&keep)
    }

    fn map(mut self, step: usize, out: &Arc<Shape>, outputs: &[Output], cx: &mut Context<'_>) -> Result<Self> {
        let n = self.len();
        let mut columns = Vec::with_capacity(outputs.len());
        let mut bad = Failures::new();
        for (i, output) in outputs.iter().enumerate() {
            let (array, failures) = self.output(output, out.schema.field(i), cx)?;
            let blank: Vec<usize> = failures.iter().map(|(r, _)| *r).filter(|r| array.is_valid(*r)).collect();
            columns.push(if blank.is_empty() { array } else { blank_out(&array, &blank)? });
            bad.extend(failures);
        }
        self.rows = batch(&out.schema, columns, n)?;
        self.shape = out.clone();
        bad.sort_by_key(|(r, _)| *r);
        self.reject(step, &bad, cx)?;
        Ok(self)
    }

    fn output(&self, output: &Output, field: &Field, cx: &Context<'_>) -> Result<(ArrayRef, Failures)> {
        let n = self.len();
        let source = match output {
            Output::Pass(i)
            | Output::Clean(i, _)
            | Output::Convert(i, _)
            | Output::Mask(i, _)
            | Output::Fill(Some(i), _) => Some(self.rows.column(*i)),
            _ => None,
        };
        // Uma coluna que a origem não mandou não tem tipo nem valor.
        if source.is_some_and(|a| a.data_type() == &DataType::Null) {
            return Ok((new_null_array(field.data_type(), n), Vec::new()));
        }
        let mut failures = Vec::new();
        let array: ArrayRef = match output {
            Output::Pass(i) => self.rows.column(*i).clone(),
            Output::Null => new_null_array(field.data_type(), n),
            Output::Convert(i, kind) => {
                return convert(self.rows.column(*i), self.shape.schema.field(*i), *kind, false);
            }
            Output::Expression(e) => return e.evaluate(&self.rows),
            Output::Clean(i, cleanup) => {
                let values = self.rows.column(*i).as_string::<i32>();
                let mut out = Vec::with_capacity(n);
                for (row, value) in values.iter().enumerate() {
                    out.push(match value.map(|v| cleanup.apply(v)) {
                        None => None,
                        Some(Ok(v)) => Some(v),
                        Some(Err(expected)) => {
                            failures.push((row, format!("O valor da coluna {} não é {expected}.", field.name())));
                            None
                        }
                    });
                }
                Arc::new(StringArray::from(out))
            }
            Output::Fill(None, value) => take(value, &UInt32Array::from(vec![0; n]), None)?,
            Output::Fill(Some(i), value) => {
                let array = self.rows.column(*i);
                if array.null_count() == 0 {
                    return Ok((array.clone(), failures));
                }
                let both = concat(&[array.as_ref(), value.as_ref()])?;
                let rows = u32::try_from(n).map_err(|_| Error::internal("lote grande demais"))?;
                // Uma exclusão não ganha valor: um padrão na chave dela apagaria outra linha.
                let skip = |r: usize| array.is_valid(r) || self.deletes(r) && self.filtered[r].is_none();
                let pick = |r: u32| if skip(r as usize) { r } else { rows };
                take(&both, &UInt32Array::from_iter_values((0..rows).map(pick)), None)?
            }
            Output::Mask(i, method) => {
                let values = texts(self.rows.column(*i), self.shape.schema.field(*i))?;
                Arc::new(mask(&values, *method, cx.mask_key)?)
            }
            Output::Origin => {
                let origin = |r| (!self.deletes(r)).then_some(cx.origin);
                Arc::new((0..n).map(origin).collect::<StringArray>())
            }
            Output::Time => {
                let at = cx.at.timestamp_micros();
                let times = (0..n).map(|r| (!self.deletes(r)).then_some(at));
                Arc::new(times.collect::<arrow::array::TimestampMicrosecondArray>().with_timezone("UTC"))
            }
            Output::Checksum(columns) => {
                let lines = self.lines(columns)?.into_iter().enumerate();
                let sums = lines.map(|(r, line)| (!self.deletes(r)).then(|| hex(&Sha256::digest(line))));
                Arc::new(sums.collect::<StringArray>())
            }
            Output::Extras(columns) => Arc::new(self.extras(columns)?),
        };
        Ok((array, failures))
    }

    /// Cada linha em JSON, só com estas colunas.
    fn lines(&self, columns: &[usize]) -> Result<Vec<Vec<u8>>> {
        let rows = self.rows.project(columns)?;
        let writer = RowWriter::new(&rows)?;
        Ok((0..self.len())
            .map(|r| {
                let mut line = Vec::with_capacity(128);
                writer.write(r, &mut line);
                line
            })
            .collect())
    }

    fn extras(&self, columns: &[usize]) -> Result<StringArray> {
        let mut out: Vec<Vec<u8>> = vec![Vec::new(); self.len()];
        for column in columns {
            let rows = self.rows.project(&[*column])?;
            if rows.column(0).logical_null_count() == rows.num_rows() {
                continue;
            }
            let writer = RowWriter::new(&rows)?;
            let mut line = Vec::new();
            for (r, out) in out.iter_mut().enumerate().filter(|(r, _)| rows.column(0).is_valid(*r)) {
                line.clear();
                writer.write(r, &mut line);
                // Cada linha sai como `{"nome":valor}`: junta os pares sem as chaves.
                out.push(if out.is_empty() { b'{' } else { b',' });
                out.extend_from_slice(&line[1..line.len() - 1]);
            }
        }
        let close = |mut line: Vec<u8>| {
            if line.is_empty() {
                return Ok(None);
            }
            line.push(b'}');
            String::from_utf8(line).map(Some).map_err(|_| Error::internal("um JSON saiu fora de UTF-8"))
        };
        Ok(StringArray::from(out.into_iter().map(close).collect::<Result<Vec<_>>>()?))
    }

    fn print(&mut self, step: usize, event: &[usize], content: Option<&[usize]>, cx: &mut Context<'_>) -> Result<()> {
        let mut print = Print { step, event: None, content: None };
        if !event.is_empty() {
            let mut parts = Vec::with_capacity(event.len());
            for i in event {
                let field = self.shape.schema.field(*i).clone();
                let nulls = self.rows.column(*i).logical_nulls();
                let empty = |r: &usize| nulls.as_ref().is_some_and(|n| n.is_null(*r));
                let reason = format!("O identificador {} está vazio.", field.name());
                parts.push((
                    (0..self.len()).filter(empty).map(|r| (r, reason.clone())).collect::<Failures>(),
                    *i,
                    field,
                ));
            }
            let mut bad: Failures = parts.iter_mut().flat_map(|(bad, ..)| std::mem::take(bad)).collect();
            bad.sort_by_key(|(r, _)| *r);
            self.reject(step, &bad, cx)?;
            let columns = parts.iter().map(|(_, i, f)| canonical(self.rows.column(*i), f));
            let ids = hash_rows(b"event", &columns.collect::<Result<Vec<_>>>()?, self.len());
            print.event = Some(self.spread(ids, cx.rows));
        } else if let Some(columns) = content {
            let names: Vec<u8> = columns.iter().flat_map(|i| self.shape.schema.field(*i).name().bytes()).collect();
            let hashes = self.lines(columns)?.into_iter().map(|l| Some(crate::keys::hash(&names, [l.as_slice()])));
            print.content = Some(self.spread(hashes.collect(), cx.rows));
        }
        cx.prints.push(print);
        Ok(())
    }

    /// Leva um valor por linha de agora para um valor por linha da origem.
    fn spread(&self, values: Vec<Option<Hash>>, rows: usize) -> Vec<Option<Hash>> {
        let mut out = vec![None; rows];
        for (row, value) in self.index.iter().zip(values) {
            out[*row as usize] = value;
        }
        out
    }

    /// Transforma os campos de cada documento em colunas de texto. Os nomes saem dos dados, em ordem alfabética.
    fn flatten(
        mut self,
        step: usize,
        memory_key: &str,
        columns: &[usize],
        separator: &str,
        cx: &mut Context<'_>,
    ) -> Result<Self> {
        const MAX: usize = 1000;
        let mut draft = Draft::keeping(&self.shape, |i| Some(self.rows.column(i).clone()));
        let mut bad = Failures::new();
        let mut added: Vec<(String, Trace, Vec<Option<String>>)> = Vec::new();
        for i in columns {
            if self.shape.unset[*i] {
                continue;
            }
            let name = self.shape.schema.field(*i).name().clone();
            let known = cx.paths.get(memory_key).and_then(|columns| columns.get(&name));
            let documents = self.rows.column(*i).as_string_opt::<i32>();
            let mut found: BTreeMap<String, Vec<Option<String>>> = BTreeMap::new();
            for (r, document) in documents.into_iter().flatten().enumerate() {
                let Some(document) = document else { continue };
                let mut twice = false;
                let read = json::walk(&name, separator, document, &mut |path, value| {
                    let column = found.entry(path.to_owned()).or_insert_with(|| vec![None; self.index.len()]);
                    twice |= column[r].replace(value).is_some();
                });
                if let Err(closed) = read {
                    let reason = match closed {
                        json::Closed::Invalid => format!("A coluna {name} não tem um JSON válido."),
                        json::Closed::TooDeep => {
                            format!("O documento da coluna {name} tem mais de {} níveis.", json::DEEPEST)
                        }
                    };
                    bad.push((r, reason));
                    // Um documento recusado não cria coluna.
                    found.retain(|_, values| {
                        values[r] = None;
                        values.iter().any(Option::is_some)
                    });
                } else if twice {
                    bad.push((r, format!("Dois campos de {name} viram a mesma coluna. Use outro separador.")));
                }
            }
            let new: BTreeSet<String> =
                found.keys().filter(|path| known.is_none_or(|k| !k.contains(*path))).cloned().collect();
            if new.len() + known.map_or(0, BTreeSet::len) > MAX {
                return Err(Error::invalid(format!("A coluna {name} tem mais de {MAX} campos diferentes."))
                    .with_fix("Pegue só os campos que importam com campo_json, na etapa Calcular campo."));
            }
            if !new.is_empty() {
                cx.found.entry(memory_key.to_owned()).or_default().insert(name, new);
            }
            for path in known.into_iter().flatten() {
                found.entry(path.clone()).or_insert_with(|| vec![None; self.index.len()]);
            }
            added.extend(found.into_iter().map(|(path, values)| (path, self.shape.traces[*i].clone(), values)));
        }
        let gone: Vec<&String> = columns.iter().map(|i| self.shape.schema.field(*i).name()).collect();
        draft.columns.retain(|(f, _, unset, _)| *unset || !gone.contains(&f.name()));
        draft.removed.extend(gone.into_iter().cloned());
        for (path, trace, values) in added {
            if draft.columns.iter().any(|(f, ..)| f.name() == &path) {
                let reason = format!("O campo {path} já existe na tabela. Use outro separador.");
                bad.extend(values.iter().enumerate().filter(|(_, v)| v.is_some()).map(|(r, _)| (r, reason.clone())));
                continue;
            }
            let array: ArrayRef = Arc::new(StringArray::from(values));
            draft.set(Field::new(&path, DataType::Utf8, true), trace, Some(array));
        }
        let n = self.len();
        let (shape, arrays) = draft.finish();
        self.rows = batch(&shape.schema, arrays.into_iter().flatten().collect(), n)?;
        self.shape = shape;
        bad.sort_by_key(|(r, _)| *r);
        self.reject(step, &bad, cx)?;
        Ok(self)
    }

    /// Apaga o valor de uma coluna nas exclusões. Só a chave delas vale.
    pub fn without_deleted(&self, column: usize) -> Result<ArrayRef> {
        let array = self.rows.column(column);
        if array.data_type() == &DataType::Null {
            return Ok(array.clone());
        }
        let deleted: BooleanArray = (0..self.len()).map(|r| Some(self.deletes(r))).collect();
        Ok(if deleted.true_count() == 0 { array.clone() } else { nullif(array, &deleted)? })
    }
}

/// Põe as colunas que faltam no fim do lote, como nulas.
fn widen(rows: &RecordBatch, schema: Option<&SchemaRef>) -> Result<Option<RecordBatch>> {
    let Some(schema) = schema else { return Ok(None) };
    let mut columns = rows.columns().to_vec();
    let missing = &schema.fields()[columns.len()..];
    columns.extend(missing.iter().map(|f| new_null_array(f.data_type(), rows.num_rows())));
    batch(schema, columns, rows.num_rows()).map(Some)
}

fn blank_out(array: &ArrayRef, rows: &[usize]) -> Result<ArrayRef> {
    let mut mask = vec![false; array.len()];
    rows.iter().for_each(|r| mask[*r] = true);
    Ok(nullif(array, &BooleanArray::from(mask))?)
}

pub fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    bytes.iter().flat_map(|b| [DIGITS[usize::from(b >> 4)], DIGITS[usize::from(b & 15)]]).map(char::from).collect()
}

fn mask(values: &StringArray, method: Method, key: &Secret) -> Result<StringArray> {
    Ok(match method {
        Method::Redact => values.iter().map(|v| v.map(|_| "***")).collect(),
        Method::Partial(keep) => values.iter().map(|v| v.map(|v| text::partial(v, keep))).collect(),
        Method::Hmac => {
            if key.is_empty() {
                return Err(Error::internal("falta a chave da etapa de máscara"));
            }
            let keyed = HmacSha256::new_from_slice(key.expose().as_bytes())
                .map_err(|_| Error::internal("a chave da etapa de máscara não serve"))?;
            let code = |v: &str| {
                let mut mac = keyed.clone();
                mac.update(v.as_bytes());
                hex(&mac.finalize().into_bytes())
            };
            values.iter().map(|v| v.map(code)).collect()
        }
    })
}

/// As linhas que quebram uma regra. Um valor vazio só quebra a regra de obrigatório.
fn check(array: &ArrayRef, field: &Field, name: &str, test: &Test) -> Result<Failures> {
    if array.data_type() == &DataType::Null {
        return Ok(Vec::new());
    }
    let values = texts(array, field)?;
    let reason = match test {
        Test::Required => format!("A coluna {name} é obrigatória e está vazia."),
        Test::Cpf => format!("A coluna {name} não tem um CPF válido."),
        Test::Cnpj => format!("A coluna {name} não tem um CNPJ válido."),
        Test::Email => format!("A coluna {name} não tem um e-mail válido."),
        Test::Regex(_) => format!("A coluna {name} não segue o padrão."),
        Test::Range(..) => format!("A coluna {name} está fora do intervalo."),
        Test::In(_) => format!("A coluna {name} tem um valor fora da lista."),
    };
    let ok = |value: Option<&str>| {
        let Some(v) = value else { return !matches!(test, Test::Required) };
        match test {
            Test::Required => !v.trim().is_empty(),
            Test::Cpf => text::cpf(v).is_some(),
            Test::Cnpj => text::cnpj(v).is_some(),
            Test::Email => text::is_email(v),
            Test::Regex(pattern) => pattern.is_match(v),
            Test::Range(min, max) => in_range(v.trim(), *min, *max),
            Test::In(list) => list.iter().any(|item| item == v),
        }
    };
    Ok(values.iter().enumerate().filter(|(_, v)| !ok(*v)).map(|(r, _)| (r, reason.clone())).collect())
}

fn in_range(value: &str, min: Option<Decimal>, max: Option<Decimal>) -> bool {
    let exact = value.parse::<Decimal>().or_else(|_| Decimal::from_scientific(value));
    if let Ok(v) = exact {
        return min.is_none_or(|m| v >= m) && max.is_none_or(|m| v <= m);
    }
    // Um número maior do que o decimal guarda ainda se compara em ponto flutuante: os limites cabem com folga.
    let Ok(v) = value.parse::<f64>() else { return false };
    let bound = |d: Decimal| d.to_string().parse::<f64>().unwrap_or(f64::NAN);
    v.is_finite() && min.is_none_or(|m| v >= bound(m)) && max.is_none_or(|m| v <= bound(m))
}
