//! As etapas de um objeto, compiladas uma vez por esquema e aplicadas lote a lote.
//!
//! # Regras
//!
//! * Uma exclusão atravessa todas as etapas. Nela só a chave vale, e as outras colunas saem vazias.
//! * Uma linha recusada não derruba o lote, e aponta para a linha original da origem.
//! * A deduplicação só tira a impressão de cada linha aqui. Quem compara é [`crate::dedup`], em ordem, depois de saber
//!   quais linhas seguiram.

pub(crate) mod config;
pub(crate) mod convert;
pub(crate) mod frame;
pub(crate) mod functions;
mod json;
mod plan;
mod query;
mod shape;
mod sql;
mod text;

use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use arrow::{
    array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, UInt8Array, UInt32Array},
    datatypes::{DataType, FieldRef, Schema, SchemaRef},
};
use chrono::Utc;
use pipedeck_core::{
    ChangeBatch, Error, Result, Secret,
    change::RESERVED_PREFIX,
    model::{OnError, Step},
};

use self::{
    config::{Method, StepConfig},
    frame::{Context, Frame, Paths, Print, RowError},
    plan::{CHECKSUM_COLUMN, SOURCE_COLUMN, StepPlan, TIME_COLUMN},
    shape::Shape,
};
use crate::keys::{Hash, canonical, hash_rows};

/// Uma etapa conferida.
pub struct Compiled {
    pub id: String,
    /// `etapa 2, Filtrar registros`.
    pub label: String,
    pub stop: bool,
    pub config: StepConfig,
}

/// Uma lista curta de itens já prontos, do mais usado para o menos. Um pipeline vê poucos esquemas.
struct Cache<K, V>(Mutex<Vec<(K, Arc<V>)>>);

impl<K: Clone, V> Cache<K, V> {
    const LIMIT: usize = 64;

    fn new() -> Self {
        Self(Mutex::new(Vec::new()))
    }

    fn get(&self, key: &K, same: impl Fn(&K, &K) -> bool, build: impl FnOnce() -> Result<V>) -> Result<Arc<V>> {
        let find = |items: &mut Vec<(K, Arc<V>)>| {
            let at = items.iter().position(|(k, _)| same(k, key))?;
            items[..=at].rotate_right(1);
            Some(items[0].1.clone())
        };
        if let Some(found) = find(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner)) {
            return Ok(found);
        }
        // O trabalho fica fora do lock: dois lotes podem compilar o mesmo esquema, e um dos dois fica.
        let built = Arc::new(build()?);
        let mut items = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(found) = find(&mut items) {
            return Ok(found);
        }
        items.insert(0, (key.clone(), built.clone()));
        items.truncate(Self::LIMIT);
        Ok(built)
    }
}

fn same_shape(a: &Arc<Shape>, b: &Arc<Shape>) -> bool {
    Arc::ptr_eq(a, b) || a == b
}

type SourceShape = (SchemaRef, Arc<[String]>);

/// O fim do caminho para um esquema: a ordem das colunas, a chave e de onde ela vem.
struct Finish {
    schema: SchemaRef,
    columns: Vec<usize>,
    unset: Arc<[String]>,
    keys: Vec<usize>,
    /// As colunas da origem que formam a chave, pela posição.
    roots: Vec<usize>,
    refuse: Option<String>,
}

/// As etapas que valem para um objeto.
pub struct Program {
    stream: String,
    keys: Vec<String>,
    steps: Vec<Compiled>,
    mask_key: Secret,
    /// O destino sabe apagar.
    deletes: bool,
    sources: Cache<SourceShape, Arc<Shape>>,
    plans: Vec<Cache<Arc<Shape>, StepPlan>>,
    ends: Cache<(Arc<Shape>, Arc<Shape>), Finish>,
    notes: Mutex<BTreeSet<String>>,
    roots: Mutex<Option<Arc<[String]>>>,
}

/// Um lote depois das etapas. Toda linha da origem está em um lugar só: em `batch`, em `dropped` ou em `rejects`.
pub struct Applied {
    pub source: ChangeBatch,
    pub batch: ChangeBatch,
    /// A linha da origem de cada linha de `batch`.
    pub index: Vec<u32>,
    /// A etapa de filtro que transformou a linha em exclusão.
    pub filtered: Vec<Option<usize>>,
    pub dropped: Vec<(u32, Option<usize>)>,
    pub rejects: Vec<RowError>,
    pub prints: Vec<Print>,
    /// As colunas da origem que formam a chave.
    roots: Vec<usize>,
    pub masked: Vec<String>,
    pub unmasked: Vec<String>,
    /// Campos de documento que este lote mostrou primeiro.
    pub found: Paths,
}

impl Applied {
    /// Fica só com as linhas marcadas de `batch`.
    pub fn retain(&mut self, keep: &[bool]) -> Result<()> {
        let rows: Vec<u32> = (0..).zip(keep).filter(|(_, k)| **k).map(|(i, _)| i).collect();
        if rows.len() < keep.len() {
            self.index = rows.iter().map(|r| self.index[*r as usize]).collect();
            self.filtered = rows.iter().map(|r| self.filtered[*r as usize]).collect();
            self.batch = self.batch.take(&UInt32Array::from(rows))?;
        }
        Ok(())
    }

    /// O código da chave de cada linha da origem. Vazio quando a tabela não tem chave ou a linha não a trouxe.
    pub fn key_hashes(&self) -> Result<Vec<Option<Hash>>> {
        let schema = self.source.schema();
        let column = |i: &usize| canonical(self.source.rows.column(*i), schema.field(*i));
        Ok(hash_rows(b"key", &self.roots.iter().map(column).collect::<Result<Vec<_>>>()?, self.source.len()))
    }
}

impl Program {
    /// Confere as etapas que valem para `stream`. `keys` são as colunas da chave depois das etapas.
    pub fn new(stream: &str, keys: &[String], steps: &[Step], mask_key: &Secret, deletes: bool) -> Result<Self> {
        let mut compiled = Vec::new();
        for (i, step) in steps.iter().enumerate() {
            if !step.enabled || !(step.streams.is_empty() || step.streams.iter().any(|s| s == stream)) {
                continue;
            }
            let label = label(i, &step.kind);
            let config = config::parse(step).map_err(|e| located(e, &label))?;
            if matches!(config, StepConfig::Mask { method: Method::Hmac, .. }) && mask_key.is_empty() {
                return Err(located(
                    Error::invalid("Falta a chave do código fixo da máscara.")
                        .with_fix("Defina a chave mestra do Pipedeck ou use outro método."),
                    &label,
                ));
            }
            let stop = step.on_error == OnError::Stop;
            compiled.push(Compiled { id: step.id.clone(), label, stop, config });
        }
        Ok(Self {
            stream: stream.to_owned(),
            keys: keys.to_vec(),
            plans: compiled.iter().map(|_| Cache::new()).collect(),
            roots: Mutex::new(compiled.is_empty().then(|| keys.into())),
            steps: compiled,
            mask_key: mask_key.clone(),
            deletes,
            sources: Cache::new(),
            ends: Cache::new(),
            notes: Mutex::default(),
        })
    }

    pub fn steps(&self) -> &[Compiled] {
        &self.steps
    }

    /// Avisos sobre as etapas, como uma coluna que não existe.
    pub fn notes(&self) -> Vec<String> {
        self.notes.lock().unwrap_or_else(PoisonError::into_inner).iter().cloned().collect()
    }

    /// As colunas da origem que formam a chave, quando algum lote já mostrou.
    pub fn roots(&self) -> Option<Arc<[String]>> {
        self.roots.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// Informa se alguma etapa tira linhas de propósito.
    pub fn removes_rows(&self) -> bool {
        self.steps.iter().any(|s| match &s.config {
            StepConfig::Filter { .. } => true,
            StepConfig::Sql { query, .. } => query::SelectQuery::parse(query).is_ok_and(|q| q.filters()),
            _ => false,
        })
    }

    pub fn has_dedup(&self) -> bool {
        self.steps.iter().any(|s| matches!(s.config, StepConfig::Dedup(_)))
    }
    pub fn dedup_window(&self, step: usize) -> Duration {
        match &self.steps[step].config {
            StepConfig::Dedup(d) => d.window,
            _ => Duration::ZERO,
        }
    }

    fn plan(&self, step: usize, shape: &Arc<Shape>) -> Result<Arc<StepPlan>> {
        self.plans[step].get(shape, same_shape, || {
            let compiled = &self.steps[step];
            let has_keys = !self.keys.is_empty() && self.deletes;
            let plan = plan::compile(&compiled.config, shape, &self.stream, has_keys)
                .map_err(|e| located(e, &compiled.label))?;
            let mut notes = self.notes.lock().unwrap_or_else(PoisonError::into_inner);
            // Um documento pode trazer campos sem fim. Os primeiros avisos bastam.
            if notes.len() < 20 {
                notes.extend(plan.notes.iter().map(|n| format!("Na {}, {n}.", compiled.label)));
            }
            Ok(plan)
        })
    }

    fn source_shape(&self, batch: &ChangeBatch) -> Result<Arc<Shape>> {
        let key = (batch.schema(), batch.unset.clone());
        let same = |a: &SourceShape, b: &SourceShape| (Arc::ptr_eq(&a.0, &b.0) || a.0 == b.0) && a.1 == b.1;
        let shape = self.sources.get(&key, same, || Ok(Arc::new(Shape::of_source(&key.0, &key.1))))?;
        Ok(shape.as_ref().clone())
    }

    /// Aplica as etapas. Não guarda nada entre um lote e outro, e por isso roda em paralelo.
    pub fn apply(&self, batch: ChangeBatch) -> Result<Applied> {
        self.apply_after(batch, &Paths::new())
    }

    /// Como [`Program::apply`], depois de lotes que mostraram os campos de `paths`.
    pub fn apply_after(&self, batch: ChangeBatch, paths: &Paths) -> Result<Applied> {
        self.apply_with(batch, paths, |_, _| Ok(()))
    }

    /// Onde fica o que uma etapa precisa lembrar. Uma configuração nova não usa a lista da antiga.
    fn memory_key(&self, step: usize) -> String {
        let step = &self.steps[step];
        match &step.config {
            StepConfig::Flatten { separator, .. } => format!("{}|{separator}", step.id),
            _ => step.id.clone(),
        }
    }

    pub fn flattens(&self) -> bool {
        self.steps.iter().any(|s| matches!(s.config, StepConfig::Flatten { .. }))
    }

    /// Como [`Program::apply_after`], e chama `watch` com o lote antes da primeira etapa e depois de cada uma.
    pub fn apply_with(
        &self,
        source: ChangeBatch,
        paths: &Paths,
        mut watch: impl FnMut(Option<usize>, &Frame) -> Result<()>,
    ) -> Result<Applied> {
        let start = self.source_shape(&source)?;
        let origin = source.origin.clone();
        let mut cx = Context {
            origin: &origin,
            at: source.at.unwrap_or_else(Utc::now),
            mask_key: &self.mask_key,
            rows: source.len(),
            rejects: Vec::new(),
            dropped: Vec::new(),
            prints: Vec::new(),
            paths,
            found: Paths::new(),
        };
        let mut frame = Frame::new(&source.rows, start.clone(), source.ops.values().to_vec())?;
        let (mut masked, mut unmasked) = (Vec::new(), Vec::new());
        watch(None, &frame)?;
        for step in 0..self.steps.len() {
            let plan = self.plan(step, &frame.shape)?;
            masked.extend(plan.masked.iter().cloned());
            unmasked.extend(plan.unmasked.iter().cloned());
            frame = frame.apply(step, &self.memory_key(step), &plan, &mut cx)?;
            watch(Some(step), &frame)?;
        }
        let key = (start, frame.shape.clone());
        let same = |a: &(Arc<Shape>, Arc<Shape>), b: &(Arc<Shape>, Arc<Shape>)| {
            same_shape(&a.0, &b.0) && same_shape(&a.1, &b.1)
        };
        let end = self.ends.get(&key, same, || self.finish(&key.0, &key.1))?;
        self.close(source, frame, &end, cx, (masked, unmasked))
    }

    /// Decide as colunas de saída e confere a chave.
    fn finish(&self, start: &Shape, shape: &Shape) -> Result<Finish> {
        let own = |name: &str| {
            name.strip_prefix(RESERVED_PREFIX).is_some()
                && self.steps.iter().any(|s| match &s.config {
                    StepConfig::Metadata { source, time, checksum } => {
                        *source && name == SOURCE_COLUMN
                            || *time && name == TIME_COLUMN
                            || *checksum && name == CHECKSUM_COLUMN
                    }
                    _ => false,
                })
        };
        let mut columns = Vec::new();
        let mut fields: Vec<FieldRef> = Vec::new();
        let mut unset = Vec::new();
        for (i, field) in shape.schema.fields().iter().enumerate() {
            let name = field.name();
            if name.starts_with(RESERVED_PREFIX) && !own(name) {
                return Err(Error::invalid(format!("A coluna {name} de {} usa um nome reservado.", self.stream))
                    .with_fix("Tire ou renomeie a coluna em uma etapa."));
            }
            if shape.unset[i] {
                unset.push(name.clone());
            } else if field.data_type() != &DataType::Null {
                columns.push(i);
                let key = self.keys.contains(name);
                fields.push(Arc::new(field.as_ref().clone().with_nullable(!key)));
            }
        }
        let (mut keys, mut names, mut refuse) = (Vec::new(), BTreeSet::new(), None);
        for name in &self.keys {
            match shape.index(name).filter(|i| columns.contains(i)) {
                Some(i) => {
                    let trace = &shape.traces[i];
                    if trace.merged {
                        return Err(Error::invalid(format!(
                            "A coluna {name} é chave, e a máscara escolhida junta valores diferentes em um só."
                        ))
                        .with_fix("Use o método de código fixo nesta coluna."));
                    }
                    if trace.roots.is_empty() {
                        return Err(Error::invalid(format!("A chave {name} não vem de nenhuma coluna da origem."))
                            .with_fix("Escolha outra chave."));
                    }
                    names.extend(trace.roots.iter().cloned());
                    keys.push(i);
                }
                None if shape.removed.contains(name) => return Err(plan::lost_key(name)),
                // Um documento pode vir sem o campo.
                None => refuse = Some(format!("A chave {name} não existe neste registro.")),
            }
        }
        let roots: Vec<usize> = names.iter().filter_map(|n| start.index(n)).collect();
        if refuse.is_none() {
            *self.roots.lock().unwrap_or_else(PoisonError::into_inner) = Some(names.into_iter().collect());
        }
        let schema = Arc::new(Schema::new(fields));
        Ok(Finish { schema, columns, unset: unset.into(), keys, roots, refuse })
    }

    fn close(
        &self,
        source: ChangeBatch,
        mut frame: Frame,
        end: &Finish,
        mut cx: Context<'_>,
        (masked, unmasked): (Vec<String>, Vec<String>),
    ) -> Result<Applied> {
        let mut keep = vec![true; frame.len()];
        let keyless = self.keys.is_empty();
        let null_in = |array: &ArrayRef, row: usize| array.logical_nulls().is_some_and(|n| n.is_null(row));
        let keys: Vec<_> = end.keys.iter().map(|i| (frame.rows.column(*i).logical_nulls(), *i)).collect();
        let any_delete = (0..frame.len()).any(|r| frame.deletes(r));
        for (row, keep) in keep.iter_mut().enumerate() {
            let origin = frame.index[row];
            let deleted = frame.deletes(row);
            let real = deleted && frame.filtered[row].is_none();
            if real && !self.deletes {
                // O destino não apaga. A conta diz que a exclusão foi tirada do caminho.
                cx.dropped.push((origin, None));
                *keep = false;
                continue;
            }
            let empty = keys.iter().find(|(nulls, _)| nulls.as_ref().is_some_and(|n| n.is_null(row)));
            let reason = if let Some(reason) = &end.refuse {
                Some(reason.clone())
            } else if real && keyless {
                Some(format!("A tabela {} não tem chave, e sem ela a exclusão não acha a linha.", self.stream))
            } else if let Some((_, i)) = empty {
                let name = frame.shape.schema.field(*i).name();
                Some(if deleted {
                    format!("A exclusão não trouxe a chave {name}.")
                } else {
                    format!("A chave {name} está vazia.")
                })
            } else if real {
                // A chave é uma conta sobre várias colunas, e uma exclusão só traz algumas.
                let root = end.roots.iter().find(|i| match source.rows.columns().get(**i) {
                    Some(array) => null_in(array, origin as usize),
                    None => true,
                });
                root.map(|_| {
                    format!(
                        "A exclusão não trouxe todas as colunas de que a chave depende. \
                         Use REPLICA IDENTITY FULL na tabela {}.",
                        self.stream
                    )
                })
            } else {
                None
            };
            if let Some(reason) = reason {
                cx.rejects.push(RowError { row: origin, step: None, reason });
                *keep = false;
            }
        }
        frame.retain(&keep)?;
        cx.rejects.sort_by_key(|r| r.row);
        let blank = any_delete && !self.steps.is_empty();
        let columns: Vec<ArrayRef> = end
            .columns
            .iter()
            .map(|i| {
                if blank && !end.keys.contains(i) {
                    frame.without_deleted(*i)
                } else {
                    Ok(frame.rows.column(*i).clone())
                }
            })
            .collect::<Result<_>>()?;
        let options = RecordBatchOptions::new().with_row_count(Some(frame.len()));
        let rows = RecordBatch::try_new_with_options(end.schema.clone(), columns, &options)?;
        let batch = ChangeBatch {
            stream: source.stream.clone(),
            rows,
            ops: UInt8Array::from(frame.ops),
            at: source.at,
            origin: source.origin.clone(),
            unset: end.unset.clone(),
        };
        let (rejects, dropped, prints) = (cx.rejects, cx.dropped, cx.prints);
        Ok(Applied {
            batch,
            index: frame.index,
            filtered: frame.filtered,
            dropped,
            rejects,
            prints,
            roots: end.roots.clone(),
            masked,
            unmasked,
            found: cx.found,
            source,
        })
    }

    /// Liga as etapas a este esquema, sem dados, e devolve os avisos da última. O erro diz a etapa.
    pub fn check(&self, schema: &SchemaRef) -> Result<Vec<String>> {
        let mut shape = Arc::new(Shape::of_source(schema, &[]));
        let mut notes = Vec::new();
        for step in 0..self.steps.len() {
            let plan = self.plan(step, &shape)?;
            notes.clone_from(&plan.notes);
            notes.extend(plan.refuse.as_ref().map(|r| r.trim_end_matches('.').to_owned()));
            shape = plan.out.clone();
        }
        Ok(notes)
    }

    /// Confere se a chave chega ao destino.
    pub fn check_key(&self, schema: &SchemaRef) -> Result<()> {
        let start = Arc::new(Shape::of_source(schema, &[]));
        let mut shape = start.clone();
        for step in 0..self.steps.len() {
            shape = self.plan(step, &shape)?.out.clone();
        }
        // Os campos de um documento só aparecem com os dados.
        let open = self.steps.iter().any(|s| matches!(s.config, StepConfig::Flatten { .. }));
        match self.finish(&start, &shape)?.refuse {
            Some(reason) if !open => {
                Err(Error::invalid(reason).with_fix("Escolha uma coluna que existe depois das etapas."))
            }
            _ => Ok(()),
        }
    }

    /// As chaves da origem como o destino as guarda. `keys` tem só as colunas de [`Program::roots`]. O caminho é o de
    /// uma exclusão, que também só traz a chave.
    pub fn apply_keys(&self, keys: RecordBatch) -> Result<Applied> {
        let ops = UInt8Array::from(vec![pipedeck_core::Op::Delete as u8; keys.num_rows()]);
        self.apply(ChangeBatch::new(self.stream.as_str(), keys, ops, "verificação")?)
    }

    /// Descobre as colunas da origem que formam a chave a partir do esquema dela.
    pub fn roots_for(&self, schema: &SchemaRef) -> Result<Vec<String>> {
        let empty = RecordBatch::new_empty(schema.clone());
        self.apply(ChangeBatch::inserts(self.stream.as_str(), empty, ""))?;
        Ok(self.roots().map(|r| r.to_vec()).unwrap_or_default())
    }
}

pub fn label(index: usize, kind: &str) -> String {
    let spec = crate::catalog::steps().into_iter().find(|s| s.kind == kind);
    format!("etapa {}, {}", index + 1, spec.map_or_else(|| kind.to_owned(), |s| s.label))
}

/// Diz em que etapa o erro aconteceu.
fn located(mut error: Error, label: &str) -> Error {
    error.message = format!("Na {label}: {}", error.message);
    error
}

/// As limpezas de texto, para o catálogo.
pub fn cleanups() -> impl Iterator<Item = (&'static str, &'static str)> {
    text::Cleanup::ALL.iter().map(|(value, label, _)| (*value, *label))
}
