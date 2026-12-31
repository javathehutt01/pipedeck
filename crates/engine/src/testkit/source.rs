use std::{collections::BTreeMap, ops::Bound, sync::Arc};

use arrow::{
    array::UInt8Array,
    datatypes::{Schema, SchemaRef},
};
use async_trait::async_trait;
use pipedeck_core::{
    ChangeBatch, Error, Op, Position, Result,
    driver::{NoticeSink, Reading, Source, SourceContext, SourceEnd, SourceLag, SourcePlan, SourceReject, SourceUnit},
    json,
    model::SyncMode,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    driver::{Memory, missing},
    faults::Point,
    world::Entry,
};

/// Até onde a cópia de cada tabela foi, e o ponto do log.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Place {
    /// `None`: a cópia da tabela terminou.
    copy: BTreeMap<String, Option<String>>,
    log: usize,
    /// Quantos acontecimentos já viraram aviso.
    #[serde(default)]
    told: usize,
}

pub(super) struct MemorySource {
    memory: Memory,
    plan: SourcePlan,
    sink: Option<Arc<dyn NoticeSink>>,
}

impl MemorySource {
    pub fn new(memory: Memory, plan: SourcePlan) -> Self {
        Self { memory, plan, sink: None }
    }

    async fn send(&self, cx: &mut SourceContext, unit: SourceUnit) -> Result<bool> {
        self.memory.faults().hit(Point::SourceUnit).await?;
        self.release(cx)?;
        tokio::select! {
            () = cx.cancel.cancelled() => Ok(false),
            sent = cx.out.send(unit) => Ok(sent.is_ok()),
        }
    }

    /// Anota até onde o log pode sumir: só até a posição confirmada.
    fn release(&self, cx: &mut SourceContext) -> Result<()> {
        let acked = cx.acked.borrow_and_update().clone();
        if let Some(position) = acked {
            let place: Place = position.decode()?;
            self.memory.lock().released.insert(self.plan.pipeline.slug.clone(), place.log);
        }
        Ok(())
    }

    /// As próximas linhas da cópia, e a chave da última.
    fn chunk(&self, table: &str, after: &str) -> Result<(SchemaRef, Vec<Value>, Option<String>)> {
        let world = self.memory.lock();
        let table = world.tables.get(table).ok_or_else(|| missing(table))?;
        let from = if after.is_empty() { Bound::Unbounded } else { Bound::Excluded(after) };
        let rows: Vec<(&String, &Value)> =
            table.rows.range::<str, _>((from, Bound::Unbounded)).take(self.plan.tuning.rows).collect();
        let last = rows.last().map(|(k, _)| (*k).clone());
        Ok((table.schema.clone(), rows.into_iter().map(|(_, r)| r.clone()).collect(), last))
    }

    fn unit(place: &Place, reading: Reading) -> Result<SourceUnit> {
        Ok(SourceUnit {
            batches: Vec::new(),
            rejects: Vec::new(),
            position: Position::encode(place)?,
            bytes: 0,
            reading,
            copied: Vec::new(),
            lag: SourceLag::default(),
        })
    }

    fn follow(&self, place: &mut Place) -> Result<SourceUnit> {
        let (entries, left) = {
            let world = self.memory.lock();
            if place.log < world.log_start {
                return Err(Error::position_lost("A origem apagou mudanças que ainda não foram lidas.")
                    .with_fix("Refaça a carga."));
            }
            let entries: Vec<Entry> = world.log.iter().skip(place.log).take(self.plan.tuning.rows).cloned().collect();
            let left = world.log.len() - place.log - entries.len();
            (entries, left)
        };
        let start = place.log;
        place.log += entries.len();
        let mut unit = Self::unit(place, Reading::Follow)?;
        unit.lag = SourceLag { rows: Some(left as u64), bytes: None, at: entries.last().map(|e| e.at) };
        let mut group: Vec<Entry> = Vec::new();
        for entry in entries {
            if !self.plan.streams.iter().any(|s| s.source == *entry.table) {
                continue;
            }
            if group.last().is_some_and(|g| g.table != entry.table || g.unset != entry.unset) {
                self.push(&mut unit, &std::mem::take(&mut group), start)?;
            }
            group.push(entry);
        }
        self.push(&mut unit, &group, start)?;
        Ok(unit)
    }

    fn push(&self, unit: &mut SourceUnit, group: &[Entry], start: usize) -> Result<()> {
        let Some(first) = group.first() else { return Ok(()) };
        let schema = self.memory.lock().tables.get(&*first.table).map(|t| t.schema.clone());
        let schema = schema.ok_or_else(|| missing(&first.table))?;
        let fields: Vec<_> = schema.fields().iter().filter(|f| !first.unset.contains(f.name())).cloned().collect();
        let rows: Vec<Value> = group.iter().map(|e| e.row.clone()).collect();
        let ops: Vec<Op> = group.iter().map(|e| e.op).collect();
        let origin = format!("log {start}");
        add_rows(unit, &first.table, &Arc::new(Schema::new(fields)), &rows, &ops, &origin)?;
        if let Some(batch) = unit.batches.last_mut() {
            batch.unset = first.unset.clone().into();
            batch.at = group.last().map(|e| e.at);
        }
        Ok(())
    }
}

/// Põe as linhas no passo. Uma linha que não cabe no esquema vira um recusado da origem.
fn add_rows(
    unit: &mut SourceUnit,
    table: &str,
    schema: &SchemaRef,
    rows: &[Value],
    ops: &[Op],
    origin: &str,
) -> Result<()> {
    let (batch, kept, rejects) = json::decode_rows(rows, schema)?;
    unit.bytes += rows.iter().map(|r| r.to_string().len() as u64).sum::<u64>();
    let ops_kept: UInt8Array = kept.iter().map(|i| Some(ops[*i] as u8)).collect();
    unit.rejects.extend(rejects.into_iter().map(|r| SourceReject {
        stream: table.into(),
        op: ops[r.row],
        record: rows[r.row].clone(),
        reason: r.reason,
        origin: origin.into(),
    }));
    if batch.num_rows() > 0 {
        unit.batches.push(ChangeBatch::new(table, batch, ops_kept, origin)?);
    }
    Ok(())
}

#[async_trait]
impl Source for MemorySource {
    fn notices(&mut self, sink: Arc<dyn NoticeSink>) {
        self.sink = Some(sink);
    }

    async fn run(self: Box<Self>, mut cx: SourceContext) -> Result<SourceEnd> {
        // O ponto do log é guardado antes da cópia: uma mudança durante a cópia chega de novo depois.
        let mut place = match &cx.from {
            Some(position) => position.decode::<Place>()?,
            None => {
                let world = self.memory.lock();
                Place { log: world.log.len(), told: world.notices.len(), ..Place::default() }
            }
        };
        // As duas formas que os conectores têm de não copiar: uma não avisa, e a outra diz que a cópia terminou.
        let (skip, latest) =
            (self.plan.options.get("initial_copy") == Some("skip"), self.plan.options.get("start") == Some("latest"));
        if cx.from.is_none() && self.plan.mode == SyncMode::Continuous && (skip || latest) {
            place.copy = self.plan.streams.iter().map(|s| (s.source.clone(), None)).collect();
            let mut unit = Self::unit(&place, Reading::Copy)?;
            if latest {
                unit.copied = self.plan.streams.iter().map(|s| s.source.as_str().into()).collect();
            }
            if !self.send(&mut cx, unit).await? {
                return Ok(SourceEnd::Cancelled);
            }
        }
        // Uma execução que retoma no fim do log não teria outra hora para liberar o que já está confirmado.
        self.release(&mut cx)?;
        for stream in &self.plan.streams {
            loop {
                let after = match place.copy.get(&stream.source) {
                    Some(None) => break,
                    Some(Some(after)) => after.clone(),
                    None => String::new(),
                };
                let (schema, rows, last) = self.chunk(&stream.source, &after)?;
                let done = last.is_none();
                place.copy.insert(stream.source.clone(), last);
                let mut unit = Self::unit(&place, Reading::Copy)?;
                add_rows(&mut unit, &stream.source, &schema, &rows, &vec![Op::Insert; rows.len()], "cópia")?;
                if done {
                    unit.copied.push(stream.source.as_str().into());
                }
                if !self.send(&mut cx, unit).await? {
                    return Ok(SourceEnd::Cancelled);
                }
            }
        }
        if self.plan.mode == SyncMode::Batch {
            return Ok(SourceEnd::Finished);
        }
        let memory = self.memory.clone();
        loop {
            // O aviso é pedido antes de olhar o log, para uma mudança no meio não passar sem ser vista.
            let changed = memory.changed().notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let next = memory.lock().notices.get(place.told).filter(|(at, _)| *at <= place.log).map(|n| n.1.clone());
            if let Some(notice) = next {
                // O aviso fica gravado antes de a posição passar por ele.
                if let Some(sink) = &self.sink {
                    sink.notice(notice).await?;
                }
                place.told += 1;
                if !self.send(&mut cx, Self::unit(&place, Reading::Follow)?).await? {
                    return Ok(SourceEnd::Cancelled);
                }
                continue;
            }
            if place.log < memory.log_len() {
                let unit = self.follow(&mut place)?;
                if !self.send(&mut cx, unit).await? {
                    return Ok(SourceEnd::Cancelled);
                }
                continue;
            }
            tokio::select! {
                () = cx.cancel.cancelled() => return Ok(SourceEnd::Cancelled),
                () = &mut changed => {}
                acked = cx.acked.changed() => {
                    if acked.is_err() {
                        return Ok(SourceEnd::Cancelled);
                    }
                    self.release(&mut cx)?;
                }
            }
        }
    }
}
