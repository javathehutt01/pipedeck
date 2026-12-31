use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use arrow::datatypes::{DataType, Field, Schema};
use async_trait::async_trait;
use pipedeck_core::{
    Commit, Error, Op, Result,
    change::LOAD_COLUMN,
    driver::{
        Delivery, Destination, DestinationPlan, Receipt, RejectSink, RowReject, Sweep, TableChanges, Tuning, vanished,
    },
    json,
};
use serde_json::Value;

use super::{driver::Memory, faults::Point, world::Table};

pub(super) struct MemoryDestination {
    memory: Memory,
    plan: DestinationPlan,
    /// As tabelas que já receberam linhas nesta carga.
    filled: HashSet<String>,
}

impl MemoryDestination {
    pub fn new(memory: Memory, plan: DestinationPlan) -> Self {
        let filled = plan.written.iter().cloned().collect();
        Self { memory, plan, filled }
    }

    fn fence(&self) -> Result<()> {
        let current = self.memory.lock().epochs.get(&self.plan.pipeline.slug).copied();
        if current.is_some_and(|e| e > self.plan.epoch) {
            return Err(Error::fenced("Outro worker assumiu este pipeline."));
        }
        Ok(())
    }
}

#[async_trait]
impl Destination for MemoryDestination {
    fn tuning(&self) -> Tuning {
        let default = Tuning { rows: 1000, bytes: 1 << 20, wait: std::time::Duration::from_millis(5) };
        self.memory.lock().tuning.unwrap_or(default)
    }

    async fn recover(&mut self) -> Result<Option<Commit>> {
        self.memory.faults().hit(Point::Recover).await?;
        self.fence()?;
        let mut world = self.memory.lock();
        world.epochs.insert(self.plan.pipeline.slug.clone(), self.plan.epoch);
        Ok(world.commits.get(&self.plan.pipeline.slug).cloned())
    }

    fn keeps_commits(&self) -> bool {
        !self.memory.lock().plain
    }

    async fn write(&mut self, delivery: Delivery, rejects: &dyn RejectSink) -> Result<Receipt> {
        self.memory.faults().hit(Point::BeforeWrite).await?;
        self.fence()?;
        let rule = self.memory.lock().reject.clone();
        let mut changes: Vec<(usize, Op, Value)> = Vec::new();
        let mut refused = Vec::new();
        let mut bytes = 0;
        // As linhas que esta entrega já criou ou apagou.
        let mut live: HashMap<(usize, String), bool> = HashMap::new();
        for (t, table) in delivery.tables.iter().enumerate() {
            let keyed = Table::new(Arc::new(Schema::empty()), table.keys.clone());
            for (b, batch) in table.batches.iter().enumerate() {
                for (r, mut row) in json::encode_rows(&batch.rows, 0..batch.len())?.into_iter().enumerate() {
                    if let Some(reason) = rule.as_ref().and_then(|f| f(&table.target, &row)) {
                        refused.push(RowReject { table: t, batch: b, row: r, reason });
                        continue;
                    }
                    if !table.keys.is_empty() {
                        let id = keyed.id(&row)?;
                        let there = live.get(&(t, id.clone())).copied().unwrap_or_else(|| {
                            self.memory.lock().tables.get(&*table.target).is_some_and(|t| t.rows.contains_key(&id))
                        });
                        let deleted = batch.op(r)? == Op::Delete;
                        if !deleted && !there && !batch.unset.is_empty() {
                            let reason = "A linha não existe no destino, e a mudança não trouxe todas as colunas.";
                            refused.push(RowReject { table: t, batch: b, row: r, reason: reason.into() });
                            continue;
                        }
                        live.insert((t, id), !deleted);
                    }
                    bytes += row.to_string().len() as u64;
                    if let (true, Value::Object(map)) = (self.plan.track_load, &mut row) {
                        map.insert(LOAD_COLUMN.into(), delivery.commit.load.into());
                    }
                    changes.push((t, batch.op(r)?, row));
                }
            }
        }
        let commit = if refused.is_empty() { delivery.commit.clone() } else { rejects.reject(refused).await? };
        self.memory.faults().hit(Point::BeforeCommit).await?;
        self.fence()?;
        {
            let mut world = self.memory.lock();
            let lost = |t: &&TableChanges| self.filled.contains(&*t.target) && !world.tables.contains_key(&*t.target);
            if let Some(table) = delivery.tables.iter().find(lost) {
                return Err(vanished(&table.target));
            }
            self.filled.extend(delivery.tables.iter().map(|t| t.target.to_string()));
            for table in &delivery.tables {
                let entry = world.tables.entry(table.target.to_string());
                let known = entry.or_insert_with(|| Table::new(Arc::new(Schema::empty()), table.keys.clone()));
                let mut fields: HashMap<String, Arc<Field>> = HashMap::new();
                let mut order: Vec<String> = Vec::new();
                let old = known.schema.fields().iter().cloned();
                let new =
                    table.batches.iter().flat_map(|b| b.rows.schema().fields().iter().cloned().collect::<Vec<_>>());
                for field in old.chain(new) {
                    if fields.insert(field.name().clone(), field.clone()).is_none() {
                        order.push(field.name().clone());
                    }
                }
                if self.plan.track_load && !fields.contains_key(LOAD_COLUMN) {
                    order.push(LOAD_COLUMN.into());
                    fields.insert(LOAD_COLUMN.into(), Arc::new(Field::new(LOAD_COLUMN, DataType::Int64, true)));
                }
                known.schema = Arc::new(Schema::new(order.iter().filter_map(|n| fields.remove(n)).collect::<Vec<_>>()));
            }
            for (t, op, row) in changes {
                let target = &*delivery.tables[t].target;
                world.tables.get_mut(target).map_or(Ok(()), |table| table.apply(op, row))?;
            }
            world.deliveries.push(commit.seq);
            if !world.plain {
                world.commits.insert(self.plan.pipeline.slug.clone(), commit);
            }
        }
        self.memory.faults().hit(Point::AfterWrite).await?;
        Ok(Receipt { bytes })
    }

    async fn occupied(&mut self, target: &str) -> Result<bool> {
        Ok(self.memory.lock().tables.get(target).is_some_and(|t| !t.rows.is_empty()))
    }

    async fn sweep(&mut self, load: i64, confirmed: bool) -> Result<Sweep> {
        self.memory.faults().hit(Point::Sweep).await?;
        self.fence()?;
        let targets: Vec<&str> = self.plan.streams.iter().map(|s| s.target.as_str()).collect();
        // Como nos destinos de verdade, uma linha sem a marca não tem como ser velha com certeza, e fica.
        let old = |row: &Value| row.get(LOAD_COLUMN).and_then(Value::as_i64).is_some_and(|l| l < load);
        for name in &targets {
            let world = self.memory.lock();
            let Some(table) = world.tables.get(*name) else {
                if self.filled.contains(*name) {
                    return Err(vanished(name));
                }
                continue;
            };
            let gone = table.rows.values().filter(|r| old(r)).count();
            if !confirmed && Sweep::too_many(table.rows.len() as u64, gone as u64, table.keys.is_empty()) {
                let held = Sweep::loss(gone as u64, table.rows.len() as u64, "linhas", name);
                return Ok(Sweep { removed: 0, held: Some(held) });
            }
        }
        let mut removed = 0;
        for name in targets {
            if let Some(table) = self.memory.lock().tables.get_mut(name) {
                let before = table.rows.len();
                table.rows.retain(|_, r| !old(r));
                removed += (before - table.rows.len()) as u64;
            }
            // Um destino pode apagar em partes, e uma queda no meio deixa só o começo feito.
            self.memory.faults().hit(Point::AfterSweep).await?;
        }
        Ok(Sweep { removed, held: None })
    }
}
