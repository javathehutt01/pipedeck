//! O destino: carga em tabelas de apoio e uma transação com os dados e a posição.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    io::Write,
    sync::Arc,
    time::Duration,
};

use arrow::datatypes::{Field, FieldRef};
use async_trait::async_trait;
use chrono::Utc;
use flate2::{Compression, write::GzEncoder};
use futures::{StreamExt, TryStreamExt, stream};
use pipedeck_core::{
    Commit, Error, ErrorKind, Result,
    change::LOAD_COLUMN,
    driver::{
        Delivery, Destination, DestinationPlan, Receipt, RejectSink, RowReject, Sweep, TableChanges, Tuning, vanished,
    },
};
use serde_json::{Value, json};

use crate::{
    conn::{Client, Param, Table, Upload, unique_job},
    control::{Control, numbers},
    encode::{Slot, bind, create_column},
    fold::{Bound, Final, LARGE, fold, orphan},
    names::{TableRef, check_column, delivery_name},
    sql::{self, Move},
};

/// O BigQuery recusa uma linha maior que isto.
pub const ROW: usize = if cfg!(test) { 1 << 20 } else { 90 << 20 };
/// Tabelas preparadas ao mesmo tempo. Cada uma tem o arquivo dela na memória.
const AT_ONCE: usize = 4;

pub struct BigQueryDestination {
    client: Arc<Client>,
    plan: DestinationPlan,
    control: Control,
    /// As tabelas do destino como a última entrega as deixou.
    targets: HashMap<TableRef, Arc<Table>>,
    /// As tabelas que já receberam linhas nesta carga. Se uma delas some, criar outra esconderia a falta das linhas.
    received: HashSet<TableRef>,
    seq: Option<u64>,
}

/// Uma tabela da entrega que já está na tabela de apoio.
struct Staged {
    step: Move,
    table: usize,
    batches: Arc<Vec<Bound>>,
    rows: Vec<Final>,
    refused: Vec<RowReject>,
    bytes: u64,
    orphans: usize,
    /// Uma coluna obrigatória do destino que não veio em nenhum lote.
    lost: Option<String>,
}

/// Uma coluna que o destino exige, que não tem valor padrão e que não veio.
fn lost(table: &Table, fields: &[FieldRef]) -> Result<Option<String>> {
    let given = |name: &str| fields.iter().any(|f| f.name().eq_ignore_ascii_case(name));
    let columns = table.columns()?;
    let gone = columns.into_iter().find(|c| c.required() && c.default_value_expression.is_none() && !given(&c.name));
    Ok(gone.map(|c| c.name))
}

impl BigQueryDestination {
    pub fn new(client: Client, plan: DestinationPlan) -> Result<Self> {
        let control = Control::new(&client, &plan.pipeline, plan.epoch)?;
        for stream in &plan.streams {
            client.table(&stream.target)?;
        }
        let received = plan.written.iter().map(|t| client.table(t)).collect::<Result<_>>()?;
        Ok(Self { client: Arc::new(client), plan, control, targets: HashMap::new(), received, seq: None })
    }

    /// Lê a tabela e cria o que falta: a tabela, ou as colunas novas. Nunca apaga nem estreita uma coluna.
    async fn target(&self, name: &TableRef, fields: &[FieldRef], keys: &[String]) -> Result<Arc<Table>> {
        let lacks = |table: &Table| -> Result<Vec<Value>> {
            let columns = table.columns()?;
            let has = |name: &str| columns.iter().any(|c| c.name.eq_ignore_ascii_case(name));
            let mut missing =
                fields.iter().filter(|f| !has(f.name())).map(|f| create_column(f)).collect::<Result<Vec<_>>>()?;
            if self.plan.track_load && !has(LOAD_COLUMN) {
                missing.push(json!({"name": LOAD_COLUMN, "type": "INTEGER", "mode": "NULLABLE"}));
            }
            Ok(missing)
        };
        if let Some(known) = self.targets.get(name)
            && lacks(known)?.is_empty()
        {
            return Ok(Arc::clone(known));
        }
        for (i, field) in fields.iter().enumerate() {
            check_column(field.name())?;
            if let Some(twin) = fields[..i].iter().find(|f| f.name().eq_ignore_ascii_case(field.name())) {
                return Err(Error::invalid(format!(
                    "As colunas {} e {} são a mesma para o BigQuery, que não separa maiúsculas de minúsculas.",
                    twin.name(),
                    field.name()
                ))
                .with_fix("Mude o nome de uma delas em uma etapa."));
            }
        }
        // Outra pessoa pode mudar a tabela entre a leitura e a mudança. Aí vale ler de novo.
        for _ in 0..5 {
            let Some(table) = self.client.describe(name).await? else {
                if self.received.contains(name) {
                    return Err(vanished(&name.to_string()));
                }
                self.create(name, lacks(&Table::default())?, fields, keys).await?;
                continue;
            };
            if !table.is_plain() {
                return Err(Error::invalid(format!("{name} existe no destino e não é uma tabela comum."))
                    .with_fix("Use outro nome."));
            }
            // O `MERGE` e a limpeza olham a tabela inteira. Só acrescentar não olha nada.
            if !keys.is_empty() || self.plan.track_load {
                table.filtered(name, None)?;
            }
            let missing = lacks(&table)?;
            if missing.is_empty() {
                // Na primeira entrega, o pipeline não manda a coluna, e toda linha falharia. Depois dela, a coluna já
                // veio, e só as linhas sem ela ficam de fora.
                if let Some(column) = lost(&table, fields)?.filter(|_| !self.received.contains(name)) {
                    return Err(Error::invalid(format!(
                        "A coluna {column} de {name} é obrigatória, e nada chega para ela."
                    ))
                    .with_fix(format!(
                        "Mande a coluna, ou execute:\nALTER TABLE {} ALTER COLUMN `{column}` DROP NOT NULL;",
                        name.sql()
                    )));
                }
                return Ok(Arc::new(table));
            }
            let mut schema = table.schema.clone();
            match schema.get_mut("fields").and_then(Value::as_array_mut) {
                Some(fields) => fields.extend(missing),
                None => schema = json!({"fields": missing}),
            }
            self.client.widen(name, &table.etag, &schema).await?;
        }
        Err(Error::unavailable(format!("A estrutura de {name} não para de mudar."))
            .with_fix("O Pipedeck tenta de novo sozinho."))
    }

    async fn create(&self, name: &TableRef, columns: Vec<Value>, fields: &[FieldRef], keys: &[String]) -> Result<()> {
        // Agrupar pela chave faz o `MERGE` ler menos, e a cobrança é pelo que ele lê. Nem todo tipo serve.
        let groups = |k: &&String| {
            let field = fields.iter().find(|f| f.name() == *k);
            field.and_then(|f| crate::encode::create_type(f).ok()).is_some_and(|t| {
                matches!(
                    t,
                    "INTEGER" | "STRING" | "NUMERIC" | "BIGNUMERIC" | "DATE" | "DATETIME" | "TIMESTAMP" | "BOOLEAN"
                )
            })
        };
        let cluster: Vec<&String> = keys.iter().filter(groups).take(4).collect();
        let mut body = json!({"schema": {"fields": columns}});
        if !cluster.is_empty() {
            body["clustering"] = json!({"fields": cluster});
        }
        if self.plan.options.get("partition") == Some("day") {
            body["timePartitioning"] = json!({"type": "DAY"});
        }
        self.client.create(name, body).await
    }

    /// Confere as linhas de uma tabela e as leva para uma tabela de apoio.
    async fn stage(
        &self,
        at: usize,
        changes: TableChanges,
        commit: &Commit,
        base: &str,
    ) -> Result<Option<(TableRef, Arc<Table>, Staged)>> {
        let mut fields: Vec<FieldRef> = Vec::new();
        for batch in changes.batches.iter().filter(|b| !b.is_empty()) {
            for field in batch.rows.schema_ref().fields() {
                match fields.iter_mut().find(|f| f.name() == field.name()) {
                    Some(old) => *old = Arc::clone(field),
                    None => fields.push(Arc::clone(field)),
                }
            }
        }
        if fields.is_empty() {
            return Ok(None);
        }
        let name = self.client.table(&changes.target)?;
        let position = |key: &String| {
            fields.iter().position(|f| f.name() == key).ok_or_else(|| {
                Error::invalid(format!("A chave {key} não existe no que chega a {name}."))
                    .with_fix("Escolha outra chave ou mantenha esta coluna nas etapas.")
            })
        };
        let keys: Vec<usize> = changes.keys.iter().map(position).collect::<Result<_>>()?;
        let table = self.target(&name, &fields, &changes.keys).await?;
        let columns = table.columns()?;
        let link = |field: &Field| -> Result<Slot> {
            let column = columns.iter().find(|c| c.name.eq_ignore_ascii_case(field.name()));
            let column = column.ok_or_else(|| Error::unavailable(format!("As colunas de {name} mudaram.")))?;
            bind(field, column, &name.to_string())
        };
        let folds = |f: &&FieldRef| {
            let column = columns.iter().find(|c| c.name.eq_ignore_ascii_case(f.name()));
            column.is_some_and(|c| c.collation.as_ref().is_some_and(|c| !c.is_empty()))
        };
        if let Some(key) = keys.iter().map(|k| &fields[*k]).find(folds) {
            return Err(Error::invalid(format!(
                "A chave {} de {name} não separa maiúsculas de minúsculas no BigQuery. Duas linhas virariam uma.",
                key.name()
            ))
            .with_fix(format!(
                "Execute:\nALTER TABLE {} ALTER COLUMN `{}` SET DATA TYPE STRING COLLATE '';",
                name.sql(),
                key.name()
            )));
        }
        let slots: Vec<Slot> = fields.iter().map(|f| link(f)).collect::<Result<_>>()?;
        let mut batches = Vec::with_capacity(changes.batches.len());
        for batch in changes.batches {
            let schema = batch.schema();
            let find =
                |f: &FieldRef| schema.index_of(f.name()).ok().map(|i| Ok((i, link(schema.field(i))?))).transpose();
            let columns = fields.iter().map(find).collect::<Result<_>>()?;
            let unset = fields.iter().map(|f| batch.unset.contains(f.name())).collect();
            batches.push(Bound { batch, columns, unset });
        }
        let (batches, width) = (Arc::new(batches), fields.len());
        let lost = lost(&table, &fields)?;
        let work = {
            let (batches, keys, slots, lost) = (Arc::clone(&batches), keys.clone(), slots.clone(), lost.clone());
            let work = move || write_file(at, &batches, &keys, &slots, lost.as_deref());
            pipedeck_core::blocking("a escrita de uma carga", work)
        };
        let file = work.await?;
        // Na mesma região que o destino, e com um prazo: uma queda não deixa nada para trás.
        let stage = self.control.table.beside(format!("_pipedeck_stage_{base}_{at}"));
        let bytes = file.body.len() as u64;
        let mut staged = Staged {
            step: Move {
                target: name.clone(),
                stage: stage.clone(),
                slots,
                keys,
                kept: file.kept,
                deletes: file.rows.iter().any(|r| r.delete),
                partial: file.rows.iter().any(|r| r.partial),
                load: self.plan.track_load.then_some(commit.load),
            },
            table: at,
            batches,
            rows: file.rows,
            refused: file.refused,
            bytes,
            orphans: 0,
            lost,
        };
        if file.sent == 0 {
            staged.rows.clear();
            return Ok(Some((name, table, staged)));
        }
        let what = format!("mandar os dados de {name}");
        let schema = stage_schema(width);
        let expires = Utc::now() + Duration::from_secs(24 * 60 * 60);
        let body = json!({"schema": schema, "expirationTime": expires.timestamp_millis().to_string()});
        self.client.create(&stage, body).await?;
        let upload = Upload { table: stage, schema, body: file.body.into(), rows: file.sent };
        self.client.load(&format!("{base}_{at}_load"), &upload, &what).await?;
        if staged.step.partial {
            self.refuse_orphans(&mut staged, &what).await?;
        }
        Ok(Some((name, table, staged)))
    }

    /// Uma linha incompleta só serve para mudar uma linha que já existe.
    async fn refuse_orphans(&self, staged: &mut Staged, what: &str) -> Result<()> {
        let job = self.client.begin(&staged.step.orphans(), &[], what).await?;
        let mut pages = self.client.pages(job, 0, 50_000, what.to_owned());
        while let Some(page) = pages.recv().await {
            for row in page.map_err(|e| e.explain(what))?.rows {
                let number = row.first().and_then(|v| v.as_str()).and_then(|t| t.parse::<usize>().ok());
                let row = number.and_then(|n| staged.rows.get(n));
                let row = row.ok_or_else(|| Error::internal("a tabela de apoio tem uma linha desconhecida"))?;
                staged.orphans += 1;
                staged.refused.extend(row.parts.iter().map(|(batch, r)| RowReject {
                    table: staged.table,
                    batch: *batch,
                    row: *r,
                    reason: orphan(&staged.batches, row, &staged.step.slots, staged.lost.as_deref(), *batch),
                }));
            }
        }
        Ok(())
    }

    async fn deliver(&mut self, delivery: Delivery, rejects: &dyn RejectSink) -> Result<Receipt> {
        let Delivery { mut commit, tables } = delivery;
        let full = tables.iter().filter(|t| t.batches.iter().any(|b| !b.is_empty())).count();
        if full > sql::TABLES {
            return Err(Error::invalid(format!(
                "A entrega grava em {full} tabelas, e uma transação do BigQuery altera até 100 tabelas, com a de controle."
            ))
            .with_fix("Divida as tabelas em mais de um pipeline."));
        }
        let this = &*self;
        let base = delivery_name(&self.plan.pipeline, self.plan.epoch, commit.seq);
        let work: Vec<_> = tables.into_iter().enumerate().map(|(at, t)| this.stage(at, t, &commit, &base)).collect();
        let done: Vec<_> = stream::iter(work).buffer_unordered(AT_ONCE).try_collect().await?;
        let mut done: Vec<_> = done.into_iter().flatten().collect();
        done.sort_by_key(|(.., s)| s.table);
        let mut receipt = Receipt::default();
        let (mut refused, mut moves) = (Vec::new(), Vec::new());
        for (name, table, staged) in done {
            self.targets.insert(name, table);
            receipt.bytes += staged.bytes;
            refused.extend(staged.refused);
            if !staged.rows.is_empty() {
                moves.push((staged.step, staged.orphans));
            }
        }
        if !refused.is_empty() {
            refused.sort_by_key(|r| (r.table, r.batch, r.row));
            commit = rejects.reject(refused).await?;
        }
        let script = sql::commit(&self.control.table, &moves);
        if script.len() > sql::LENGTH {
            return Err(Error::invalid(
                "A entrega tem tabelas e colunas demais, e o BigQuery aceita até 1 MB de texto em uma transação.",
            )
            .with_fix("Divida as tabelas em mais de um pipeline."));
        }
        let done = self.control.confirm(&self.client, &format!("{base}_commit"), &script, &commit).await;
        // Se a transação ainda roda sem resposta, ela já leu a tabela de apoio ou falha inteira. Os dois casos servem.
        if done.is_ok() {
            self.received.extend(moves.iter().map(|(m, _)| m.target.clone()));
            futures::future::join_all(moves.iter().map(|(m, _)| self.client.discard(&m.stage))).await;
        }
        done.map(|()| receipt)
    }
}

fn stage_schema(width: usize) -> Value {
    let field = |name: &str, kind: &str, mode: &str| json!({"name": name, "type": kind, "mode": mode});
    let mut fields = vec![
        field("n", "INTEGER", "REQUIRED"),
        field("d", "BOOLEAN", "REQUIRED"),
        field("p", "BOOLEAN", "REQUIRED"),
        field("k", "INTEGER", "REPEATED"),
    ];
    fields.extend((0..width).map(|c| field(&format!("c{c}"), "STRING", "NULLABLE")));
    json!({"fields": fields})
}

struct File {
    body: Vec<u8>,
    /// Quantas linhas o arquivo tem.
    sent: u64,
    rows: Vec<Final>,
    refused: Vec<RowReject>,
    kept: Vec<bool>,
}

fn write_file(table: usize, batches: &[Bound], keys: &[usize], slots: &[Slot], lost: Option<&str>) -> Result<File> {
    let width = slots.len();
    let mut folded = fold(table, batches, keys, slots, lost)?;
    let mut sent = 0;
    let mut gzip = GzEncoder::new(Vec::new(), Compression::fast());
    let failed = |_| Error::internal("a compressão de uma carga falhou");
    let mut line = Vec::new();
    for n in 0..folded.rows.len() {
        line.clear();
        folded.line(n, batches, keys, width, &mut line);
        if line.len() > ROW {
            let refuse =
                |(batch, row): &(usize, usize)| RowReject { table, batch: *batch, row: *row, reason: LARGE.into() };
            folded.refused.extend(folded.rows[n].parts.iter().map(refuse));
            continue;
        }
        sent += 1;
        gzip.write_all(&line).map_err(failed)?;
    }
    let mut kept = vec![false; width];
    for row in folded.rows.iter().filter(|r| !r.delete) {
        for (c, kept) in kept.iter_mut().enumerate() {
            *kept |= row.parts.iter().all(|(b, _)| batches[*b].columns[c].is_none());
        }
    }
    Ok(File { sent, body: gzip.finish().map_err(failed)?, rows: folded.rows, refused: folded.refused, kept })
}

#[async_trait]
impl Destination for BigQueryDestination {
    /// Cada entrega custa um job de carga por tabela, e um projeto tem 100 mil por dia.
    fn tuning(&self) -> Tuning {
        Tuning { rows: 500_000, bytes: 64 << 20, wait: Duration::from_secs(60) }
    }

    async fn recover(&mut self) -> Result<Option<Commit>> {
        let commit = self.control.take_over(&self.client).await?;
        self.seq = commit.as_ref().map(|c| c.seq);
        Ok(commit)
    }

    async fn write(&mut self, delivery: Delivery, rejects: &dyn RejectSink) -> Result<Receipt> {
        let seq = delivery.commit.seq;
        if self.seq.is_some_and(|s| s >= seq) {
            return Ok(Receipt::default());
        }
        let done = self.deliver(delivery, rejects).await;
        let error = match done {
            Ok(receipt) => {
                self.seq = Some(seq);
                return Ok(receipt);
            }
            Err(error) => error,
        };
        // A tabela pode ter mudado. A próxima tentativa lê de novo.
        self.targets.clear();
        if error.kind == ErrorKind::NotFound {
            for name in &self.received {
                if self.client.describe(name).await?.is_none() {
                    return Err(vanished(&name.to_string()));
                }
            }
        }
        Err(error)
    }

    async fn occupied(&mut self, target: &str) -> Result<bool> {
        const WHAT: &str = "ver se a tabela tem linhas";
        let name = self.client.table(target)?;
        if self.client.describe(&name).await?.is_none() {
            return Ok(false);
        }
        // O BigQuery responde a esta conta sem ler a tabela, e não cobra por ela.
        let done = self.client.run(&unique_job(), &sql::count_all(&name), &[], 1, WHAT).await;
        Ok(numbers(&done.map_err(|e| e.explain(WHAT))?.1).first().is_some_and(|n| *n > 0))
    }

    async fn sweep(&mut self, load: i64, confirmed: bool) -> Result<Sweep> {
        const WHAT: &str = "contar as linhas antigas";
        let mut tables: BTreeMap<TableRef, bool> = BTreeMap::new();
        for stream in &self.plan.streams {
            tables.insert(self.client.table(&stream.target)?, stream.keys.is_empty());
        }
        let mut stale = Vec::new();
        for (name, append) in tables {
            // Uma carga sem linhas não cria a tabela nem a coluna, e aí não há o que limpar.
            let Some(table) = self.client.describe(&name).await? else {
                if self.received.contains(&name) {
                    return Err(vanished(&name.to_string()));
                }
                continue;
            };
            if !table.columns()?.iter().any(|c| c.name == LOAD_COLUMN) {
                continue;
            }
            let params = [Param::Int("load", load)];
            let done = self.client.run(&unique_job(), &sql::count_old(&name), &params, 1, WHAT).await;
            let counts = numbers(&done.map_err(|e| e.explain(WHAT))?.1);
            let [total, old] = counts[..] else { return Err(Error::internal("a contagem não respondeu")) };
            if !confirmed && Sweep::too_many(total, old, append) {
                let held = Some(Sweep::loss(old, total, "linhas", &name));
                return Ok(Sweep { removed: 0, held });
            }
            if old > 0 {
                stale.push(name);
            }
        }
        if stale.is_empty() {
            return Ok(Sweep::default());
        }
        Ok(Sweep { removed: self.control.sweep(&self.client, &stale, load).await?, held: None })
    }
}
