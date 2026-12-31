use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use arrow::{
    array::RecordBatch,
    datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit},
};
use async_trait::async_trait;
use chrono::Utc;
use pipedeck_core::{
    ChangeBatch, Commit, Config, Error, Op, Result,
    catalog::{Capabilities, Category, DriverSpec, Field as FormField},
    driver::{CheckScope, Destination, DestinationPlan, Driver, Notice, PipelineKey, Source, SourcePlan, Tuning},
    json,
    model::{Check, ObjectInfo, Role},
};
use serde_json::Value;
use tokio::sync::{Notify, mpsc};

use super::{
    destination::MemoryDestination,
    faults::{Fault, Faults, Point},
    source::MemorySource,
    world::{Entry, Table, World},
};

/// Um sistema inteiro em memória: tabelas, log de mudanças e a última entrega de cada pipeline.
#[derive(Clone)]
pub struct Memory {
    kind: Arc<str>,
    world: Arc<Mutex<World>>,
    faults: Faults,
    changed: Arc<Notify>,
}

impl Memory {
    pub fn new(kind: &str) -> Self {
        Self { kind: kind.into(), world: Arc::default(), faults: Faults::default(), changed: Arc::default() }
    }

    pub(super) fn lock(&self) -> MutexGuard<'_, World> {
        self.world.lock().unwrap_or_else(PoisonError::into_inner)
    }
    pub(super) fn changed(&self) -> &Notify {
        &self.changed
    }
    pub fn faults(&self) -> &Faults {
        &self.faults
    }

    /// Um esquema a partir de nomes curtos: `int`, `float`, `text`, `bool`, `json`, `stamp`, `date`, `bytes` e
    /// `decimal(p,s)`. Um tipo desconhecido vira texto.
    pub fn schema(columns: &[(&str, &str)]) -> SchemaRef {
        let field = |(name, kind): &(&str, &str)| {
            let decimal = kind.strip_prefix("decimal(").and_then(|k| k.strip_suffix(')')).and_then(|k| {
                let (p, s) = k.split_once(',')?;
                Some(DataType::Decimal128(p.trim().parse().ok()?, s.trim().parse().ok()?))
            });
            let data_type = match (*kind, decimal) {
                (_, Some(d)) => d,
                ("int", _) => DataType::Int64,
                ("float", _) => DataType::Float64,
                ("bool", _) => DataType::Boolean,
                ("date", _) => DataType::Date32,
                ("bytes", _) => DataType::Binary,
                ("stamp", _) => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                ("json", _) => return json::json_field(*name, true),
                _ => DataType::Utf8,
            };
            Field::new(*name, data_type, true)
        };
        Arc::new(Schema::new(columns.iter().map(field).collect::<Vec<_>>()))
    }

    pub fn create_table(&self, name: &str, schema: SchemaRef, keys: &[&str]) {
        let keys = keys.iter().map(|k| (*k).to_owned()).collect();
        self.lock().tables.insert(name.to_owned(), Table::new(schema, keys));
    }

    /// Troca o esquema de uma tabela da origem, como um `ALTER TABLE`.
    pub fn alter_table(&self, name: &str, schema: SchemaRef) {
        if let Some(table) = self.lock().tables.get_mut(name) {
            table.schema = schema;
        }
    }

    /// Apaga uma tabela, sem passar pelo log.
    pub fn drop_table(&self, name: &str) {
        self.lock().tables.remove(name);
    }

    /// O pipeline foi apagado, e as tabelas dele ficaram. Outro com o mesmo nome não acha entrega nenhuma.
    pub fn forget(&self, slug: &str) {
        self.lock().commits.remove(slug);
    }

    /// As opções de cada leitura de chaves, por objeto.
    pub fn scans(&self) -> Vec<(String, Config)> {
        self.lock().scans.clone()
    }

    /// Algo acontece na origem e o log não traz. Quem lê o log avisa quando passa por este ponto.
    pub fn happen(&self, id: &str, message: &str, fix: &str) {
        let mut world = self.lock();
        let at = world.log.len();
        world.notices.push((at, Notice { id: id.into(), message: message.into(), fix: fix.into() }));
        drop(world);
        self.changed.notify_waiters();
    }

    fn change(&self, table: &str, op: Op, row: Value, unset: Vec<String>) {
        let mut world = self.lock();
        let applied = world.tables.get_mut(table).map(|t| t.apply(op, row.clone()));
        assert!(matches!(applied, Some(Ok(()))), "a tabela {table} não aceita esta mudança");
        world.log.push(Entry { table: table.into(), op, row, unset, at: Utc::now() });
        drop(world);
        self.changed.notify_waiters();
    }

    /// Grava linhas na origem e no log de mudanças.
    pub fn insert(&self, table: &str, rows: impl IntoIterator<Item = Value>) {
        for row in rows {
            self.change(table, Op::Insert, row, Vec::new());
        }
    }
    pub fn update(&self, table: &str, row: Value) {
        self.change(table, Op::Update, row, Vec::new());
    }
    /// Altera uma linha sem mandar as colunas de `unset`, como o Postgres faz com um valor grande que não mudou.
    pub fn update_without(&self, table: &str, row: Value, unset: &[&str]) {
        self.change(table, Op::Update, row, unset.iter().map(|c| (*c).to_owned()).collect());
    }
    /// `key` só precisa das colunas da chave.
    pub fn delete(&self, table: &str, key: Value) {
        self.change(table, Op::Delete, key, Vec::new());
    }

    /// As linhas de uma tabela, na ordem da chave ou da chegada.
    pub fn rows(&self, table: &str) -> Vec<Value> {
        self.lock().tables.get(table).map(|t| t.rows.values().cloned().collect()).unwrap_or_default()
    }

    /// A última entrega que o destino gravou para este pipeline.
    pub fn commit(&self, slug: &str) -> Option<Commit> {
        self.lock().commits.get(slug).cloned()
    }
    /// Os números de todas as entregas gravadas, na ordem.
    pub fn deliveries(&self) -> Vec<u64> {
        self.lock().deliveries.clone()
    }
    /// Quantas mudanças do log a origem já pôde liberar para este pipeline.
    pub fn released(&self, slug: &str) -> usize {
        self.lock().released.get(slug).copied().unwrap_or(0)
    }
    pub fn log_len(&self) -> usize {
        self.lock().log.len()
    }
    /// Apaga o log até agora. Quem ainda não tinha lido perde a posição.
    pub fn truncate_log(&self) {
        let mut world = self.lock();
        world.log_start = world.log.len();
    }
    /// Os pipelines que pediram `teardown`.
    pub fn torn_down(&self) -> Vec<String> {
        self.lock().torn_down.clone()
    }

    /// O destino recusa as linhas para as quais `rule` devolve um motivo. Os argumentos são a tabela e a linha.
    pub fn reject_when(&self, rule: impl Fn(&str, &Value) -> Option<String> + Send + Sync + 'static) {
        self.lock().reject = Some(Arc::new(rule));
    }
    pub fn accept_all(&self) {
        self.lock().reject = None;
    }
    pub fn set_tuning(&self, tuning: Tuning) {
        self.lock().tuning = Some(tuning);
    }
    /// O destino deixa de guardar a posição junto com os dados.
    pub fn without_transactions(self) -> Self {
        self.lock().plain = true;
        self
    }

    /// A origem passa a dizer que apaga dados pela idade, como um tópico com retenção.
    pub fn expire(&self) {
        self.lock().expires = true;
    }

    pub(super) fn sample_rows(&self, stream: &str, limit: usize) -> Result<ChangeBatch> {
        let world = self.lock();
        let table = world.tables.get(stream).ok_or_else(|| missing(stream))?;
        let rows: Vec<Value> = table.rows.values().take(limit).cloned().collect();
        let (batch, _, _) = json::decode_rows(&rows, &table.schema)?;
        Ok(ChangeBatch::inserts(stream, batch, "amostra"))
    }
}

pub(super) fn missing(table: &str) -> Error {
    Error::not_found(format!("A tabela {table} não existe.")).with_fix("Escolha uma tabela da lista.")
}

#[async_trait]
impl Driver for Memory {
    fn spec(&self) -> DriverSpec {
        let plain = self.lock().plain;
        DriverSpec {
            kind: self.kind.to_string(),
            label: "Memória".into(),
            category: Category::Database,
            roles: vec![Role::Source, Role::Destination],
            reads: "Lê tabelas em memória.".into(),
            writes: "Grava tabelas em memória.".into(),
            source_guarantee: "Lê cada mudança na ordem.".into(),
            destination_guarantee: "Dados e posição na mesma transação.".into(),
            object_name: "tabela".into(),
            object_name_plural: "tabelas".into(),
            fields: vec![FormField::text("address", "Endereço"), FormField::secret("password", "Senha")],
            source_options: Vec::new(),
            destination_options: Vec::new(),
            capabilities: Capabilities {
                cdc: true,
                continuous: true,
                batch: true,
                reads_deletes: true,
                writes_deletes: true,
                transactional: !plain,
                mirror_deletes: true,
                verify: true,
            },
            source_setup: String::new(),
            destination_setup: String::new(),
        }
    }

    fn address_fields(&self) -> &'static [&'static str] {
        &["address"]
    }

    fn expiry(&self) -> Option<&'static str> {
        self.lock().expires.then_some("Guarde os dados por mais tempo.")
    }

    async fn check(&self, role: Role, _config: &Config, scope: &CheckScope) -> Vec<Check> {
        let point = if role == Role::Source { Point::OpenSource } else { Point::OpenDestination };
        let mut checks = match self.faults.hit(point).await {
            Ok(()) => vec![Check::ok("Endereço responde", "Sistema em memória.")],
            Err(e) => return vec![Check::failed("Endereço responde", e.message, "Confira o endereço.")],
        };
        if role == Role::Source {
            let world = self.lock();
            for object in scope.objects.iter().filter(|o| !world.tables.contains_key(*o)) {
                checks.push(Check::failed("Tabela existe", format!("Falta {object}."), "Escolha outra tabela."));
            }
        }
        checks
    }

    async fn discover(&self, _config: &Config) -> Result<Vec<ObjectInfo>> {
        self.faults.hit(Point::Query).await?;
        let world = self.lock();
        let object = |(name, table): (&String, &Table)| ObjectInfo {
            name: name.clone(),
            columns: table.columns(),
            keys: table.keys.clone(),
            rows: Some(table.rows.len() as u64),
            ..ObjectInfo::default()
        };
        Ok(world.tables.iter().map(object).collect())
    }

    async fn sample(&self, _config: &Config, _options: &Config, stream: &str, limit: usize) -> Result<ChangeBatch> {
        self.faults.hit(Point::Query).await?;
        self.sample_rows(stream, limit)
    }

    async fn source(&self, _config: &Config, plan: SourcePlan) -> Result<Box<dyn Source>> {
        self.faults.hit(Point::OpenSource).await?;
        Ok(Box::new(MemorySource::new(self.clone(), plan)))
    }

    async fn destination(&self, _config: &Config, plan: DestinationPlan) -> Result<Box<dyn Destination>> {
        self.faults.hit(Point::OpenDestination).await?;
        Ok(Box::new(MemoryDestination::new(self.clone(), plan)))
    }

    async fn scan_keys(
        &self,
        _config: &Config,
        options: &Config,
        object: &str,
        keys: &[String],
        out: mpsc::Sender<RecordBatch>,
    ) -> Result<()> {
        self.faults.hit(Point::Query).await?;
        self.lock().scans.push((object.into(), options.clone()));
        let batches: Vec<RecordBatch> = {
            let world = self.lock();
            let table = world.tables.get(object).ok_or_else(|| missing(object))?;
            let fields = keys
                .iter()
                .map(|k| table.schema.field_with_name(k).cloned())
                .collect::<Result<Vec<_>, _>>()
                .map_err(|_| Error::invalid(format!("Uma coluna da chave não existe em {object}.")))?;
            let schema: SchemaRef = Arc::new(Schema::new(fields));
            let rows: Vec<Value> = table.rows.values().cloned().collect();
            rows.chunks(1000).map(|c| Ok(json::decode_rows(c, &schema)?.0)).collect::<Result<_>>()?
        };
        for batch in batches {
            if out.send(batch).await.is_err() {
                return Ok(());
            }
        }
        Ok(())
    }

    async fn teardown(&self, _config: &Config, pipeline: &PipelineKey) -> Result<()> {
        self.faults.hit(Point::OpenSource).await?;
        self.lock().torn_down.push(pipeline.slug.clone());
        Ok(())
    }
}

impl Memory {
    /// O sistema para de responder até [`Memory::restore`].
    pub fn go_down(&self) {
        let fault = Fault::Error(Error::unavailable("O sistema não responde.").with_fix("Confira se ele está no ar."));
        for point in [
            Point::OpenSource,
            Point::OpenDestination,
            Point::Query,
            Point::SourceUnit,
            Point::Recover,
            Point::BeforeWrite,
        ] {
            self.faults.always(point, fault.clone());
        }
    }
    pub fn restore(&self) {
        self.faults.clear();
    }
}
