//! O tipo de conector.

use std::sync::Arc;

use arrow::array::RecordBatch;
use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt, stream};
use pipedeck_core::{
    ChangeBatch, Config, Error, Result,
    catalog::{Capabilities, Category, DriverSpec, Field, FieldKind},
    change::RESERVED_PREFIX,
    driver::{CheckScope, Destination, DestinationPlan, Driver, Source, SourcePlan},
    json,
    model::{Check, ObjectInfo, Role},
};
use tokio::sync::mpsc;

use crate::{
    check,
    conn::{Client, Page},
    dest::BigQueryDestination,
    names::ident,
    source::BigQuerySource,
    types,
};

/// Google BigQuery.
#[derive(Debug, Clone, Copy, Default)]
pub struct BigQuery;

const OBJECTS: usize = 5000;
/// Tabelas descritas ao mesmo tempo. O BigQuery aceita 100 pedidos por segundo.
const DESCRIBED: usize = 24;
/// Linhas de uma página na lista de chaves.
const KEYS: usize = 50_000;

#[async_trait]
impl Driver for BigQuery {
    fn spec(&self) -> DriverSpec {
        DriverSpec {
            kind: "bigquery".into(),
            label: "BigQuery".into(),
            category: Category::Warehouse,
            roles: vec![Role::Source, Role::Destination],
            reads: "Lê tabelas e visões inteiras, ou só as linhas novas por uma coluna que cresce.".into(),
            writes: "Grava em tabelas, por chave quando ela existe, com os dados e a posição na mesma transação.".into(),
            source_guarantee: "Em lote, cada carga lê a tabela como ela estava no começo. No contínuo, entram as linhas em \
                               que a coluna cresceu e as que chegaram atrasadas dentro da janela relida, cada uma uma vez. \
                               Uma exclusão, e uma mudança que não mexe na coluna, não aparecem. Uma linha com a coluna \
                               vazia só entra na primeira cópia. Uma linha com data no futuro entra quando a data chega, \
                               em UTC. Uma leitura parada no meio por mais de 24 horas pede uma \
                               carga nova."
                .into(),
            destination_guarantee: "Cada mudança entra exatamente uma vez, mesmo sem chave. Os dados chegam em entregas de \
                                    até 1 minuto, porque o BigQuery limita o número de cargas por dia. O BigQuery só \
                                    aceita uma transação por vez em cada tabela: dois pipelines na mesma tabela esperam \
                                    um pelo outro."
                .into(),
            object_name: "tabela".into(),
            object_name_plural: "tabelas".into(),
            fields: vec![
                Field::text("project", "Projeto").required().placeholder("empresa-analytics"),
                Field::text("dataset", "Conjunto de dados").required().placeholder("vendas"),
                Field { secret: true, ..Field::new("credentials", "Chave da conta de serviço", FieldKind::Multiline) }
                    .placeholder("{ \"type\": \"service_account\", ... }")
                    .help("O arquivo JSON inteiro. Vazio usa a identidade do ambiente. É o jeito mais seguro."),
                Field::text("endpoint", "Endereço alternativo")
                    .advanced()
                    .placeholder("https://bigquery.empresa.interna")
                    .help("Só para um serviço compatível. Sem chave no formulário, o Pipedeck não manda identidade para ele."),
            ],
            source_options: vec![
                Field::text("cursor", "Coluna que só cresce")
                    .placeholder("atualizado_em")
                    .help(
                        "Uma data ou um número que cresce em cada linha nova ou alterada. O contínuo precisa dela, e o \
                         lote não usa. Uma coluna DATETIME é lida em UTC: prefira TIMESTAMP.",
                    ),
                Field::number("window", "Janela relida, em minutos")
                    .default("10")
                    .help("Quanto a leitura volta para achar linhas atrasadas. Uma coluna de número não tem janela: uma linha que \
                           chega com um número menor que o último lido não entra."),
                Field::number("interval", "Intervalo, em segundos").default("300").help(
                    "De quanto em quanto tempo procurar linhas novas. Cada procura em uma tabela que mudou é uma consulta \
                     paga. Uma tabela particionada pela coluna custa muito menos.",
                ),
            ],
            destination_options: vec![
                Field::select("partition", "Separar tabelas novas por", &[("none", "Não separar"), ("day", "Dia de chegada")])
                    .default("none"),
            ],
            capabilities: Capabilities {
                cdc: false,
                continuous: true,
                batch: true,
                reads_deletes: false,
                writes_deletes: true,
                transactional: true,
                mirror_deletes: true,
                verify: true,
            },
            source_setup: "Dê à conta de serviço os papéis `BigQuery Data Viewer`, no conjunto de dados, e `BigQuery Job \
                           User`, no projeto."
                .into(),
            destination_setup: "Crie o conjunto de dados na região que você quer. Dê à conta de serviço os papéis `BigQuery \
                                Data Editor`, no conjunto de dados, e `BigQuery Job User`, no projeto. O projeto precisa de \
                                faturamento ativo.\n\nO Pipedeck guarda a posição em uma tabela `_pipedeck_commits_` por \
                                pipeline. Não apague essa tabela."
                .into(),
        }
    }

    fn validate(&self, role: Role, config: &Config) -> Vec<(String, String)> {
        let mut problems = pipedeck_core::driver::validate_fields(&self.spec(), role, config);
        if problems.is_empty()
            && let Err(e) = Client::open(config)
        {
            let field = if e.message.contains("conta de serviço") {
                "credentials"
            } else if e.message.contains("endereço") {
                "endpoint"
            } else {
                "dataset"
            };
            problems.push((field.into(), e.message));
        }
        problems
    }

    fn address_fields(&self) -> &'static [&'static str] {
        &["endpoint"]
    }

    fn place_fields(&self) -> &'static [&'static str] {
        &["endpoint", "project", "dataset"]
    }

    fn expiry(&self) -> Option<&'static str> {
        Some("Tire destas tabelas a validade das partições, se houver, ou desligue Refletir exclusões.")
    }

    fn object_id(&self, config: &Config, name: &str) -> String {
        let table = crate::names::TableRef::parse(name, config.get_or("project", ""), config.get_or("dataset", ""));
        table.map_or_else(|_| name.trim().to_owned(), |t| format!("{}.{}.{}", t.project, t.dataset, t.table))
    }

    async fn check(&self, role: Role, config: &Config, scope: &CheckScope) -> Vec<Check> {
        check::run(Client::open(config), role, scope).await
    }

    async fn discover(&self, config: &Config) -> Result<Vec<ObjectInfo>> {
        let client = &Client::open(config)?;
        let names = client.tables(OBJECTS).await?;
        let work = names.into_iter().filter(|n| !n.starts_with(RESERVED_PREFIX)).map(|name| describe(client, name));
        let found: Vec<_> = stream::iter(work).buffered(DESCRIBED).try_collect().await?;
        Ok(found.into_iter().flatten().collect())
    }

    async fn sample(&self, config: &Config, _options: &Config, stream: &str, limit: usize) -> Result<ChangeBatch> {
        let client = Client::open(config)?;
        let table = client.table(stream)?;
        let meta = client.demand(&table).await?;
        let columns = meta.columns()?;
        let page = if meta.is_plain() {
            client.head(&table, limit).await?
        } else {
            // Uma visão não tem linhas próprias, e só uma consulta as mostra.
            let what = format!("ler a tabela {table}");
            let sql = format!("SELECT * FROM {} LIMIT {limit}", table.sql());
            let done = client.run(&crate::conn::unique_job(), &sql, &[], limit, &what).await;
            done.map_err(|e| e.explain(&what))?.1
        };
        let stream: Arc<str> = stream.into();
        let (batch, refused) = types::decode(&columns, page.rows)?;
        if let (0, Some(first)) = (batch.num_rows(), refused.first()) {
            return Err(Error::data(format!("Nenhuma linha da amostra serve. {}", first.reason)));
        }
        Ok(ChangeBatch::inserts(Arc::clone(&stream), batch, stream))
    }

    async fn source(&self, config: &Config, plan: SourcePlan) -> Result<Box<dyn Source>> {
        Ok(Box::new(BigQuerySource::new(Client::open(config)?, plan)?))
    }

    async fn destination(&self, config: &Config, plan: DestinationPlan) -> Result<Box<dyn Destination>> {
        Ok(Box::new(BigQueryDestination::new(Client::open(config)?, plan)?))
    }

    async fn scan_keys(
        &self,
        config: &Config,
        _options: &Config,
        object: &str,
        keys: &[String],
        out: mpsc::Sender<RecordBatch>,
    ) -> Result<()> {
        scan(Arc::new(Client::open(config)?), object, keys, &out).await
    }
}

async fn describe(client: &Client, name: String) -> Result<Option<ObjectInfo>> {
    // Uma tabela pode sumir entre a lista e a leitura.
    let Some(table) = client.describe(&client.table(&name)?).await? else { return Ok(None) };
    let columns = table.columns()?;
    let mut info =
        ObjectInfo { name, columns: Vec::new(), keys: table.keys().to_vec(), rows: None, bytes: None, note: None };
    match types::schema(&columns) {
        Ok(schema) => info.columns = json::columns(&schema),
        Err(e) => info.note = Some(e.message),
    }
    if table.is_plain() {
        (info.rows, info.bytes) = (table.num_rows.parse().ok(), table.num_bytes.parse().ok());
        if info.keys.is_empty() && info.note.is_none() {
            info.note = Some("A tabela não declara uma chave. Escolha a chave no pipeline.".into());
        }
    } else {
        info.note = info.note.or_else(|| Some("Não é uma tabela comum. Cada leitura faz uma consulta paga.".into()));
    }
    Ok(Some(info))
}

pub async fn scan(client: Arc<Client>, object: &str, keys: &[String], out: &mpsc::Sender<RecordBatch>) -> Result<()> {
    let table = client.table(object)?;
    let meta = client.demand(&table).await?;
    meta.filtered(&table, None)?;
    let columns = meta.columns()?;
    let mut wanted = Vec::with_capacity(keys.len());
    for key in keys {
        let column = columns.iter().find(|c| c.name.eq_ignore_ascii_case(key)).ok_or_else(|| {
            Error::invalid(format!("A chave {key} não existe em {table}.")).with_fix("Confira a chave do pipeline.")
        })?;
        wanted.push(column.clone());
    }
    let what = format!("listar as chaves de {table}");
    let list: Vec<String> = wanted.iter().map(|c| ident(&c.name)).collect();
    let job = client.begin(&format!("SELECT {} FROM {}", list.join(", "), table.sql()), &[], &what).await?;
    let mut pages = client.pages(job, 0, KEYS, what.clone());
    while let Some(page) = pages.recv().await {
        let Page { rows, .. } = page.map_err(|e| e.explain(&what))?;
        let wanted = wanted.clone();
        let work = pipedeck_core::blocking("a leitura das chaves", move || types::decode(&wanted, rows));
        let (batch, refused) = work.await?;
        if let Some(first) = refused.first() {
            return Err(Error::data(format!("Uma chave de {table} não pôde ser lida. {}", first.reason)));
        }
        if batch.num_rows() > 0 && out.send(batch).await.is_err() {
            return Ok(());
        }
    }
    Ok(())
}
