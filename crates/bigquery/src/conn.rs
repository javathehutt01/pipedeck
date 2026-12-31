//! As chamadas ao BigQuery: identidade, prazos, repetição e jobs.
//!
//! Todo job tem um nome escolhido antes do pedido. Se a resposta se perde, o mesmo pedido encontra o job que já existe,
//! e nada roda duas vezes. Outra tentativa da mesma entrega usa outro nome: ela pode ter outras linhas.

use std::{
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use bytes::Bytes;
use gcp_auth::{CustomServiceAccount, TokenProvider};
use pipedeck_core::{Config, Error, ErrorKind, Result, Secret, net};
use reqwest::{
    Method, RequestBuilder, Url,
    dns::{Addrs, Name, Resolve, Resolving},
    header::HeaderMap,
    redirect::Policy,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::{
    sync::{OnceCell, mpsc},
    time::{Instant, sleep, timeout},
};

use crate::{
    names::TableRef,
    problem::{Failure, JobError, Refusal, silent},
    types::Column,
};

const GOOGLE: &str = "https://bigquery.googleapis.com";
const SCOPE: &str = "https://www.googleapis.com/auth/bigquery";
/// O prazo de um pedido, com o corpo da resposta.
const QUICK: Duration = Duration::from_secs(90);
/// O prazo para mandar o arquivo de uma carga.
const UPLOAD: Duration = Duration::from_secs(15 * 60);
/// O prazo de um job.
const JOB: Duration = Duration::from_secs(60 * 60);
const TRIES: u32 = 7;

enum Identity {
    /// Um simulador. Mandar para ele a identidade da máquina entregaria a credencial a um estranho.
    None,
    Account {
        key: Secret,
        /// O servidor que troca a chave por um token. Ele vem dentro da credencial, então alguém o digitou.
        server: String,
        checked: OnceCell<()>,
    },
    Machine,
    #[cfg(test)]
    Test(fn() -> Arc<dyn TokenProvider>),
}

/// Quem dá os tokens. A biblioteca guarda cada token até o prazo dele.
type Provider = OnceCell<Arc<dyn TokenProvider>>;

/// A identidade, com o token em uso.
struct Access {
    identity: Identity,
    now: Mutex<Arc<Provider>>,
}

impl Access {
    fn new(identity: Identity) -> Self {
        Self { identity, now: Mutex::default() }
    }

    fn provider(&self) -> Arc<Provider> {
        Arc::clone(&self.now.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Esquece o token que o Google recusou. Outro pedido pode ter esquecido o mesmo antes, e o novo fica.
    fn renew(&self, refused: &Arc<Provider>) {
        let mut now = self.now.lock().unwrap_or_else(PoisonError::into_inner);
        if Arc::ptr_eq(&now, refused) {
            *now = Arc::default();
        }
    }

    async fn open(&self) -> Result<Arc<dyn TokenProvider>> {
        match &self.identity {
            Identity::None => Err(Error::internal("não há identidade para este endereço")),
            Identity::Account { key, server, checked } => {
                // A biblioteca resolve o nome de novo e não deixa escolher o endereço. Um DNS que muda de resposta entre
                // as duas vezes passa por aqui, mas ainda precisa atender com um certificado válido para o nome.
                let check = checked.get_or_try_init(|| async { net::lookup(server, 443).await.map(|_| ()) });
                timeout(Duration::from_secs(10), check)
                    .await
                    .map_err(|_| Error::unavailable("O DNS não respondeu ao procurar o Google."))??;
                Ok(Arc::new(CustomServiceAccount::from_json(key.expose()).map_err(|_| bad_key())?))
            }
            Identity::Machine => gcp_auth::provider().await.map_err(|_| {
                Error::denied("Não há conta de serviço no formulário nem identidade no ambiente do Pipedeck.")
                    .with_fix("Cole a conta de serviço, ou dê uma identidade ao serviço onde o Pipedeck roda.")
            }),
            #[cfg(test)]
            Identity::Test(make) => Ok(make()),
        }
    }

    async fn token(&self, provider: &Provider) -> Result<Option<String>> {
        if matches!(self.identity, Identity::None) {
            return Ok(None);
        }
        let provider = provider.get_or_try_init(|| self.open()).await?;
        match timeout(Duration::from_secs(30), provider.token(&[SCOPE])).await {
            Ok(Ok(token)) => Ok(Some(token.as_str().to_owned())),
            // A biblioteca não separa uma recusa de uma queda. Na dúvida, vale tentar de novo.
            _ => Err(Error::unavailable("O Google não deu acesso à conta de serviço.")
                .with_fix("Confira se a conta existe e se a chave ainda vale. O Pipedeck tenta de novo sozinho.")),
        }
    }
}

/// Um job que alguém espera. Quem o larga antes do fim, por um cancelamento ou por falta de notícia, pede ao BigQuery
/// para parar: uma consulta que ninguém vai ler continua cobrada.
struct Watched {
    http: reqwest::Client,
    access: Arc<Access>,
    url: Url,
    pace: Duration,
    ended: bool,
}

impl Drop for Watched {
    fn drop(&mut self) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else { return };
        if self.ended {
            return;
        }
        let (http, access, url, pace) = (self.http.clone(), Arc::clone(&self.access), self.url.clone(), self.pace);
        // Em uma tarefa à parte, com prazo: a parada não espera por isto. Se o pedido falhar, o job termina sozinho.
        let work = async move {
            for wait in [0, 1, 3] {
                // O pedido que cria o job ainda pode estar a caminho.
                sleep(pace * wait).await;
                let mut request = http.post(url.clone());
                if let Ok(Some(token)) = access.token(&access.provider()).await {
                    request = request.bearer_auth(token);
                }
                if request.send().await.is_ok_and(|a| a.status().is_success()) {
                    return;
                }
            }
        };
        runtime.spawn(timeout(Duration::from_secs(20), work));
    }
}

/// Resolve um nome e recusa o que um conector não pode usar. A identidade da máquina tem outro cliente.
struct Names;

impl Resolve for Names {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            // A porta certa entra depois.
            let found = net::lookup(name.as_str(), 0).await?;
            Ok(Box::new(found.into_iter()) as Addrs)
        })
    }
}

/// O erro da biblioteca pode citar a chave. Ele não sai daqui.
fn bad_key() -> Error {
    Error::invalid("A conta de serviço não é válida.")
        .with_fix("Cole o arquivo JSON inteiro, do jeito que o Google Cloud entregou.")
}

/// O servidor do token que a credencial traz.
fn token_server(key: &str) -> Result<String> {
    #[derive(Deserialize)]
    struct Key {
        token_uri: String,
    }
    let Key { token_uri } = serde_json::from_str(key).map_err(|_| bad_key())?;
    let url = Url::parse(&token_uri).ok().filter(|u| u.scheme() == "https" && u.username().is_empty());
    let host = url.as_ref().and_then(Url::host_str).ok_or_else(bad_key)?;
    net::check_literal(host)?;
    Ok(host.to_owned())
}

pub struct Client {
    http: reqwest::Client,
    endpoint: Url,
    access: Arc<Access>,
    pub project: String,
    pub dataset: String,
    about: OnceCell<Dataset>,
    /// A primeira espera entre duas tentativas.
    pub pace: Duration,
}

/// O conjunto de dados como a API descreve. Um prazo vale para toda tabela nova dele.
#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Dataset {
    location: String,
    default_table_expiration_ms: Option<String>,
    default_partition_expiration_ms: Option<String>,
}

impl Dataset {
    /// Em quantos dias somem as tabelas novas ou, sem isso, as partições novas.
    pub fn expiry(&self) -> Option<(&'static str, u64)> {
        let days =
            |ms: &Option<String>| Some(ms.as_ref()?.parse::<u64>().ok()?.div_ceil(86_400_000)).filter(|d| *d > 0);
        let table = days(&self.default_table_expiration_ms).map(|d| ("tabela nova", d));
        table.or_else(|| days(&self.default_partition_expiration_ms).map(|d| ("partição nova", d)))
    }
}

/// Uma tabela como a API descreve.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Table {
    pub etag: String,
    #[serde(rename = "type")]
    pub kind: String,
    /// O esquema como veio, para acrescentar colunas sem mexer nas outras.
    pub schema: Value,
    pub num_rows: String,
    pub num_bytes: String,
    pub last_modified_time: String,
    pub streaming_buffer: Option<Value>,
    pub table_constraints: Constraints,
    /// Quando a tabela some sozinha.
    pub expiration_time: Option<String>,
    pub require_partition_filter: bool,
    pub time_partitioning: Option<Partitioning>,
    pub range_partitioning: Option<Partitioning>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Partitioning {
    /// Sem ela, a partição é o dia da chegada.
    field: Option<String>,
    /// Quanto tempo uma partição dura.
    expiration_ms: Option<String>,
    /// O jeito antigo de exigir o filtro.
    require_partition_filter: bool,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Constraints {
    primary_key: PrimaryKey,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct PrimaryKey {
    columns: Vec<String>,
}

impl Table {
    pub fn columns(&self) -> Result<Vec<Column>> {
        let Some(fields) = self.schema.get("fields") else { return Ok(Vec::new()) };
        Vec::deserialize(fields).map_err(|_| Error::internal("O BigQuery descreveu uma tabela de um jeito inesperado."))
    }
    pub fn keys(&self) -> &[String] {
        &self.table_constraints.primary_key.columns
    }
    /// O BigQuery recusa toda consulta sem um filtro pela partição. `cursor` é a coluna do filtro que a leitura tem.
    pub fn filtered(&self, name: &TableRef, cursor: Option<&str>) -> Result<()> {
        let parts = self.time_partitioning.as_ref().or(self.range_partitioning.as_ref());
        if !self.require_partition_filter && !parts.is_some_and(|p| p.require_partition_filter) {
            return Ok(());
        }
        let field = parts.and_then(|p| p.field.as_deref());
        if field.is_some() && field == cursor {
            return Ok(());
        }
        let column = field.map(|f| format!(" pela coluna {f}")).unwrap_or_default();
        Err(Error::invalid(format!(
            "A tabela {name} exige um filtro{column} em toda consulta, e o Pipedeck precisa ver a tabela inteira."
        ))
        .with_fix(format!("Execute:\nALTER TABLE {} SET OPTIONS (require_partition_filter = FALSE);", name.sql())))
    }
    /// O que some sozinho nesta tabela, com o comando que resolve. As linhas vão junto, e nenhuma entrega falha.
    pub fn expiry(&self, name: &TableRef) -> Option<(String, String)> {
        let fix = |option: &str| format!("Execute:\nALTER TABLE {} SET OPTIONS ({option} = NULL);", name.sql());
        let number = |ms: &Option<String>| ms.as_ref()?.parse::<i64>().ok().filter(|ms| *ms > 0);
        if let Some(at) = number(&self.expiration_time).and_then(chrono::DateTime::from_timestamp_millis) {
            let text = format!("A tabela {name} some em {}, com todas as linhas.", at.format("%d/%m/%Y"));
            return Some((text, fix("expiration_timestamp")));
        }
        let days = number(&self.time_partitioning.as_ref()?.expiration_ms)?.unsigned_abs().div_ceil(86_400_000);
        let text = format!(
            "Cada partição de {name} some {days} dia(s) depois da data dela, com as linhas. O destino fica com menos \
             linhas que a origem, sem nenhum erro."
        );
        Some((text, fix("partition_expiration_days")))
    }
    /// A coluna que separa as partições.
    pub fn partition(&self) -> Option<&str> {
        self.time_partitioning.as_ref().or(self.range_partitioning.as_ref())?.field.as_deref()
    }
    /// Uma tabela comum. Uma visão e uma tabela externa não têm linhas próprias.
    pub fn is_plain(&self) -> bool {
        matches!(self.kind.as_str(), "TABLE" | "")
    }
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct Job {
    status: Status,
    statistics: Statistics,
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct Status {
    state: String,
    error_result: Option<JobError>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct Statistics {
    load: LoadStatistics,
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct LoadStatistics {
    output_rows: Option<String>,
}

/// Uma página de linhas. Cada linha é a lista das células, na ordem das colunas.
#[derive(Default)]
pub struct Page {
    pub complete: bool,
    pub columns: Vec<Column>,
    pub rows: Vec<Vec<Value>>,
    pub total: u64,
    pub bytes: u64,
    token: Option<String>,
}

impl Page {
    fn read(body: &[u8]) -> Result<Self> {
        #[derive(Deserialize, Default)]
        #[serde(default, rename_all = "camelCase")]
        struct Raw {
            job_complete: Option<bool>,
            schema: Schema,
            rows: Vec<Row>,
            total_rows: Option<String>,
            page_token: Option<String>,
        }
        #[derive(Deserialize, Default)]
        #[serde(default)]
        struct Schema {
            fields: Vec<Column>,
        }
        #[derive(Deserialize)]
        struct Row {
            f: Vec<Cell>,
        }
        #[derive(Deserialize)]
        struct Cell {
            v: Value,
        }
        let raw: Raw = parse(body)?;
        Ok(Self {
            complete: raw.job_complete.unwrap_or(true),
            columns: raw.schema.fields,
            rows: raw.rows.into_iter().map(|r| r.f.into_iter().map(|c| c.v).collect()).collect(),
            total: raw.total_rows.and_then(|t| t.parse().ok()).unwrap_or(0),
            bytes: body.len() as u64,
            token: raw.page_token.filter(|t| !t.is_empty()),
        })
    }
}

fn parse<'a, T: Deserialize<'a>>(body: &'a [u8]) -> Result<T> {
    // O texto do erro pode citar uma linha.
    serde_json::from_slice(body).map_err(|_| Error::unavailable("O BigQuery mandou uma resposta que não deu para ler."))
}

async fn read_page(body: Bytes) -> Result<Page> {
    pipedeck_core::blocking("a leitura de uma página", move || Page::read(&body)).await
}

/// Um parâmetro de consulta. Um valor nunca entra no texto do SQL.
pub enum Param<'a> {
    Int(&'a str, i64),
    Text(&'a str, &'a str),
}

impl Param<'_> {
    fn json(&self) -> Value {
        let (name, kind, value) = match self {
            Self::Int(name, v) => (name, "INT64", v.to_string()),
            Self::Text(name, v) => (name, "STRING", (*v).to_owned()),
        };
        json!({"name": name, "parameterType": {"type": kind}, "parameterValue": {"value": value}})
    }
}

fn query_config(sql: &str, params: &[Param<'_>]) -> Value {
    let mut query = json!({"query": sql, "useLegacySql": false});
    if !params.is_empty() {
        query["parameterMode"] = "NAMED".into();
        query["queryParameters"] = params.iter().map(Param::json).collect();
    }
    json!({"query": query})
}

pub fn unique_job() -> String {
    format!("pipedeck_{}", uuid::Uuid::now_v7().simple())
}

/// As linhas que vão para uma tabela de apoio.
pub struct Upload {
    pub table: TableRef,
    pub schema: Value,
    /// JSON Lines em gzip.
    pub body: Bytes,
    pub rows: u64,
}

impl Client {
    pub fn open(config: &Config) -> Result<Self> {
        let endpoint = config.get("endpoint");
        let url = Url::parse(endpoint.unwrap_or(GOOGLE)).ok().filter(|u| {
            matches!(u.scheme(), "http" | "https") && u.has_host() && u.query().is_none() && u.username().is_empty()
        });
        let url = url.ok_or_else(|| {
            Error::invalid("O endereço alternativo não é válido.").with_fix("Use algo como https://servidor:9050.")
        })?;
        net::check_literal(url.host_str().unwrap_or(""))?;
        // Um endereço privado do próprio Google continua com a identidade da máquina.
        let own = url.scheme() == "https" && url.host_str().is_some_and(|h| h.ends_with(".googleapis.com"));
        let identity = match config.secret("credentials") {
            Some(key) => {
                let server = token_server(key.expose())?;
                CustomServiceAccount::from_json(key.expose()).map_err(|_| bad_key())?;
                Identity::Account { key: key.clone(), server, checked: OnceCell::new() }
            }
            None if !own => Identity::None,
            None => Identity::Machine,
        };
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .redirect(Policy::none())
            .dns_resolver(Names)
            .user_agent("pipedeck")
            .build()
            .map_err(|_| Error::internal("não foi possível preparar o cliente HTTP"))?;
        let dataset = config.require("dataset", "Conjunto de dados")?;
        // A mesma regra de nomes vale para os campos do conector.
        let place = TableRef::parse("t", config.require("project", "Projeto")?, dataset)
            .map_err(|_| Error::invalid("O projeto ou o conjunto de dados tem um nome que o BigQuery não aceita."))?;
        Ok(Self {
            http,
            endpoint: url,
            access: Arc::new(Access::new(identity)),
            project: place.project,
            dataset: place.dataset,
            about: OnceCell::new(),
            pace: Duration::from_secs(1),
        })
    }

    #[cfg(test)]
    pub fn impersonate(&mut self, make: fn() -> Arc<dyn TokenProvider>) {
        self.access = Arc::new(Access::new(Identity::Test(make)));
    }

    pub fn table(&self, name: &str) -> Result<TableRef> {
        TableRef::parse(name, &self.project, &self.dataset)
    }

    /// Só confere se a identidade consegue um token.
    pub async fn identify(&self) -> Result<()> {
        self.access.token(&self.access.provider()).await.map(|_| ())
    }

    /// Um endereço da API. Cada parte entra codificada.
    fn url(&self, upload: bool, project: &str, parts: &[&str]) -> Result<Url> {
        let mut url = self.endpoint.clone();
        {
            let mut path =
                url.path_segments_mut().map_err(|()| Error::invalid("O endereço alternativo não é válido."))?;
            path.pop_if_empty();
            if upload {
                path.push("upload");
            }
            path.extend(["bigquery", "v2", "projects", project]).extend(parts);
        }
        Ok(url)
    }

    async fn once(&self, what: &str, limit: Duration, request: RequestBuilder) -> Result<(HeaderMap, Bytes), Failure> {
        let work = async {
            let answer = request.send().await?;
            let (status, headers) = (answer.status(), answer.headers().clone());
            Ok::<_, reqwest::Error>((status, headers, answer.bytes().await?))
        };
        // O erro do cliente cita o endereço, e o da carga tem um código de acesso. Ele não sai daqui.
        let (status, headers, body) = match timeout(limit, work).await {
            Ok(Ok(done)) => done,
            Ok(Err(e)) => return Err(net::refusal(&e).unwrap_or_else(|| silent(what)).into()),
            Err(_) => return Err(silent(what).into()),
        };
        if status.is_success() {
            return Ok((headers, body));
        }
        Err(Failure::Refused(Refusal::read(status.as_u16(), &body)))
    }

    fn pause(&self, attempt: u32) -> Duration {
        (self.pace * 2_u32.saturating_pow(attempt - 1)).min(self.pace * 60)
    }

    /// Um pedido que pode ser repetido sem mudar o resultado.
    async fn call(
        &self,
        what: &str,
        build: impl Fn(&reqwest::Client) -> RequestBuilder,
    ) -> Result<(HeaderMap, Bytes), Failure> {
        let (mut attempt, mut renewed) = (1, false);
        loop {
            let provider = self.access.provider();
            let mut request = build(&self.http);
            if let Some(token) = self.access.token(&provider).await? {
                request = request.bearer_auth(token);
            }
            let failure = match self.once(what, QUICK, request).await {
                Ok(done) => return Ok(done),
                Err(failure) => failure,
            };
            // O Google às vezes recusa um token antes do prazo dele. Só um token novo separa isso de uma conta sem acesso.
            if !renewed && matches!(&failure, Failure::Refused(r) if r.status == 401) {
                self.access.renew(&provider);
                renewed = true;
                continue;
            }
            let again = match &failure {
                Failure::Refused(r) => r.passing(),
                Failure::Error(e) => e.kind == ErrorKind::Unavailable,
            };
            if !again {
                return Err(failure);
            }
            if attempt >= TRIES {
                // Quem chama não pode confundir um pedido sem resposta com um job que falhou.
                return Err(silent(what).into());
            }
            sleep(self.pause(attempt)).await;
            attempt += 1;
        }
    }

    /// A região do conjunto de dados. Todo job precisa dela.
    pub async fn location(&self) -> Result<&str> {
        self.about().await.map(|d| d.location.as_str())
    }

    pub async fn about(&self) -> Result<&Dataset> {
        let found = self.about.get_or_try_init(|| async {
            let what = format!("abrir o conjunto de dados {}", self.dataset);
            let url = self.url(false, &self.project, &["datasets", &self.dataset])?;
            let (_, body) = self.call(&what, |http| http.get(url.clone())).await.map_err(|e| match e {
                Failure::Refused(r) if r.missing() => {
                    Error::not_found(format!("O conjunto de dados {} não existe em {}.", self.dataset, self.project))
                        .with_fix("Crie o conjunto de dados no BigQuery, ou corrija o nome no conector.")
                }
                e => e.explain(&what),
            })?;
            parse::<Dataset>(&body)
        });
        found.await
    }

    fn table_url(&self, table: &TableRef) -> Result<Url> {
        self.url(false, &table.project, &["datasets", &table.dataset, "tables", &table.table])
    }

    /// `None`: o BigQuery respondeu que ela não existe.
    pub async fn describe(&self, table: &TableRef) -> Result<Option<Table>> {
        let what = format!("ler a estrutura de {table}");
        let url = self.table_url(table)?;
        match self.call(&what, |http| http.get(url.clone())).await {
            Ok((_, body)) => parse(&body).map(Some),
            Err(Failure::Refused(r)) if r.missing() => Ok(None),
            Err(e) => Err(e.explain(&what)),
        }
    }

    pub async fn demand(&self, table: &TableRef) -> Result<Table> {
        self.describe(table).await?.ok_or_else(|| {
            Error::not_found(format!("A tabela {table} não existe em {}.", table.project))
                .with_fix("Confira o nome da tabela e o conjunto de dados.")
        })
    }

    /// Cria uma tabela. Se outro já criou, não faz nada.
    pub async fn create(&self, table: &TableRef, mut body: Value) -> Result<()> {
        let what = format!("criar a tabela {table}");
        body["tableReference"] = table.reference();
        let url = self.url(false, &table.project, &["datasets", &table.dataset, "tables"])?;
        match self.call(&what, |http| http.post(url.clone()).json(&body)).await {
            Ok(_) => Ok(()),
            Err(Failure::Refused(r)) if r.duplicate() => Ok(()),
            Err(e) => Err(e.explain(&what)),
        }
    }

    /// Troca o esquema, se a tabela ainda é a que foi lida. `false`: ela mudou.
    pub async fn widen(&self, table: &TableRef, etag: &str, schema: &Value) -> Result<bool> {
        let what = format!("acrescentar colunas em {table}");
        let url = self.table_url(table)?;
        let body = json!({"schema": schema});
        match self.call(&what, |http| http.patch(url.clone()).header("If-Match", etag).json(&body)).await {
            Ok(_) => Ok(true),
            Err(Failure::Refused(r)) if r.status == 412 => Ok(false),
            Err(e) => Err(e.explain(&what)),
        }
    }

    /// Tira o prazo de uma tabela. O conjunto de dados pode dar um a toda tabela nova.
    pub async fn keep(&self, table: &TableRef) -> Result<()> {
        let what = format!("tirar o prazo da tabela {table}");
        let url = self.table_url(table)?;
        let body = json!({"expirationTime": null});
        let done = self.call(&what, |http| http.patch(url.clone()).json(&body)).await;
        done.map(|_| ()).map_err(|e| e.explain(&what))
    }

    /// Apaga uma tabela nossa. Ela também tem um prazo para sumir, então uma falha aqui não é um problema.
    pub async fn discard(&self, table: &TableRef) {
        let Ok(url) = self.table_url(table) else { return };
        if let Err(Failure::Error(e)) = self.call("apagar uma tabela de apoio", |http| http.delete(url.clone())).await {
            tracing::debug!(table = %table, error = %e, "a tabela de apoio fica até o prazo dela");
        }
    }

    /// Os nomes das tabelas de um conjunto de dados, com o tipo de cada uma.
    pub async fn tables(&self, limit: usize) -> Result<Vec<String>> {
        #[derive(Deserialize, Default)]
        #[serde(default, rename_all = "camelCase")]
        struct List {
            tables: Vec<Item>,
            next_page_token: Option<String>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Item {
            table_reference: Reference,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Reference {
            table_id: String,
        }
        const WHAT: &str = "listar as tabelas";
        let mut names = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut url = self.url(false, &self.project, &["datasets", &self.dataset, "tables"])?;
            url.query_pairs_mut().append_pair("maxResults", "1000");
            if let Some(token) = &token {
                url.query_pairs_mut().append_pair("pageToken", token);
            }
            let (_, body) = self.call(WHAT, |http| http.get(url.clone())).await.map_err(|e| e.explain(WHAT))?;
            let list: List = parse(&body)?;
            names.extend(list.tables.into_iter().map(|t| t.table_reference.table_id));
            token = list.next_page_token.filter(|t| !t.is_empty());
            if token.is_none() || names.len() >= limit {
                names.truncate(limit);
                return Ok(names);
            }
        }
    }

    /// As primeiras linhas de uma tabela, sem consulta e sem custo.
    pub async fn head(&self, table: &TableRef, rows: usize) -> Result<Page> {
        let what = format!("ler a tabela {table}");
        let mut url = self.table_url(table)?;
        if let Ok(mut path) = url.path_segments_mut() {
            path.push("data");
        }
        url.query_pairs_mut()
            .append_pair("maxResults", &rows.to_string())
            .append_pair("formatOptions.useInt64Timestamp", "true");
        let (_, body) = self.call(&what, |http| http.get(url.clone())).await.map_err(|e| e.explain(&what))?;
        read_page(body).await
    }

    // -------------------------------------------------------------- jobs

    async fn reference(&self, id: &str) -> Result<Value> {
        Ok(json!({"projectId": self.project, "jobId": id, "location": self.location().await?}))
    }

    async fn insert(&self, id: &str, configuration: &Value, what: &str) -> Result<(), Failure> {
        let url = self.url(false, &self.project, &["jobs"])?;
        let body = json!({"jobReference": self.reference(id).await?, "configuration": configuration});
        match self.call(what, |http| http.post(url.clone()).json(&body)).await {
            // O pedido anterior chegou, e a resposta dele se perdeu.
            Err(Failure::Refused(r)) if r.duplicate() => Ok(()),
            done => done.map(|_| ()),
        }
    }

    async fn job(&self, id: &str, what: &str) -> Result<Job, Failure> {
        let mut url = self.url(false, &self.project, &["jobs", id])?;
        let place = self.location().await?;
        url.query_pairs_mut().append_pair("location", place);
        let (_, body) = self.call(what, |http| http.get(url.clone())).await?;
        Ok(parse(&body)?)
    }

    /// Comece antes de criar o job: um cancelamento pode chegar com o pedido a caminho.
    async fn watch(&self, id: &str) -> Result<Watched> {
        let mut url = self.url(false, &self.project, &["jobs", id, "cancel"])?;
        let place = self.location().await?;
        url.query_pairs_mut().append_pair("location", place);
        let (http, access) = (self.http.clone(), Arc::clone(&self.access));
        Ok(Watched { http, access, url, pace: self.pace, ended: false })
    }

    /// Uma página do resultado de um job. Espera até 10 s pelo fim dele.
    async fn results(&self, id: &str, from: &[(&str, &str)], what: &str) -> Result<Page, Failure> {
        let mut url = self.url(false, &self.project, &["queries", id])?;
        let place = self.location().await?;
        url.query_pairs_mut()
            .append_pair("location", place)
            .append_pair("timeoutMs", "10000")
            .append_pair("formatOptions.useInt64Timestamp", "true")
            .extend_pairs(from);
        let (_, body) = self.call(what, |http| http.get(url.clone())).await?;
        Ok(read_page(body).await?)
    }

    /// Espera o fim de uma consulta e devolve a primeira página, a partir da linha `start`.
    async fn finished(&self, id: &str, start: u64, max: usize, what: &str) -> Result<Page, Failure> {
        let deadline = Instant::now() + JOB;
        let (start, max) = (start.to_string(), max.to_string());
        loop {
            match self.results(id, &[("startIndex", &start), ("maxResults", &max)], what).await {
                Ok(page) if page.complete => return Ok(page),
                Ok(_) => {}
                Err(failure) => {
                    // A falha pode ser do pedido ou do job. Só o job diz se ele acabou.
                    let error = self.job(id, what).await?.status.error_result;
                    return Err(error.map_or(failure, |e| Failure::Refused(e.into())));
                }
            }
            if Instant::now() >= deadline {
                return Err(silent(what).into());
            }
        }
    }

    /// Roda uma consulta ou um script até o fim. `name` identifica o trabalho: com o mesmo nome, uma repetição acha o
    /// job que já rodou. Uma falha passageira ganha um job novo, porque o que falhou não volta.
    pub async fn run(
        &self,
        name: &str,
        sql: &str,
        params: &[Param<'_>],
        max: usize,
        what: &str,
    ) -> Result<(String, Page), Failure> {
        let configuration = query_config(sql, params);
        let mut attempt = 1;
        loop {
            let id = format!("{name}_{attempt}");
            let mut job = self.watch(&id).await?;
            let done = async {
                self.insert(&id, &configuration, what).await?;
                self.finished(&id, 0, max, what).await
            };
            let done = done.await;
            job.ended = !matches!(done, Err(Failure::Error(_)));
            match done {
                Ok(page) => return Ok((id, page)),
                Err(Failure::Refused(r)) if attempt < TRIES && (r.passing() || r.conflict()) => {
                    // O BigQuery leva alguns segundos para soltar a tabela depois de um conflito.
                    let factor = if r.conflict() { 5 } else { 1 };
                    sleep(self.pause(attempt) * factor).await;
                    attempt += 1;
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Só começa uma consulta de leitura, e devolve o nome do job.
    pub async fn begin(&self, sql: &str, params: &[Param<'_>], what: &str) -> Result<String> {
        let (id, _) = self.run(&unique_job(), sql, params, 0, what).await.map_err(|e| e.explain(what))?;
        Ok(id)
    }

    /// Confere uma consulta sem rodar. É de graça.
    pub async fn rehearse(&self, sql: &str, what: &str) -> Result<()> {
        let mut configuration = query_config(sql, &[]);
        configuration["dryRun"] = true.into();
        self.insert(&unique_job(), &configuration, what).await.map_err(|e| e.explain(what))
    }

    /// As páginas do resultado de uma consulta, a partir de uma linha. Uma página fica pronta enquanto a anterior é usada.
    /// Largar o canal para a leitura.
    pub fn pages(
        self: &Arc<Self>,
        id: String,
        start: u64,
        max: usize,
        what: String,
    ) -> mpsc::Receiver<Result<Page, Failure>> {
        let (out, pages) = mpsc::channel(1);
        let client = Arc::clone(self);
        tokio::spawn(async move {
            // Uma consulta pode levar uma hora, e ninguém mais espera por ela depois de um cancelamento.
            let first = tokio::select! {
                () = out.closed() => return,
                first = client.finished(&id, start, max, &what) => first,
            };
            let mut next = first;
            loop {
                let token = next.as_mut().ok().and_then(|p| p.token.take());
                if out.send(next).await.is_err() {
                    return;
                }
                let Some(token) = token else { return };
                next = client.results(&id, &[("pageToken", &token), ("maxResults", &max.to_string())], &what).await;
            }
        });
        pages
    }

    /// Leva linhas a uma tabela de apoio vazia, com um job de carga.
    pub async fn load(&self, name: &str, upload: &Upload, what: &str) -> Result<()> {
        let mut attempt = 1;
        loop {
            let id = format!("{name}_{attempt}");
            let mut job = self.watch(&id).await?;
            let done = self.load_once(&id, upload, what).await;
            job.ended = !matches!(done, Err(Failure::Error(_)));
            match done {
                Ok(()) => return Ok(()),
                Err(Failure::Refused(r)) if attempt < TRIES && r.passing() => {
                    sleep(self.pause(attempt)).await;
                    attempt += 1;
                }
                Err(e) => return Err(e.explain(what)),
            }
        }
    }

    async fn load_once(&self, id: &str, upload: &Upload, what: &str) -> Result<(), Failure> {
        let mut attempt = 1;
        while !self.send_file(id, upload, what).await? {
            if attempt >= TRIES {
                return Err(silent(what).into());
            }
            sleep(self.pause(attempt)).await;
            attempt += 1;
        }
        let deadline = Instant::now() + JOB;
        let mut pause = self.pace / 4;
        loop {
            let job = self.job(id, what).await?;
            if let Some(e) = job.status.error_result {
                return Err(Failure::Refused(e.into()));
            }
            if job.status.state == "DONE" {
                let rows = job.statistics.load.output_rows.and_then(|r| r.parse().ok());
                if rows != Some(upload.rows) {
                    return Err(Error::internal("O BigQuery carregou um número de linhas diferente do enviado.").into());
                }
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(silent(what).into());
            }
            sleep(pause).await;
            pause = (pause * 2).min(self.pace * 4);
        }
    }

    /// Manda o arquivo. `false`: não deu para saber se chegou, e o job não existe.
    async fn send_file(&self, id: &str, upload: &Upload, what: &str) -> Result<bool, Failure> {
        let mut url = self.url(true, &self.project, &["jobs"])?;
        url.query_pairs_mut().append_pair("uploadType", "resumable");
        let load = json!({
            "destinationTable": upload.table.reference(),
            "schema": upload.schema,
            "sourceFormat": "NEWLINE_DELIMITED_JSON",
            "createDisposition": "CREATE_NEVER",
            // Se a carga já entrou por outro caminho, ela falha em vez de repetir as linhas.
            "writeDisposition": "WRITE_EMPTY",
        });
        let body = json!({"jobReference": self.reference(id).await?, "configuration": {"load": load}});
        let start = |http: &reqwest::Client| {
            http.post(url.clone())
                .header("X-Upload-Content-Type", "application/octet-stream")
                .header("X-Upload-Content-Length", upload.body.len())
                .json(&body)
        };
        let headers = match self.call(what, start).await {
            Ok((headers, _)) => headers,
            Err(Failure::Refused(r)) if r.duplicate() => return Ok(true),
            Err(e) => return Err(e),
        };
        let session = headers.get("location").and_then(|l| l.to_str().ok()).and_then(|l| Url::parse(l).ok());
        let session = session.ok_or_else(|| Error::unavailable("O BigQuery não disse para onde mandar o arquivo."))?;
        // Quem responde é o endereço digitado, e ele escolhe este outro.
        net::check_literal(session.host_str().unwrap_or(""))?;
        // O próprio endereço da sessão já dá acesso. O token não vai junto.
        let request = self.http.request(Method::PUT, session).body(upload.body.clone());
        match self.once(what, UPLOAD, request).await {
            Ok(_) => Ok(true),
            Err(Failure::Refused(r)) if r.duplicate() => Ok(true),
            // 404 e 410 dizem que o endereço de envio venceu, e outro resolve.
            Err(Failure::Refused(r)) if !r.passing() && !matches!(r.status, 404 | 410) => Err(Failure::Refused(r)),
            // O arquivo pode ter chegado inteiro. O job responde.
            Err(_) => match self.job(id, what).await {
                Ok(_) => Ok(true),
                Err(Failure::Refused(r)) if r.missing() => Ok(false),
                Err(e) => Err(e),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(endpoint: &str) -> Config {
        Config::from_values([("project", "p"), ("dataset", "d"), ("endpoint", endpoint)])
    }

    #[test]
    fn credencial_ruim_nao_aparece_no_erro() {
        let error = Client::open(&config("").with_secret("credentials", "{s3nh4")).err().expect("não é JSON");
        assert!(!format!("{error:?}").contains("s3nh4"));
    }

    #[tokio::test]
    async fn endereco_alternativo_sem_credencial_nao_recebe_a_identidade_da_maquina() {
        let client = Client::open(&config("http://127.0.0.1:1")).expect("abre");
        assert_eq!(client.access.token(&client.access.provider()).await.expect("sem token"), None);
        let private = Client::open(&config("https://bigquery-x.p.googleapis.com")).expect("abre");
        assert!(matches!(private.access.identity, Identity::Machine));
        assert!(Client::open(&config("ftp://x")).is_err());
        assert!(Client::open(&config("https://user@x")).is_err());
    }

    #[test]
    fn servidor_de_metadados_nao_serve_de_endereco() {
        let refused = |config: &Config| {
            let error = Client::open(config).map(|_| ()).expect_err("recusa");
            assert!(error.message.contains("não pode usá-la"), "{error:?}");
        };
        for host in ["169.254.169.254", "0xa9fea9fe", "[::ffff:169.254.169.254]"] {
            refused(&config(&format!("http://{host}")));
            let key = json!({"token_uri": format!("https://{host}/token")}).to_string();
            refused(&config("").with_secret("credentials", &key));
        }
        assert_eq!(
            token_server(r#"{"token_uri":"https://oauth2.googleapis.com/token"}"#).ok().as_deref(),
            Some("oauth2.googleapis.com")
        );
        assert!(token_server(r#"{"token_uri":"http://oauth2.googleapis.com/token"}"#).is_err());
    }

    /// Um DNS que leva qualquer nome ao servidor de metadados.
    struct Poisoned;
    impl Resolve for Poisoned {
        fn resolve(&self, _: Name) -> Resolving {
            Names.resolve("169.254.169.254".parse().expect("nome"))
        }
    }

    #[tokio::test]
    async fn nome_que_leva_ao_servidor_de_metadados_para_na_hora() {
        let mut client = Client::open(&config("http://bigquery.interno")).expect("um nome só mostra ao resolver");
        client.http = reqwest::Client::builder().dns_resolver(Poisoned).build().expect("cliente");
        let error = client.location().await.expect_err("recusa");
        assert!(error.kind == ErrorKind::Invalid && error.message.contains("não pode usá-la"), "{error:?}");
    }
}
