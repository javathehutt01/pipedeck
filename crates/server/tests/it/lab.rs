//! A bancada: um servidor em memória, conectores em memória e um motor pequeno que falha quando o teste pede.

use std::{
    collections::{BTreeMap, VecDeque},
    net::SocketAddr,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use axum::{
    Router,
    body::Body,
    extract::ConnectInfo,
    http::{Method, Request, StatusCode, header},
};
use pipedeck_core::{
    ChangeBatch, Commit, Config, Error, Position, Result, Secret,
    api::{Leftover, Me, PipelineAction, SaveConnector},
    catalog::{DriverSpec, Field},
    driver::{CheckScope, Destination, DestinationPlan, Driver, PipelineKey, Source, SourcePlan},
    model::{
        AccessRole, Check, ObjectInfo, Phase, Pipeline, PipelineSpec, Role, StreamSpec, SyncMode, SyncSpec, Totals,
    },
    state::DeadLetterChanges,
};
use pipedeck_engine::{RunEnd, RunReport, RunRequest, testkit::Memory};
use pipedeck_server::{App, Drivers, Mode, Options, api, options::Timings, run::Engine};
use serde_json::{Value, json};
use tokio::sync::{Notify, watch};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

pub const PASSWORD: &str = "cavalo-bateria-grampo";

/// O que o motor de teste faz ao chegar em uma linha.
pub enum Fault {
    Fail(Error),
    Panic,
    /// Prende a thread do motor até o teste avisar. É o worker que congela.
    Freeze(Arc<Notify>),
}

/// Copia uma tabela, uma linha por entrega, e grava cada entrega no estado de verdade.
#[derive(Clone, Default)]
pub struct Script {
    pub faults: Arc<Mutex<VecDeque<(usize, Fault)>>>,
    pub pace: Arc<AtomicU64>,
    /// Cada execução, como `(epoch, carga, do zero)`.
    pub runs: Arc<Mutex<Vec<(i64, i64, bool)>>>,
    /// O nome no destino do primeiro objeto, em cada execução.
    pub targets: Arc<Mutex<Vec<String>>>,
    /// Cada linha gravada, como `(epoch, carga, número da linha)`.
    pub written: Arc<Mutex<Vec<(i64, i64, usize)>>>,
    /// O que o estado respondeu a quem gravou.
    pub refused: Arc<Mutex<Vec<Error>>>,
    pub limits: Arc<Mutex<Vec<u64>>>,
}

impl Script {
    pub fn fault(&self, row: usize, fault: Fault) {
        self.faults.lock().unwrap().push_back((row, fault));
    }
    pub fn pace(&self, ms: u64) {
        self.pace.store(ms, Ordering::Relaxed);
    }
    pub fn runs(&self) -> Vec<(i64, i64, bool)> {
        self.runs.lock().unwrap().clone()
    }
    pub fn written(&self) -> Vec<(i64, i64, usize)> {
        self.written.lock().unwrap().clone()
    }

    fn due(&self, row: usize) -> Option<Fault> {
        let mut faults = self.faults.lock().unwrap();
        let hit = faults.front().is_some_and(|(at, _)| *at == row);
        if hit { faults.pop_front().map(|(_, f)| f) } else { None }
    }

    async fn run(self, r: RunRequest, report: watch::Sender<RunReport>, cancel: CancellationToken) -> Result<RunEnd> {
        self.runs.lock().unwrap().push((r.epoch, r.load, r.fresh));
        self.targets.lock().unwrap().push(r.spec.streams[0].target.clone());
        let stream = r.spec.streams[0].source.clone();
        let rows = r.source.sample(&r.source_config, &Default::default(), &stream, 10_000).await?.len();
        let saved = r.state.load_commit(&r.pipeline.id).await?;
        let mut seq = saved.as_ref().map_or(0, |c| c.seq);
        let mut totals = saved.as_ref().map(|c| c.totals).unwrap_or_default();
        let mut at: usize = match saved {
            Some(c) if !r.fresh => c.position.decode()?,
            _ => 0,
        };
        let send = |phase: Phase, totals: Totals| {
            report.send_modify(|r| {
                r.phase = phase;
                r.totals = totals;
            });
        };
        send(Phase::Copying, totals);
        while at < rows {
            if cancel.is_cancelled() {
                return Ok(RunEnd::Cancelled);
            }
            match self.due(at) {
                None => {}
                Some(Fault::Fail(e)) => return Err(e),
                Some(Fault::Panic) => panic!("defeito de teste"),
                Some(Fault::Freeze(wake)) => wake.notified().await,
            }
            let pace = self.pace.load(Ordering::Relaxed);
            if pace > 0 {
                tokio::time::sleep(Duration::from_millis(pace)).await;
            }
            at += 1;
            seq += 1;
            totals.read += 1;
            totals.delivered += 1;
            let commit = Commit {
                epoch: r.epoch,
                seq,
                position: Position::encode(&at)?,
                totals,
                load: r.load,
                at: chrono::Utc::now(),
            };
            if let Err(e) = r.state.save_commit(&r.pipeline.id, &commit, &DeadLetterChanges::default()).await {
                self.refused.lock().unwrap().push(e.clone());
                return Err(e);
            }
            self.written.lock().unwrap().push((r.epoch, r.load, at));
            send(Phase::Copying, totals);
        }
        if r.spec.sync.mode == SyncMode::Batch {
            return Ok(RunEnd::Finished { sweep: None });
        }
        send(Phase::Running, totals);
        let mut limits = r.limits.clone();
        loop {
            self.limits.lock().unwrap().push(limits.borrow_and_update().read_bytes_per_second);
            tokio::select! {
                () = cancel.cancelled() => return Ok(RunEnd::Cancelled),
                _ = limits.changed() => {}
            }
        }
    }

    pub fn engine(&self) -> Engine {
        let script = self.clone();
        Engine {
            run: Arc::new(move |request, report, cancel| Box::pin(script.clone().run(request, report, cancel))),
            verify: Arc::new(|request, _| {
                Box::pin(async move {
                    Ok(request
                        .spec
                        .streams
                        .iter()
                        .map(|s| pipedeck_core::model::StreamVerification {
                            stream: s.source.clone(),
                            missing: 1,
                            missing_keys: vec!["chave-secreta-7".into()],
                            ..Default::default()
                        })
                        .collect())
                })
            }),
        }
    }
}

/// Prazos curtos: um teste de troca de dono não pode levar 15 s.
pub fn quick() -> Timings {
    Timings {
        lease: Duration::from_millis(1500),
        renew: Duration::from_millis(150),
        poll: Duration::from_millis(40),
        sample: Duration::from_millis(200),
        backoff: Duration::from_millis(40),
        backoff_max: Duration::from_millis(400),
        drain: Duration::from_secs(3),
    }
}

pub struct Lab {
    pub app: Arc<App>,
    pub router: Router,
    pub source: Memory,
    pub destination: Memory,
    /// A origem não responde à limpeza.
    pub down: Arc<AtomicBool>,
    pub script: Script,
    pub url: String,
    pub dir: Arc<tempfile::TempDir>,
}

/// Um banco vazio: um arquivo novo ou um esquema novo no Postgres de `PIPEDECK_TEST_STATE`.
pub async fn fresh_database(dir: &std::path::Path) -> String {
    let Ok(server) = std::env::var("PIPEDECK_TEST_STATE") else {
        return format!("sqlite:{}", dir.join("state.db").display());
    };
    sqlx::any::install_default_drivers();
    let name = format!("t_{}", uuid::Uuid::new_v4().simple());
    let mut admin = <sqlx::AnyConnection as sqlx::Connection>::connect(&server).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {name}"))).execute(&mut admin).await.unwrap();
    let mut url = url::Url::parse(&server).unwrap();
    url.query_pairs_mut().append_pair("options[search_path]", &name);
    url.to_string()
}

pub fn options(url: &str, dir: PathBuf) -> Options {
    Options {
        database_url: Some(Secret::new(url)),
        data_dir: dir,
        listen: "127.0.0.1:0".parse().unwrap(),
        metrics_listen: None,
        master_key: None,
        accept_master_key: None,
        trusted_proxies: Vec::new(),
        admin_login: None,
        admin_password: None,
        worker_capacity: 8,
        worker_name: "teste".into(),
        timings: quick(),
    }
}

impl Lab {
    pub async fn new() -> Self {
        Self::with(|_| {}).await
    }

    /// Com o motor de verdade no lugar do de teste.
    pub async fn real() -> Self {
        let mut lab = Self::new().await;
        lab.app = lab.sibling("motor").await;
        let app = Arc::get_mut(&mut lab.app).expect("ninguém mais tem este App");
        app.engine = pipedeck_server::run::engine();
        lab.router = api::router(&lab.app);
        lab
    }

    pub async fn with(change: impl FnOnce(&mut Options)) -> Self {
        let dir = Arc::new(tempfile::tempdir().unwrap());
        let url = fresh_database(dir.path()).await;
        let (source, destination, script) = (Memory::new("memory"), Memory::new("other"), Script::default());
        source.create_table("orders", Memory::schema(&[("id", "int"), ("status", "text")]), &["id"]);
        source.insert("orders", (0..5).map(|n| json!({"id": n, "status": "pago"})));
        let mut options = options(&url, dir.path().to_owned());
        change(&mut options);
        let down = Arc::new(AtomicBool::new(false));
        let app = App::open(options, drivers(&source, &destination, &down), script.engine()).await.unwrap();
        Self { router: api::router(&app), app, source, down, destination, script, url, dir }
    }

    /// Outro processo com o mesmo banco. No SQLite só cabe um, e por isso o teste divide o `App`.
    pub async fn sibling(&self, name: &str) -> Arc<App> {
        let mut options = options(&self.url, self.dir.path().to_owned());
        options.worker_name = name.into();
        if !self.app.db.is_postgres() {
            return Arc::new(App {
                vault: pipedeck_server::vault::Vault::open(None, &options.data_dir).unwrap(),
                mask_key: self.app.mask_key.clone(),
                passwords: pipedeck_server::access::Passwords::new().unwrap(),
                limiter: Default::default(),
                hub: Default::default(),
                slow: Arc::new(tokio::sync::Semaphore::new(8)),
                health: Default::default(),
                stopping: CancellationToken::new(),
                db: self.app.db.clone(),
                drivers: self.app.drivers.clone(),
                engine: self.app.engine.clone(),
                options,
            });
        }
        App::open(options, self.app.drivers.clone(), self.script.engine()).await.unwrap()
    }

    /// Sobe um processo. `stop` encerra e espera.
    pub fn serve(&self, app: &Arc<App>, mode: Mode) -> Process {
        let stop = CancellationToken::new();
        let (app, token) = (app.clone(), stop.clone());
        Process { stop, task: tokio::spawn(async move { pipedeck_server::serve(&app, mode, token).await }) }
    }

    /// Um pedido como quem está na mesma máquina.
    pub async fn call(&self, who: &str, method: Method, path: &str, body: Option<Value>) -> Answer {
        self.ask(who, method, path, body, "127.0.0.1", &[]).await
    }

    pub async fn ask(
        &self,
        who: &str,
        method: Method,
        path: &str,
        body: Option<Value>,
        from: &str,
        headers: &[(&str, &str)],
    ) -> Answer {
        let mut request = Request::builder()
            .method(method)
            .uri(if path.starts_with('/') && !path.starts_with("/api") && !path.starts_with("/metrics") {
                format!("/api/v1{path}")
            } else {
                path.to_owned()
            })
            .header(header::HOST, "localhost:8090")
            .header("x-pipedeck", "1")
            .header(header::CONTENT_TYPE, "application/json");
        if who.starts_with("pdk_") {
            request = request.header(header::AUTHORIZATION, format!("Bearer {who}"));
        } else if !who.is_empty() {
            request = request.header(header::COOKIE, who);
        }
        for (name, value) in headers {
            request
                .headers_mut()
                .unwrap()
                .insert(header::HeaderName::from_bytes(name.as_bytes()).unwrap(), value.parse().unwrap());
        }
        let body = body.map_or_else(Body::empty, |b| Body::from(b.to_string()));
        let mut request = request.body(body).unwrap();
        request.extensions_mut().insert(ConnectInfo(SocketAddr::new(from.parse().unwrap(), 50_000)));
        let response = self.router.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let cookie = response
            .headers()
            .get(header::SET_COOKIE)
            .map(|v| v.to_str().unwrap().split(';').next().unwrap().to_owned())
            .unwrap_or_default();
        let headers = response.headers().clone();
        let bytes = axum::body::to_bytes(response.into_body(), 8 << 20).await.unwrap();
        let text = String::from_utf8_lossy(&bytes).into_owned();
        Answer { status, cookie, headers, json: serde_json::from_str(&text).unwrap_or(Value::Null), text }
    }

    /// Cria a primeira conta e devolve o cookie dela.
    pub async fn admin(&self) -> String {
        let code = self.app.vault.setup_code();
        let body = json!({"name": "Ana", "login": "ana", "password": PASSWORD, "code": code});
        let answer = self.call("", Method::POST, "/setup", Some(body)).await;
        assert_eq!(answer.status, StatusCode::OK, "{}", answer.text);
        answer.cookie
    }

    /// Cria uma conta com este perfil e entra com ela.
    pub async fn person(&self, admin: &str, login: &str, role: AccessRole) -> String {
        let body = json!({"name": login, "login": login, "password": PASSWORD, "role": role});
        let made = self.call(admin, Method::POST, "/users", Some(body)).await;
        assert_eq!(made.status, StatusCode::CREATED, "{}", made.text);
        let entered = self.call("", Method::POST, "/login", Some(json!({"login": login, "password": PASSWORD}))).await;
        assert_eq!(entered.status, StatusCode::OK, "{}", entered.text);
        let _: Me = serde_json::from_value(entered.json).unwrap();
        entered.cookie
    }

    pub async fn connector(&self, who: &str, name: &str, kind: &str, role: Role) -> String {
        let body = SaveConnector {
            name: name.into(),
            description: String::new(),
            kind: kind.into(),
            role,
            config: BTreeMap::from([("address".into(), format!("{name}.interno"))]),
            secrets: BTreeMap::from([("password".into(), "senha-do-banco-9".into())]),
            same_place: None,
        };
        let made = self.call(who, Method::POST, "/connectors", Some(serde_json::to_value(body).unwrap())).await;
        assert_eq!(made.status, StatusCode::CREATED, "{}", made.text);
        made.json["id"].as_str().unwrap().to_owned()
    }

    /// Entrada, saída e um pipeline parado.
    pub async fn pipeline(&self, who: &str, mode: SyncMode) -> Pipeline {
        let source = self.connector(who, "Loja", "memory", Role::Source).await;
        let destination = self.connector(who, "Painel", "other", Role::Destination).await;
        self.create(who, spec("Pedidos", &source, &destination, mode)).await
    }

    pub async fn create(&self, who: &str, spec: PipelineSpec) -> Pipeline {
        let made = self.call(who, Method::POST, "/pipelines", Some(json!({"spec": spec}))).await;
        assert_eq!(made.status, StatusCode::CREATED, "{}", made.text);
        serde_json::from_value(made.json).unwrap()
    }

    pub async fn act(&self, who: &str, id: &str, action: PipelineAction) -> Answer {
        let action = serde_json::to_value(action).unwrap();
        self.call(who, Method::POST, &format!("/pipelines/{id}/{}", action.as_str().unwrap()), None).await
    }

    pub async fn get(&self, who: &str, id: &str) -> Pipeline {
        let answer = self.call(who, Method::GET, &format!("/pipelines/{id}"), None).await;
        serde_json::from_value(answer.json).unwrap_or_else(|e| panic!("{e}: {}", answer.text))
    }

    /// Espera o pipeline chegar a uma condição.
    pub async fn until(&self, who: &str, id: &str, what: &str, is: impl Fn(&Pipeline) -> bool) -> Pipeline {
        let until = Instant::now() + Duration::from_secs(20);
        loop {
            let p = self.get(who, id).await;
            if is(&p) {
                return p;
            }
            assert!(Instant::now() < until, "esperava {what}; veio {:?}, {:?}", p.want, p.status);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// A memória, com uma origem que pode não responder na hora da limpeza.
pub struct Origin {
    pub memory: Memory,
    pub down: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl Driver for Origin {
    fn spec(&self) -> DriverSpec {
        let mut spec = self.memory.spec();
        spec.fields.extend([
            Field::text("database", "Banco").default("main"),
            Field::text("tls", "TLS"),
            Field::text("schema", "Esquema").default("public"),
        ]);
        spec
    }
    fn address_fields(&self) -> &'static [&'static str] {
        &["address", "tls"]
    }
    fn place_fields(&self) -> &'static [&'static str] {
        &["address", "database"]
    }
    fn expiry(&self) -> Option<&'static str> {
        self.memory.expiry()
    }
    fn object_id(&self, config: &Config, name: &str) -> String {
        if name.contains('.') { name.into() } else { format!("{}.{name}", config.get_or("schema", "public")) }
    }
    /// Um nome com barra é uma pasta, e quem lê uma pasta lê as de dentro.
    fn contains(&self, outer: &str, inner: &str) -> bool {
        inner == outer || inner.strip_prefix(outer).is_some_and(|rest| rest.starts_with('/'))
    }
    async fn check(&self, role: Role, config: &Config, scope: &CheckScope) -> Vec<Check> {
        self.memory.check(role, config, scope).await
    }
    async fn discover(&self, config: &Config) -> Result<Vec<ObjectInfo>> {
        self.memory.discover(config).await
    }
    async fn sample(&self, config: &Config, options: &Config, stream: &str, limit: usize) -> Result<ChangeBatch> {
        self.memory.sample(config, options, stream, limit).await
    }
    async fn source(&self, config: &Config, plan: SourcePlan) -> Result<Box<dyn Source>> {
        self.memory.source(config, plan).await
    }
    async fn destination(&self, config: &Config, plan: DestinationPlan) -> Result<Box<dyn Destination>> {
        self.memory.destination(config, plan).await
    }
    async fn scan_keys(
        &self,
        config: &Config,
        options: &Config,
        object: &str,
        keys: &[String],
        out: tokio::sync::mpsc::Sender<arrow::array::RecordBatch>,
    ) -> Result<()> {
        self.memory.scan_keys(config, options, object, keys, out).await
    }
    async fn teardown(&self, config: &Config, pipeline: &PipelineKey) -> Result<()> {
        if self.down.load(Ordering::Relaxed) {
            return Err(Error::unavailable("A origem não respondeu."));
        }
        self.memory.teardown(config, pipeline).await
    }
    fn leftovers(&self, config: &Config, pipeline: &PipelineKey) -> Vec<Leftover> {
        assert!(config.secrets.is_empty(), "leftovers não precisa de segredo");
        vec![Leftover {
            what: "Marca".into(),
            name: pipeline.slug.clone(),
            command: format!("APAGUE {}", pipeline.slug),
        }]
    }
}

fn drivers(source: &Memory, destination: &Memory, down: &Arc<AtomicBool>) -> Drivers {
    Drivers::default().with(Origin { memory: source.clone(), down: down.clone() }).with(destination.clone())
}

pub fn spec(name: &str, source: &str, destination: &str, mode: SyncMode) -> PipelineSpec {
    PipelineSpec {
        name: name.into(),
        description: String::new(),
        source_id: source.into(),
        destination_id: destination.into(),
        streams: vec![StreamSpec { source: "orders".into(), target: "orders".into(), keys: vec!["id".into()] }],
        steps: Vec::new(),
        sync: SyncSpec { mode, ..SyncSpec::default() },
        source_options: BTreeMap::new(),
        destination_options: BTreeMap::new(),
        limits: Default::default(),
        verify_every_hours: 0,
    }
}

pub struct Answer {
    pub status: StatusCode,
    pub cookie: String,
    pub headers: axum::http::HeaderMap,
    pub json: Value,
    pub text: String,
}

pub struct Process {
    pub stop: CancellationToken,
    pub task: tokio::task::JoinHandle<Result<()>>,
}

impl Process {
    pub async fn stop(self) {
        self.stop.cancel();
        self.task.await.unwrap().unwrap();
    }
}

/// Espera qualquer condição.
pub async fn eventually(what: &str, mut is: impl AsyncFnMut() -> bool) {
    let until = Instant::now() + Duration::from_secs(20);
    while !is().await {
        assert!(Instant::now() < until, "esperava {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
