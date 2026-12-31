//! Log, métricas, saúde e rastros.
//!
//! # Métricas
//!
//! `/metrics` fica na porta de `PIPEDECK_METRICS_LISTEN`, no servidor e no worker. `pipeline` é o apelido do pipeline.
//!
//! Do banco de estado, em cada réplica do servidor, relidas a cada 15 s. Um pipeline apagado some delas:
//!
//! | Nome | Tipo | O que é |
//! |---|---|---|
//! | `pipedeck_pipeline_phase{pipeline, phase}` | gauge | 1 na situação atual |
//! | `pipedeck_pipeline_records_total{pipeline, outcome}` | counter | `read`, `delivered`, `filtered`, `duplicated`, `rejected`, desde o início |
//! | `pipedeck_pipeline_lag_seconds{pipeline}` | gauge | idade da mudança mais antiga que não chegou |
//! | `pipedeck_dead_letters{pipeline}` | gauge | registros à espera de uma decisão |
//! | `pipedeck_load_ended_timestamp_seconds{pipeline}` | gauge | fim da última carga |
//! | `pipedeck_next_run_timestamp_seconds{pipeline}` | gauge | próximo horário |
//! | `pipedeck_workers{state}` | gauge | workers `online`, `draining` e `lost` |
//! | `pipedeck_state_up` | gauge | 1 quando a última leitura do banco de estado deu certo |
//!
//! De cada processo:
//!
//! | Nome | Tipo | O que é |
//! |---|---|---|
//! | `pipedeck_build_info{version}` | gauge | sempre 1 |
//! | `pipedeck_http_request_seconds{method, route, status}` | histogram | pedidos à API |
//! | `pipedeck_worker_pipelines` | gauge | pipelines neste worker |
//! | `pipedeck_worker_capacity` | gauge | pipelines que cabem neste worker |
//! | `pipedeck_lease_age_seconds` | gauge | tempo desde a última renovação das posses |
//! | `pipedeck_leases_lost_total` | counter | pipelines que este worker perdeu para outro |
//! | `pipedeck_loads_total{pipeline, state}` | counter | cargas que terminaram, `done` ou `failed` |
//! | `pipedeck_pipeline_failures_total{pipeline, kind}` | counter | falhas, passageiras ou não |
//! | `pipedeck_log_lines_dropped_total` | counter | linhas que não couberam no log da tela |
//!
//! As métricas do motor aparecem na mesma porta. A lista delas está no crate `engine`.

use std::{
    collections::{HashMap, HashSet},
    fmt::Write as _,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{
        Arc, Mutex, OnceLock, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use axum::{Router, extract::State, http::Method, http::StatusCode, response::IntoResponse, routing::get};
use chrono::Utc;
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::WithExportConfig as _;
use opentelemetry_sdk::{
    Resource,
    error::{OTelSdkError, OTelSdkResult},
    trace::{SdkTracerProvider, SpanData, SpanExporter},
};
use pipedeck_core::{
    Error, Result,
    model::{Level, WorkerState},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::{mpsc, watch},
};
use tokio_util::sync::CancellationToken;
use tracing::{Subscriber, field::Visit};
use tracing_subscriber::{
    EnvFilter, Layer,
    filter::{LevelFilter, Targets},
    layer::{Context, SubscriberExt},
    registry::LookupSpan,
    util::SubscriberInitExt,
};

use crate::{
    App, VERSION,
    db::{Get, db_error, word},
    store::{history, history::NewLog, pipelines, workers},
};

// ---------------------------------------------------------------- saúde

/// A renovação das posses parada por este tempo não volta sozinha. O orquestrador deve reiniciar o processo.
const STUCK: Duration = Duration::from_secs(60);

#[derive(Default)]
pub struct Health {
    /// A última renovação das posses do worker. Vazio: este processo não executa pipelines.
    beat: OnceLock<watch::Receiver<Instant>>,
    /// Este processo tem a API, e por isso mostra também o que está no banco.
    pub(crate) serves_state: AtomicBool,
    /// As métricas que vêm do banco, já em texto.
    state: Mutex<String>,
    /// Os apelidos dos pipelines que existem. Vazio: o banco ainda não respondeu.
    slugs: Mutex<Option<HashSet<String>>>,
}

impl Health {
    pub fn watch(&self, beat: watch::Receiver<Instant>) {
        let _ = self.beat.set(beat);
    }

    fn silence(&self) -> Option<Duration> {
        self.beat.get().map(|b| b.borrow().elapsed())
    }
}

/// O processo está vivo. Um banco fora do ar não derruba esta rota: reiniciar não resolveria.
pub async fn healthz(State(app): State<Arc<App>>) -> impl IntoResponse {
    match app.health.silence() {
        Some(silence) if silence > STUCK + app.options.timings.lease => {
            (StatusCode::SERVICE_UNAVAILABLE, "a renovação das posses parou\n")
        }
        _ => (StatusCode::OK, "ok\n"),
    }
}

/// O processo pode receber trabalho: o banco responde, as posses estão em dia e ninguém pediu para parar.
pub async fn readyz(State(app): State<Arc<App>>) -> impl IntoResponse {
    if app.stopping.is_cancelled() {
        return (StatusCode::SERVICE_UNAVAILABLE, "o processo está parando\n");
    }
    if app.health.silence().is_some_and(|s| s > app.options.timings.lease) {
        return (StatusCode::SERVICE_UNAVAILABLE, "o worker não consegue renovar as posses\n");
    }
    match tokio::time::timeout(Duration::from_secs(2), app.db.ping()).await {
        Ok(Ok(())) => (StatusCode::OK, "ok\n"),
        _ => (StatusCode::SERVICE_UNAVAILABLE, "o banco de estado não responde\n"),
    }
}

/// A porta de métricas e saúde.
pub fn router(app: &Arc<App>) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(async |State(app): State<Arc<App>>| metrics_text(&app)))
        .with_state(app.clone())
}

/// Pergunta ao processo desta máquina se ele está vivo, para `pipedeck healthcheck`. A porta de métricas vem primeiro,
/// porque o worker só tem ela.
pub async fn probe(listen: SocketAddr, metrics_listen: Option<SocketAddr>) -> Result<()> {
    let mut address = metrics_listen.unwrap_or(listen);
    if address.ip().is_unspecified() {
        address.set_ip(if address.is_ipv4() { Ipv4Addr::LOCALHOST.into() } else { Ipv6Addr::LOCALHOST.into() });
    }
    let ask = async {
        let mut stream = TcpStream::connect(address).await?;
        stream.write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await?;
        let mut answer = Vec::new();
        stream.take(4096).read_to_end(&mut answer).await?;
        std::io::Result::Ok(String::from_utf8_lossy(&answer).into_owned())
    };
    let answer = tokio::time::timeout(Duration::from_secs(4), ask)
        .await
        .map_err(|_| Error::unavailable(format!("{address} não respondeu a tempo.")))?
        .map_err(|e| Error::unavailable(format!("{address} não responde: {e}.")))?;
    match answer.split_whitespace().nth(1) {
        Some("200") => Ok(()),
        _ => {
            let why = answer.lines().last().unwrap_or_default();
            Err(Error::unavailable(format!("{address} respondeu que não está bem: {why}")))
        }
    }
}

// ---------------------------------------------------------------- métricas

fn recorder() -> Option<&'static PrometheusHandle> {
    static RECORDER: OnceLock<Option<PrometheusHandle>> = OnceLock::new();
    let install = || {
        // Do pedido mais rápido da tela até uma prévia de uma origem lenta.
        let buckets = [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0];
        let handle = PrometheusBuilder::new().set_buckets(&buckets).ok()?.install_recorder();
        handle.inspect_err(|e| tracing::error!(error = %e, "as métricas não funcionam neste processo")).ok()
    };
    RECORDER.get_or_init(install).as_ref()
}

pub fn request_done(method: &Method, route: &str, status: u16, seconds: f64) {
    // Um método inventado por quem chama não pode criar uma série nova.
    let method = match *method {
        Method::GET => "GET",
        Method::POST => "POST",
        Method::PUT => "PUT",
        Method::DELETE => "DELETE",
        _ => "outro",
    };
    metrics::histogram!("pipedeck_http_request_seconds",
        "method" => method, "route" => route.to_owned(), "status" => status.to_string())
    .record(seconds);
}

pub fn metrics_text(app: &App) -> String {
    let mut out = recorder().map(PrometheusHandle::render).unwrap_or_default();
    if let Some(slugs) = &*app.health.slugs.lock().unwrap_or_else(PoisonError::into_inner) {
        out = without_deleted(&out, slugs);
    }
    let _ = writeln!(out, "# TYPE pipedeck_build_info gauge\npipedeck_build_info{{version=\"{VERSION}\"}} 1");
    if let Some(silence) = app.health.silence() {
        let _ = writeln!(
            out,
            "# TYPE pipedeck_lease_age_seconds gauge\npipedeck_lease_age_seconds {:.3}",
            silence.as_secs_f64()
        );
    }
    out.push_str(&app.health.state.lock().unwrap_or_else(PoisonError::into_inner));
    out
}

/// Tira as séries de pipelines que não existem mais. O registro de métricas não esquece uma série, e a de um pipeline
/// apagado ficaria no painel até o processo reiniciar.
fn without_deleted(text: &str, slugs: &HashSet<String>) -> String {
    let exists = |line: &&str| {
        let slug = line.split_once("pipeline=\"").and_then(|(_, rest)| rest.split('"').next());
        line.starts_with('#') || slug.is_none_or(|slug| slugs.contains(slug))
    };
    text.split_inclusive('\n').filter(exists).collect()
}

async fn read_slugs(app: &App) -> Result<HashSet<String>> {
    let rows = sqlx::query("SELECT slug FROM pipelines").fetch_all(app.db.read()).await.map_err(db_error)?;
    rows.iter().map(|r| r.text("slug")).collect()
}

/// Uma métrica em texto. O apelido de um pipeline só tem letras, números e hífen, e por isso não precisa de escape.
struct Family {
    head: String,
    lines: String,
}

impl Family {
    fn new(name: &str, kind: &str) -> Self {
        Self { head: format!("# TYPE {name} {kind}\n"), lines: String::new() }
    }
    fn add(&mut self, name: &str, labels: &str, value: impl std::fmt::Display) {
        let _ = writeln!(self.lines, "{name}{{{labels}}} {value}");
    }
}

async fn state_metrics(app: &App) -> Result<String> {
    let mut families: Vec<(&str, Family)> = [
        ("pipedeck_pipeline_phase", "gauge"),
        ("pipedeck_pipeline_records_total", "counter"),
        ("pipedeck_pipeline_lag_seconds", "gauge"),
        ("pipedeck_dead_letters", "gauge"),
        ("pipedeck_load_ended_timestamp_seconds", "gauge"),
        ("pipedeck_next_run_timestamp_seconds", "gauge"),
        ("pipedeck_workers", "gauge"),
    ]
    .map(|(name, kind)| (name, Family::new(name, kind)))
    .into();
    let mut add = |name: &str, labels: String, value: f64| {
        if let Some((_, family)) = families.iter_mut().find(|(n, _)| *n == name) {
            family.add(name, &labels, value);
        }
    };
    for row in pipelines::list(&app.db).await? {
        let (p, s) = (&row.pipeline, &row.pipeline.status);
        let slug = format!("pipeline=\"{}\"", p.slug);
        add("pipedeck_pipeline_phase", format!("{slug},phase=\"{}\"", word(&s.phase)), 1.0);
        let t = &s.totals;
        for (outcome, n) in [
            ("read", t.read),
            ("delivered", t.delivered),
            ("filtered", t.filtered),
            ("duplicated", t.duplicated),
            ("rejected", t.rejected),
        ] {
            add("pipedeck_pipeline_records_total", format!("{slug},outcome=\"{outcome}\""), n as f64);
        }
        if let Some(seconds) = s.lag.seconds.filter(|_| row.owned) {
            add("pipedeck_pipeline_lag_seconds", slug.clone(), seconds);
        }
        add("pipedeck_dead_letters", slug.clone(), s.dead_letters as f64);
        if let Some(at) = s.load.as_ref().and_then(|l| l.ended_at) {
            add("pipedeck_load_ended_timestamp_seconds", slug.clone(), at.timestamp() as f64);
        }
        if let Some(at) = s.next_run {
            add("pipedeck_next_run_timestamp_seconds", slug, at.timestamp() as f64);
        }
    }
    let list = workers::list(&app.db).await?;
    for state in [WorkerState::Online, WorkerState::Draining, WorkerState::Lost] {
        let count = list.iter().filter(|w| w.state == state).count();
        add("pipedeck_workers", format!("state=\"{}\"", word(&state)), count as f64);
    }
    Ok(families.into_iter().filter(|(_, f)| !f.lines.is_empty()).map(|(_, f)| f.head + &f.lines).collect())
}

/// O que a observabilidade faz por trás: relê as métricas do banco, limpa as do processo e grava o log dos pipelines.
pub async fn upkeep(app: &App, stop: CancellationToken) {
    let _ = recorder();
    let lines = LOG.get().and_then(|log| log.lines.lock().unwrap_or_else(PoisonError::into_inner).take());
    tokio::join!(gauges(app, &stop), save_lines(app, lines, &stop));
}

async fn gauges(app: &App, stop: &CancellationToken) {
    let mut tick = tokio::time::interval(Duration::from_secs(15));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            _ = tick.tick() => {}
        }
        refresh(app).await;
    }
}

/// Relê do banco o que `/metrics` mostra.
pub async fn refresh(app: &App) {
    if let Some(handle) = recorder() {
        handle.run_upkeep();
    }
    // Sem ler, vale a lista anterior: um banco fora do ar não apaga pipelines.
    if let Ok(Ok(slugs)) = tokio::time::timeout(Duration::from_secs(10), read_slugs(app)).await {
        *app.health.slugs.lock().unwrap_or_else(PoisonError::into_inner) = Some(slugs);
    }
    // Um worker sozinho não repete o que o servidor já mostra.
    if !app.health.serves_state.load(Ordering::Relaxed) {
        return;
    }
    let read = tokio::time::timeout(Duration::from_secs(10), state_metrics(app)).await;
    let text = match read {
        Ok(Ok(text)) => format!("{text}# TYPE pipedeck_state_up gauge\npipedeck_state_up 1\n"),
        // Sem ler, nada de valor velho: um alerta sobre dado parado é pior que nenhum.
        Ok(Err(_)) | Err(_) => "# TYPE pipedeck_state_up gauge\npipedeck_state_up 0\n".to_owned(),
    };
    *app.health.state.lock().unwrap_or_else(PoisonError::into_inner) = text;
}

// ---------------------------------------------------------------- log

/// Como o processo escreve o log e os rastros.
#[derive(Debug, Clone, Default)]
pub struct LogOptions {
    /// Um filtro do `tracing`, como `info` ou `pipedeck_engine=debug`.
    pub filter: Option<String>,
    /// Um objeto JSON por linha.
    pub json: bool,
    /// O nome deste processo nos rastros.
    pub service: String,
}

struct PipelineLog {
    lines: Mutex<Option<mpsc::Receiver<NewLog>>>,
}

static LOG: OnceLock<PipelineLog> = OnceLock::new();

/// Envia os últimos rastros quando o processo termina.
#[must_use]
pub struct Tracing(Option<SdkTracerProvider>);

impl Drop for Tracing {
    fn drop(&mut self) {
        if let Some(provider) = self.0.take() {
            let _ = provider.shutdown_with_timeout(Duration::from_secs(3));
        }
    }
}

/// Liga o log e, quando `OTEL_EXPORTER_OTLP_ENDPOINT` tem valor, os rastros. Chame uma vez, dentro do runtime.
pub fn init(options: &LogOptions) -> Result<Tracing> {
    let filter =
        options.filter.as_deref().filter(|f| !f.trim().is_empty()).unwrap_or("info,datafusion=warn,rustls=warn");
    let filter = EnvFilter::try_new(filter).map_err(|_| {
        Error::invalid("RUST_LOG não vale.").with_fix("Use info, debug ou um filtro como pipedeck=debug.")
    })?;
    let output = if options.json {
        tracing_subscriber::fmt::layer().json().flatten_event(true).with_writer(std::io::stderr).boxed()
    } else {
        tracing_subscriber::fmt::layer().with_target(false).with_writer(std::io::stderr).boxed()
    };
    let (sender, lines) = mpsc::channel(2048);
    let _ = LOG.set(PipelineLog { lines: Mutex::new(Some(lines)) });
    let provider = traces(&options.service)?;
    // O span de um pipeline dura dias. Só entram no rastro os trabalhos com começo e fim, e quem decide é o motor.
    let spans = Targets::new().with_target("pipedeck", LevelFilter::INFO);
    let otel =
        provider.as_ref().map(|p| tracing_opentelemetry::layer().with_tracer(p.tracer("pipedeck")).with_filter(spans));
    tracing_subscriber::registry()
        .with(output.with_filter(filter))
        .with(
            PipelineLayer { sender, seen: Mutex::default() }
                .with_filter(Targets::new().with_target("pipedeck", LevelFilter::INFO)),
        )
        .with(otel)
        .try_init()
        .map_err(|e| Error::internal(format!("O log não pôde começar: {e}.")))?;
    std::panic::set_hook(Box::new(panicked));
    Ok(Tracing(provider))
}

/// O texto de um pânico pode citar o valor de um registro, e o gancho do Rust escreve esse texto no log. O lugar basta
/// para achar o defeito.
fn panicked(info: &std::panic::PanicHookInfo<'_>) {
    let (file, line) = info.location().map_or(("", 0), |l| (l.file(), l.line()));
    tracing::error!(file, line, "um defeito interrompeu uma tarefa");
}

fn traces(service: &str) -> Result<Option<SdkTracerProvider>> {
    let set = |name: &str| std::env::var(name).is_ok_and(|v| !v.trim().is_empty());
    if !set("OTEL_EXPORTER_OTLP_ENDPOINT") && !set("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") {
        return Ok(None);
    }
    let exporter =
        opentelemetry_otlp::SpanExporter::builder().with_http().with_timeout(Duration::from_secs(10)).build().map_err(
            |e| {
                Error::invalid(format!("Os rastros não puderam começar: {e}."))
                    .with_fix("Confira OTEL_EXPORTER_OTLP_ENDPOINT, como http://localhost:4318.")
            },
        )?;
    let exporter = OnRuntime { inner: Arc::new(exporter), runtime: tokio::runtime::Handle::current() };
    // As variáveis OTEL_SERVICE_NAME e OTEL_RESOURCE_ATTRIBUTES valem mais que o nome padrão.
    let mut resource = Resource::builder();
    if !set("OTEL_SERVICE_NAME") {
        resource = resource.with_service_name(service.to_owned());
    }
    let resource = resource.with_attribute(opentelemetry::KeyValue::new("service.version", VERSION)).build();
    Ok(Some(SdkTracerProvider::builder().with_batch_exporter(exporter).with_resource(resource).build()))
}

/// O SDK envia os rastros de uma thread sem runtime, e o cliente HTTP precisa de um.
struct OnRuntime {
    inner: Arc<opentelemetry_otlp::SpanExporter>,
    runtime: tokio::runtime::Handle,
}

impl std::fmt::Debug for OnRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OnRuntime")
    }
}

impl SpanExporter for OnRuntime {
    async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
        let inner = self.inner.clone();
        let sent = self.runtime.spawn(async move { inner.export(batch).await });
        sent.await.unwrap_or_else(|e| Err(OTelSdkError::InternalFailure(e.to_string())))
    }

    fn set_resource(&mut self, resource: &Resource) {
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.set_resource(resource);
        }
    }
}

/// O id do pipeline de um span, para os eventos dentro dele.
struct PipelineId(String);

/// Copia para o banco o que o Pipedeck diz sobre cada pipeline. A tela mostra em Log.
struct PipelineLayer {
    sender: mpsc::Sender<NewLog>,
    seen: Mutex<HashMap<String, (Instant, u32)>>,
}

/// Linhas de um pipeline a cada [`WINDOW`]. Um laço de erro não pode encher o banco.
const BURST: u32 = 60;
const WINDOW: Duration = Duration::from_secs(10);

#[derive(Default)]
struct Fields {
    pipeline: Option<String>,
    message: String,
    rest: String,
}

impl Visit for Fields {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.record_debug(field, &format_args!("{value}"));
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        let _ = match field.name() {
            "pipeline_id" => {
                self.pipeline = Some(format!("{value:?}"));
                Ok(())
            }
            "message" => write!(self.message, "{value:?}"),
            "error" => write!(self.rest, ": {value:?}"),
            name => write!(self.rest, " ({name}={value:?})"),
        };
    }
}

impl<S: Subscriber + for<'a> LookupSpan<'a>> Layer<S> for PipelineLayer {
    fn on_new_span(&self, attributes: &tracing::span::Attributes<'_>, id: &tracing::span::Id, context: Context<'_, S>) {
        let mut fields = Fields::default();
        attributes.record(&mut fields);
        if let (Some(pipeline), Some(span)) = (fields.pipeline, context.span(id)) {
            span.extensions_mut().insert(PipelineId(pipeline));
        }
    }

    fn on_event(&self, event: &tracing::Event<'_>, context: Context<'_, S>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        let pipeline = fields.pipeline.or_else(|| {
            context.event_scope(event)?.find_map(|s| s.extensions().get::<PipelineId>().map(|p| p.0.clone()))
        });
        let Some(pipeline) = pipeline else { return };
        let level = match *event.metadata().level() {
            tracing::Level::ERROR => Level::Error,
            tracing::Level::WARN => Level::Warning,
            _ => Level::Info,
        };
        {
            let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
            let now = Instant::now();
            if seen.len() > 1_000 {
                seen.retain(|_, (since, _)| now - *since < WINDOW);
            }
            let (since, count) = seen.entry(pipeline.clone()).or_insert((now, 0));
            if now - *since >= WINDOW {
                (*since, *count) = (now, 0);
            }
            *count += 1;
            if *count > BURST {
                metrics::counter!("pipedeck_log_lines_dropped_total").increment(1);
                return;
            }
        }
        let message: String = (fields.message + &fields.rest).chars().take(2_000).collect();
        if self.sender.try_send(NewLog { pipeline, at: Utc::now(), level, message }).is_err() {
            metrics::counter!("pipedeck_log_lines_dropped_total").increment(1);
        }
    }
}

async fn save_lines(app: &App, lines: Option<mpsc::Receiver<NewLog>>, stop: &CancellationToken) {
    let Some(mut lines) = lines else { return };
    let mut batch = Vec::new();
    loop {
        tokio::select! {
            // O que já está na fila ainda é gravado: são as linhas do encerramento.
            () = stop.cancelled() => lines.close(),
            n = lines.recv_many(&mut batch, 256) => if n == 0 { return },
        }
        if batch.is_empty() {
            while let Ok(line) = lines.try_recv() {
                batch.push(line);
            }
            if batch.is_empty() {
                return;
            }
        }
        if let Err(e) = history::add_logs(&app.db, &batch).await {
            // Esta linha não tem pipeline, e por isso não volta para esta fila.
            tracing::warn!(target: "log", error = %e, "não foi possível gravar o log dos pipelines");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        batch.clear();
        if !stop.is_cancelled() {
            // Junta as próximas linhas em uma gravação só.
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }
}
