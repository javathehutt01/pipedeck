//! Muitos pipelines em um processo só: quanto custa ficar parado e quanto custa um movimento pequeno.
//!
//! É uma medida, e não um teste: ela não falha por ser lenta, porque a máquina de quem roda muda o resultado. Rode com
//! `cargo test -p pipedeck-server --test it -- --ignored --nocapture muitos_pipelines`.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use axum::http::Method;
use futures::StreamExt;
use pipedeck_core::{
    ChangeBatch, Config, Result,
    catalog::DriverSpec,
    driver::{CheckScope, Destination, DestinationPlan, Driver, Source, SourcePlan},
    model::{Check, ObjectInfo, Role, SyncMode},
};
use pipedeck_engine::testkit::Memory;
use pipedeck_server::{Drivers, Mode, api};
use serde_json::json;
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

use crate::lab::{Lab, spec};

const PIPELINES: usize = 200;
const IDLE: Duration = Duration::from_secs(20);
const MOVING: Duration = Duration::from_secs(15);

/// Uma origem separada por pipeline. Com uma só, cada mudança acordaria todos.
struct Farm {
    all: Vec<Memory>,
}

impl Farm {
    fn of(&self, config: &Config) -> &Memory {
        let address = config.get_or("address", "");
        &self.all[address.chars().filter(char::is_ascii_digit).collect::<String>().parse::<usize>().unwrap()]
    }
}

#[async_trait::async_trait]
impl Driver for Farm {
    fn spec(&self) -> DriverSpec {
        self.all[0].spec()
    }
    fn address_fields(&self) -> &'static [&'static str] {
        self.all[0].address_fields()
    }
    async fn check(&self, role: Role, config: &Config, scope: &CheckScope) -> Vec<Check> {
        self.of(config).check(role, config, scope).await
    }
    async fn discover(&self, config: &Config) -> Result<Vec<ObjectInfo>> {
        self.of(config).discover(config).await
    }
    async fn sample(&self, config: &Config, options: &Config, stream: &str, limit: usize) -> Result<ChangeBatch> {
        self.of(config).sample(config, options, stream, limit).await
    }
    async fn source(&self, config: &Config, plan: SourcePlan) -> Result<Box<dyn Source>> {
        self.of(config).source(config, plan).await
    }
    async fn destination(&self, config: &Config, plan: DestinationPlan) -> Result<Box<dyn Destination>> {
        self.of(config).destination(config, plan).await
    }
    async fn scan_keys(
        &self,
        config: &Config,
        options: &Config,
        object: &str,
        keys: &[String],
        out: tokio::sync::mpsc::Sender<arrow::array::RecordBatch>,
    ) -> Result<()> {
        self.of(config).scan_keys(config, options, object, keys, out).await
    }
}

/// Conta os comandos que chegam ao banco de estado, pelo começo do texto deles.
#[derive(Clone, Default)]
struct Statements(Arc<Mutex<BTreeMap<String, u64>>>);

struct Text(String);

impl Visit for Text {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "summary" {
            self.0 = format!("{value:?}").trim_matches('"').to_owned();
        }
    }
}

impl<S: tracing::Subscriber> Layer<S> for Statements {
    fn enabled(&self, metadata: &tracing::Metadata<'_>, _: Context<'_, S>) -> bool {
        metadata.target() == "sqlx::query"
    }
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        let mut text = Text(String::new());
        event.record(&mut text);
        *self.0.lock().unwrap().entry(text.0).or_default() += 1;
    }
}

struct Meter {
    statements: Statements,
    system: sysinfo::System,
    at: Instant,
    cpu: u64,
}

impl Meter {
    fn process(&mut self) -> (u64, u64) {
        let pid = sysinfo::get_current_pid().unwrap();
        let what = sysinfo::ProcessRefreshKind::nothing().with_cpu().with_memory();
        self.system.refresh_processes_specifics(sysinfo::ProcessesToUpdate::Some(&[pid]), false, what);
        let p = self.system.process(pid).unwrap();
        (p.accumulated_cpu_time(), p.memory() >> 20)
    }
    fn start(&mut self) {
        self.cpu = self.process().0;
        self.at = Instant::now();
        self.statements.0.lock().unwrap().clear();
    }
    fn stop(&mut self, what: &str) {
        let (cpu, memory) = self.process();
        let secs = self.at.elapsed().as_secs_f64();
        let mut all: Vec<(String, u64)> = std::mem::take(&mut *self.statements.0.lock().unwrap()).into_iter().collect();
        all.sort_by_key(|(_, n)| std::cmp::Reverse(*n));
        let total: u64 = all.iter().map(|(_, n)| n).sum();
        let writes = |t: &str| ["INSERT", "UPDATE", "DELETE"].iter().any(|w| t.starts_with(w));
        let written: u64 = all.iter().filter(|(t, _)| writes(t)).map(|(_, n)| n).sum();
        println!(
            "MEDIDA {what}: CPU {:.0}% de um núcleo, {memory} MB, {:.0} comandos/s, {:.0} escritas/s",
            (cpu - self.cpu) as f64 / 10.0 / secs,
            total as f64 / secs,
            written as f64 / secs
        );
        for (text, n) in all.iter().take(9) {
            println!("    {:7.1}/s  {text}", *n as f64 / secs);
        }
    }
}

async fn first_message(lab: &Lab, who: &str) -> (Duration, axum::body::BodyDataStream) {
    let began = Instant::now();
    let request = axum::http::Request::builder()
        .uri("/api/v1/stream")
        .header("host", "localhost")
        .header("cookie", who)
        .body(axum::body::Body::empty())
        .unwrap();
    let response = tower::ServiceExt::oneshot(lab.router.clone(), request).await.unwrap();
    let mut body = response.into_body().into_data_stream();
    body.next().await.unwrap().unwrap();
    (began.elapsed(), body)
}

async fn answers(lab: &Lab, who: &str, what: &str) {
    let mut times = [Vec::new(), Vec::new(), Vec::new()];
    for _ in 0..9 {
        for (i, path) in ["/overview", "/pipelines"].into_iter().enumerate() {
            let began = Instant::now();
            assert!(lab.call(who, Method::GET, path, None).await.status.is_success());
            times[i].push(began.elapsed());
        }
        times[2].push(first_message(lab, who).await.0);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let [overview, pipelines, stream] = times.map(|mut t| {
        t.sort();
        format!("{:.0} ms (pior {:.0})", t[4].as_secs_f64() * 1e3, t[8].as_secs_f64() * 1e3)
    });
    println!("MEDIDA {what}: /overview {overview}, /pipelines {pipelines}, /stream {stream}");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "é uma medida, e leva um minuto"]
async fn muitos_pipelines_custam_pouco() {
    let statements = Statements::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(statements.clone())).unwrap();
    let farm = |kind: &str| {
        let all: Vec<Memory> = (0..PIPELINES).map(|_| Memory::new(kind)).collect();
        for memory in &all {
            memory.create_table("orders", Memory::schema(&[("id", "int"), ("status", "text")]), &["id"]);
            memory.insert("orders", (0..5).map(|n| json!({"id": n, "status": "pago"})));
        }
        all
    };
    let (sources, destinations) = (farm("memory"), farm("other"));
    let mut lab = Lab::new().await;
    lab.app = lab.sibling("medida").await;
    let app = Arc::get_mut(&mut lab.app).unwrap();
    app.engine = pipedeck_server::run::engine();
    app.drivers = Drivers::default().with(Farm { all: sources.clone() }).with(Farm { all: destinations });
    app.options.timings = Default::default();
    app.options.worker_capacity = PIPELINES as u32;
    lab.router = api::router(&lab.app);
    let admin = lab.admin().await;
    for n in 0..PIPELINES {
        let source = lab.connector(&admin, &format!("E{n}"), "memory", Role::Source).await;
        let destination = lab.connector(&admin, &format!("S{n}"), "other", Role::Destination).await;
        let spec = spec(&format!("Pedidos {n}"), &source, &destination, SyncMode::Continuous);
        let made = lab.call(&admin, Method::POST, "/pipelines", Some(json!({"spec": spec, "start": true}))).await;
        assert!(made.status.is_success(), "{}", made.text);
    }
    let mut meter = Meter { statements, system: sysinfo::System::new().unwrap(), at: Instant::now(), cpu: 0 };
    let began = Instant::now();
    let process = lab.serve(&lab.app, Mode::All);
    let running = async || lab.call(&admin, Method::GET, "/overview", None).await.json["pipelines"]["running"].clone();
    while running().await != PIPELINES {
        assert!(began.elapsed() < Duration::from_secs(60), "{} de {PIPELINES} em execução", running().await);
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    println!("MEDIDA início: {PIPELINES} em execução em {:.1} s", began.elapsed().as_secs_f64());
    tokio::time::sleep(Duration::from_secs(5)).await;

    meter.start();
    tokio::time::sleep(IDLE).await;
    meter.stop("parados, sem tela");
    let (_, mut screen) = first_message(&lab, &admin).await;
    let screen = tokio::spawn(async move { while screen.next().await.is_some() {} });
    meter.start();
    tokio::time::sleep(IDLE / 2).await;
    meter.stop("parados, com uma tela");
    meter.start();
    for n in 0..MOVING.as_millis() / 50 {
        let row = json!({"id": 100 + n as u64, "status": "novo"});
        sources[n as usize % PIPELINES].insert("orders", [row]);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    meter.stop("20 mudanças/s, com uma tela");
    answers(&lab, &admin, "respostas").await;
    let began = Instant::now();
    process.stop().await;
    println!("MEDIDA fim: tudo parou em {:.1} s", began.elapsed().as_secs_f64());
    screen.abort();
}
