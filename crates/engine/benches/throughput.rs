//! Linhas por segundo das etapas em um lote de 16 mil linhas, e do caminho inteiro em memória.
//!
//! ```text
//! cargo bench -p pipedeck-engine --features testkit
//! ```

use std::{hint::black_box, sync::Arc, time::Duration};

use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use pipedeck_core::{
    ChangeBatch, Config, Secret,
    driver::{PipelineKey, Tuning},
    json::decode_rows,
    model::{Limits, PipelineSpec, Step},
};
use pipedeck_engine::{
    RunReport, RunRequest, preview, run,
    testkit::{Memory, MemoryState, Steps},
};
use serde_json::{Value, json};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

const BATCH: usize = 16_384;
const ROWS: usize = 65_536;

fn columns() -> arrow::datatypes::SchemaRef {
    Memory::schema(&[("id", "int"), ("nome", "text"), ("cpf", "text"), ("total", "decimal(12,2)")])
}

fn row(i: usize) -> Value {
    json!({"id": i, "nome": format!("  Pessoa {i} "), "cpf": "529.982.247-25", "total": format!("{}.50", i % 900)})
}

fn steps() -> Vec<(&'static str, Value)> {
    vec![
        ("normalize", json!({"columns": {"nome": "trim", "cpf": "cpf"}})),
        ("filter", json!({"expression": "total < 800"})),
        ("compute", json!({"column": "taxa", "expression": "total * 0.1"})),
        ("mask", json!({"columns": ["cpf"], "method": "partial", "keep_last": 4})),
    ]
}

fn step((kind, config): &(&str, Value)) -> Step {
    serde_json::from_value(json!({"id": kind, "kind": kind, "config": config})).expect("a etapa do teste é válida")
}

fn pipeline(steps: Vec<Step>) -> PipelineSpec {
    let spec: PipelineSpec = serde_json::from_value(json!({
        "name": "Medida", "source_id": "a", "destination_id": "b", "sync": {"mode": "batch"},
        "streams": [{"source": "t", "target": "t", "keys": ["id"]}],
    }))
    .expect("o pipeline do teste é válido");
    PipelineSpec { steps, ..spec }
}

fn each_step(c: &mut Criterion) {
    let rows: Vec<Value> = (0..BATCH).map(row).collect();
    let (rows, ..) = decode_rows(&rows, &columns()).expect("as linhas do teste cabem no esquema");
    let batch = ChangeBatch::inserts("t", rows, "medida");
    let key = Secret::new("medida");
    let mut group = c.benchmark_group("etapas");
    group.throughput(Throughput::Elements(BATCH as u64)).sample_size(10).measurement_time(Duration::from_secs(4));
    let program = |steps: &[Step]| Steps::new("t", &["id"], steps, &key).expect("as etapas do teste são válidas");
    for item in steps() {
        let program = program(&[step(&item)]);
        group.bench_function(item.0, |b| b.iter(|| black_box(program.apply(batch.clone()))));
    }
    let all = program(&steps().iter().map(step).collect::<Vec<_>>());
    group.bench_function("todas", |b| b.iter(|| black_box(all.apply(batch.clone()))));
    group.finish();
    black_box(preview(&[], batch.clone(), &key).is_ok());
}

fn whole_path(c: &mut Criterion) {
    let runtime = tokio::runtime::Runtime::new().expect("o tokio inicia");
    let source = Memory::new("memory");
    source.create_table("t", columns(), &["id"]);
    source.insert("t", (0..ROWS).map(row));
    let request = |source: &Memory| {
        let destination = Memory::new("memory");
        destination.set_tuning(Tuning::default());
        let (_, limits) = watch::channel(Limits::default());
        RunRequest {
            pipeline: PipelineKey { id: "medida".into(), slug: "medida".into() },
            spec: pipeline(steps().iter().map(step).collect()),
            epoch: 1,
            load: 1,
            fresh: true,
            confirm_sweep: false,
            mixed: false,
            source: Arc::new(source.clone()),
            source_config: Config::default(),
            destination: Arc::new(destination),
            destination_config: Config::default(),
            state: Arc::new(MemoryState::new()),
            mask_key: Secret::new("medida"),
            limits,
        }
    };
    let mut group = c.benchmark_group("caminho inteiro");
    group.throughput(Throughput::Elements(ROWS as u64)).sample_size(10).measurement_time(Duration::from_secs(8));
    group.bench_function("lote em memória", |b| {
        b.to_async(&runtime).iter_batched(
            || request(&source),
            |request| async {
                let (report, _) = watch::channel(RunReport::default());
                run(request, report, CancellationToken::new()).await.expect("a medida termina")
            },
            BatchSize::PerIteration,
        );
    });
    group.finish();
}

criterion_group!(benches, each_step, whole_path);
criterion_main!(benches);
