//! Um valor de registro não aparece em log, erro, motivo de recusa nem situação do pipeline.
//!
//! Os registros levam uma marca, e os testes a procuram em tudo o que o motor escreve. A fila de erros e os últimos
//! registros da tela guardam o registro de propósito: neles só o motivo é conferido.

use std::{
    fmt::{Debug, Write},
    sync::{
        Mutex, Once, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
};

use pipedeck_core::{
    ChangeBatch, Secret,
    json::decode_rows,
    model::{OnError, Step, SyncMode},
};
use serde_json::{Value, json};
use tracing::{
    Event, Metadata, Subscriber,
    field::{Field, Visit},
    span,
};

use super::{Lab, SLUG, step, stream};
use crate::{
    preview,
    testkit::{Fault, Memory, Point},
};

/// Pedaços que só existem nos registros destes testes.
const MARKS: [&str; 2] = ["zqsegredo", "73918452"];

fn leaked(text: &str) -> bool {
    MARKS.iter().any(|mark| text.to_lowercase().contains(mark))
}

/// Guarda as linhas de log que têm a marca. Vale para o processo todo, porque o motor usa várias threads.
struct Watcher;

static LINES: AtomicU64 = AtomicU64::new(0);
static FOUND: Mutex<Vec<String>> = Mutex::new(Vec::new());

struct Line(String);

impl Visit for Line {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        _ = write!(self.0, " {field}={value:?}");
    }
}

fn note(metadata: &Metadata<'_>, line: &Line) {
    LINES.fetch_add(1, Ordering::Relaxed);
    if leaked(&line.0) {
        FOUND.lock().unwrap_or_else(PoisonError::into_inner).push(format!("{}:{}", metadata.target(), line.0));
    }
}

impl Subscriber for Watcher {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, attributes: &span::Attributes<'_>) -> span::Id {
        let mut line = Line(String::new());
        attributes.record(&mut line);
        note(attributes.metadata(), &line);
        span::Id::from_u64(1)
    }
    fn record(&self, _: &span::Id, values: &span::Record<'_>) {
        let mut line = Line(String::new());
        values.record(&mut line);
        if leaked(&line.0) {
            FOUND.lock().unwrap_or_else(PoisonError::into_inner).push(line.0);
        }
    }
    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
    fn event(&self, event: &Event<'_>) {
        let mut line = Line(String::new());
        event.record(&mut line);
        note(event.metadata(), &line);
    }
    fn enter(&self, _: &span::Id) {}
    fn exit(&self, _: &span::Id) {}
}

fn watch() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| tracing::subscriber::set_global_default(Watcher).unwrap());
}

fn assert_clean_log() {
    assert!(LINES.load(Ordering::Relaxed) > 0, "o teste não viu nenhuma linha de log");
    let found = FOUND.lock().unwrap_or_else(PoisonError::into_inner);
    assert!(found.is_empty(), "o log tem um valor de registro: {found:?}");
}

const COLUMNS: [(&str, &str); 5] =
    [("id", "int"), ("texto", "text"), ("numero", "int"), ("valor", "decimal"), ("doc", "json")];

fn marked(id: i64) -> Value {
    json!({
        "id": id,
        "texto": "ZqSegredo",
        "numero": 7_391_845_261_000_000_001_i64,
        "valor": "73918452.61",
        "doc": "{\"a\": \"ZqSegredo\", \"a_b\": 1, \"b\": {\"a\": \"zqsegredo\"}, \"b_a\": 73918452}",
    })
}

/// Etapas que falham com o registro marcado, cada uma por um motivo.
fn failing() -> Vec<Step> {
    let rule = |column: &str, rule: &str, value: &str| {
        step("validate", json!({"rules": [{"column": column, "rule": rule, "value": value}]}))
    };
    let compute = |expression: &str| step("compute", json!({"column": "r", "expression": expression}));
    let cast = |column: &str, kind: &str| step("cast", json!({"columns": {column: kind}}));
    vec![
        cast("texto", "int64"),
        cast("texto", "int32"),
        cast("texto", "double"),
        cast("texto", "decimal(2)"),
        cast("texto", "boolean"),
        cast("texto", "timestamp"),
        cast("texto", "date"),
        cast("texto", "json"),
        cast("numero", "int32"),
        cast("numero", "double"),
        cast("valor", "int64"),
        cast("valor", "decimal(1)"),
        step("schema", json!({"columns": {"id": "int64", "texto": "date"}, "extras": "json"})),
        step("schema", json!({"columns": {"id": "int64"}})),
        step("normalize", json!({"columns": {"texto": "cpf"}})),
        step("normalize", json!({"columns": {"texto": "email"}})),
        step("normalize", json!({"columns": {"texto": "decimal_br"}})),
        rule("texto", "cpf", ""),
        rule("texto", "cnpj", ""),
        rule("texto", "email", ""),
        rule("texto", "regex", "^[0-9]+$"),
        rule("texto", "in", "a, b"),
        rule("texto", "range", "0..10"),
        rule("numero", "range", "0..10"),
        rule("valor", "range", "0..10"),
        compute("CAST(texto AS BIGINT)"),
        compute("CAST(texto AS TIMESTAMP)"),
        compute("CAST(texto AS DATE)"),
        compute("CAST(numero AS INT)"),
        compute("numero * 1000"),
        compute("numero / (id - id)"),
        compute("to_timestamp(texto)"),
        compute("date_trunc(texto, to_timestamp(0))"),
        compute("campo_json(texto, 'a')"),
        compute("sqrt(-1.0 * numero)"),
        step("compute", json!({"column": "r", "type": "date", "expression": "texto"})),
        step("compute", json!({"column": "r", "type": "int32", "expression": "numero"})),
        step("filter", json!({"expression": "CAST(texto AS INT) > 1"})),
        step("filter", json!({"expression": "numero + numero > 1"})),
        step("sql", json!({"sql": "SELECT id, CAST(texto AS INT) AS n FROM input"})),
        step("sql", json!({"sql": "SELECT id FROM input WHERE numero * 9 > 0"})),
        step("flatten", json!({"columns": ["texto"]})),
        step("flatten", json!({"columns": ["doc"]})),
    ]
}

fn lab(steps: Vec<Step>) -> Lab {
    let mut lab = Lab::new(SyncMode::Continuous, steps);
    lab.source.create_table("docs", Memory::schema(&COLUMNS), &["id"]);
    lab.spec.streams = vec![stream("docs", &["id"])];
    lab
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uma_etapa_que_falha_nao_mostra_o_valor() {
    watch();
    let work = failing().into_iter().map(|failing| async move {
        let what = format!("{} {}", failing.kind, failing.config);
        let lab = lab(vec![failing.clone()]);
        lab.source.insert("docs", [marked(1), marked(2)]);
        let report = lab.follow().await.unwrap_or_else(|e| panic!("{what}: {e:?}"));
        let letters = lab.letters();
        assert_eq!(letters.len(), 2, "{what} precisa recusar o registro");
        for letter in &letters {
            assert!(leaked(&letter.rejection.record.to_string()), "a fila guarda o registro");
            assert!(!leaked(&letter.rejection.reason), "{what}: {}", letter.rejection.reason);
        }
        for pair in report.recent.iter() {
            assert!(!leaked(&pair.reason), "{what}: {}", pair.reason);
        }
        let shown = format!("{:?} {} {:?} {:?}", report.phase, report.message, report.parts, report.streams);
        assert!(!leaked(&shown), "{what}: {shown}");

        // Reenviado sem conserto, ele volta com um motivo novo.
        lab.state.resend(SLUG, &letters[0].id, None);
        lab.follow().await.unwrap();
        assert!(lab.letters().iter().all(|l| !leaked(&l.rejection.reason)), "{what}");

        // Com a etapa em modo de parar, o motivo vai para o erro do pipeline.
        let stop = Step { on_error: OnError::Stop, ..failing.clone() };
        let stopped = super::leak::lab(vec![stop]);
        stopped.source.insert("docs", [marked(1)]);
        let error = format!("{:?}", stopped.follow().await.expect_err(&what));
        assert!(!leaked(&error), "{what}: {error}");

        // A prévia mostra os registros, e só o texto dela é conferido.
        let (rows, ..) = decode_rows(&[marked(1)], &Memory::schema(&COLUMNS)).unwrap();
        let shown = preview(&[failing], ChangeBatch::inserts("docs", rows, "teste"), &Secret::new("k")).unwrap();
        let errors: Vec<_> = shown.steps.iter().filter_map(|s| s.error.as_ref()).collect();
        assert!(!leaked(&format!("{errors:?}")), "{what}: {errors:?}");
    });
    let work: Vec<_> = work.map(tokio::spawn).collect();
    let mut failed = 0;
    for done in work {
        failed += usize::from(done.await.is_err());
    }
    assert_eq!(failed, 0, "veja acima cada etapa que falhou");
    assert_clean_log();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uma_queda_no_meio_nao_mostra_o_valor() {
    watch();
    let steps = || {
        vec![
            step("dedup", json!({})),
            step("mask", json!({"columns": ["texto"], "method": "partial"})),
            step("flatten", json!({"columns": ["doc"], "separator": "."})),
        ]
    };
    for point in Point::DELIVERY {
        for panic in [false, true] {
            let lab = lab(steps());
            lab.source.insert("docs", [marked(1), marked(2)]);
            // Um valor que não cabe na coluna é recusado na origem.
            lab.source.insert("docs", [json!({"id": 3, "numero": "zqsegredo", "valor": "zqsegredo"})]);
            for faults in [lab.source.faults(), lab.destination.faults(), lab.state.faults()] {
                match panic {
                    true => faults.once(point, 1, Fault::Panic),
                    false => faults.fail_once(point, 1),
                }
            }
            for _ in 0..4 {
                match lab.follow().await {
                    Ok(_) => break,
                    Err(e) => assert!(!leaked(&format!("{e:?}")), "{point:?}: {e:?}"),
                }
            }
            assert_eq!(lab.letters().len(), 1, "{point:?}");
            assert!(lab.letters().iter().all(|l| !leaked(&l.rejection.reason)), "{point:?}");
            assert!(!leaked(&format!("{:?}", lab.state.commit(SLUG))), "{point:?}: a posição guarda um valor");
        }
    }
    assert_clean_log();
}
