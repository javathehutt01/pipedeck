//! O que o log do processo mostra.

use std::process::Command;

use pipedeck_server::observe::{self, LogOptions};

const CHILD: &str = "PIPEDECK_TEST_PANIC";

/// O log vale para o processo inteiro. Por isso o teste chama a si mesmo em outro processo.
#[tokio::test(flavor = "multi_thread")]
async fn um_panico_deixa_no_log_o_lugar_e_nunca_o_texto() {
    if std::env::var_os(CHILD).is_some() {
        let _log = observe::init(&LogOptions { json: true, service: "teste".into(), ..Default::default() }).unwrap();
        let task = tokio::spawn(async {
            let value = "529.982.247-25";
            value.parse::<i64>().unwrap();
        });
        assert!(task.await.unwrap_err().is_panic());
        let work = tokio::task::spawn_blocking(|| panic!("o valor 529.982.247-25 não cabe"));
        assert!(work.await.unwrap_err().is_panic());
        return;
    }
    let name = "observe::um_panico_deixa_no_log_o_lugar_e_nunca_o_texto";
    let run = move || {
        Command::new(std::env::current_exe().unwrap())
            .args([name, "--exact", "--nocapture"])
            .env(CHILD, "1")
            .env_remove("OTEL_EXPORTER_OTLP_ENDPOINT")
            .env_remove("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
            .output()
            .unwrap()
    };
    let done = tokio::task::spawn_blocking(run).await.unwrap();
    let log = String::from_utf8_lossy(&done.stderr);
    assert!(done.status.success(), "um pânico em uma tarefa não derruba o processo: {log}");
    assert!(!log.contains("529"), "{log}");
    let places: Vec<serde_json::Value> = log
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .filter(|l: &serde_json::Value| l["line"].is_u64())
        .collect();
    assert_eq!(places.len(), 2, "{log}");
    assert!(
        places.iter().all(|p| p["file"].as_str().unwrap().ends_with("observe.rs") && p["level"] == "ERROR"),
        "{log}"
    );
}
