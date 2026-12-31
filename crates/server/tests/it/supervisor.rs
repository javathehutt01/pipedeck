//! Os workers, a agenda e as falhas.

use std::{
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};

use axum::http::{Method, StatusCode};
use pipedeck_core::{
    Error, ErrorKind,
    api::PipelineAction,
    model::{LoadState, LoadTrigger, Phase, SyncMode, Want},
};
use pipedeck_server::Mode;
use serde_json::json;
use tokio::sync::Notify;

use crate::lab::{Fault, Lab, eventually};

#[tokio::test(flavor = "multi_thread")]
async fn um_batch_roda_uma_carga_e_espera() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Batch).await.id;
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &id, PipelineAction::Start).await;
    let p = lab.until(&admin, &id, "o fim da carga", |p| p.status.phase == Phase::Idle).await;
    let load = p.status.load.unwrap();
    assert_eq!((load.state, load.trigger, load.read, load.delivered), (LoadState::Done, LoadTrigger::Start, 5, 5));
    assert!(load.started_at.is_some() && load.ended_at.is_some());
    assert_eq!(p.status.worker, None);
    // Uma segunda carga conta só o que é dela.
    lab.act(&admin, &id, PipelineAction::Run).await;
    let p = lab
        .until(&admin, &id, "a segunda carga", |p| {
            p.status.load.as_ref().is_some_and(|l| l.number == 2 && l.state == LoadState::Done)
        })
        .await;
    assert_eq!((p.status.load.unwrap().delivered, p.status.totals.delivered), (5, 10));
    let runs: Vec<_> = lab.script.runs().iter().map(|r| (r.1, r.2)).collect();
    assert_eq!(runs, [(1, true), (2, true)]);
    let samples = lab.call(&admin, Method::GET, &format!("/pipelines/{id}/samples?range=15m"), None).await;
    let sum: f64 = samples.json.as_array().unwrap().iter().map(|s| s["delivered"].as_f64().unwrap()).sum();
    assert!(sum > 0.0, "{}", samples.text);
    process.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn dois_workers_disputam_e_cada_pipeline_roda_em_um_so() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let first = lab.pipeline(&admin, SyncMode::Continuous).await;
    let mut ids = vec![first.id.clone()];
    for n in 0..5 {
        let mut spec = first.spec.clone();
        spec.name = format!("Copia {n}");
        ids.push(lab.create(&admin, spec).await.id);
    }
    let (a, b) = (lab.sibling("worker-a").await, lab.sibling("worker-b").await);
    let processes = [lab.serve(&a, Mode::Worker), lab.serve(&b, Mode::Worker)];
    eventually("os dois workers", async || {
        lab.call(&admin, Method::GET, "/workers", None).await.json.as_array().unwrap().len() == 2
    })
    .await;
    for id in &ids {
        lab.act(&admin, id, PipelineAction::Start).await;
    }
    for id in &ids {
        lab.until(&admin, id, "a execução", |p| p.status.phase == Phase::Running).await;
    }
    // Cada carga rodou uma vez, e os dois workers têm trabalho.
    assert_eq!(lab.script.runs().len(), ids.len());
    let workers = lab.call(&admin, Method::GET, "/workers", None).await.json;
    let held: Vec<usize> =
        workers.as_array().unwrap().iter().map(|w| w["pipelines"].as_array().unwrap().len()).collect();
    assert_eq!(held.iter().sum::<usize>(), 6);
    assert!(held.iter().all(|n| *n >= 1), "{held:?}");
    // Um worker sai, e o outro fica com tudo sem perder nem repetir uma linha.
    let [a, b] = processes;
    a.stop().await;
    eventually("o outro worker com tudo", async || {
        let workers = lab.call(&admin, Method::GET, "/workers", None).await.json;
        workers
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["name"] == "worker-b" && w["pipelines"].as_array().unwrap().len() == 6)
    })
    .await;
    assert_eq!(lab.script.written().len(), 5 * ids.len());
    b.stop().await;
}

/// O worker congela, a posse vence, outro assume e termina. Quando o primeiro volta, ele não grava nada.
#[tokio::test(flavor = "multi_thread")]
async fn um_worker_que_congelou_nao_grava_depois_do_prazo() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Batch).await.id;
    let wake = Arc::new(Notify::new());
    lab.script.fault(2, Fault::Freeze(wake.clone()));
    let name = pipedeck_server::lease::pipeline(&id);
    let db = &lab.app.db;
    lab.act(&admin, &id, PipelineAction::Start).await;

    // O worker congelado, sem ninguém que renove nem que o interrompa: só a conferência no banco protege os dados.
    let old = pipedeck_server::lease::claim(db, &name, "congelado", Duration::from_secs(2)).await.unwrap().unwrap();
    let (report, _seen) = tokio::sync::watch::channel(Default::default());
    let request = pipedeck_engine::RunRequest {
        pipeline: pipedeck_core::driver::PipelineKey { id: id.clone(), slug: "x".into() },
        spec: lab.get(&admin, &id).await.spec,
        epoch: old,
        load: 1,
        fresh: true,
        confirm_sweep: false,
        mixed: false,
        source: Arc::new(lab.source.clone()),
        source_config: Default::default(),
        destination: Arc::new(lab.destination.clone()),
        destination_config: Default::default(),
        state: Arc::new(pipedeck_server::store::state::State::new(db.clone())),
        mask_key: lab.app.mask_key.clone(),
        limits: tokio::sync::watch::channel(Default::default()).1,
    };
    let frozen = tokio::spawn((lab.script.engine().run)(request, report, Default::default()));

    let process = lab.serve(&lab.app, Mode::All);
    lab.until(&admin, &id, "o fim com o outro worker", |p| p.status.phase == Phase::Idle).await;
    wake.notify_one();
    let error = frozen.await.unwrap().unwrap_err();
    assert_eq!(error.kind, ErrorKind::Fenced);
    // As duas primeiras linhas são do congelado; o outro continuou da terceira. Nenhuma faltou nem se repetiu.
    let rows: Vec<_> = lab.script.written().iter().map(|w| (w.0 > old, w.2)).collect();
    assert_eq!(rows, [(false, 1), (false, 2), (true, 3), (true, 4), (true, 5)]);
    process.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn o_servidor_cai_no_meio_de_uma_carga_agendada_e_ela_termina_uma_vez() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Batch).await;
    let mut spec = p.spec.clone();
    (spec.sync.schedule, spec.sync.wait_first) = (Some("0 2 * * *".into()), true);
    let body = json!({"spec": spec, "revision": p.revision});
    assert_eq!(lab.call(&admin, Method::PUT, &format!("/pipelines/{}", p.id), Some(body)).await.status, StatusCode::OK);
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    let idle = lab.get(&admin, &p.id).await;
    assert_eq!(idle.status.phase, Phase::Idle);
    assert!(idle.status.load.is_none() && idle.status.next_run.is_some());
    // O servidor ficou fora do ar por três dias. São três horários perdidos e uma carga.
    let late = pipedeck_server::db::now_ms() - 3 * 86_400_000;
    sqlx::query("UPDATE pipelines SET next_run = $1").bind(late).execute(lab.app.db.write()).await.unwrap();

    lab.script.pace(150);
    let first = lab.sibling("a").await;
    let process = lab.serve(&first, Mode::All);
    lab.until(&admin, &p.id, "o meio da carga", |p| p.status.totals.delivered >= 2).await;
    // Uma queda: a tarefa some sem soltar posse nenhuma.
    process.task.abort();
    let _ = process.task.await;
    drop(first);
    lab.script.pace(0);

    let second = lab.sibling("b").await;
    let process = lab.serve(&second, Mode::All);
    let done = lab.until(&admin, &p.id, "o fim da carga", |p| p.status.phase == Phase::Idle).await;
    let load = done.status.load.unwrap();
    assert_eq!((load.number, load.trigger, load.state), (1, LoadTrigger::Schedule, LoadState::Done));
    assert_eq!((load.delivered, done.status.totals.delivered), (5, 5));
    assert!(done.status.next_run.unwrap() > chrono::Utc::now());
    let mut rows: Vec<usize> = lab.script.written().iter().map(|w| w.2).collect();
    rows.dedup();
    assert_eq!(rows, [1, 2, 3, 4, 5]);
    process.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn varias_replicas_abrem_uma_carga_so_por_horario() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Batch).await;
    let mut spec = p.spec.clone();
    (spec.sync.schedule, spec.sync.wait_first) = (Some("0 2 * * *".into()), true);
    lab.call(&admin, Method::PUT, &format!("/pipelines/{}", p.id), Some(json!({"spec": spec, "revision": p.revision})))
        .await;
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    sqlx::query("UPDATE pipelines SET next_run = 1").execute(lab.app.db.write()).await.unwrap();
    let mut processes = Vec::new();
    for n in 0..3 {
        let app = lab.sibling(&format!("r{n}")).await;
        processes.push(lab.serve(&app, Mode::All));
    }
    lab.until(&admin, &p.id, "a carga", |p| p.status.load.as_ref().is_some_and(|l| l.state == LoadState::Done)).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let loads = lab.call(&admin, Method::GET, &format!("/pipelines/{}/loads", p.id), None).await;
    assert_eq!(loads.json.as_array().unwrap().len(), 1);
    for process in processes {
        process.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn uma_falha_passageira_tenta_de_novo_da_mesma_posicao() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Continuous).await.id;
    lab.script.fault(3, Fault::Fail(Error::unavailable("A origem não respondeu.")));
    lab.script.fault(3, Fault::Panic);
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &id, PipelineAction::Start).await;
    let p = lab.until(&admin, &id, "a volta", |p| p.status.phase == Phase::Running).await;
    assert_eq!((p.status.attempts, p.status.error), (0, None));
    assert_eq!(lab.script.written().iter().map(|w| w.2).collect::<Vec<_>>(), [1, 2, 3, 4, 5]);
    assert_eq!(lab.script.runs().len(), 3);
    // A cópia de um contínuo é uma carga, e ela fecha quando ele passa a seguir as mudanças.
    lab.until(&admin, &id, "o fim da cópia", |p| p.status.load.as_ref().is_some_and(|l| l.state == LoadState::Done))
        .await;
    process.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn uma_falha_de_configuracao_para_e_o_conserto_do_conector_retoma() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Continuous).await;
    lab.script.fault(2, Fault::Fail(Error::denied("A origem recusou a senha.")));
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    let failed = lab.until(&admin, &p.id, "a falha", |p| p.status.phase == Phase::Failed).await;
    assert_eq!(failed.status.error, Some(ErrorKind::Denied));
    assert!(failed.status.fix.is_some() && failed.want == Want::Running);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(lab.script.runs().len(), 1, "um erro de permissão não se resolve sozinho");
    let body = json!({"name": "Loja", "kind": "memory", "role": "source", "config": {"address": "Loja.interno"},
                      "secrets": {"password": "nova"}});
    let saved = lab.call(&admin, Method::PUT, &format!("/connectors/{}", p.source.id), Some(body)).await;
    assert_eq!(saved.status, StatusCode::OK, "{}", saved.text);
    lab.until(&admin, &p.id, "a volta", |p| p.status.phase == Phase::Running).await;
    process.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_posicao_perdida_pede_uma_carga_nova() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Continuous).await.id;
    lab.script.fault(3, Fault::Fail(Error::position_lost("O log da origem não vai mais até lá.")));
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &id, PipelineAction::Start).await;
    let p = lab.until(&admin, &id, "a falha", |p| p.status.phase == Phase::Failed).await;
    assert_eq!(p.status.load.unwrap().state, LoadState::Failed);
    lab.act(&admin, &id, PipelineAction::Reload).await;
    lab.until(&admin, &id, "a carga nova", |p| p.status.phase == Phase::Running).await;
    let runs: Vec<_> = lab.script.runs().iter().map(|r| (r.1, r.2)).collect();
    assert_eq!(runs, [(1, true), (2, true)]);
    process.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn so_uma_mudanca_que_importa_reinicia_o_pipeline() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Continuous).await;
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    lab.until(&admin, &p.id, "a execução", |p| p.status.phase == Phase::Running).await;
    let mut spec = p.spec.clone();
    let mut revision = p.revision;
    let mut save = async |spec: &pipedeck_core::model::PipelineSpec| {
        let body = json!({"spec": spec, "revision": revision});
        let saved = lab.call(&admin, Method::PUT, &format!("/pipelines/{}", p.id), Some(body)).await;
        assert_eq!(saved.status, StatusCode::OK, "{}", saved.text);
        revision += 1;
    };
    spec.name = "Pedidos da loja".into();
    spec.limits.read_bytes_per_second = 777;
    save(&spec).await;
    eventually("o limite novo", async || lab.script.limits.lock().unwrap().last() == Some(&777)).await;
    assert_eq!(lab.script.runs().len(), 1);
    // Outro nome no destino é outra carga.
    spec.streams[0].target = "pedidos".into();
    save(&spec).await;
    eventually("a carga nova", async || lab.script.runs().len() == 2).await;
    let last = lab.script.runs()[1];
    assert_eq!((last.1, last.2), (2, true));
    lab.until(&admin, &p.id, "a volta", |p| p.status.phase == Phase::Running).await;
    process.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn parar_guarda_a_posicao_e_iniciar_continua() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Continuous).await.id;
    lab.script.pace(60);
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &id, PipelineAction::Start).await;
    lab.until(&admin, &id, "o meio da cópia", |p| p.status.totals.delivered >= 2).await;
    lab.act(&admin, &id, PipelineAction::Stop).await;
    let p = lab.until(&admin, &id, "a parada", |p| p.status.phase == Phase::Stopped).await;
    assert_eq!(p.status.worker, None);
    lab.act(&admin, &id, PipelineAction::Start).await;
    lab.until(&admin, &id, "a volta", |p| p.status.phase == Phase::Running).await;
    assert_eq!(lab.script.written().iter().map(|w| w.2).collect::<Vec<_>>(), [1, 2, 3, 4, 5]);
    process.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn apagar_limpa_a_origem_antes_e_insiste_enquanto_ela_nao_responde() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Continuous).await;
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    lab.until(&admin, &p.id, "a execução", |p| p.status.phase == Phase::Running).await;
    lab.down.store(true, Ordering::Relaxed);
    let path = format!("/pipelines/{}", p.id);
    assert_eq!(lab.call(&admin, Method::DELETE, &path, None).await.status, StatusCode::ACCEPTED);
    let stuck = lab.until(&admin, &p.id, "o aviso", |p| p.status.message.contains("não foi limpa")).await;
    assert_eq!(stuck.status.phase, Phase::Stopping);
    lab.down.store(false, Ordering::Relaxed);
    eventually("o fim do pipeline", async || {
        lab.call(&admin, Method::GET, &path, None).await.status == StatusCode::NOT_FOUND
    })
    .await;
    assert_eq!(lab.source.torn_down(), [p.slug]);
    process.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_verificacao_roda_e_esconde_as_chaves_de_quem_nao_pode_ver() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let viewer = lab.person(&admin, "vera", pipedeck_core::model::AccessRole::Viewer).await;
    let id = lab.pipeline(&admin, SyncMode::Batch).await.id;
    let process = lab.serve(&lab.app, Mode::All);
    let asked = lab.act(&admin, &id, PipelineAction::Verify).await;
    assert_eq!(asked.status, StatusCode::OK, "{}", asked.text);
    let path = format!("/pipelines/{id}/verifications");
    eventually("o resultado", async || lab.call(&admin, Method::GET, &path, None).await.text.contains("mismatch"))
        .await;
    assert!(lab.call(&admin, Method::GET, &path, None).await.text.contains("chave-secreta-7"));
    assert!(!lab.call(&viewer, Method::GET, &path, None).await.text.contains("chave-secreta-7"));
    process.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn as_metricas_esquecem_um_pipeline_apagado_e_a_saude_diz_a_verdade() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Batch).await;
    let process = lab.serve(&lab.app, Mode::All);
    eventually("as métricas", async || {
        lab.call(&admin, Method::GET, "/metrics", None)
            .await
            .text
            .contains(&format!("pipedeck_pipeline_phase{{pipeline=\"{}\",phase=\"stopped\"}} 1", p.slug))
    })
    .await;
    let outside = lab.ask("", Method::GET, "/metrics", None, "10.0.0.1", &[]).await;
    assert_eq!(outside.status, StatusCode::UNAUTHORIZED);
    process.stop().await;
    lab.app.db.close().await;
    // Sem banco, o processo vive e não aceita trabalho.
    let health = async |path: &str| {
        let request = axum::http::Request::builder().uri(path).body(axum::body::Body::empty()).unwrap();
        tower::ServiceExt::oneshot(pipedeck_server::observe::router(&lab.app), request).await.unwrap().status()
    };
    assert_eq!(health("/healthz").await, StatusCode::OK);
    assert_eq!(health("/readyz").await, StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test(flavor = "multi_thread")]
async fn o_healthcheck_acha_o_processo_na_porta_certa() {
    use pipedeck_server::observe::{probe, router};
    let lab = Lab::new().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let open = listener.local_addr().unwrap();
    let app = lab.app.clone();
    tokio::spawn(async move { axum::serve(listener, router(&app)).await });
    let closed = "127.0.0.1:1".parse().unwrap();
    let anywhere = std::net::SocketAddr::from(([0, 0, 0, 0], open.port()));
    // O worker só tem a porta de métricas, e a imagem escreve 0.0.0.0.
    probe(closed, Some(anywhere)).await.unwrap();
    probe(anywhere, None).await.unwrap();
    assert!(probe(open, Some(closed)).await.is_err());
}

/// Com muitos pipelines parados, repetir a mesma situação e uma medida de zeros seria quase todo o trabalho do banco.
#[tokio::test(flavor = "multi_thread")]
async fn um_pipeline_quieto_nao_grava_e_o_atraso_dele_continua_na_tela() {
    use pipedeck_server::{
        db::{Get, now_ms},
        store::history,
    };
    let lab = Lab::real().await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Continuous).await.id;
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &id, PipelineAction::Start).await;
    lab.until(&admin, &id, "a cópia", |p| p.status.phase == Phase::Running && p.status.totals.read == 5).await;
    let written = async || {
        let row = sqlx::query("SELECT changed_at FROM statuses").fetch_one(lab.app.db.read()).await.unwrap();
        row.int("changed_at").unwrap()
    };
    // A vazão da cópia sai da média em 5 s, e as partes param de aparecer como ativas.
    let calm = async || now_ms() - written().await > 1_500;
    let until = Instant::now() + Duration::from_secs(20);
    while !calm().await {
        assert!(Instant::now() < until, "ele não para de gravar o mesmo");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    lab.source.insert("orders", [serde_json::json!({"id": 50, "status": "novo"})]);
    lab.until(&admin, &id, "a mudança na tela", |p| p.status.totals.read == 6).await;
    process.stop().await;

    let mut tx = lab.app.db.begin().await.unwrap();
    sqlx::query("DELETE FROM samples").execute(&mut *tx).await.unwrap();
    sqlx::query(
        "INSERT INTO samples (pipeline_id, width, at, read, delivered, rejected, read_bytes, written_bytes, lag_seconds)
         VALUES ($1, 5000, $2, 0, 0, 0, 0, 0, 0)",
    )
    .bind(id.as_str())
    .bind((now_ms() / 5_000 - 60) * 5_000)
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let samples = history::samples(&lab.app.db, Some(&id), 15 * 60_000, 5_000).await.unwrap();
    // Um minuto de silêncio é normal. Mais que isso, ninguém mediu.
    assert_eq!(samples.iter().filter(|s| s.lag_seconds == Some(0.0)).count(), 13);
}
