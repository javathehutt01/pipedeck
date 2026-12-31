//! O que acontece quando a pessoa muda algo no meio de uma falha, de uma carga ou de uma exclusão.

use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use axum::http::{Method, StatusCode};
use pipedeck_core::{
    Error, ErrorKind,
    api::PipelineAction,
    driver::Tuning,
    model::{AccessRole, LoadState, Phase, Pipeline, PipelineSpec, Rates, Role, SyncMode, VerificationState, Want},
};
use pipedeck_engine::testkit::Point;
use pipedeck_server::{Mode, db::Get};
use serde_json::json;
use tokio::sync::Notify;

use crate::lab::{Answer, Fault, Lab, eventually, spec};

async fn save(lab: &Lab, who: &str, p: &Pipeline, spec: &PipelineSpec) -> Answer {
    let body = json!({"spec": spec, "revision": lab.get(who, &p.id).await.revision});
    let saved = lab.call(who, Method::PUT, &format!("/pipelines/{}", p.id), Some(body)).await;
    assert_eq!(saved.status, StatusCode::OK, "{}", saved.text);
    saved
}

async fn count(lab: &Lab, sql: &'static str) -> i64 {
    sqlx::query(sql).fetch_one(lab.app.db.read()).await.unwrap().int("n").unwrap()
}

/// O worker tem outra chave mestra, ou o banco perdeu os segredos. Esperar não resolve, e a tela precisa dizer isso.
#[tokio::test(flavor = "multi_thread")]
async fn um_segredo_que_nao_abre_para_o_pipeline_e_diz_por_que() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Continuous).await.id;
    sqlx::query("UPDATE secrets SET sealed = $1").bind(vec![1_u8; 60]).execute(lab.app.db.write()).await.unwrap();
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &id, PipelineAction::Start).await;
    let p = lab.until(&admin, &id, "a falha", |p| p.status.phase == Phase::Failed).await;
    assert_eq!((p.status.error, p.status.worker), (Some(ErrorKind::Invalid), None));
    assert!(p.status.fix.is_some());
    assert!(lab.script.runs().is_empty());
    process.stop().await;
}

/// O conserto chega depois que o motor usou a senha velha e antes de a falha ser gravada.
#[tokio::test(flavor = "multi_thread")]
async fn um_conserto_que_chega_junto_com_a_falha_nao_se_perde() {
    // O worker só ouve a pessoa a cada 3 s, e por isso a falha é gravada antes do aviso.
    let lab = Lab::with(|o| o.timings.poll = Duration::from_secs(3)).await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Continuous).await;
    let wake = Arc::new(Notify::new());
    lab.script.fault(1, Fault::Freeze(wake.clone()));
    lab.script.fault(2, Fault::Fail(Error::denied("A origem recusou a senha.")));
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    let process = lab.serve(&lab.app, Mode::All);
    eventually("a execução", async || lab.script.runs().len() == 1).await;
    let body = json!({"name": "Loja", "kind": "memory", "role": "source", "config": {"address": "Loja.interno"},
                      "secrets": {"password": "nova"}});
    let saved = lab.call(&admin, Method::PUT, &format!("/connectors/{}", p.source.id), Some(body)).await;
    assert_eq!(saved.status, StatusCode::OK, "{}", saved.text);
    wake.notify_one();
    lab.until(&admin, &p.id, "a volta com a senha nova", |p| p.status.phase == Phase::Running).await;
    process.stop().await;
}

/// Um batch que só esperava o horário vira contínuo antes da primeira carga.
#[tokio::test(flavor = "multi_thread")]
async fn a_copia_de_um_batch_que_virou_continuo_tem_numero_e_pode_ser_refeita() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Batch).await;
    let mut spec = p.spec.clone();
    (spec.sync.schedule, spec.sync.wait_first) = (Some("0 2 * * *".into()), true);
    save(&lab, &admin, &p, &spec).await;
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    assert_eq!(lab.get(&admin, &p.id).await.status.phase, Phase::Idle);
    spec.sync = pipedeck_core::model::SyncSpec { mode: SyncMode::Continuous, ..Default::default() };
    save(&lab, &admin, &p, &spec).await;
    let process = lab.serve(&lab.app, Mode::All);
    let first = lab.until(&admin, &p.id, "a cópia", |p| p.status.phase == Phase::Running).await;
    assert_eq!(first.status.load.map(|l| l.number), Some(1));
    lab.act(&admin, &p.id, PipelineAction::Reload).await;
    eventually("a segunda cópia", async || lab.script.runs().len() == 2).await;
    let runs: Vec<_> = lab.script.runs().iter().map(|r| (r.1, r.2)).collect();
    assert_eq!(runs, [(1, true), (2, true)], "refazer a carga precisa copiar tudo de novo");
    process.stop().await;
}

/// A pessoa renomeia o pipeline depois do horário e antes de a agenda olhar.
#[tokio::test(flavor = "multi_thread")]
async fn salvar_o_pipeline_nao_apaga_um_horario_vencido() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Batch).await;
    let mut spec = p.spec.clone();
    (spec.sync.schedule, spec.sync.wait_first) = (Some("0 2 * * *".into()), true);
    save(&lab, &admin, &p, &spec).await;
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    let late = pipedeck_server::db::now_ms() - 60_000;
    sqlx::query("UPDATE pipelines SET next_run = $1").bind(late).execute(lab.app.db.write()).await.unwrap();
    spec.name = "Outro nome".into();
    save(&lab, &admin, &p, &spec).await;
    let process = lab.serve(&lab.app, Mode::All);
    let p = lab
        .until(&admin, &p.id, "a carga do horário vencido", |p| {
            p.status.load.as_ref().is_some_and(|l| l.state == LoadState::Done)
        })
        .await;
    assert!(p.status.next_run.unwrap() > chrono::Utc::now());
    process.stop().await;
}

/// O worker lê o pedido em várias consultas. Uma mudança no meio não pode misturar a especificação velha com a carga
/// nova: a carga nova continuaria da posição da velha.
#[tokio::test(flavor = "multi_thread")]
async fn uma_mudanca_no_meio_da_leitura_nao_mistura_duas_revisoes() {
    let lab = Lab::new().await;
    if !lab.app.db.is_postgres() {
        eprintln!("sem PIPEDECK_TEST_STATE: a leitura do SQLite já é uma foto só");
        return;
    }
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Continuous).await;
    lab.script.pace(100);
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    // A leitura para nos segredos, depois da especificação e antes da carga.
    let mut lock = lab.app.db.begin().await.unwrap();
    sqlx::query("LOCK TABLE secrets IN ACCESS EXCLUSIVE MODE").execute(&mut *lock).await.unwrap();
    let process = lab.serve(&lab.app, Mode::All);
    eventually("o worker no meio da leitura", async || {
        count(&lab, "SELECT COUNT(*) AS n FROM pg_locks WHERE NOT granted AND relation = 'secrets'::regclass").await > 0
    })
    .await;
    let mut spec = p.spec.clone();
    spec.streams[0].target = "pedidos".into();
    save(&lab, &admin, &p, &spec).await;
    lock.commit().await.unwrap();
    lab.until(&admin, &p.id, "a cópia", |p| p.status.phase == Phase::Running).await;
    let runs = lab.script.runs();
    let targets = lab.script.targets.lock().unwrap().clone();
    let second: Vec<_> = runs.iter().zip(&targets).filter(|(r, _)| r.1 == 2).map(|(r, t)| (r.2, t.as_str())).collect();
    assert_eq!(second, [(true, "pedidos")], "{runs:?} {targets:?}");
    process.stop().await;
}

/// Pipelines que não podem ser verificados não tomam a vez dos outros.
#[tokio::test(flavor = "multi_thread")]
async fn a_verificacao_automatica_alcanca_todos() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let first = lab.pipeline(&admin, SyncMode::Batch).await;
    let mut last = String::new();
    for n in 0..22 {
        let mut spec = first.spec.clone();
        spec.name = format!("P{n}");
        spec.verify_every_hours = 1;
        if n < 21 {
            spec.streams[0].keys.clear();
        }
        last = lab.create(&admin, spec).await.id;
    }
    for sql in [
        "UPDATE pipelines SET want = 'running', created_at = 1",
        "UPDATE statuses SET phase = 'idle'",
        "INSERT INTO commits (pipeline_id, epoch, seq, position, totals, load_number, at)
         SELECT id, 1, 1, 'null', '{}', 1, 1 FROM pipelines",
    ] {
        sqlx::query(sql).execute(lab.app.db.write()).await.unwrap();
    }
    let process = lab.serve(&lab.app, Mode::Server);
    let path = format!("/pipelines/{last}/verifications");
    eventually("a verificação do último", async || {
        lab.call(&admin, Method::GET, &path, None).await.json.as_array().is_some_and(|v| !v.is_empty())
    })
    .await;
    process.stop().await;
}

/// Cem pipelines quietos não podem custar cem gravações por segundo.
#[tokio::test(flavor = "multi_thread")]
async fn um_pipeline_quieto_quase_nao_escreve_no_estado() {
    let lab = Lab::with(|o| o.timings.sample = Duration::from_millis(1500)).await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Continuous).await.id;
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &id, PipelineAction::Start).await;
    lab.until(&admin, &id, "o fim da cópia", |p| {
        p.status.phase == Phase::Running && p.status.load.as_ref().is_some_and(|l| l.state == LoadState::Done)
    })
    .await;
    // A taxa olha os últimos 5 s. Enquanto ela cai, há uma gravação por medida. Depois do zero, nada mais muda.
    // A espera conta leituras, e não segundos: uma pausa da máquina para o worker e o teste juntos.
    let (mut writes, mut same, mut last) = (0, 0, 0);
    let until = std::time::Instant::now() + Duration::from_secs(40);
    while same < 300 || lab.get(&admin, &id).await.status.rates != Rates::default() {
        assert!(std::time::Instant::now() < until, "ainda grava depois de {writes} gravações");
        let now = count(&lab, "SELECT changed_at AS n FROM statuses").await;
        (writes, same) = if now == last { (writes, same + 1) } else { (writes + 1, 0) };
        last = now;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(writes <= 15, "{writes} gravações até a taxa chegar a zero");
    process.stop().await;
}

/// Ligar "refletir exclusões" no meio de uma carga: as linhas de antes não têm o número dela.
#[tokio::test(flavor = "multi_thread")]
async fn ligar_a_limpeza_no_meio_da_carga_nao_apaga_o_que_ela_ja_trouxe() {
    let lab = Lab::real().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Batch).await;
    lab.source.insert("orders", (5..40).map(|n| json!({"id": n, "status": "pago"})));
    lab.destination.set_tuning(Tuning { rows: 4, bytes: 1 << 20, wait: Duration::from_millis(1) });
    hang(&lab);
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    lab.until(&admin, &p.id, "o meio da carga", |p| p.status.totals.delivered >= 8).await;
    let mut spec = p.spec.clone();
    spec.sync.mirror_deletes = true;
    save(&lab, &admin, &p, &spec).await;
    lab.until(&admin, &p.id, "o fim", |p| {
        p.status.phase == Phase::Idle && p.status.load.as_ref().is_some_and(|l| l.state == LoadState::Done)
    })
    .await;
    assert_eq!(lab.destination.rows("orders").len(), 40);
    process.stop().await;
}

/// A origem para de responder depois de alguns passos, até a execução do motor acabar. A carga não termina antes da
/// mudança que o teste faz, por mais lenta que a máquina esteja.
fn hang(lab: &Lab) {
    lab.source.faults().once(Point::SourceUnit, 5, pipedeck_engine::testkit::Fault::Hang);
}

/// Um batch de 40 linhas com a limpeza ligada, parado no meio da primeira carga.
async fn halfway(lab: &Lab, admin: &str) -> Pipeline {
    let p = lab.pipeline(admin, SyncMode::Batch).await;
    let mut spec = p.spec.clone();
    spec.sync.mirror_deletes = true;
    save(lab, admin, &p, &spec).await;
    lab.source.insert("orders", (5..40).map(|n| json!({"id": n, "status": "pago"})));
    lab.destination.set_tuning(Tuning { rows: 4, bytes: 1 << 20, wait: Duration::from_millis(1) });
    hang(lab);
    lab.act(admin, &p.id, PipelineAction::Start).await;
    lab.until(admin, &p.id, "o meio da carga", |p| p.status.totals.delivered >= 8).await
}

async fn done(lab: &Lab, who: &str, id: &str, number: i64) -> Pipeline {
    lab.until(who, id, "o fim da carga", |p| {
        p.status.load.as_ref().is_some_and(|l| l.number == number && l.state == LoadState::Done)
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn desligar_e_ligar_a_limpeza_na_mesma_carga_nao_apaga_nada() {
    let lab = Lab::real().await;
    let admin = lab.admin().await;
    let process = lab.serve(&lab.app, Mode::All);
    let p = halfway(&lab, &admin).await;
    let mut spec = p.spec.clone();
    for (mirror, load) in [(false, 2), (true, 3)] {
        spec.sync.mirror_deletes = mirror;
        if load == 2 {
            hang(&lab);
        }
        save(&lab, &admin, &p, &spec).await;
        lab.until(&admin, &p.id, "a carga nova", |p| {
            p.status.load.as_ref().is_some_and(|l| l.number == load && l.delivered >= 8)
        })
        .await;
    }
    let end = done(&lab, &admin, &p.id, 3).await;
    assert_eq!(end.status.load.unwrap().removed, Some(0));
    assert_eq!(lab.destination.rows("orders").len(), 40);
    process.stop().await;
}

/// O conector pode passar a apontar para outro banco, e as linhas de lá não têm a marca desta carga.
#[tokio::test(flavor = "multi_thread")]
async fn mudar_o_conector_no_meio_da_carga_deixa_a_limpeza_para_a_proxima() {
    let lab = Lab::real().await;
    let admin = lab.admin().await;
    let process = lab.serve(&lab.app, Mode::All);
    let p = halfway(&lab, &admin).await;
    let body = json!({"name": "Loja", "kind": "memory", "role": "source", "config": {"address": "Loja.interno"},
                      "secrets": {"password": "nova"}});
    let saved = lab.call(&admin, Method::PUT, &format!("/connectors/{}", p.source.id), Some(body)).await;
    assert_eq!(saved.status, StatusCode::OK, "{}", saved.text);
    let first = done(&lab, &admin, &p.id, 1).await.status.load.unwrap();
    assert_eq!(first.removed, None);
    assert!(first.message.contains("no meio da carga"), "{first:?}");
    assert_eq!(lab.destination.rows("orders").len(), 40);
    lab.act(&admin, &p.id, PipelineAction::Run).await;
    let second = done(&lab, &admin, &p.id, 2).await.status.load.unwrap();
    assert_eq!((second.removed, second.message.as_str()), (Some(0), ""));
    process.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn mudar_o_que_a_carga_grava_no_meio_dela_abre_outra() {
    let lab = Lab::real().await;
    let admin = lab.admin().await;
    let process = lab.serve(&lab.app, Mode::All);
    let p = halfway(&lab, &admin).await;
    let mut spec = p.spec.clone();
    spec.name = "Só o nome".into();
    save(&lab, &admin, &p, &spec).await;
    assert_eq!(lab.get(&admin, &p.id).await.status.load.unwrap().number, 1, "o nome não muda a carga");
    spec.steps = serde_json::from_value(
        json!([{"id": "a", "kind": "select", "config": {"mode": "drop", "columns": ["status"]}}]),
    )
    .unwrap();
    save(&lab, &admin, &p, &spec).await;
    done(&lab, &admin, &p.id, 2).await;
    let rows = lab.destination.rows("orders");
    assert_eq!(rows.iter().filter(|r| r["_pipedeck_load"] == 2).count(), 40, "{rows:?}");
    process.stop().await;
}

/// Uma carga nova do contínuo não vê o que saiu da origem enquanto a posição estava perdida.
#[tokio::test(flavor = "multi_thread")]
async fn refazer_a_carga_do_continuo_avisa_do_que_pode_ter_sobrado() {
    let lab = Lab::real().await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Continuous).await.id;
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &id, PipelineAction::Start).await;
    done(&lab, &admin, &id, 1).await;
    lab.act(&admin, &id, PipelineAction::Stop).await;
    lab.until(&admin, &id, "a parada", |p| p.status.phase == Phase::Stopped).await;
    assert!(lab.get(&admin, &id).await.status.last_verification.is_none(), "a primeira carga não deixa sobras");
    lab.source.delete("orders", json!({"id": 2}));
    lab.source.truncate_log();
    lab.act(&admin, &id, PipelineAction::Reload).await;
    done(&lab, &admin, &id, 2).await;
    let p = lab
        .until(&admin, &id, "a verificação", |p| {
            p.status.last_verification.as_ref().is_some_and(|v| v.state == VerificationState::Mismatch)
        })
        .await;
    assert_eq!(p.status.last_verification.unwrap().extra, 1);
    assert_eq!(warnings(&lab, &admin, &id, "podem continuar na saída").await, 1);
    let home = lab.call(&admin, Method::GET, "/overview", None).await;
    assert!(home.json["attention"].to_string().contains("sobram 1"), "{}", home.text);
    process.stop().await;
}

async fn warnings(lab: &Lab, who: &str, id: &str, text: &str) -> usize {
    let events = lab.call(who, Method::GET, &format!("/events?pipeline={id}&level=warning"), None).await;
    let items = events.json["items"].as_array().unwrap().clone();
    items.iter().filter(|e| e["message"].as_str().unwrap().contains(text)).count()
}

#[tokio::test(flavor = "multi_thread")]
async fn sem_verificacao_o_aviso_da_carga_refeita_diz_o_que_fazer() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let mut spec = lab.pipeline(&admin, SyncMode::Continuous).await.spec;
    (spec.name, spec.streams[0].keys) = ("Sem chave".into(), Vec::new());
    let id = lab.create(&admin, spec).await.id;
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &id, PipelineAction::Start).await;
    done(&lab, &admin, &id, 1).await;
    lab.act(&admin, &id, PipelineAction::Reload).await;
    let p = done(&lab, &admin, &id, 2).await;
    assert!(p.status.last_verification.is_none());
    assert_eq!(warnings(&lab, &admin, &id, "Nenhum objeto deste pipeline tem chave.").await, 1);
    process.stop().await;
}

// ---------------------------------------------------------------- apagar

/// O endereço estava errado, e o pipeline nunca rodou. Não há nada na origem para limpar.
#[tokio::test(flavor = "multi_thread")]
async fn um_pipeline_que_nunca_rodou_some_sem_a_origem() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Continuous).await;
    lab.down.store(true, Ordering::Relaxed);
    let process = lab.serve(&lab.app, Mode::All);
    let path = format!("/pipelines/{}", p.id);
    assert_eq!(lab.call(&admin, Method::DELETE, &path, None).await.status, StatusCode::ACCEPTED);
    eventually("o fim do pipeline", async || {
        lab.call(&admin, Method::GET, &path, None).await.status == StatusCode::NOT_FOUND
    })
    .await;
    process.stop().await;
}

/// Um batch não deixa nada na origem. Trocar a origem morta dele precisa soltar o conector.
#[tokio::test(flavor = "multi_thread")]
async fn um_batch_que_troca_de_origem_solta_o_conector_antigo() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Batch).await;
    lab.down.store(true, Ordering::Relaxed);
    let mut spec = p.spec.clone();
    spec.source_id = lab.connector(&admin, "Loja nova", "memory", Role::Source).await;
    save(&lab, &admin, &p, &spec).await;
    let gone = lab.call(&admin, Method::DELETE, &format!("/connectors/{}", p.source.id), None).await;
    assert_eq!(gone.status, StatusCode::NO_CONTENT, "{}", gone.text);
}

#[tokio::test(flavor = "multi_thread")]
async fn um_admin_apaga_a_forca_e_a_auditoria_diz_o_que_ficou() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let editor = lab.person(&admin, "edu", AccessRole::Editor).await;
    let p = lab.pipeline(&admin, SyncMode::Continuous).await;
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    lab.until(&admin, &p.id, "a execução", |p| p.status.phase == Phase::Running).await;
    lab.down.store(true, Ordering::Relaxed);
    let path = format!("/pipelines/{}", p.id);
    assert_eq!(lab.call(&admin, Method::DELETE, &path, None).await.status, StatusCode::ACCEPTED);
    lab.until(&admin, &p.id, "o aviso", |p| p.status.message.contains("não foi limpa")).await;

    let force = format!("{path}?force=true");
    assert_eq!(lab.call(&editor, Method::DELETE, &force, None).await.status, StatusCode::FORBIDDEN);
    assert_eq!(lab.call(&admin, Method::DELETE, &path, None).await.status, StatusCode::CONFLICT);
    let done = lab.call(&admin, Method::DELETE, &force, None).await;
    assert_eq!(done.status, StatusCode::OK, "{}", done.text);
    let left = &done.json["leftovers"][0];
    assert_eq!((left["connector"]["name"].as_str(), left["items"][0]["name"].as_str()), (Some("Loja"), Some(&*p.slug)));
    assert_eq!(lab.call(&admin, Method::GET, &path, None).await.status, StatusCode::NOT_FOUND);
    assert_eq!(lab.call(&admin, Method::DELETE, &force, None).await.status, StatusCode::NOT_FOUND);

    let audit = lab.call(&admin, Method::GET, "/audit?action=pipeline.force_delete", None).await;
    let command = format!("APAGUE {}", p.slug);
    assert!(audit.json["items"][0]["changes"].to_string().contains(&command), "{}", audit.text);
    let events = lab.call(&admin, Method::GET, &format!("/events?pipeline={}", p.id), None).await;
    assert!(events.json["items"].as_array().unwrap().iter().any(|e| e["message"].to_string().contains(&command)));
    // O conector não fica preso a um pipeline que não existe mais.
    let free = lab.call(&admin, Method::DELETE, &format!("/connectors/{}", p.source.id), None).await;
    assert_eq!(free.status, StatusCode::NO_CONTENT, "{}", free.text);
    process.stop().await;
}

/// Apagar à força com o pipeline em execução: o worker para sozinho e solta a vaga.
#[tokio::test(flavor = "multi_thread")]
async fn apagar_a_forca_para_quem_esta_rodando_e_leva_as_limpezas_antigas() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Continuous).await;
    let other = lab.create(&admin, spec("Vizinho", &p.source.id, &p.destination.id, SyncMode::Continuous)).await;
    let process = lab.serve(&lab.app, Mode::All);
    for id in [&p.id, &other.id] {
        lab.act(&admin, id, PipelineAction::Start).await;
        lab.until(&admin, id, "a execução", |p| p.status.phase == Phase::Running).await;
    }
    // A origem antiga morreu, e o pipeline já usa outra.
    lab.down.store(true, Ordering::Relaxed);
    let mut moved = p.spec.clone();
    moved.source_id = lab.connector(&admin, "Loja nova", "memory", Role::Source).await;
    save(&lab, &admin, &p, &moved).await;
    lab.until(&admin, &p.id, "a volta", |p| p.status.phase == Phase::Running && p.status.worker.is_some()).await;
    let done = lab.call(&admin, Method::DELETE, &format!("/pipelines/{}?force=true", p.id), None).await;
    assert_eq!(done.status, StatusCode::OK, "{}", done.text);
    let names: Vec<&str> =
        done.json["leftovers"].as_array().unwrap().iter().map(|l| l["connector"]["name"].as_str().unwrap()).collect();
    assert_eq!(names, ["Loja nova", "Loja"]);
    assert_eq!(count(&lab, "SELECT COUNT(*) AS n FROM cleanups").await, 0);
    let mine = async || {
        let workers = lab.call(&admin, Method::GET, "/metrics", None).await.text;
        workers.lines().any(|l| l == "pipedeck_worker_pipelines 1")
    };
    eventually("a vaga livre", mine).await;
    // O vizinho não percebeu nada.
    let calm = lab.get(&admin, &other.id).await;
    assert_eq!((calm.want, calm.status.phase), (Want::Running, Phase::Running));
    process.stop().await;
}

/// O pipeline já sumiu, e a limpeza dele segura o conector de uma origem que não volta.
#[tokio::test(flavor = "multi_thread")]
async fn um_admin_solta_um_conector_preso_por_uma_limpeza() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let editor = lab.person(&admin, "edu", AccessRole::Editor).await;
    let p = lab.pipeline(&admin, SyncMode::Continuous).await;
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    lab.until(&admin, &p.id, "a execução", |p| p.status.phase == Phase::Running).await;
    let mut moved = p.spec.clone();
    moved.source_id = lab.connector(&admin, "Loja nova", "memory", Role::Source).await;
    lab.down.store(true, Ordering::Relaxed);
    save(&lab, &admin, &p, &moved).await;
    lab.until(&admin, &p.id, "a volta", |p| p.status.phase == Phase::Running && p.revision == 2).await;
    // A origem nova responde, e o pipeline some do jeito normal. A antiga continua fora.
    sqlx::query("UPDATE pipelines SET mode = 'batch', deleting = 1, want = 'stopped', spec = REPLACE(spec, 'continuous', 'batch')")
        .execute(lab.app.db.write())
        .await
        .unwrap();
    eventually("o fim do pipeline", async || count(&lab, "SELECT COUNT(*) AS n FROM pipelines").await == 0).await;
    let path = format!("/connectors/{}", p.source.id);
    assert_eq!(lab.call(&admin, Method::DELETE, &path, None).await.status, StatusCode::CONFLICT);
    let force = format!("{path}?force=true");
    assert_eq!(lab.call(&editor, Method::DELETE, &force, None).await.status, StatusCode::FORBIDDEN);
    // Um conector em uso não sai nem à força.
    let used = lab.create(&admin, spec("Usa", &p.source.id, &p.destination.id, SyncMode::Batch)).await;
    assert_eq!(lab.call(&admin, Method::DELETE, &force, None).await.status, StatusCode::CONFLICT);
    lab.call(&admin, Method::DELETE, &format!("/pipelines/{}?force=true", used.id), None).await;

    let done = lab.call(&admin, Method::DELETE, &force, None).await;
    assert_eq!(done.status, StatusCode::OK, "{}", done.text);
    let left = &done.json["leftovers"][0];
    assert_eq!((left["connector"]["name"].as_str(), left["items"][0]["name"].as_str()), (Some("Loja"), Some(&*p.slug)));
    assert_eq!(lab.call(&admin, Method::GET, &path, None).await.status, StatusCode::NOT_FOUND);
    let audit = lab.call(&admin, Method::GET, "/audit?action=connector.force_delete", None).await;
    assert!(audit.json["items"][0]["changes"].to_string().contains(&format!("APAGUE {}", p.slug)), "{}", audit.text);
    process.stop().await;
}
