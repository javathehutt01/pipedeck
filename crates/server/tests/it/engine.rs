//! O servidor com o motor de verdade e conectores em memória.

use axum::http::{Method, StatusCode};
use pipedeck_core::{
    Error,
    api::PipelineAction,
    driver::Tuning,
    model::{LoadState, Phase, Pipeline, SyncMode, VerificationState},
};
use pipedeck_engine::testkit::{Fault, Memory, Point};
use pipedeck_server::Mode;
use serde_json::{Value, json};

use crate::lab::{Lab, eventually};

fn sorted(mut rows: Vec<Value>) -> Vec<Value> {
    rows.sort_by_key(|r| r["id"].as_i64());
    rows
}

#[tokio::test(flavor = "multi_thread")]
async fn um_continuo_copia_segue_as_mudancas_e_sobrevive_a_falhas() {
    let lab = Lab::real().await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Continuous).await.id;
    // O destino grava e cai antes de responder, e o worker cai antes de confirmar.
    lab.destination.faults().fail_once(Point::AfterWrite, 1);
    lab.source.faults().fail_once(Point::SourceUnit, 2);
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &id, PipelineAction::Start).await;
    lab.until(&admin, &id, "a cópia", |p| p.status.phase == Phase::Running).await;
    lab.source.update("orders", json!({"id": 1, "status": "enviado"}));
    lab.source.delete("orders", json!({"id": 2}));
    lab.source.insert("orders", [json!({"id": 9, "status": "novo"})]);
    let same = async || sorted(lab.destination.rows("orders")) == sorted(lab.source.rows("orders"));
    eventually("os dois lados iguais", same).await;
    process.stop().await;

    // Outro processo continua da posição gravada, e não copia tudo de novo.
    let app = {
        lab.source.insert("orders", [json!({"id": 10, "status": "novo"})]);
        let mut app = lab.sibling("outro").await;
        std::sync::Arc::get_mut(&mut app).unwrap().engine = pipedeck_server::run::engine();
        app
    };
    let process = lab.serve(&app, Mode::All);
    eventually("a mudança feita com tudo parado", same).await;
    let p = lab.until(&admin, &id, "a conta fechada", |p| p.status.totals.read >= 9).await;
    let t = p.status.totals;
    assert_eq!(t.imbalance(), 0, "{t:?}");
    assert_eq!(p.status.load.unwrap().number, 1);
    process.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn um_aviso_da_origem_aparece_uma_vez_em_atividade_no_pipeline_certo() {
    let lab = Lab::real().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Continuous).await;
    let mut spec = p.spec.clone();
    spec.name = "Outro".into();
    spec.streams[0].target = "outra".into();
    let (id, other) = (p.id, lab.create(&admin, spec).await.id);
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &id, PipelineAction::Start).await;
    lab.until(&admin, &id, "a cópia", |p| p.status.phase == Phase::Running).await;
    // O aviso é gravado, e a entrega seguinte cai antes de a posição passar por ele: a origem avisa de novo.
    lab.destination.faults().fail_once(Point::BeforeWrite, 1);
    let happen = |id: i64| {
        lab.source.happen(&format!("saiu:{id}"), "A partição p1 saiu da tabela.", "Refaça a carga.");
        lab.source.insert("orders", [json!({"id": id, "status": "novo"})]);
    };
    let same = async || sorted(lab.destination.rows("orders")) == sorted(lab.source.rows("orders"));
    let told = async |id: &str| {
        let page = lab.call(&admin, Method::GET, &format!("/events?pipeline={id}"), None).await.json;
        let all = page["items"].as_array().unwrap().clone();
        all.into_iter().filter(|e| e["message"].as_str().unwrap().contains("p1 saiu")).collect::<Vec<_>>()
    };
    happen(20);
    eventually("a mudança depois do aviso", same).await;
    let events = told(&id).await;
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(
        (events[0]["level"].as_str(), events[0]["message"].as_str()),
        (Some("warning"), Some("A partição p1 saiu da tabela. Refaça a carga."))
    );
    // Outro acontecimento com o mesmo texto conta.
    happen(21);
    eventually("a segunda mudança", same).await;
    assert_eq!(told(&id).await.len(), 2);
    assert!(told(&other).await.is_empty(), "o aviso foi para outro pipeline");
    process.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn um_registro_recusado_vai_para_a_fila_e_volta_consertado() {
    let lab = Lab::real().await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Continuous).await.id;
    lab.destination
        .reject_when(|_, row| (row["status"] == "grande demais").then(|| "O texto não cabe na coluna.".into()));
    lab.source.insert("orders", [json!({"id": 7, "status": "grande demais"})]);
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &id, PipelineAction::Start).await;
    let p = lab.until(&admin, &id, "a recusa", |p| p.status.dead_letters == 1).await;
    assert_eq!(p.status.totals.imbalance(), 0);
    let path = format!("/pipelines/{id}/dead-letters");
    let page = lab.call(&admin, Method::GET, &path, None).await;
    let letter = &page.json["items"][0];
    assert_eq!(
        (letter["reason"].as_str(), letter["record"]["id"].as_i64()),
        (Some("O texto não cabe na coluna."), Some(7))
    );
    let decision = |changes: Value| json!({"action": "resend", "ids": [letter["id"]], "changes": changes});
    // A chave não muda: ela diz qual linha o reenvio grava.
    let refused = lab.call(&admin, Method::POST, &path, Some(decision(json!({"id": 8})))).await;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST, "{}", refused.text);
    let sent = lab.call(&admin, Method::POST, &path, Some(decision(json!({"status": "cabe"})))).await;
    assert_eq!(sent.status, StatusCode::OK, "{}", sent.text);
    eventually("o reenvio", async || {
        lab.destination.rows("orders").iter().any(|r| r["id"] == 7 && r["status"] == "cabe")
    })
    .await;
    let p = lab.until(&admin, &id, "a fila vazia", |p| p.status.dead_letters == 0 && p.status.totals.resent == 1).await;
    assert_eq!(p.status.totals.imbalance(), 0);
    process.stop().await;
}

/// O registro da fila tem as colunas da origem, e a chave do pipeline tem o nome de depois das etapas.
#[tokio::test(flavor = "multi_thread")]
async fn o_conserto_protege_as_colunas_da_origem_que_formam_a_chave() {
    let step = |id: &str, kind: &str, config: Value| json!({"id": id, "kind": kind, "config": config});
    // As etapas, a chave no destino, o que o conserto não pode mudar e o que ele pode.
    let cases = [
        (
            step("a", "rename", json!({"columns": {"id": "status", "status": "situacao"}})),
            "status",
            &["id"][..],
            "status",
        ),
        (
            step("a", "compute", json!({"column": "chave", "expression": "concat(loja, '-', id)"})),
            "chave",
            &["id", "loja"],
            "status",
        ),
    ];
    for (step_config, key, fixed, free) in cases {
        let lab = Lab::real().await;
        let admin = lab.admin().await;
        lab.source.create_table(
            "orders",
            Memory::schema(&[("id", "int"), ("loja", "text"), ("status", "text")]),
            &["id"],
        );
        lab.source.insert("orders", [json!({"id": 7, "loja": "sul", "status": "grande demais"})]);
        lab.destination.reject_when(|_, row| {
            row.as_object().unwrap().values().any(|v| v == "grande demais").then(|| "O texto não cabe.".into())
        });
        let p = lab.pipeline(&admin, SyncMode::Continuous).await;
        let mut spec = serde_json::to_value(&p.spec).unwrap();
        spec["steps"] = json!([step_config]);
        spec["streams"][0]["keys"] = json!([key]);
        let path = format!("/pipelines/{}", p.id);
        let saved = lab.call(&admin, Method::PUT, &path, Some(json!({"spec": spec, "revision": p.revision}))).await;
        assert_eq!(saved.status, StatusCode::OK, "{}", saved.text);
        let process = lab.serve(&lab.app, Mode::All);
        lab.act(&admin, &p.id, PipelineAction::Start).await;
        lab.until(&admin, &p.id, "a recusa", |p| p.status.dead_letters == 1).await;
        let letters = format!("{path}/dead-letters");
        let page = lab.call(&admin, Method::GET, &letters, None).await;
        let id = page.json["items"][0]["id"].clone();
        let resend = async |changes: Value| {
            let body = json!({"action": "resend", "ids": [id], "changes": changes});
            lab.call(&admin, Method::POST, &letters, Some(body)).await
        };
        for column in fixed {
            let refused = resend(json!({*column: 8})).await;
            assert_eq!(refused.status, StatusCode::BAD_REQUEST, "{column}: {}", refused.text);
            assert!(refused.json["fields"][format!("changes.{column}")].is_string(), "{column}: {}", refused.text);
        }
        let sent = resend(json!({free: "cabe"})).await;
        assert_eq!(sent.status, StatusCode::OK, "{}", sent.text);
        lab.until(&admin, &p.id, "o reenvio", |p| p.status.totals.resent == 1).await;
        process.stop().await;
    }
}

/// Sem saber de onde a chave vem, o conserto poderia mudar a linha que o reenvio grava.
#[tokio::test(flavor = "multi_thread")]
async fn o_conserto_para_quando_nenhuma_coluna_da_origem_explica_a_chave() {
    let lab = Lab::real().await;
    let admin = lab.admin().await;
    lab.destination.reject_when(|_, row| (row["id"] == 3).then(|| "Não cabe.".into()));
    let p = lab.pipeline(&admin, SyncMode::Continuous).await;
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    lab.until(&admin, &p.id, "a recusa", |p| p.status.dead_letters == 1).await;
    process.stop().await;
    let path = format!("/pipelines/{}", p.id);
    let mut spec = serde_json::to_value(&p.spec).unwrap();
    spec["steps"] = json!([{"id": "a", "kind": "compute", "config": {"column": "chave", "expression": "'fixa'"}}]);
    spec["streams"][0]["keys"] = json!(["chave"]);
    let saved = lab.call(&admin, Method::PUT, &path, Some(json!({"spec": spec, "revision": p.revision}))).await;
    assert_eq!(saved.status, StatusCode::OK, "{}", saved.text);
    let letters = format!("{path}/dead-letters");
    let before = lab.call(&admin, Method::GET, &letters, None).await.json["items"][0].clone();
    let body = json!({"action": "resend", "ids": [before["id"]], "changes": {"status": "outro"}});
    let refused = lab.call(&admin, Method::POST, &letters, Some(body)).await;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST, "{}", refused.text);
    assert!(refused.json["message"].as_str().unwrap().contains("chave"), "{}", refused.text);
    assert_eq!(lab.call(&admin, Method::GET, &letters, None).await.json["items"][0], before);
}

#[tokio::test(flavor = "multi_thread")]
async fn um_batch_que_espelha_exclusoes_apaga_so_o_que_sumiu_e_a_verificacao_confirma() {
    let lab = Lab::real().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Batch).await;
    let mut spec = p.spec.clone();
    spec.sync.mirror_deletes = true;
    let body = json!({"spec": spec, "revision": p.revision});
    assert_eq!(lab.call(&admin, Method::PUT, &format!("/pipelines/{}", p.id), Some(body)).await.status, StatusCode::OK);
    let process = lab.serve(&lab.app, Mode::All);
    let done = async |number: i64| {
        lab.until(&admin, &p.id, "o fim da carga", |p| {
            p.status.load.as_ref().is_some_and(|l| l.number == number && l.state == LoadState::Done)
        })
        .await
        .status
        .load
        .unwrap()
    };
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    assert_eq!(done(1).await.delivered, 5);
    lab.source.delete("orders", json!({"id": 3}));
    lab.act(&admin, &p.id, PipelineAction::Run).await;
    let second = done(2).await;
    assert_eq!((second.removed, second.message.as_str()), (Some(1), ""));
    assert_eq!(lab.destination.rows("orders").len(), 4);
    lab.act(&admin, &p.id, PipelineAction::Verify).await;
    let path = format!("/pipelines/{}/verifications", p.id);
    eventually("a verificação", async || {
        lab.call(&admin, Method::GET, &path, None).await.json[0]["state"] == "match"
    })
    .await;
    process.stop().await;
}

/// "Reenviar todos": o destino recusa de novo o antigo, o único com a coluna grande, e aceitaria o novo, sem ela.
#[tokio::test(flavor = "multi_thread")]
async fn reenviar_todos_nao_perde_a_coluna_que_so_o_antigo_tem() {
    let lab = Lab::real().await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Continuous).await.id;
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &id, PipelineAction::Start).await;
    lab.until(&admin, &id, "a cópia", |p| p.status.phase == Phase::Running).await;
    lab.destination.reject_when(|_, row| (row["status"] == "grande").then(|| "não cabe".to_owned()));
    lab.source.update("orders", json!({"id": 1, "status": "grande"}));
    lab.until(&admin, &id, "o recusado", |p| p.status.dead_letters == 1).await;
    // O segundo recusado da mesma linha veio sem a coluna, porque ela não mudou.
    let sql =
        "INSERT INTO dead_letters (id, pipeline_id, seq, visible, stream, op, record, key_hash, reason, rejected_by,
                                         origin, state, at)
               SELECT 'f' || id, pipeline_id, seq, 1, stream, op, '{\"id\":1}', key_hash, 'outro', rejected_by, origin,
                      state, at FROM dead_letters";
    sqlx::query(sql).execute(lab.app.db.write()).await.unwrap();
    let path = format!("/pipelines/{id}/dead-letters");
    let all = json!({"action": "resend", "all": true});
    lab.call(&admin, Method::POST, &path, Some(all.clone())).await;
    let states = async || {
        let page = lab.call(&admin, Method::GET, &path, None).await;
        let items = page.json["items"].as_array().unwrap().clone();
        items.iter().map(|i| i["state"].as_str().unwrap().to_owned()).collect::<Vec<_>>()
    };
    eventually("a resposta do destino", async || !states().await.contains(&"resending".to_owned())).await;
    assert_eq!(states().await, ["waiting", "waiting"], "o novo não pode superar o antigo");
    // Com o destino consertado, os dois vão, na ordem.
    lab.destination.accept_all();
    lab.call(&admin, Method::POST, &path, Some(all)).await;
    eventually("os dois reenvios", async || states().await == ["resent", "resent"]).await;
    let row = lab.destination.rows("orders").into_iter().find(|r| r["id"] == 1).unwrap();
    assert_eq!(row["status"], "grande");
    process.stop().await;
}

/// Refazer a carga de um contínuo apaga o que saiu da entrada enquanto a posição estava perdida. Uma limpeza grande
/// espera a pessoa, que confirma refazendo a carga.
#[tokio::test(flavor = "multi_thread")]
async fn refazer_a_carga_de_um_continuo_reflete_as_exclusoes_perdidas() {
    let lab = Lab::real().await;
    let admin = lab.admin().await;
    lab.source.insert("orders", (5..200).map(|n| json!({"id": n, "status": "pago"})));
    let p = lab.pipeline(&admin, SyncMode::Continuous).await;
    let mut spec = p.spec.clone();
    spec.sync.mirror_deletes = true;
    let body = json!({"spec": spec, "revision": p.revision});
    assert_eq!(lab.call(&admin, Method::PUT, &format!("/pipelines/{}", p.id), Some(body)).await.status, StatusCode::OK);
    let process = lab.serve(&lab.app, Mode::All);
    let done = async |number: i64| {
        let done = |p: &Pipeline| {
            let load = p.status.load.as_ref();
            p.status.phase == Phase::Running && load.is_some_and(|l| l.number == number && l.state == LoadState::Done)
        };
        lab.until(&admin, &p.id, "o fim da carga", done).await.status.load.unwrap()
    };
    // O que sai com o pipeline parado e o log perdido nunca chega como exclusão.
    let lose = async |ids: std::ops::Range<i64>| {
        lab.act(&admin, &p.id, PipelineAction::Stop).await;
        lab.until(&admin, &p.id, "a parada", |p| p.status.phase == Phase::Stopped).await;
        ids.for_each(|id| lab.source.delete("orders", json!({"id": id})));
        lab.source.truncate_log();
    };
    let reload = async |query: &str| {
        let answer = lab.call(&admin, Method::POST, &format!("/pipelines/{}/reload{query}", p.id), None).await;
        assert_eq!(answer.status, StatusCode::OK, "{}", answer.text);
    };
    let said = async |text: &str| {
        let events = lab.call(&admin, Method::GET, &format!("/events?pipeline={}", p.id), None).await.text;
        events.matches(text).count()
    };
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    assert_eq!(done(1).await.removed, Some(0));

    lose(0..20).await;
    reload("").await;
    let second = done(2).await;
    assert_eq!((second.removed, second.message.as_str()), (Some(20), ""));
    assert_eq!(lab.destination.rows("orders").len(), 180);
    assert_eq!(said("A carga 2 terminou. A limpeza apagou 20 registros do destino.").await, 1);

    lose(20..150).await;
    reload("").await;
    let third = done(3).await;
    assert_eq!(third.removed, None);
    assert!(third.message.contains("apagaria 130 de 180 linhas"), "{third:?}");
    assert!(third.can_confirm && !second.can_confirm, "{third:?}");
    let loads = lab.call(&admin, Method::GET, &format!("/pipelines/{}/loads", p.id), None).await.json;
    let can: Vec<_> = loads.as_array().unwrap().iter().map(|l| l["can_confirm"].as_bool()).collect();
    assert_eq!(can, [Some(true), Some(false), Some(false)]);
    assert_eq!(lab.destination.rows("orders").len(), 180);
    // Um reinício repete a decisão, e não o aviso nem a limpeza.
    lab.act(&admin, &p.id, PipelineAction::Stop).await;
    lab.until(&admin, &p.id, "a parada", |p| p.status.phase == Phase::Stopped).await;
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    assert_eq!(done(3).await.message, third.message);
    assert_eq!(said("A carga 3 terminou. A limpeza do destino não rodou: A limpeza apagaria").await, 1);

    reload("?confirm_sweep=true").await;
    let fourth = done(4).await;
    assert_eq!((fourth.removed, fourth.can_confirm), (Some(130), false));
    assert_eq!(lab.destination.rows("orders").len(), 50);
    process.stop().await;
}

/// A posição se perde no meio da cópia, e alguém conserta o conector. O contínuo continua a mesma carga, e o fim dela não
/// pode ficar escondido atrás da falha: é ele que diz o que a limpeza apagou.
#[tokio::test(flavor = "multi_thread")]
async fn uma_carga_que_falhou_e_continuou_ainda_diz_como_terminou() {
    let lab = Lab::real().await;
    let admin = lab.admin().await;
    lab.destination.set_tuning(Tuning { rows: 2, bytes: 1 << 20, wait: std::time::Duration::from_millis(5) });
    let p = lab.pipeline(&admin, SyncMode::Continuous).await;
    let mut spec = p.spec.clone();
    spec.sync.mirror_deletes = true;
    let path = format!("/pipelines/{}", p.id);
    let body = json!({"spec": spec, "revision": p.revision});
    assert_eq!(lab.call(&admin, Method::PUT, &path, Some(body)).await.status, StatusCode::OK);
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    let state = |p: &Pipeline, number: i64, state: LoadState| {
        p.status.load.as_ref().is_some_and(|l| l.number == number && l.state == state)
    };
    lab.until(&admin, &p.id, "a primeira carga", |p| state(p, 1, LoadState::Done)).await;
    lab.act(&admin, &p.id, PipelineAction::Stop).await;
    lab.until(&admin, &p.id, "a parada", |p| p.status.phase == Phase::Stopped).await;
    lab.source.delete("orders", json!({"id": 3}));
    lab.source.truncate_log();
    let lost = Error::position_lost("O endereço agora leva a outro servidor.");
    lab.source.faults().once(Point::SourceUnit, 2, Fault::Error(lost));
    lab.act(&admin, &p.id, PipelineAction::Reload).await;
    lab.until(&admin, &p.id, "a falha", |p| p.status.phase == Phase::Failed && state(p, 2, LoadState::Failed)).await;

    lab.act(&admin, &p.id, PipelineAction::Start).await;
    let p = lab
        .until(&admin, &p.id, "o fim da carga 2", |p| {
            p.status.phase == Phase::Running && lab.destination.rows("orders").len() == 4
        })
        .await;
    eventually("o resultado da carga", async || {
        let load = lab.get(&admin, &p.id).await.status.load.unwrap();
        (load.number, load.state, load.removed) == (2, LoadState::Done, Some(1))
    })
    .await;
    let events = lab.call(&admin, Method::GET, &format!("/events?pipeline={}", p.id), None).await.text;
    assert_eq!(events.matches("A carga 2 terminou. A limpeza apagou 1 registro do destino.").count(), 1, "{events}");
    process.stop().await;
}

/// Apagar um pipeline e criar outro igual é comum. As linhas do antigo que saíram da entrada ficam na tabela, e a primeira
/// carga do novo não pode dizer só que deu certo.
#[tokio::test(flavor = "multi_thread")]
async fn um_pipeline_recriado_avisa_das_linhas_que_o_antigo_deixou() {
    let lab = Lab::real().await;
    let admin = lab.admin().await;
    let mut spec = lab.pipeline(&admin, SyncMode::Continuous).await.spec;
    let list = lab.call(&admin, Method::GET, "/pipelines", None).await;
    let old = list.json[0]["id"].as_str().unwrap().to_owned();
    let process = lab.serve(&lab.app, Mode::All);
    let done = |p: &Pipeline| p.status.load.as_ref().is_some_and(|l| l.state == LoadState::Done);
    lab.act(&admin, &old, PipelineAction::Start).await;
    lab.until(&admin, &old, "a carga do antigo", done).await;
    let path = format!("/pipelines/{old}");
    lab.call(&admin, Method::DELETE, &path, None).await;
    eventually("o antigo some", async || {
        lab.call(&admin, Method::GET, &path, None).await.status == StatusCode::NOT_FOUND
    })
    .await;
    lab.source.delete("orders", json!({"id": 3}));

    spec.sync.mirror_deletes = true;
    let new = lab.create(&admin, spec).await.id;
    lab.act(&admin, &new, PipelineAction::Start).await;
    let p = lab.until(&admin, &new, "a carga do novo", done).await;
    let load = p.status.load.unwrap();
    assert!(load.removed == Some(0) && load.message.contains("orders já tinha linhas"), "{load:?}");
    let events = lab.call(&admin, Method::GET, &format!("/events?pipeline={new}"), None).await.text;
    assert!(events.contains("A cópia inicial terminou. orders já tinha linhas"), "{events}");
    // A verificação que o aviso promete acha a linha que sobrou.
    let p = lab
        .until(&admin, &new, "a verificação", |p| {
            p.status.last_verification.as_ref().is_some_and(|v| v.state != VerificationState::Running)
        })
        .await;
    let found = p.status.last_verification.unwrap();
    assert_eq!((found.missing, found.extra), (0, 1), "{found:?}");
    process.stop().await;
}
