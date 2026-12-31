//! O que mudar um conector faz com os pipelines que o usam.

use axum::http::{Method, StatusCode};
use pipedeck_core::{
    api::PipelineAction,
    model::{Phase, Pipeline, SyncMode, Want},
};
use pipedeck_server::Mode;
use serde_json::{Value, json};

use crate::lab::{Answer, Lab, eventually};

/// O corpo de um salvar, com o segredo digitado de novo: o endereço pode ter mudado.
fn body(p: &Pipeline, source: bool, config: Value) -> Value {
    let (name, kind, role) = if source { ("Loja", "memory", "source") } else { ("Painel", "other", "destination") };
    let id = if source { &p.source.id } else { &p.destination.id };
    json!({"id": id, "name": name, "kind": kind, "role": role, "config": config, "secrets": {"password": "nova"}})
}

async fn save(lab: &Lab, who: &str, body: &Value) -> Answer {
    lab.call(who, Method::PUT, &format!("/connectors/{}", body["id"].as_str().unwrap()), Some(body.clone())).await
}

async fn impact(lab: &Lab, who: &str, body: &Value) -> Value {
    let path = format!("/connectors/{}/impact", body["id"].as_str().unwrap());
    let answer = lab.call(who, Method::POST, &path, Some(body.clone())).await;
    assert_eq!(answer.status, StatusCode::OK, "{}", answer.text);
    answer.json
}

async fn events(lab: &Lab, who: &str, p: &Pipeline) -> String {
    lab.call(who, Method::GET, &format!("/events?pipeline={}", p.id), None).await.text
}

fn load(p: &Pipeline) -> i64 {
    p.status.load.as_ref().unwrap().number
}

#[tokio::test(flavor = "multi_thread")]
async fn trocar_o_lugar_da_saida_copia_tudo_de_novo_e_avisa_antes() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Continuous).await;
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    lab.until(&admin, &p.id, "a execução", |p| p.status.phase == Phase::Running).await;
    let moved = body(&p, false, json!({"address": "outro.interno"}));
    let listed = json!([{"id": p.id, "name": "Pedidos"}]);
    assert_eq!(impact(&lab, &admin, &moved).await, json!({"reloads": listed, "next_load": []}));
    assert_eq!(load(&lab.get(&admin, &p.id).await), 1, "perguntar não muda nada");
    let saved = save(&lab, &admin, &moved).await;
    assert_eq!((saved.status, &saved.json["reloads"]), (StatusCode::OK, &listed), "{}", saved.text);
    lab.until(&admin, &p.id, "a carga nova", |p| load(p) == 2 && p.status.phase == Phase::Running).await;
    // A posição antiga não vale no lugar novo: a segunda execução começa do zero.
    let runs = || lab.script.runs().iter().map(|r| (r.1, r.2)).collect::<Vec<_>>();
    eventually("a segunda execução", async || runs() == [(1, true), (2, true)]).await;
    let told = events(&lab, &admin, &p).await;
    assert!(told.contains("O conector Painel mudou de lugar. O pipeline vai copiar tudo de novo."), "{told}");
    let audit = lab.call(&admin, Method::GET, "/audit", None).await;
    let last = audit.json["items"][0]["message"].as_str().unwrap();
    assert!(last.contains("mudou o conector Painel, e 1 pipeline vai copiar tudo de novo"), "{last}");
    process.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn trocar_so_o_jeito_de_chegar_nao_recomeca_nada() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Continuous).await;
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    let none = json!({"reloads": [], "next_load": []});
    // Um valor que já era o padrão e um espaço a mais também são o mesmo lugar.
    let same = json!({"address": " Loja.interno ", "tls": "sempre", "database": "main", "schema": ""});
    let same = body(&p, true, same);
    assert_eq!(impact(&lab, &admin, &same).await, none);
    assert_eq!(save(&lab, &admin, &same).await.status, StatusCode::OK);
    // A pessoa afirma que o endereço novo leva ao mesmo banco.
    let mut proxy = body(&p, true, json!({"address": "proxy.interno"}));
    proxy["same_place"] = json!(true);
    let saved = save(&lab, &admin, &proxy).await;
    assert_eq!((saved.status, &saved.json["reloads"]), (StatusCode::OK, &json!([])), "{}", saved.text);
    assert_eq!(load(&lab.get(&admin, &p.id).await), 1);
    let audit = lab.call(&admin, Method::GET, "/audit", None).await;
    let last = audit.json["items"][0]["message"].as_str().unwrap();
    assert!(last.contains("disse que ele ainda leva ao mesmo lugar"), "{last}");
}

#[tokio::test(flavor = "multi_thread")]
async fn trocar_o_lugar_da_entrada_diz_o_que_ficou_na_antiga() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Continuous).await;
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    lab.until(&admin, &p.id, "a execução", |p| p.status.phase == Phase::Running).await;
    // O endereço é o mesmo. `orders` é que passa a ser a tabela de outro esquema.
    let saved = save(&lab, &admin, &body(&p, true, json!({"address": "Loja.interno", "schema": "vendas"}))).await;
    assert_eq!(saved.json["reloads"][0]["id"], json!(p.id), "{}", saved.text);
    let told = events(&lab, &admin, &p).await;
    let slug = &p.slug;
    assert!(
        told.contains(&format!(
            "Marca {slug} pode ter ficado no endereço antigo de Loja. Para apagar, rode lá: APAGUE {slug}"
        )),
        "{told}"
    );
    process.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn um_batch_parado_espera_a_proxima_carga_e_um_que_nunca_rodou_nao_ouve_nada() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Batch).await;
    let moved = body(&p, false, json!({"address": "outro.interno"}));
    assert_eq!(impact(&lab, &admin, &moved).await, json!({"reloads": [], "next_load": []}));
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    lab.until(&admin, &p.id, "o fim da carga", |p| p.status.phase == Phase::Idle).await;
    let saved = save(&lab, &admin, &moved).await;
    assert_eq!(saved.json["reloads"], json!([]), "{}", saved.text);
    assert_eq!(saved.json["next_load"][0]["id"], json!(p.id), "{}", saved.text);
    let told = events(&lab, &admin, &p).await;
    assert!(told.contains("não tem agenda: peça uma carga"), "{told}");
    let now = lab.get(&admin, &p.id).await;
    assert_eq!((load(&now), now.want), (1, Want::Running));
    process.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn com_uma_limpeza_pendente_a_entrada_nao_troca_de_lugar() {
    use std::sync::atomic::Ordering;
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Continuous).await;
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    lab.until(&admin, &p.id, "a execução", |p| p.status.phase == Phase::Running).await;
    lab.down.store(true, Ordering::Relaxed);
    let gone = lab.call(&admin, Method::DELETE, &format!("/pipelines/{}", p.id), None).await;
    assert_eq!(gone.status, StatusCode::ACCEPTED, "{}", gone.text);
    let mut moved = body(&p, true, json!({"address": "outro.interno"}));
    let refused = save(&lab, &admin, &moved).await;
    assert_eq!(refused.status, StatusCode::CONFLICT, "{}", refused.text);
    // A senha certa precisa poder entrar, e o mesmo lugar por outro endereço também.
    assert_eq!(save(&lab, &admin, &body(&p, true, json!({"address": "Loja.interno"}))).await.status, StatusCode::OK);
    moved["same_place"] = json!(true);
    let saved = save(&lab, &admin, &moved).await;
    assert_eq!(saved.status, StatusCode::OK, "{}", saved.text);
    process.stop().await;
}
