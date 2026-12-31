//! O que acontece com o acesso de uma pessoa quando a conta dela muda: tokens, telas abertas e pedidos de conta.

use std::time::Duration;

use axum::http::{Method, StatusCode};
use futures::StreamExt;
use pipedeck_core::model::AccessRole;
use pipedeck_server::Mode;
use serde_json::json;

use crate::lab::{Lab, PASSWORD};

/// Abre o canal ao vivo e devolve quanto tempo ele durou depois de `change`.
async fn closes_after(lab: &Lab, who: &str, change: impl AsyncFnOnce()) -> Option<Duration> {
    let header =
        if who.starts_with("pdk_") { ("authorization", format!("Bearer {who}")) } else { ("cookie", who.into()) };
    let request = axum::http::Request::builder()
        .uri("/api/v1/stream")
        .header("host", "localhost")
        .header(header.0, header.1)
        .body(axum::body::Body::empty())
        .unwrap();
    let response = tower::ServiceExt::oneshot(lab.router.clone(), request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body().into_data_stream();
    body.next().await.unwrap().unwrap();
    change().await;
    let began = std::time::Instant::now();
    let end = async { while body.next().await.is_some() {} };
    tokio::time::timeout(Duration::from_secs(8), end).await.ok().map(|()| began.elapsed())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tela_aberta_cai_logo_depois_do_bloqueio() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let viewer = lab.person(&admin, "vera", AccessRole::Viewer).await;
    let id = lab.call(&viewer, Method::GET, "/me", None).await.json["id"].as_str().unwrap().to_owned();
    let process = lab.serve(&lab.app, Mode::Server);
    let took = closes_after(&lab, &viewer, async || {
        let body = json!({"state": "blocked"});
        assert_eq!(lab.call(&admin, Method::PUT, &format!("/users/{id}"), Some(body)).await.status, StatusCode::OK);
    })
    .await;
    assert!(took.is_some_and(|t| t < Duration::from_secs(5)), "a tela seguiu aberta: {took:?}");
    process.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pedir_uma_conta_e_entrar_nao_diz_se_o_usuario_existe() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    lab.person(&admin, "vera", AccessRole::Viewer).await;
    let mut answers = Vec::new();
    for login in ["vera", "ninguem"] {
        let ask = json!({"name": "Eva", "login": login, "password": "outra-senha-longa", "note": ""});
        assert_eq!(lab.call("", Method::POST, "/signup", Some(ask)).await.status, StatusCode::ACCEPTED);
        // Seis vezes: a espera depois de muitos erros também não pode separar os dois.
        for _ in 0..6 {
            let body = json!({"login": login, "password": "outra-senha-longa"});
            let answer = lab.call("", Method::POST, "/login", Some(body)).await;
            answers.push((login, answer.status, answer.json["message"].clone(), answer.json["fix"].clone()));
        }
    }
    let (known, unknown) = answers.split_at(6);
    for (a, b) in known.iter().zip(unknown) {
        assert_eq!((a.1, &a.3), (b.1, &b.3), "{a:?} {b:?}");
        if a.1 != StatusCode::TOO_MANY_REQUESTS {
            assert_eq!(a.2, b.2);
        }
    }
    // A senha certa de uma conta que já entrou continua valendo depois da espera de outro endereço.
    let enter = json!({"login": "vera", "password": PASSWORD});
    assert_eq!(lab.ask("", Method::POST, "/login", Some(enter), "10.1.1.1", &[]).await.status, StatusCode::OK);
}

async fn token(lab: &Lab, who: &str, name: &str, days: Option<u32>) -> String {
    let body = json!({"name": name, "role": "viewer", "expires_in_days": days});
    let made = lab.call(who, Method::POST, "/tokens", Some(body)).await;
    assert_eq!(made.status, StatusCode::CREATED, "{}", made.text);
    made.json["secret"].as_str().unwrap().to_owned()
}

async fn works(lab: &Lab, token: &str) -> bool {
    lab.call(token, Method::GET, "/me", None).await.status == StatusCode::OK
}

/// A linha de `/users` desta pessoa.
async fn user(lab: &Lab, admin: &str, login: &str) -> serde_json::Value {
    let all = lab.call(admin, Method::GET, "/users", None).await.json;
    all.as_array().unwrap().iter().find(|u| u["login"] == login).unwrap().clone()
}

async fn last_audit(lab: &Lab, admin: &str, action: &str) -> serde_json::Value {
    lab.call(admin, Method::GET, &format!("/audit?action={action}"), None).await.json["items"][0].clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn bloquear_derruba_os_tokens_que_a_pessoa_criou() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let bia = lab.person(&admin, "bia", AccessRole::Admin).await;
    let (first, second) = (token(&lab, &bia, "ci", None).await, token(&lab, &bia, "bi", Some(30)).await);
    let mine = token(&lab, &admin, "meu", None).await;
    // Um token vencido já não vale, e não entra na conta.
    token(&lab, &bia, "velho", Some(1)).await;
    sqlx::query("UPDATE tokens SET expires_at = 1 WHERE name = 'velho'").execute(lab.app.db.write()).await.unwrap();
    // Outra pessoa com o mesmo nome não perde nada: a ligação é pela conta, e não pelo nome.
    let twin = lab.person(&admin, "bia2", AccessRole::Admin).await;
    let same = lab.call(&twin, Method::PUT, "/me", Some(json!({"name": "bia"}))).await;
    assert_eq!(same.status, StatusCode::OK, "{}", same.text);
    let hers = token(&lab, &twin, "da outra", None).await;

    let row = user(&lab, &admin, "bia").await;
    assert_eq!(row["tokens"], 2);
    let path = format!("/users/{}", row["id"].as_str().unwrap());
    let process = lab.serve(&lab.app, Mode::Server);
    let took = closes_after(&lab, &first, async || {
        let blocked = lab.call(&admin, Method::PUT, &path, Some(json!({"state": "blocked"}))).await;
        assert_eq!((blocked.status, &blocked.json["tokens"]), (StatusCode::OK, &json!(0)), "{}", blocked.text);
    })
    .await;
    assert!(took.is_some_and(|t| t < Duration::from_secs(5)), "a tela do token seguiu aberta: {took:?}");
    process.stop().await;
    assert!(!works(&lab, &first).await && !works(&lab, &second).await);
    assert!(works(&lab, &mine).await && works(&lab, &hers).await);
    let entry = last_audit(&lab, &admin, "user.update").await;
    assert!(entry["message"].as_str().unwrap().contains("revogou 2 tokens"), "{entry}");
}

#[tokio::test(flavor = "multi_thread")]
async fn quem_bloqueia_ou_apaga_pode_manter_os_tokens() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    for (login, blocks) in [("bia", true), ("leo", false)] {
        let who = lab.person(&admin, login, AccessRole::Admin).await;
        let kept = token(&lab, &who, login, None).await;
        let id = user(&lab, &admin, login).await["id"].as_str().unwrap().to_owned();
        let (answer, action) = if blocks {
            let body = json!({"state": "blocked", "revoke_tokens": false});
            (lab.call(&admin, Method::PUT, &format!("/users/{id}"), Some(body)).await, "user.update")
        } else {
            let wrong = lab.call(&admin, Method::DELETE, &format!("/users/{id}?revoke_tokens=talvez"), None).await;
            assert_eq!(wrong.status, StatusCode::BAD_REQUEST, "{}", wrong.text);
            let path = format!("/users/{id}?revoke_tokens=false");
            (lab.call(&admin, Method::DELETE, &path, None).await, "user.delete")
        };
        assert!(answer.status.is_success(), "{}", answer.text);
        assert!(works(&lab, &kept).await, "{login}");
        let entry = last_audit(&lab, &admin, action).await;
        assert!(entry["message"].as_str().unwrap().contains("manteve 1 token"), "{entry}");
    }
    // Sem o campo, apagar também revoga.
    let who = lab.person(&admin, "rui", AccessRole::Admin).await;
    let gone = token(&lab, &who, "rui", None).await;
    let id = user(&lab, &admin, "rui").await["id"].as_str().unwrap().to_owned();
    assert_eq!(lab.call(&admin, Method::DELETE, &format!("/users/{id}"), None).await.status, StatusCode::NO_CONTENT);
    assert!(!works(&lab, &gone).await);
    let entry = last_audit(&lab, &admin, "user.delete").await;
    assert!(entry["message"].as_str().unwrap().contains("revogou 1 token"), "{entry}");
}

/// Uma mudança que não bloqueia não mexe nos tokens, mesmo com o campo.
#[tokio::test(flavor = "multi_thread")]
async fn mudar_o_nome_nao_derruba_tokens() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let bia = lab.person(&admin, "bia", AccessRole::Admin).await;
    let kept = token(&lab, &bia, "ci", None).await;
    let id = user(&lab, &admin, "bia").await["id"].as_str().unwrap().to_owned();
    let body = json!({"name": "Bia Lima", "revoke_tokens": true});
    assert_eq!(lab.call(&admin, Method::PUT, &format!("/users/{id}"), Some(body)).await.status, StatusCode::OK);
    assert!(works(&lab, &kept).await);
}

/// O que a migração 4 faz com um banco que já tinha tokens.
#[tokio::test(flavor = "multi_thread")]
async fn os_tokens_antigos_acham_o_dono_pela_auditoria() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let bia = lab.person(&admin, "bia", AccessRole::Admin).await;
    token(&lab, &bia, "ci", None).await;
    token(&lab, &admin, "sem registro", None).await;
    let run = async |text: &str| {
        sqlx::query(sqlx::AssertSqlSafe(text.to_owned())).execute(lab.app.db.write()).await.unwrap();
    };
    run("DELETE FROM audit WHERE target_name = 'sem registro'").await;
    run("UPDATE tokens SET user_id = NULL").await;
    let migration = include_str!("../../migrations/0004_token_owner.sql");
    let fill = &migration[migration.find("UPDATE tokens").unwrap()..];
    run(fill).await;
    assert_eq!(user(&lab, &admin, "bia").await["tokens"], 1);
    assert_eq!(user(&lab, &admin, "ana").await["tokens"], 0, "sem registro, o dono fica em branco");
    // A conta nasceu depois do token: é outra pessoa com o mesmo usuário.
    run("UPDATE tokens SET user_id = NULL").await;
    run("UPDATE users SET created_at = created_at + 3600000 WHERE login = 'bia'").await;
    run(fill).await;
    assert_eq!(user(&lab, &admin, "bia").await["tokens"], 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn testar_um_conector_fica_na_auditoria_sem_o_segredo() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let editor = lab.person(&admin, "edu", AccessRole::Editor).await;
    let draft = json!({"kind": "memory", "role": "source", "config": {"address": "10.0.0.9"},
        "secrets": {"password": "senha-do-banco-9"}});
    assert_eq!(lab.call(&editor, Method::POST, "/connectors/test", Some(draft)).await.status, StatusCode::OK);
    let entry = last_audit(&lab, &admin, "connector.test").await;
    assert_eq!(entry["actor"], "edu");
    assert!(entry.to_string().contains("10.0.0.9") && !entry.to_string().contains("senha-do-banco-9"), "{entry}");
    let id = lab.connector(&editor, "Loja", "memory", pipedeck_core::model::Role::Source).await;
    let tested = lab.call(&editor, Method::POST, &format!("/connectors/{id}/test"), None).await;
    assert_eq!(tested.status, StatusCode::OK, "{}", tested.text);
    let entry = last_audit(&lab, &admin, "connector.test").await;
    assert_eq!((&entry["target"]["id"], &entry["target"]["name"]), (&json!(id), &json!("Loja")));
    assert!(entry.to_string().contains("Loja.interno") && !entry.to_string().contains("senha-do-banco-9"), "{entry}");
}

/// O pedido de token já passou pela conferência de acesso, e o bloqueio termina antes de ele gravar.
#[tokio::test(flavor = "multi_thread")]
async fn um_token_criado_durante_o_bloqueio_nao_escapa() {
    use pipedeck_server::db::Lock;
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let bia = lab.person(&admin, "bia", AccessRole::Admin).await;
    // O primeiro pedido grava a hora da visita. Sem ele, a conferência de acesso também esperaria a trava.
    assert!(works(&lab, &bia).await);
    let mut tx = lab.app.db.begin().await.unwrap();
    lab.app.db.serialize(&mut tx, Lock::Accounts).await.unwrap();
    let body = json!({"name": "fuga", "role": "admin"});
    let ask = lab.call(&bia, Method::POST, "/tokens", Some(body));
    let block = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        sqlx::query("UPDATE users SET state = 'blocked' WHERE login = 'bia'").execute(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();
    };
    let (answer, ()) = tokio::join!(ask, block);
    assert_eq!(answer.status, StatusCode::UNAUTHORIZED, "{}", answer.text);
    assert_eq!(user(&lab, &admin, "bia").await["tokens"], 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn baixar_o_perfil_derruba_os_tokens_e_subir_nao() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let change = async |login: &str, body: serde_json::Value| {
        let id = user(&lab, &admin, login).await["id"].as_str().unwrap().to_owned();
        let answer = lab.call(&admin, Method::PUT, &format!("/users/{id}"), Some(body)).await;
        assert_eq!(answer.status, StatusCode::OK, "{}", answer.text);
        last_audit(&lab, &admin, "user.update").await["message"].as_str().unwrap().to_owned()
    };
    let bia = lab.person(&admin, "bia", AccessRole::Admin).await;
    let gone = token(&lab, &bia, "ci", None).await;
    let did = change("bia", json!({"role": "editor"})).await;
    assert!(did.contains("revogou 1 token"), "{did}");
    assert!(!works(&lab, &gone).await);

    let leo = lab.person(&admin, "leo", AccessRole::Admin).await;
    let kept = token(&lab, &leo, "bi", None).await;
    let did = change("leo", json!({"role": "viewer", "revoke_tokens": false})).await;
    assert!(did.contains("manteve 1 token"), "{did}");
    // Subir o perfil, ou mandar o mesmo, não mexe neles, nem com o campo.
    for body in [json!({"role": "editor", "revoke_tokens": true}), json!({"role": "editor", "revoke_tokens": true})] {
        let did = change("leo", body).await;
        assert!(!did.contains("token"), "{did}");
    }
    assert!(works(&lab, &kept).await);
    // Bloquear e baixar ao mesmo tempo conta uma vez só.
    let did = change("leo", json!({"role": "viewer", "state": "blocked"})).await;
    assert_eq!(did.matches("revogou 1 token").count(), 1, "{did}");
    assert!(!works(&lab, &kept).await);
}
