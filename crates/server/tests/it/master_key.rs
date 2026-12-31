//! A chave mestra é a deste banco, ou o processo não sobe.

use axum::http::{Method, StatusCode};
use pipedeck_core::{Result, Secret, model::Role};
use pipedeck_server::{db::Db, vault, vault::Vault};
use serde_json::json;

use crate::lab::{Lab, fresh_database};

fn key(byte: u8) -> Vault {
    Vault::new([byte; 32])
}

async fn marks(db: &Db) -> i64 {
    use pipedeck_server::db::Get;
    let row = sqlx::query("SELECT COUNT(*) AS n FROM settings WHERE name = 'master_key'").fetch_one(db.read()).await;
    row.unwrap().int("n").unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn outra_chave_nao_sobe_e_a_mensagem_diz_a_saida() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(&fresh_database(dir.path()).await, 2).await.unwrap();
    vault::claim(&db, &key(1), None).await.unwrap();
    vault::claim(&db, &key(1), None).await.unwrap();
    let refused = vault::claim(&db, &key(2), None).await.unwrap_err();
    let fix = refused.fix.unwrap();
    for part in [key(2).accept_code().as_str(), "PIPEDECK_ACCEPT_MASTER_KEY=", "hmac", "segredos", "antiga"] {
        assert!(fix.contains(part), "falta {part}: {fix}");
    }
    // O código de uma chave não aceita outra.
    assert!(vault::claim(&db, &key(3), Some(&key(2).accept_code())).await.is_err());
    vault::claim(&db, &key(2), Some(&key(2).accept_code())).await.unwrap();
    // Aceita, ela é a chave do banco: sobe sem a variável, e a antiga não volta.
    vault::claim(&db, &key(2), None).await.unwrap();
    assert!(vault::claim(&db, &key(1), None).await.is_err());
    assert_eq!(marks(&db).await, 1);
    let audit = pipedeck_server::store::history::audit(&db, None, "", "master_key").await.unwrap();
    assert_eq!(audit.items.len(), 1, "só a troca vai para a auditoria");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_marca_nao_e_a_chave_nem_um_hash_dela() {
    use base64::{Engine, prelude::BASE64_STANDARD};
    use sha2::{Digest, Sha256};
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(&fresh_database(dir.path()).await, 2).await.unwrap();
    vault::claim(&db, &key(7), None).await.unwrap();
    let row = sqlx::query("SELECT value FROM settings WHERE name = 'master_key'").fetch_one(db.read()).await.unwrap();
    let mark = pipedeck_server::db::Get::text(&row, "value").unwrap();
    assert_ne!(mark, BASE64_STANDARD.encode([7_u8; 32]));
    assert_ne!(mark, BASE64_STANDARD.encode(Sha256::digest([7_u8; 32])));
}

/// Um banco de antes da marca, com segredos dentro.
#[tokio::test(flavor = "multi_thread")]
async fn um_banco_antigo_ganha_a_marca_so_com_a_chave_que_abre_os_segredos() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    lab.connector(&admin, "Loja", "memory", Role::Source).await;
    let db = &lab.app.db;
    sqlx::query("DELETE FROM settings WHERE name = 'master_key'").execute(db.write()).await.unwrap();
    assert!(vault::claim(db, &key(9), None).await.is_err());
    assert_eq!(marks(db).await, 0, "a chave errada não pode marcar");
    // Parte dos segredos ainda é da chave que se perdeu antes.
    lab.connector(&admin, "Outra", "memory", Role::Source).await;
    sqlx::query("UPDATE secrets SET sealed = $1 WHERE connector_id = (SELECT MIN(connector_id) FROM secrets)")
        .bind(vec![7_u8; 60])
        .execute(db.write())
        .await
        .unwrap();
    vault::claim(db, &lab.app.vault, None).await.unwrap();
    assert_eq!(marks(db).await, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn duas_replicas_novas_com_chaves_diferentes_nao_sobem_as_duas() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(&fresh_database(dir.path()).await, 8).await.unwrap();
    let results: Vec<Result<()>> = futures::future::join_all((1..=6).map(|n| {
        let db = db.clone();
        async move { vault::claim(&db, &key(n), None).await }
    }))
    .await;
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1, "{results:?}");
}

#[test]
fn dois_processos_na_mesma_pasta_ficam_com_a_mesma_chave() {
    for _ in 0..20 {
        let dir = tempfile::tempdir().unwrap();
        let codes: Vec<String> = std::thread::scope(|scope| {
            let made: Vec<_> =
                (0..4).map(|_| scope.spawn(|| Vault::open(None, dir.path()).unwrap().setup_code())).collect();
            made.into_iter().map(|t| t.join().unwrap()).collect()
        });
        assert!(codes.iter().all(|c| *c == codes[0]), "{codes:?}");
    }
}

/// O caminho inteiro de quem perdeu a chave: o servidor não sobe, o código libera, e os segredos entram de novo.
#[tokio::test(flavor = "multi_thread")]
async fn quem_perdeu_a_chave_sobe_com_o_codigo_e_digita_os_segredos() {
    use pipedeck_server::App;
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let id = lab.connector(&admin, "Loja", "memory", Role::Source).await;
    let other = Secret::new("AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI=");
    let mut options = crate::lab::options(&lab.url, lab.dir.path().to_owned());
    options.master_key = Some(other);
    let (drivers, script, dir) = (lab.app.drivers.clone(), lab.script.clone(), lab.dir.clone());
    if !lab.app.db.is_postgres() {
        // O SQLite serve a um processo só: o antigo sai antes.
        lab.app.db.close().await;
    }
    drop(lab);
    let refused = App::open(options.clone(), drivers.clone(), script.engine()).await.err().expect("a chave é outra");
    let fix = refused.fix.unwrap();
    options.accept_master_key = Some(key(2).accept_code());
    assert!(fix.contains(&key(2).accept_code()));
    let app = App::open(options, drivers, script.engine()).await.unwrap();
    let router = pipedeck_server::api::router(&app);
    let send = async |method: Method, path: &str, body: serde_json::Value| {
        let mut request = axum::http::Request::builder()
            .method(method)
            .uri(format!("/api/v1{path}"))
            .header("host", "localhost")
            .header("x-pipedeck", "1")
            .header("cookie", &admin)
            .body(axum::body::Body::from(body.to_string()))
            .unwrap();
        let from: std::net::SocketAddr = "127.0.0.1:5000".parse().unwrap();
        request.extensions_mut().insert(axum::extract::ConnectInfo(from));
        tower::ServiceExt::oneshot(router.clone(), request).await.unwrap().status()
    };
    let mut body = json!({"name": "Loja", "kind": "memory", "role": "source", "config": {"address": "Loja.interno"}});
    assert_eq!(send(Method::PUT, &format!("/connectors/{id}"), body.clone()).await, StatusCode::BAD_REQUEST);
    body["secrets"] = json!({"password": "nova"});
    assert_eq!(send(Method::PUT, &format!("/connectors/{id}"), body).await, StatusCode::OK);
    assert_eq!(send(Method::POST, &format!("/connectors/{id}/test"), json!(null)).await, StatusCode::OK);
    drop(dir);
}
