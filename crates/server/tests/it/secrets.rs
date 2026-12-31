//! Um segredo entra e não sai: nem em resposta, nem em auditoria, nem em log, nem no arquivo do banco.

use std::sync::{Arc, Mutex};

use axum::http::{Method, StatusCode};
use pipedeck_core::{
    Error,
    api::PipelineAction,
    model::{Phase, Role, SyncMode},
};
use pipedeck_server::Mode;
use serde_json::json;
use tracing_subscriber::{fmt::MakeWriter, layer::SubscriberExt};

use crate::lab::{Fault, Lab, PASSWORD};

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
impl MakeWriter<'_> for Captured {
    type Writer = Self;
    fn make_writer(&self) -> Self {
        self.clone()
    }
}

// Uma thread só: o log desta tarefa é o log do processo inteiro.
#[tokio::test]
async fn nenhum_segredo_aparece_em_lugar_nenhum() {
    let log = Captured::default();
    let output = tracing_subscriber::fmt::layer().with_ansi(false).with_writer(log.clone());
    let filter = tracing_subscriber::EnvFilter::new("trace,hyper=off");
    let _guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(filter).with(output));
    // Com um assinante só, a primeira thread que passa por uma linha de log decide se ela existe para o processo inteiro, e
    // os outros testes não têm assinante. Com dois, o tracing pergunta a todos.
    let _second = tracing::Dispatch::new(tracing_subscriber::registry());

    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Batch).await.id;
    let made = lab.call(&admin, Method::POST, "/tokens", Some(json!({"name": "ci", "role": "editor"}))).await;
    let token = made.json["secret"].as_str().unwrap().to_owned();
    let process = lab.serve(&lab.app, Mode::All);
    lab.script.fault(2, Fault::Fail(Error::denied("A origem recusou a credencial.")));
    lab.act(&admin, &id, PipelineAction::Start).await;
    lab.until(&admin, &id, "a falha", |p| p.status.phase == Phase::Failed).await;

    let connectors = lab.call(&admin, Method::GET, "/connectors", None).await;
    let connector = connectors.json[0]["id"].as_str().unwrap().to_owned();
    let mut texts = vec![connectors.text];
    for (method, path, body) in [
        (Method::POST, format!("/connectors/{connector}/test"), None),
        (Method::GET, format!("/connectors/{connector}/objects"), None),
        (Method::GET, format!("/connectors/{connector}"), None),
        (Method::GET, format!("/pipelines/{id}"), None),
        (Method::GET, format!("/pipelines/{id}/logs"), None),
        (Method::GET, "/overview".to_owned(), None),
        (Method::GET, "/events".to_owned(), None),
        (Method::GET, "/audit".to_owned(), None),
        (Method::GET, "/tokens".to_owned(), None),
        (Method::GET, "/users".to_owned(), None),
        (Method::GET, "/metrics".to_owned(), None),
        // Um pedido com erro repete o que a pessoa mandou? Não pode.
        (
            Method::POST,
            "/connectors".to_owned(),
            Some(json!({"name": "", "kind": "memory", "role": "source",
            "config": {"nada": "1"}, "secrets": {"password": "senha-do-banco-9"}})),
        ),
        (Method::POST, "/login".to_owned(), Some(json!({"login": "ana", "password": "senha-do-banco-9"}))),
    ] {
        texts.push(lab.call(&admin, method, &path, body).await.text);
    }
    process.stop().await;
    let session = admin.split_once('=').unwrap().1;
    texts.push(String::from_utf8_lossy(&log.0.lock().unwrap()).into_owned());
    assert!(texts.last().unwrap().contains("o pipeline parou"), "o log não foi capturado");
    for secret in ["senha-do-banco-9", PASSWORD, &token, session] {
        for text in &texts {
            assert!(
                !text.contains(secret),
                "{secret} apareceu em: {}",
                text.lines().find(|l| l.contains(secret)).unwrap()
            );
        }
    }
    // O arquivo do banco também só tem o texto cifrado e os hashes.
    if !lab.app.db.is_postgres() {
        for file in std::fs::read_dir(lab.dir.path()).unwrap() {
            let bytes = std::fs::read(file.unwrap().path()).unwrap();
            for secret in ["senha-do-banco-9", PASSWORD, &token, session] {
                assert!(!bytes.windows(secret.len()).any(|w| w == secret.as_bytes()), "{secret} no disco");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn mudar_o_endereco_pede_os_segredos_de_novo() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let id = lab.connector(&admin, "Loja", "memory", Role::Source).await;
    let path = format!("/connectors/{id}");
    let mut body = json!({"name": "Loja", "kind": "memory", "role": "source", "config": {"address": "loja.interno"}});
    body["config"]["address"] = json!("Loja.interno");
    // O mesmo endereço: o segredo guardado fica.
    body["config"]["address"] = json!("Loja.interno");
    let same = lab.call(&admin, Method::PUT, &path, Some(body.clone())).await;
    assert_eq!(same.status, StatusCode::OK, "{}", same.text);
    // Outro endereço receberia a senha de quem o digitou.
    body["config"]["address"] = json!("atacante.exemplo");
    let test = json!({"id": id, "kind": "memory", "role": "source", "config": {"address": "atacante.exemplo"}});
    for (method, path, body) in [(Method::PUT, path.as_str(), body.clone()), (Method::POST, "/connectors/test", test)] {
        let refused = lab.call(&admin, method, path, Some(body)).await;
        assert_eq!(refused.status, StatusCode::BAD_REQUEST, "{path}: {}", refused.text);
        assert!(refused.json["fields"]["password"].is_string(), "{}", refused.text);
    }
    body["secrets"] = json!({"password": "outra"});
    assert_eq!(lab.call(&admin, Method::PUT, &path, Some(body)).await.status, StatusCode::OK);
}

#[tokio::test(flavor = "multi_thread")]
async fn outra_chave_mestra_nao_abre_os_segredos() {
    use pipedeck_server::{store::connectors, vault::Vault};
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let id = lab.connector(&admin, "Loja", "memory", Role::Source).await;
    let other = tempfile::tempdir().unwrap();
    let vault = Vault::open(None, other.path()).unwrap();
    let mut connection = lab.app.db.read().acquire().await.unwrap();
    assert!(connectors::ready(&mut connection, &vault, &id).await.is_err());
    assert!(connectors::ready(&mut connection, &lab.app.vault, &id).await.is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn depois_de_perder_a_chave_mestra_da_para_testar_com_os_segredos_novos() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let id = lab.connector(&admin, "Loja", "memory", Role::Source).await;
    // Um texto cifrado com outra chave.
    sqlx::query("UPDATE secrets SET sealed = $1").bind(vec![7_u8; 60]).execute(lab.app.db.write()).await.unwrap();
    let mut body = json!({"id": id, "kind": "memory", "role": "source", "config": {"address": "Loja.interno"}});
    let without = lab.call(&admin, Method::POST, "/connectors/test", Some(body.clone())).await;
    assert_eq!(without.status, StatusCode::BAD_REQUEST, "{}", without.text);
    body["secrets"] = json!({"password": "nova"});
    let tested = lab.call(&admin, Method::POST, "/connectors/test", Some(body)).await;
    assert_eq!(tested.status, StatusCode::OK, "{}", tested.text);
}
