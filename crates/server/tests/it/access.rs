//! Quem pode o quê.

use std::collections::BTreeSet;

use axum::http::{Method, StatusCode};
use pipedeck_core::model::{AccessRole, SyncMode};
use pipedeck_server::api::{self, Access};
use serde_json::json;

use crate::lab::{Lab, PASSWORD};

/// As rotas de `docs/api.md`, como `(método, caminho, perfil)`.
fn documented() -> BTreeSet<(String, String, String)> {
    let text = include_str!("../../../../docs/api.md");
    let mut out = BTreeSet::new();
    for line in text.lines().filter(|l| l.starts_with("| `")) {
        let cells: Vec<&str> = line.split('|').map(str::trim).collect();
        let role = cells[2].split(',').next().unwrap().to_owned();
        for route in cells[1].split(", ") {
            let (method, path) = route.trim_matches('`').split_once(' ').unwrap();
            let path = path.split('?').next().unwrap();
            out.insert((method.to_owned(), path.to_owned(), role.clone()));
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn o_codigo_e_a_documentacao_tem_as_mesmas_rotas_e_perfis() {
    let lab = Lab::new().await;
    let real: BTreeSet<_> = api::table(&lab.app)
        .into_iter()
        .map(|(method, path, access)| {
            let role = match access {
                Access::Open => "aberto",
                Access::Role(r) | Access::Person(r) => match r {
                    AccessRole::Viewer => "viewer",
                    AccessRole::Editor => "editor",
                    AccessRole::Admin => "admin",
                },
            };
            (method.to_string(), path.to_owned(), role.to_owned())
        })
        .collect();
    assert!(real.len() > 40);
    assert_eq!(real, documented());
}

#[tokio::test(flavor = "multi_thread")]
async fn cada_rota_recusa_quem_tem_menos_que_o_perfil() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let viewer = lab.person(&admin, "vera", AccessRole::Viewer).await;
    let editor = lab.person(&admin, "edu", AccessRole::Editor).await;
    let token = async |role: &str| {
        let made = lab.call(&admin, Method::POST, "/tokens", Some(json!({"name": role, "role": role}))).await;
        made.json["secret"].as_str().unwrap().to_owned()
    };
    let (robot, robot_admin) = (token("viewer").await, token("admin").await);
    for (method, path, access) in api::table(&lab.app) {
        // Um id que não existe: quem passa pela porta recebe 404 ou 400, e nada muda.
        let path = path.replace("{id}", "nao-existe").replace("{action}", "start");
        let status = async |who: &str| lab.call(who, method.clone(), &path, None).await.status;
        let what = format!("{method} {path}");
        let (needs, person) = match access {
            Access::Open => continue,
            Access::Role(r) => (r, false),
            Access::Person(r) => (r, true),
        };
        assert_eq!(status("").await, StatusCode::UNAUTHORIZED, "{what} sem sessão");
        assert_eq!(status("pipedeck_session=falso").await, StatusCode::UNAUTHORIZED, "{what} com sessão falsa");
        assert_eq!(status("pdk_falso").await, StatusCode::UNAUTHORIZED, "{what} com token falso");
        // Sair e o canal ao vivo mudam ou seguram a sessão. O resto passa por todos os perfis.
        if path == "/logout" || path == "/stream" {
            continue;
        }
        for (who, role) in [(&viewer, AccessRole::Viewer), (&editor, AccessRole::Editor), (&admin, AccessRole::Admin)] {
            let got = status(who).await;
            assert_eq!(got == StatusCode::FORBIDDEN, role < needs, "{what} como {role:?}: {got}");
            assert_ne!(got, StatusCode::UNAUTHORIZED, "{what} como {role:?}");
        }
        assert_eq!(
            status(&robot).await == StatusCode::FORBIDDEN,
            person || AccessRole::Viewer < needs,
            "{what} com token"
        );
        assert_eq!(status(&robot_admin).await == StatusCode::FORBIDDEN, person, "{what} com token de admin");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn uma_mudanca_sem_o_cabecalho_nao_passa() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let request = axum::http::Request::builder()
        .method(Method::PUT)
        .uri("/api/v1/settings")
        .header("host", "localhost")
        .header("cookie", &admin)
        .header("content-type", "application/json")
        .body(axum::body::Body::from(
            r#"{"signup_open":false,"session_hours":1,"retention_days":1,"editors_see_records":true}"#,
        ))
        .unwrap();
    let response = tower::ServiceExt::oneshot(lab.router.clone(), request).await.unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sessao_cai_quando_a_conta_muda() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let people = lab.call(&admin, Method::GET, "/users", None).await;
    let ana = people.json[0]["id"].as_str().unwrap().to_owned();
    for (login, change) in [
        ("bia", json!({"state": "blocked"})),
        ("caio", json!({"role": "viewer"})),
        ("davi", json!({"password": "outra-senha-comprida"})),
    ] {
        let cookie = lab.person(&admin, login, AccessRole::Editor).await;
        let me = lab.call(&cookie, Method::GET, "/me", None).await;
        assert_eq!(me.status, StatusCode::OK);
        let id = me.json["id"].as_str().unwrap();
        let done = lab.call(&admin, Method::PUT, &format!("/users/{id}"), Some(change)).await;
        assert_eq!(done.status, StatusCode::OK, "{}", done.text);
        assert_eq!(lab.call(&cookie, Method::GET, "/me", None).await.status, StatusCode::UNAUTHORIZED, "{login}");
    }
    // Quem erra a senha não descobre se a conta existe. Só o dono dela fica sabendo do bloqueio.
    let enter = async |login: &str, password: &str| {
        let body = json!({"login": login, "password": password});
        let a = lab.call("", Method::POST, "/login", Some(body)).await;
        (a.status, a.json["message"].clone())
    };
    let wrong = enter("bia", "nao-e-esta-senha").await;
    assert_eq!(wrong, enter("ninguem", "nao-e-esta-senha").await);
    assert_eq!(wrong.0, StatusCode::UNAUTHORIZED);
    assert_eq!(enter("bia", PASSWORD).await.0, StatusCode::FORBIDDEN);
    // A última conta de admin não perde nada, nem por ela mesma.
    for change in [json!({"role": "viewer"}), json!({"state": "blocked"})] {
        let done = lab.call(&admin, Method::PUT, &format!("/users/{ana}"), Some(change)).await;
        assert_eq!(done.status, StatusCode::CONFLICT, "{}", done.text);
    }
    assert_eq!(lab.call(&admin, Method::DELETE, &format!("/users/{ana}"), None).await.status, StatusCode::CONFLICT);
}

#[tokio::test(flavor = "multi_thread")]
async fn muitas_tentativas_de_entrar_esperam() {
    let lab = Lab::new().await;
    lab.admin().await;
    let mut last = StatusCode::OK;
    for _ in 0..30 {
        let body = json!({"login": "ana", "password": "errada-errada"});
        last = lab.ask("", Method::POST, "/login", Some(body), "10.0.0.9", &[("host", "localhost")]).await.status;
        if last == StatusCode::TOO_MANY_REQUESTS {
            break;
        }
    }
    assert_eq!(last, StatusCode::TOO_MANY_REQUESTS);
}

#[tokio::test(flavor = "multi_thread")]
async fn o_endereco_do_proxy_so_vale_quando_quem_instala_confia() {
    let trusted = Lab::with(|o| o.trusted_proxies = vec!["10.0.0.0/8".parse().unwrap()]).await;
    let plain = Lab::new().await;
    for (lab, expected) in [(&trusted, "203.0.113.7"), (&plain, "10.0.0.2")] {
        let admin = lab.admin().await;
        let settings = lab.call(&admin, Method::GET, "/settings", None).await.json;
        let headers = [("x-forwarded-for", "1.1.1.1, 203.0.113.7")];
        let saved = lab.ask(&admin, Method::PUT, "/settings", Some(settings), "10.0.0.2", &headers).await;
        assert_eq!(saved.status, StatusCode::OK, "{}", saved.text);
        let body = json!({"name": "Rita", "login": "rita", "password": PASSWORD, "role": "viewer"});
        lab.ask(&admin, Method::POST, "/users", Some(body), "10.0.0.2", &headers).await;
        let audit = lab.call(&admin, Method::GET, "/audit?action=user.create", None).await;
        assert_eq!(audit.json["items"][0]["address"], expected);
    }
}

#[tokio::test]
async fn salvar_uma_configuracao_nao_desfaz_a_que_outro_admin_mudou() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let put = async |body| lab.call(&admin, Method::PUT, "/settings", Some(body)).await;
    assert_eq!(put(json!({"retention_days": 90})).await.status, StatusCode::OK);
    let saved = put(json!({"session_hours": 24})).await;
    assert_eq!((&saved.json["retention_days"], &saved.json["session_hours"]), (&json!(90), &json!(24)));
    assert_eq!(put(json!({"session_hours": 0})).await.json["fields"]["session_hours"], "Use de 1 a 720 horas.");
}

#[tokio::test(flavor = "multi_thread")]
async fn fora_de_localhost_a_primeira_conta_pede_o_codigo_do_log() {
    let lab = Lab::with(|o| o.listen = "0.0.0.0:0".parse().unwrap()).await;
    let state = lab.call("", Method::GET, "/setup", None).await.json;
    assert_eq!((state["needed"].clone(), state["code_required"].clone()), (json!(true), json!(true)));
    let mut body = json!({"name": "Ana", "login": "ana", "password": PASSWORD});
    let refused = lab.call("", Method::POST, "/setup", Some(body.clone())).await;
    assert_eq!(refused.status, StatusCode::FORBIDDEN, "{}", refused.text);
    body["code"] = json!(lab.app.vault.setup_code());
    let headers = [("host", "pipedeck.exemplo.com")];
    let made = lab.ask("", Method::POST, "/setup", Some(body.clone()), "10.1.1.1", &headers).await;
    assert_eq!(made.status, StatusCode::OK, "{}", made.text);
    let cookie = made.headers["set-cookie"].to_str().unwrap();
    assert!(cookie.contains("; Secure") && cookie.contains("HttpOnly") && cookie.contains("SameSite=Strict"));
    // A primeira conta existe uma vez só.
    assert_eq!(lab.call("", Method::POST, "/setup", Some(body)).await.status, StatusCode::CONFLICT);
}

#[tokio::test(flavor = "multi_thread")]
async fn quem_nao_pode_ver_registros_nao_recebe_nenhum() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let viewer = lab.person(&admin, "vera", AccessRole::Viewer).await;
    let editor = lab.person(&admin, "edu", AccessRole::Editor).await;
    let id = lab.pipeline(&admin, SyncMode::Continuous).await.id;
    sqlx::query(
        "INSERT INTO dead_letters (id, pipeline_id, seq, visible, stream, op, record, key_hash, reason, rejected_by, origin, state, at)
         VALUES ('a1', $1, 1, 1, 'orders', 'insert', '{\"cpf\":\"123.456\"}', 1, 'não cabe', 'destination', 'x', 'waiting', 1)",
    )
    .bind(id.as_str())
    .execute(lab.app.db.write())
    .await
    .unwrap();
    let path = format!("/pipelines/{id}/dead-letters");
    let seen = async |who: &str| lab.call(who, Method::GET, &path, None).await.text.contains("123.456");
    assert!(seen(&admin).await && seen(&editor).await);
    assert!(!seen(&viewer).await);
    // O admin fecha a plataforma, e o editor também deixa de ver.
    let mut settings = lab.call(&admin, Method::GET, "/settings", None).await.json;
    settings["editors_see_records"] = json!(false);
    assert_eq!(lab.call(&admin, Method::PUT, "/settings", Some(settings)).await.status, StatusCode::OK);
    assert!(!seen(&editor).await);
    let records = format!("/pipelines/{id}/records");
    assert_eq!(lab.call(&editor, Method::GET, &records, None).await.status, StatusCode::FORBIDDEN);
}

#[tokio::test(flavor = "multi_thread")]
async fn toda_resposta_tem_os_cabecalhos_de_seguranca_e_um_numero() {
    let lab = Lab::new().await;
    for path in ["/setup", "/me", "/nada"] {
        let answer = lab.call("", Method::GET, path, None).await;
        for name in ["content-security-policy", "x-frame-options", "x-content-type-options", "x-request-id"] {
            assert!(answer.headers.contains_key(name), "{path} sem {name}");
        }
    }
    let lost = lab.call("", Method::GET, "/nada", None).await;
    assert_eq!(lost.status, StatusCode::NOT_FOUND);
    assert_eq!(lost.json["request_id"], lost.headers["x-request-id"].to_str().unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn atras_de_um_proxy_nesta_maquina_a_primeira_conta_tambem_pede_o_codigo() {
    // O servidor só escuta em 127.0.0.1, mas o proxy ao lado dele atende a internet.
    let lab = Lab::with(|o| o.trusted_proxies = vec!["127.0.0.1".parse().unwrap()]).await;
    let outside = [("host", "pipedeck.exemplo.com"), ("x-forwarded-for", "203.0.113.9")];
    let state = lab.ask("", Method::GET, "/setup", None, "127.0.0.1", &outside).await.json;
    assert_eq!(state["code_required"], json!(true));
    let body = json!({"name": "Eva", "login": "eva", "password": PASSWORD});
    let refused = lab.ask("", Method::POST, "/setup", Some(body), "127.0.0.1", &outside).await;
    assert_eq!(refused.status, StatusCode::FORBIDDEN, "{}", refused.text);

    // Quem instalou esqueceu de contar que há um proxy. O cabeçalho dele denuncia.
    let forgot = Lab::new().await;
    let through = [("x-forwarded-for", "203.0.113.9")];
    let body = json!({"name": "Eva", "login": "eva", "password": PASSWORD});
    let refused = forgot.ask("", Method::POST, "/setup", Some(body), "127.0.0.1", &through).await;
    assert_eq!(refused.status, StatusCode::FORBIDDEN, "{}", refused.text);
    assert!(refused.json["fix"].as_str().unwrap().contains("PIPEDECK_TRUSTED_PROXIES"));
}

#[tokio::test(flavor = "multi_thread")]
async fn as_metricas_nao_abrem_para_quem_vem_pelo_proxy_desta_maquina() {
    let trusted = Lab::with(|o| o.trusted_proxies = vec!["127.0.0.1".parse().unwrap()]).await;
    let plain = Lab::new().await;
    for (lab, headers) in [
        // Um endereço que não se lê, e um proxy que não manda o cabeçalho.
        (&trusted, vec![("x-forwarded-for", "lixo")]),
        (&trusted, vec![]),
        (&plain, vec![("x-forwarded-for", "203.0.113.9")]),
    ] {
        let got = lab.ask("", Method::GET, "/metrics", None, "127.0.0.1", &headers).await;
        assert_eq!(got.status, StatusCode::UNAUTHORIZED, "{headers:?}");
    }
    assert_eq!(plain.call("", Method::GET, "/metrics", None).await.status, StatusCode::OK);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_propria_senha_so_muda_com_a_senha_atual() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let me = lab.call(&admin, Method::GET, "/me", None).await.json["id"].as_str().unwrap().to_owned();
    // Quem acha a tela de um admin aberta não fica com a conta dele.
    let taken = json!({"password": "senha-de-quem-passou"});
    let refused = lab.call(&admin, Method::PUT, &format!("/users/{me}"), Some(taken)).await;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST, "{}", refused.text);
    assert!(refused.json["fields"]["password"].is_string(), "{}", refused.text);
    let enter = json!({"login": "ana", "password": PASSWORD});
    assert_eq!(lab.call("", Method::POST, "/login", Some(enter)).await.status, StatusCode::OK);
}

#[tokio::test(flavor = "multi_thread")]
async fn um_admin_nao_da_uma_senha_igual_ao_usuario() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let cookie = lab.person(&admin, "bia.fernandes", AccessRole::Viewer).await;
    let id = lab.call(&cookie, Method::GET, "/me", None).await.json["id"].as_str().unwrap().to_owned();
    let weak = json!({"password": "Bia.Fernandes"});
    let refused = lab.call(&admin, Method::PUT, &format!("/users/{id}"), Some(weak)).await;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST, "{}", refused.text);
}

#[tokio::test(flavor = "multi_thread")]
async fn errar_o_codigo_da_primeira_conta_nao_tranca_uma_pessoa() {
    let lab = Lab::with(|o| o.listen = "0.0.0.0:0".parse().unwrap()).await;
    let admin = lab.admin().await;
    lab.person(&admin, "setup", AccessRole::Viewer).await;
    for _ in 0..6 {
        let body = json!({"name": "Eva", "login": "eva", "password": PASSWORD, "code": "AAAA-AAAA-AAAA"});
        lab.call("", Method::POST, "/setup", Some(body)).await;
    }
    let enter = lab.call("", Method::POST, "/login", Some(json!({"login": "setup", "password": PASSWORD}))).await;
    assert_eq!(enter.status, StatusCode::OK, "{}", enter.text);
}

#[tokio::test(flavor = "multi_thread")]
async fn uma_pessoa_nao_ocupa_o_canal_ao_vivo_de_todos() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let viewer = lab.person(&admin, "vera", AccessRole::Viewer).await;
    let open = async |who: &str| {
        let request = axum::http::Request::builder()
            .uri("/api/v1/stream")
            .header("host", "localhost")
            .header("cookie", who)
            .body(axum::body::Body::empty())
            .unwrap();
        tower::ServiceExt::oneshot(lab.router.clone(), request).await.unwrap()
    };
    let mut held = Vec::new();
    for _ in 0..500 {
        held.push(open(&viewer).await);
    }
    assert_eq!(open(&admin).await.status(), StatusCode::OK, "o canal acabou para os outros");
    assert_eq!(held.last().unwrap().status(), StatusCode::TOO_MANY_REQUESTS);
    // Fechar uma aba devolve o lugar.
    held.clear();
    assert_eq!(open(&viewer).await.status(), StatusCode::OK);
}
