//! A API de pipelines, sem worker.

use axum::http::{Method, StatusCode};
use pipedeck_core::{
    api::PipelineAction,
    model::{LoadState, Phase, Role, SyncMode, Want},
};
use serde_json::json;

use crate::lab::{Lab, spec};

#[tokio::test(flavor = "multi_thread")]
async fn duas_pessoas_salvam_ao_mesmo_tempo_e_so_uma_vence() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Batch).await;
    let path = format!("/pipelines/{}", p.id);
    let save = |name: &str| {
        let mut spec = p.spec.clone();
        spec.description = name.into();
        lab.call(&admin, Method::PUT, &path, Some(json!({"spec": spec, "revision": p.revision})))
    };
    let (a, b, c) = tokio::join!(save("primeira"), save("segunda"), save("terceira"));
    let mut codes = [a.status.as_u16(), b.status.as_u16(), c.status.as_u16()];
    codes.sort_unstable();
    assert_eq!(codes, [200, 409, 409]);
    assert_eq!(lab.get(&admin, &p.id).await.revision, p.revision + 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn um_pedido_errado_diz_cada_campo() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Batch).await;
    let mut wrong = p.spec.clone();
    wrong.name = " ".into();
    wrong.source_id = p.spec.destination_id.clone();
    wrong.streams[0].target = "_pipedeck_x".into();
    wrong.sync.schedule = Some("* * * * *".into());
    let answer = lab.call(&admin, Method::POST, "/pipelines", Some(json!({"spec": wrong}))).await;
    assert_eq!(answer.status, StatusCode::BAD_REQUEST);
    for field in ["name", "source_id", "streams.0.target", "sync.schedule"] {
        assert!(answer.json["fields"][field].is_string(), "falta {field}: {}", answer.text);
    }
    let taken = lab.call(&admin, Method::POST, "/pipelines", Some(json!({"spec": p.spec}))).await;
    assert_eq!(taken.status, StatusCode::CONFLICT, "{}", taken.text);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_conferencia_acha_o_que_estraga_dados() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Continuous).await;
    let check = async |spec: &pipedeck_core::model::PipelineSpec| {
        let a = lab.call(&admin, Method::POST, "/pipelines/validate", Some(serde_json::to_value(spec).unwrap())).await;
        assert_eq!(a.status, StatusCode::OK, "{}", a.text);
        a.json
    };
    let state = |report: &serde_json::Value, name: &str| {
        report["checks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"].as_str().unwrap().contains(name))
            .map(|c| c["state"].clone())
    };
    // O próprio pipeline não briga com ele mesmo.
    let same = check(&p.spec).await;
    assert_eq!(same["ok"], true, "{same}");
    assert_eq!(state(&same, "Tabela de outro"), None);

    let mut second = p.spec.clone();
    second.name = "Outro".into();
    assert_eq!(state(&check(&second).await, "Tabela de outro"), Some(json!("warning")));
    second.sync.mirror_deletes = true;
    let mirrored = check(&second).await;
    assert_eq!((state(&mirrored, "Tabela de outro"), mirrored["ok"].clone()), (Some(json!("failed")), json!(false)));

    second.sync.mirror_deletes = false;
    second.streams[0].keys.clear();
    assert_eq!(state(&check(&second).await, "Chave de orders"), Some(json!("warning")));

    // Um destino que é a própria origem, mesmo com outro TLS. Outro banco no mesmo servidor é outro lugar.
    for (name, config, expected) in [
        ("Volta", json!({"address": "Loja.interno", "tls": "outro"}), Some(json!("failed"))),
        ("Vizinho", json!({"address": "loja.interno", "database": "painel"}), None),
    ] {
        let body = json!({"name": name, "kind": "memory", "role": "destination", "config": config,
                          "secrets": {"password": "x"}});
        let saved = lab.call(&admin, Method::POST, "/connectors", Some(body)).await;
        let id = saved.json["id"].as_str().unwrap_or_else(|| panic!("{}", saved.text)).to_owned();
        let report = check(&spec("Laço", &p.spec.source_id, &id, SyncMode::Continuous)).await;
        assert_eq!(state(&report, "mesmo sistema"), expected, "{name}: {report}");
    }

    // Uma tabela que não existe.
    let mut missing = p.spec.clone();
    missing.streams[0].source = "nada".into();
    assert_eq!(check(&missing).await["ok"], false);
}

#[tokio::test(flavor = "multi_thread")]
async fn iniciar_parar_e_refazer_mudam_a_carga_certa() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Batch).await.id;
    let run = lab.act(&admin, &id, PipelineAction::Run).await;
    assert_eq!(run.status, StatusCode::CONFLICT);
    lab.act(&admin, &id, PipelineAction::Start).await;
    let p = lab.get(&admin, &id).await;
    // Ninguém executa nada ainda, e a tela diz por quê.
    assert_eq!((p.want, p.status.phase), (Want::Running, Phase::Queued));
    assert!(p.status.message.contains("Nenhum worker"));
    assert_eq!(p.status.load.unwrap().number, 1);
    assert_eq!(lab.act(&admin, &id, PipelineAction::Run).await.status, StatusCode::CONFLICT);
    lab.act(&admin, &id, PipelineAction::Stop).await;
    let p = lab.get(&admin, &id).await;
    assert_eq!((p.status.phase, p.status.load.unwrap().state), (Phase::Stopped, LoadState::Cancelled));
    lab.act(&admin, &id, PipelineAction::Reload).await;
    let p = lab.get(&admin, &id).await;
    assert_eq!((p.want, p.status.load.unwrap().number), (Want::Running, 2));
}

#[tokio::test(flavor = "multi_thread")]
async fn um_conector_em_uso_nao_some() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Batch).await;
    let used = lab.call(&admin, Method::DELETE, &format!("/connectors/{}", p.source.id), None).await;
    assert_eq!(used.status, StatusCode::CONFLICT, "{}", used.text);
    let free = lab.connector(&admin, "Livre", "memory", Role::Source).await;
    assert_eq!(
        lab.call(&admin, Method::DELETE, &format!("/connectors/{free}"), None).await.status,
        StatusCode::NO_CONTENT
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn o_canal_ao_vivo_conta_o_que_mudou() {
    use futures::StreamExt;
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Batch).await.id;
    let process = lab.serve(&lab.app, pipedeck_server::Mode::Server);
    let request = axum::http::Request::builder()
        .uri("/api/v1/stream")
        .header("host", "localhost")
        .header("cookie", &admin)
        .body(axum::body::Body::empty())
        .unwrap();
    let response = tower::ServiceExt::oneshot(lab.router.clone(), request).await.unwrap();
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    let mut body = response.into_body().into_data_stream();
    lab.act(&admin, &id, PipelineAction::Start).await;
    let mut text = String::new();
    let seen = async {
        while !(text.contains(&format!("\"id\":\"{id}\"")) && text.contains("event: event") && text.contains("iniciou"))
        {
            text.push_str(&String::from_utf8_lossy(&body.next().await.unwrap().unwrap()));
        }
    };
    let done = tokio::time::timeout(std::time::Duration::from_secs(15), seen).await;
    assert!(done.is_ok(), "{text}");
    process.stop().await;
}

/// Quem está com a lista aberta não pergunta de novo, e veria o pipeline apagado para sempre.
#[tokio::test(flavor = "multi_thread")]
async fn o_canal_ao_vivo_avisa_que_um_pipeline_sumiu() {
    use futures::StreamExt;
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Batch).await.id;
    let process = lab.serve(&lab.app, pipedeck_server::Mode::All);
    let request = axum::http::Request::builder()
        .uri("/api/v1/stream")
        .header("host", "localhost")
        .header("cookie", &admin)
        .body(axum::body::Body::empty())
        .unwrap();
    let response = tower::ServiceExt::oneshot(lab.router.clone(), request).await.unwrap();
    let mut body = response.into_body().into_data_stream();
    // Um pipeline que o canal ainda não leu não teria de onde sumir.
    tokio::time::sleep(std::time::Duration::from_secs(6)).await;
    let answer = lab.call(&admin, Method::DELETE, &format!("/pipelines/{id}"), None).await;
    assert_eq!(answer.status, StatusCode::ACCEPTED, "{}", answer.text);
    let mut text = String::new();
    let seen = async {
        while !text.contains(&format!("event: gone\ndata: [\"{id}\"]")) {
            text.push_str(&String::from_utf8_lossy(&body.next().await.unwrap().unwrap()));
        }
    };
    let done = tokio::time::timeout(std::time::Duration::from_secs(20), seen).await;
    assert!(done.is_ok(), "{text}");
    process.stop().await;
}

/// O servidor lê os eventos a cada volta. O que acontece entre abrir a tela e a primeira volta também precisa chegar.
#[tokio::test(flavor = "multi_thread")]
async fn o_canal_ao_vivo_nao_perde_o_que_acontece_antes_da_primeira_volta() {
    use futures::StreamExt;
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Batch).await.id;
    let request = axum::http::Request::builder()
        .uri("/api/v1/stream")
        .header("host", "localhost")
        .header("cookie", &admin)
        .body(axum::body::Body::empty())
        .unwrap();
    let response = tower::ServiceExt::oneshot(lab.router.clone(), request).await.unwrap();
    let mut body = response.into_body().into_data_stream();
    lab.act(&admin, &id, PipelineAction::Start).await;
    let process = lab.serve(&lab.app, pipedeck_server::Mode::Server);
    let mut text = String::new();
    let seen = async {
        while !text.contains("iniciou") {
            text.push_str(&String::from_utf8_lossy(&body.next().await.unwrap().unwrap()));
        }
    };
    let done = tokio::time::timeout(std::time::Duration::from_secs(8), seen).await;
    assert!(done.is_ok(), "{text}");
    assert!(!text.contains("criou"), "o que veio antes a tela já leu pela API: {text}");
    process.stop().await;
}

/// A limpeza de um apagaria as linhas do outro. A conferência é um passo que dá para pular; gravar e iniciar não são.
#[tokio::test(flavor = "multi_thread")]
async fn refletir_exclusoes_nao_divide_a_tabela_com_outro_pipeline() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let source = lab.connector(&admin, "Loja", "memory", Role::Source).await;
    let there = async |name: &str, address: &str| {
        let body = json!({"name": name, "kind": "memory", "role": "destination", "config": {"address": address}});
        lab.call(&admin, Method::POST, "/connectors", Some(body)).await.json["id"].as_str().unwrap().to_owned()
    };
    // Dois conectores que levam ao mesmo lugar, e um que leva a outro.
    let (one, two) = (there("Painel", "painel").await, there("Painel 2", "PAINEL").await);
    let far = there("Longe", "longe").await;
    let mirrored = |name: &str, destination: &str, target: &str| {
        let mut spec = spec(name, &source, destination, SyncMode::Continuous);
        spec.sync.mirror_deletes = true;
        spec.streams[0].target = target.into();
        spec
    };
    let refused = |answer: &crate::lab::Answer, rival: &str| {
        assert!(matches!(answer.status, StatusCode::BAD_REQUEST | StatusCode::CONFLICT), "{}", answer.text);
        let message = answer.json["message"].as_str().unwrap();
        assert!(message.contains(&format!("O pipeline {rival} também grava em ")), "{}", answer.text);
        assert!(answer.json["fix"].as_str().unwrap().contains("Use outro nome no destino"), "{}", answer.text);
    };
    let create = async |spec| lab.call(&admin, Method::POST, "/pipelines", Some(json!({"spec": spec}))).await;
    let save = async |id: &str, spec| {
        let revision = lab.get(&admin, id).await.revision;
        let body = json!({"spec": spec, "revision": revision});
        lab.call(&admin, Method::PUT, &format!("/pipelines/{id}"), Some(body)).await
    };

    let first = lab.create(&admin, mirrored("Pedidos", &one, "orders")).await;
    let answer = create(mirrored("Outro", &two, "public.orders")).await;
    refused(&answer, "Pedidos");
    assert!(answer.json["fields"]["streams.0.target"].is_string(), "{}", answer.text);
    // Basta um dos dois ligar a opção.
    let mut plain = mirrored("Outro", &two, "orders");
    plain.sync.mirror_deletes = false;
    refused(&create(plain.clone()).await, "Pedidos");
    // Em outra tabela ou em outro lugar, não há disputa.
    lab.create(&admin, mirrored("Outra tabela", &two, "orders_2")).await;
    let moved = lab.create(&admin, mirrored("Outro lugar", &far, "orders")).await;
    refused(&save(&moved.id, mirrored("Outro lugar", &two, "orders")).await, "Pedidos");
    // O conector que muda de endereço leva o pipeline junto.
    let body = json!({"name": "Longe", "kind": "memory", "role": "destination", "config": {"address": "painel"}});
    refused(&lab.call(&admin, Method::PUT, &format!("/connectors/{far}"), Some(body)).await, "Pedidos");

    // Sem a opção nos dois, a tabela pode ser dividida, e ligar depois é recusado.
    let mut off = first.spec.clone();
    off.sync.mirror_deletes = false;
    assert_eq!(save(&first.id, off.clone()).await.status, StatusCode::OK);
    let second = lab.create(&admin, plain.clone()).await;
    refused(&save(&first.id, first.spec.clone()).await, "Outro");
    lab.act(&admin, &second.id, PipelineAction::Start).await;
    assert_eq!(lab.get(&admin, &second.id).await.want, Want::Running);

    // Uma versão anterior deixava salvar os dois ligados. Nenhum começa, e desligar um de cada vez resolve.
    for id in [&first.id, &second.id] {
        lab.act(&admin, id, PipelineAction::Stop).await;
        let mut spec = lab.get(&admin, id).await.spec;
        spec.sync.mirror_deletes = true;
        let (source, destination) = (spec.source_id.clone(), spec.destination_id.clone());
        sqlx::query("UPDATE pipelines SET spec = $1 WHERE id = $2 AND source_id = $3 AND destination_id = $4")
            .bind(serde_json::to_string(&spec).unwrap())
            .bind(id.as_str())
            .bind(source)
            .bind(destination)
            .execute(lab.app.db.write())
            .await
            .unwrap();
    }
    for action in [PipelineAction::Start, PipelineAction::Reload] {
        refused(&lab.act(&admin, &first.id, action).await, "Outro");
        assert_eq!(lab.get(&admin, &first.id).await.want, Want::Stopped);
    }
    assert_eq!(save(&first.id, off).await.status, StatusCode::OK);
    refused(&lab.act(&admin, &first.id, PipelineAction::Start).await, "Outro");
    assert_eq!(save(&second.id, plain).await.status, StatusCode::OK);
    assert_eq!(lab.act(&admin, &first.id, PipelineAction::Start).await.status, StatusCode::OK);
}

#[tokio::test(flavor = "multi_thread")]
async fn o_mesmo_objeto_com_dois_nomes_conta_como_um() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let source = lab.connector(&admin, "Loja", "memory", Role::Source).await;
    let place = json!({"name": "Painel", "kind": "memory", "role": "destination", "config": {"address": "painel"}});
    let made = lab.call(&admin, Method::POST, "/connectors", Some(place)).await;
    let destination = made.json["id"].as_str().unwrap().to_owned();
    lab.create(&admin, spec("Pedidos", &source, &destination, SyncMode::Continuous)).await;
    let check = async |spec: &pipedeck_core::model::PipelineSpec| {
        lab.call(&admin, Method::POST, "/pipelines/validate", Some(serde_json::to_value(spec).unwrap())).await
    };

    // No conector de teste, como no Postgres, `orders` e `public.orders` são a mesma tabela.
    let mut second = spec("Outro", &source, &destination, SyncMode::Continuous);
    second.streams[0].target = "public.orders".into();
    let report = check(&second).await;
    assert!(report.text.contains("Tabela de outro pipeline"), "{}", report.text);

    let back = json!({"name": "Volta", "kind": "memory", "role": "destination", "config": {"address": "loja.interno"}});
    let back = lab.call(&admin, Method::POST, "/connectors", Some(back)).await.json["id"].as_str().unwrap().to_owned();
    second.destination_id = back;
    let report = check(&second).await;
    assert!(report.text.contains("leria o que ele mesmo grava"), "{}", report.text);
    assert_eq!(report.json["ok"], false);
    // O destino é uma pasta dentro da que a origem lê. O começo igual do nome não basta.
    for (target, looped) in [("orders/saida", true), ("orders_saida", false)] {
        second.streams[0].target = target.into();
        let report = check(&second).await;
        assert_eq!(report.text.contains("leria o que ele mesmo grava"), looped, "{target}: {}", report.text);
        assert_eq!(report.json["ok"], !looped, "{target}: {}", report.text);
    }
    second.streams[0].target = "public.orders".into();

    // Dentro de um pipeline só, e a tabela de controle com o esquema na frente.
    second.destination_id = destination;
    let mut twice = second.streams[0].clone();
    twice.source = "clients".into();
    twice.target = "orders".into();
    second.streams.push(twice);
    let refused = lab.call(&admin, Method::POST, "/pipelines", Some(json!({"spec": second}))).await;
    assert!(refused.json["fields"]["streams.1.target"].is_string(), "{}", refused.text);
    second.streams.truncate(1);
    second.streams[0].target = "public._pipedeck_commits".into();
    let refused = lab.call(&admin, Method::POST, "/pipelines", Some(json!({"spec": second}))).await;
    assert!(refused.json["fields"]["streams.0.target"].is_string(), "{}", refused.text);
}

#[tokio::test(flavor = "multi_thread")]
async fn uma_previa_abandonada_segura_a_vaga_ate_a_conta_acabar() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let source = lab.connector(&admin, "Loja", "memory", Role::Source).await;
    let sum = vec!["length(md5(repeat(status, 10000)))"; 200].join(" + ");
    let steps = json!([{"id": "a", "kind": "sql", "config": {"sql": format!("SELECT id, {sum} AS n FROM input")}}]);
    let body = json!({"source_id": source, "stream": "orders", "steps": steps});
    let free = || lab.app.slow.available_permits();
    let all = free();
    let work = lab.call(&admin, Method::POST, "/preview", Some(body.clone()));
    // A pessoa fecha a aba no meio da conta.
    let gone = tokio::time::timeout(std::time::Duration::from_millis(150), work).await;
    assert!(gone.is_err(), "a prévia foi rápida demais para este teste: {}", gone.unwrap().text);
    assert_eq!(free(), all - 1, "a vaga voltou com a conta ainda em andamento");
    crate::lab::eventually("a vaga voltar", async || free() == all).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn um_pipeline_apagado_some_das_metricas() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    lab.call(&admin, Method::GET, "/metrics", None).await;
    let p = lab.pipeline(&admin, SyncMode::Batch).await;
    let process = lab.serve(&lab.app, pipedeck_server::Mode::All);
    lab.script.fault(1, crate::lab::Fault::Fail(pipedeck_core::Error::invalid("Defeito de teste.")));
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    lab.until(&admin, &p.id, "a falha", |p| p.status.phase == Phase::Failed).await;
    let series = format!("pipeline=\"{}\"", p.slug);
    let seen = async || lab.call(&admin, Method::GET, "/metrics", None).await.text.contains(&series);
    assert!(seen().await);
    lab.call(&admin, Method::DELETE, &format!("/pipelines/{}", p.id), None).await;
    crate::lab::eventually("o pipeline sumir", async || {
        lab.call(&admin, Method::GET, &format!("/pipelines/{}", p.id), None).await.status == StatusCode::NOT_FOUND
    })
    .await;
    pipedeck_server::observe::refresh(&lab.app).await;
    assert!(!seen().await, "a série do pipeline apagado continua");
    process.stop().await;
}

/// Um registro incompleto leva junto quem tem o valor que falta, e a pessoa precisa saber que mandou mais do que escolheu.
#[tokio::test(flavor = "multi_thread")]
async fn o_reenvio_conta_na_resposta_e_na_auditoria_quem_foi_junto() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Continuous).await.id;
    for (seq, record) in [(1, r#"{"id":7,"status":"valor"}"#), (2, r#"{"id":7}"#)] {
        sqlx::query(
            "INSERT INTO dead_letters (id, pipeline_id, seq, visible, stream, op, record, key_hash, reason, rejected_by,
                                       origin, state, at)
             VALUES ($1, $2, $3, 1, 'orders', 'update', $4, 7, 'x', 'destination', 'teste', 'waiting', 1)",
        )
        .bind(format!("letra-{seq}"))
        .bind(id.as_str())
        .bind(seq)
        .bind(record)
        .execute(lab.app.db.write())
        .await
        .unwrap();
    }
    let body = json!({"action": "resend", "ids": ["letra-2"]});
    let sent = lab.call(&admin, Method::POST, &format!("/pipelines/{id}/dead-letters"), Some(body)).await;
    assert_eq!((sent.status, sent.json["along"].as_u64()), (StatusCode::OK, Some(1)), "{}", sent.text);
    assert!(sent.json["items"].as_array().unwrap().iter().all(|l| l["state"] == "resending"), "{}", sent.text);
    let audit = lab.call(&admin, Method::GET, "/audit", None).await;
    let did = audit.json["items"][0]["message"].as_str().unwrap();
    assert!(did.contains("mandou reenviar 1 registro e 1 mais antigo da mesma linha de Pedidos"), "{did}");
}

/// O contínuo aceita "refletir exclusões" nos mesmos casos do batch, e pede também a cópia do que já existe.
#[tokio::test]
async fn refletir_exclusoes_no_continuo_e_recusado_quando_nao_daria_certo() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let source = lab.connector(&admin, "Loja", "memory", Role::Source).await;
    let destination = lab.connector(&admin, "Painel", "other", Role::Destination).await;
    for mode in [SyncMode::Continuous, SyncMode::Batch] {
        let mut good = spec("Pedidos", &source, &destination, mode);
        good.sync.mirror_deletes = true;
        let mut keyless = good.clone();
        keyless.streams[0].keys.clear();
        let mut latest = good.clone();
        latest.source_options.insert("start".into(), "latest".into());
        let mut skip = good.clone();
        skip.source_options.insert("initial_copy".into(), "skip".into());
        let copy = (mode == SyncMode::Continuous).then_some("só lê o que é novo");
        for (spec, problem) in [(good, None), (keyless, Some("pede uma chave")), (latest, copy), (skip, copy)] {
            let answer = lab.call(&admin, Method::POST, "/pipelines", Some(json!({"spec": spec}))).await;
            let found = &answer.json["fields"]["sync.mirror_deletes"];
            match problem {
                Some(text) => assert!(found.as_str().is_some_and(|f| f.contains(text)), "{mode:?}: {}", answer.text),
                None => assert!(found.is_null(), "{mode:?}: {}", answer.text),
            }
        }
    }
}

/// O que venceu na origem não volta na cópia, e a limpeza tomaria isso por uma exclusão.
#[tokio::test]
async fn a_conferencia_avisa_quando_a_entrada_apaga_dados_pela_idade() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let source = lab.connector(&admin, "Loja", "memory", Role::Source).await;
    let destination = lab.connector(&admin, "Painel", "other", Role::Destination).await;
    for expires in [false, true] {
        if expires {
            lab.source.expire();
        }
        for (mode, mirror) in [(SyncMode::Continuous, true), (SyncMode::Batch, true), (SyncMode::Batch, false)] {
            let mut spec = spec("Pedidos", &source, &destination, mode);
            spec.sync.mirror_deletes = mirror;
            let body = Some(serde_json::to_value(&spec).unwrap());
            let report = lab.call(&admin, Method::POST, "/pipelines/validate", body).await.json;
            let checks = report["checks"].as_array().unwrap();
            let found = checks.iter().find(|c| c["message"].as_str().is_some_and(|m| m.contains("pela idade")));
            assert_eq!(found.is_some(), expires && mirror, "{mode:?}, {mirror}: {report}");
            assert_eq!(report["ok"], true, "um aviso não impede: {report}");
            if let Some(check) = found {
                assert_eq!(
                    (&check["state"], &check["fix"]),
                    (&json!("warning"), &json!("Guarde os dados por mais tempo."))
                );
            }
        }
    }
}

/// Uma carga que terminou antes de o campo existir não diz se a confirmação resolve.
#[tokio::test]
async fn uma_carga_antiga_nao_oferece_a_confirmacao() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Batch).await;
    sqlx::query(
        "INSERT INTO loads (pipeline_id, number, cause, state, created_at, ended_at, read, delivered, rejected, message,
                            confirm_sweep)
         VALUES ($1, 1, 'person', 'done', 1, 2, 0, 0, 0, 'A limpeza apagaria 9 de 10 linhas.', 0)",
    )
    .bind(&p.id)
    .execute(lab.app.db.write())
    .await
    .unwrap();
    let load = lab.get(&admin, &p.id).await.status.load.unwrap();
    assert_eq!((load.removed, load.can_confirm), (None, false));
    let mut text = serde_json::to_value(&load).unwrap();
    text.as_object_mut().unwrap().remove("can_confirm");
    assert!(!serde_json::from_value::<pipedeck_core::model::Load>(text).unwrap().can_confirm);
}
