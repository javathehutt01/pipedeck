//! O estado voltou no tempo, tem algo que esta versão não conhece, ou outro Pipedeck usa uma cópia dele.

use std::{sync::Arc, time::Duration};

use axum::http::{Method, StatusCode};
use pipedeck_core::{
    ErrorKind,
    api::PipelineAction,
    driver::{DestinationPlan, Driver, PipelineKey},
    model::{LoadState, Phase, Pipeline, SyncMode},
};
use pipedeck_engine::testkit::Point;
use pipedeck_server::{App, Mode, db::Get, lease};
use serde_json::json;

use crate::lab::{Lab, eventually};

/// O que uma cópia de segurança guarda da posição de um pipeline.
struct Backup {
    commit: Vec<(i64, i64, String, String, i64)>,
    loads: i64,
}

async fn backup(lab: &Lab) -> Backup {
    let db = lab.app.db.read();
    let commit =
        sqlx::query("SELECT epoch, seq, position, totals, load_number FROM commits").fetch_all(db).await.unwrap();
    let loads = sqlx::query("SELECT COALESCE(MAX(number), 0) AS n FROM loads").fetch_one(db).await.unwrap();
    let row = |r: &sqlx::any::AnyRow| {
        let text = |n: &str| r.text(n).unwrap();
        (
            r.int("epoch").unwrap(),
            r.int("seq").unwrap(),
            text("position"),
            text("totals"),
            r.int("load_number").unwrap(),
        )
    };
    Backup { commit: commit.iter().map(row).collect(), loads: loads.int("n").unwrap() }
}

/// Volta o estado ao que ele era, com o Pipedeck parado. O destino não volta.
async fn restore(lab: &Lab, old: &Backup) {
    let mut tx = lab.app.db.begin().await.unwrap();
    sqlx::query("UPDATE leases SET holder = NULL, expires_at = 0, epoch = 1").execute(&mut *tx).await.unwrap();
    sqlx::query("DELETE FROM loads WHERE number > $1").bind(old.loads).execute(&mut *tx).await.unwrap();
    for (epoch, seq, position, totals, load) in &old.commit {
        sqlx::query("UPDATE commits SET epoch = $1, seq = $2, position = $3, totals = $4, load_number = $5")
            .bind(*epoch)
            .bind(*seq)
            .bind(position.as_str())
            .bind(totals.as_str())
            .bind(*load)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
}

/// O mesmo Pipedeck, em um processo novo.
async fn again(lab: &Lab) -> Arc<App> {
    let mut app = lab.sibling("volta").await;
    Arc::get_mut(&mut app).expect("ninguém mais tem este App").engine = pipedeck_server::run::engine();
    app
}

async fn done(lab: &Lab, who: &str, id: &str, number: i64) -> Pipeline {
    lab.until(who, id, "o fim da carga", |p| {
        p.status.load.as_ref().is_some_and(|l| l.number == number && l.state == LoadState::Done)
    })
    .await
}

/// Um batch: a carga 2 rodou depois da cópia. A próxima carga do estado restaurado também se acha a 2.
#[tokio::test(flavor = "multi_thread")]
async fn depois_de_restaurar_o_estado_a_carga_nova_le_tudo_de_novo() {
    let lab = Lab::real().await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Batch).await.id;
    // O destino já viu muitas trocas de dono antes da cópia ser usada.
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &id, PipelineAction::Start).await;
    done(&lab, &admin, &id, 1).await;
    let old = backup(&lab).await;
    lab.source.insert("orders", (5..30).map(|n| json!({"id": n, "status": "pago"})));
    lab.destination.set_tuning(pipedeck_core::driver::Tuning {
        rows: 4,
        bytes: 1 << 20,
        wait: Duration::from_millis(1),
    });
    sqlx::query("UPDATE leases SET epoch = epoch + 1000").execute(lab.app.db.write()).await.unwrap();
    lab.act(&admin, &id, PipelineAction::Run).await;
    done(&lab, &admin, &id, 2).await;
    process.stop().await;

    restore(&lab, &old).await;
    lab.source.insert("orders", [json!({"id": 100, "status": "novo"})]);
    let process = lab.serve(&again(&lab).await, Mode::All);
    lab.act(&admin, &id, PipelineAction::Run).await;
    lab.until(&admin, &id, "a carga nova", |p| {
        p.status.phase == Phase::Idle
            && p.status.load.as_ref().is_some_and(|l| l.state == LoadState::Done && l.read == 31)
    })
    .await;
    assert_eq!(lab.destination.rows("orders").len(), 31, "a carga nova não leu o que mudou");
    process.stop().await;
}

/// Só uma entrega aconteceu depois da cópia. O destino está à frente por uma, como depois de uma queda comum.
#[tokio::test(flavor = "multi_thread")]
async fn uma_entrega_so_depois_da_copia_nao_se_passa_pela_carga_nova() {
    let lab = Lab::real().await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Batch).await.id;
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &id, PipelineAction::Start).await;
    done(&lab, &admin, &id, 1).await;
    let mut old = backup(&lab).await;
    lab.act(&admin, &id, PipelineAction::Run).await;
    done(&lab, &admin, &id, 2).await;
    process.stop().await;
    old.commit[0].1 = backup(&lab).await.commit[0].1 - 1;

    restore(&lab, &old).await;
    lab.source.insert("orders", [json!({"id": 100, "status": "novo"})]);
    let process = lab.serve(&again(&lab).await, Mode::All);
    lab.act(&admin, &id, PipelineAction::Run).await;
    lab.until(&admin, &id, "a carga nova", |p| {
        p.status.phase == Phase::Idle && p.status.load.as_ref().is_some_and(|l| l.state == LoadState::Done)
    })
    .await;
    assert_eq!(lab.destination.rows("orders").len(), 6, "a carga nova não leu o que mudou");
    process.stop().await;
}

/// Um contínuo continua da posição do destino. Copiar tudo de novo não é preciso.
#[tokio::test(flavor = "multi_thread")]
async fn depois_de_restaurar_o_estado_o_continuo_segue_da_posicao_do_destino() {
    let lab = Lab::real().await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Continuous).await.id;
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &id, PipelineAction::Start).await;
    done(&lab, &admin, &id, 1).await;
    let old = backup(&lab).await;
    sqlx::query("UPDATE leases SET epoch = epoch + 1000").execute(lab.app.db.write()).await.unwrap();
    lab.act(&admin, &id, PipelineAction::Reload).await;
    done(&lab, &admin, &id, 2).await;
    for n in 5..15 {
        lab.source.insert("orders", [json!({"id": n, "status": "pago"})]);
        eventually("a mudança", async || lab.destination.rows("orders").len() == n + 1).await;
    }
    // Duas cópias de 5 linhas e 10 mudanças.
    lab.until(&admin, &id, "as contas antes", |p| p.status.totals.read == 20).await;
    process.stop().await;

    restore(&lab, &old).await;
    let opened = lab.source.faults().hits(Point::OpenSource);
    let process = lab.serve(&again(&lab).await, Mode::All);
    lab.until(&admin, &id, "a volta", |p| p.status.phase == Phase::Running && p.status.worker.is_some()).await;
    lab.source.insert("orders", [json!({"id": 100, "status": "novo"})]);
    eventually("a mudança nova", async || lab.destination.rows("orders").len() == 16).await;
    let p = lab.until(&admin, &id, "as contas", |p| p.status.totals.read > 20).await;
    assert_eq!(p.status.totals.read, 21, "ele copiou tudo de novo");
    assert!(lab.source.faults().hits(Point::OpenSource) > opened);
    // A próxima carga não pode repetir um número que o destino já conhece.
    assert!(p.status.load.unwrap().number >= 2);
    process.stop().await;
}

/// Outro Pipedeck, com uma cópia deste estado, assumiu o destino. Este para e diz; ele não disputa.
#[tokio::test(flavor = "multi_thread")]
async fn quem_perde_o_destino_para_outro_pipedeck_para_e_nao_disputa() {
    let lab = Lab::real().await;
    let admin = lab.admin().await;
    let p = lab.pipeline(&admin, SyncMode::Continuous).await;
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    done(&lab, &admin, &p.id, 1).await;
    let row = sqlx::query("SELECT epoch FROM leases WHERE name = $1")
        .bind(lease::pipeline(&p.id))
        .fetch_one(lab.app.db.read())
        .await
        .unwrap();
    let plan = DestinationPlan {
        pipeline: PipelineKey { id: p.id.clone(), slug: p.slug.clone() },
        epoch: row.int("epoch").unwrap() + 1,
        streams: p.spec.streams.clone(),
        options: Default::default(),
        track_load: false,
        written: Vec::new(),
    };
    let mut other = lab.destination.destination(&Default::default(), plan).await.unwrap();
    other.recover().await.unwrap();
    lab.source.insert("orders", [json!({"id": 50, "status": "novo"})]);
    let stopped = lab.until(&admin, &p.id, "a parada", |p| p.status.phase == Phase::Failed).await;
    assert_eq!(stopped.status.error, Some(ErrorKind::Fenced));
    assert!(stopped.status.fix.unwrap().contains("outro Pipedeck"));
    // O outro continua dono do destino.
    other.recover().await.unwrap();
    assert_eq!(lab.destination.rows("orders").len(), 5);
    // Uma pessoa decide, e quem inicia por último assume.
    lab.act(&admin, &p.id, PipelineAction::Start).await;
    eventually("a mudança que esperava", async || lab.destination.rows("orders").len() == 6).await;
    assert_eq!(other.recover().await.unwrap_err().kind, ErrorKind::Fenced);
    process.stop().await;
}

// ---------------------------------------------------------------- volta de versão

/// Troca a especificação gravada, como se outra versão a tivesse escrito.
async fn rewrite(lab: &Lab, id: &str, change: impl FnOnce(&mut serde_json::Value)) {
    let row =
        sqlx::query("SELECT spec FROM pipelines WHERE id = $1").bind(id).fetch_one(lab.app.db.read()).await.unwrap();
    let mut spec: serde_json::Value = row.json("spec").unwrap();
    change(&mut spec);
    sqlx::query("UPDATE pipelines SET spec = $2, revision = revision + 1 WHERE id = $1")
        .bind(id)
        .bind(spec.to_string())
        .execute(lab.app.db.write())
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn um_pipeline_de_outra_versao_nao_derruba_os_outros() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let good = lab.pipeline(&admin, SyncMode::Batch).await;
    let mut spec = good.spec.clone();
    (spec.sync.schedule, spec.sync.wait_first) = (Some("0 2 * * *".into()), true);
    let mut ids = Vec::new();
    for name in ["Ilegível", "Campo novo", "Vizinho"] {
        spec.name = name.into();
        let id = lab.create(&admin, spec.clone()).await.id;
        lab.act(&admin, &id, PipelineAction::Start).await;
        ids.push(id);
    }
    rewrite(&lab, &ids[0], |s| s["sync"]["mode"] = json!("quantico")).await;
    rewrite(&lab, &ids[1], |s| s["sync"]["pula_domingo"] = json!(true)).await;
    // Um campo novo sem valor não muda nada, e o pipeline segue.
    rewrite(&lab, &ids[2], |s| s["sync"]["pula_domingo"] = json!(false)).await;
    let late = pipedeck_server::db::now_ms() - 60_000;
    sqlx::query("UPDATE pipelines SET next_run = $1 WHERE next_run IS NOT NULL")
        .bind(late)
        .execute(lab.app.db.write())
        .await
        .unwrap();
    let process = lab.serve(&lab.app, Mode::All);
    done(&lab, &admin, &ids[2], 1).await;
    for path in ["/pipelines", "/overview", "/workers"] {
        assert_eq!(lab.call(&admin, Method::GET, path, None).await.status, StatusCode::OK, "{path}");
    }
    for (id, name) in [(&ids[0], "Ilegível"), (&ids[1], "Campo novo")] {
        let p = lab.get(&admin, id).await;
        assert_eq!(
            (p.spec.name.as_str(), p.status.phase, p.status.error),
            (name, Phase::Failed, Some(ErrorKind::Invalid))
        );
        assert!(p.status.fix.unwrap().contains("versão"));
        assert!(p.status.load.is_none(), "a agenda não roda o que não entende");
        for action in ["start", "run", "reload", "verify"] {
            let path = format!("/pipelines/{id}/{action}");
            assert_eq!(lab.call(&admin, Method::POST, &path, None).await.status, StatusCode::CONFLICT, "{action}");
        }
    }
    assert!(lab.get(&admin, &ids[1]).await.status.message.contains("sync.pula_domingo"));
    assert_eq!(lab.script.runs().len(), 1);
    // A versão nova volta: nada se perdeu, e ninguém precisa iniciar de novo.
    rewrite(&lab, &ids[1], |s| _ = s["sync"].as_object_mut().unwrap().remove("pula_domingo")).await;
    done(&lab, &admin, &ids[1], 1).await;
    // Salvar de novo nesta versão também conserta.
    let p = lab.get(&admin, &ids[0]).await;
    let fixed = json!({"spec": good.spec.clone(), "revision": p.revision});
    let mut fixed = fixed;
    fixed["spec"]["name"] = json!("Ilegível");
    let saved = lab.call(&admin, Method::PUT, &format!("/pipelines/{}", ids[0]), Some(fixed)).await;
    assert_eq!(saved.status, StatusCode::OK, "{}", saved.text);
    done(&lab, &admin, &ids[0], 1).await;
    process.stop().await;
}

/// Em uma troca de versão aos poucos, a nova salva e o worker velho ainda executa o pipeline.
#[tokio::test(flavor = "multi_thread")]
async fn um_worker_velho_solta_o_pipeline_que_nao_entende_mais() {
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Continuous).await.id;
    let process = lab.serve(&lab.app, Mode::All);
    lab.act(&admin, &id, PipelineAction::Start).await;
    lab.until(&admin, &id, "a execução", |p| p.status.phase == Phase::Running).await;
    rewrite(&lab, &id, |s| s["novidade"] = json!({"nivel": 3})).await;
    lab.until(&admin, &id, "a posse livre", |p| p.status.worker.is_none() && p.status.phase == Phase::Failed).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(lab.script.runs().len(), 1);
    let row = sqlx::query("SELECT phase FROM statuses").fetch_one(lab.app.db.read()).await.unwrap();
    assert_ne!(row.text("phase").unwrap(), "failed", "a falha é só desta versão, e não vai para o banco");
    process.stop().await;
}

/// Sem ninguém que pegue pipelines, o processo não pode continuar de pé com a saúde verde.
#[tokio::test(flavor = "multi_thread")]
async fn um_defeito_no_laco_do_worker_derruba_o_processo() {
    // Um intervalo de zero é um pânico do tokio, e só o laço do worker usa este prazo neste modo.
    let lab = Lab::with(|o| o.timings.poll = Duration::ZERO).await;
    let ended = pipedeck_server::serve(&lab.app, Mode::Worker, Default::default());
    let error = tokio::time::timeout(Duration::from_secs(10), ended).await.expect("o processo seguiu sem worker");
    assert!(error.unwrap_err().message.contains("worker"));
}
