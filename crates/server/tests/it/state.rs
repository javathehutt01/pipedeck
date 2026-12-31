//! O contrato do `StateStore` e das posses.

use std::time::Duration;

use pipedeck_core::{
    Commit, ErrorKind, Op, Position,
    model::{RejectedBy, SyncMode, Totals},
    state::{DeadLetterChanges, Rejection, StateStore},
};
use pipedeck_server::{
    lease::{self, Holdings, Keeper},
    store::{pipelines as store, state::State},
};
use serde_json::json;

use crate::lab::Lab;

const TTL: Duration = Duration::from_millis(1200);

fn commit(epoch: i64, seq: u64) -> Commit {
    Commit {
        epoch,
        seq,
        position: Position(json!({"lsn": seq, "exato": "9007199254740993"})),
        totals: Totals { read: seq * 10, delivered: seq * 10, ..Totals::default() },
        load: 1,
        at: chrono::Utc::now(),
    }
}

fn rejection(key: i64, reason: &str) -> Rejection {
    Rejection {
        stream: "orders".into(),
        op: Op::Insert,
        record: json!({"id": key, "valor": "1.10"}),
        key_hash: Some(key),
        reason: reason.into(),
        rejected_by: RejectedBy::Destination,
        step_id: None,
        origin: "teste".into(),
        at: chrono::Utc::now(),
        superseded: false,
    }
}

async fn held(lab: &Lab) -> (String, i64, State, String) {
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Continuous).await.id;
    let epoch = lease::claim(&lab.app.db, &lease::pipeline(&id), "a", Duration::from_secs(60)).await.unwrap().unwrap();
    (id, epoch, State::new(lab.app.db.clone()), admin)
}

#[tokio::test(flavor = "multi_thread")]
async fn uma_entrega_grava_posicao_contas_e_fila_juntas() {
    let lab = Lab::new().await;
    let (id, epoch, state, admin) = held(&lab).await;
    assert!(state.load_commit(&id).await.unwrap().is_none());
    state.stage_rejections(&id, epoch, 1, vec![rejection(7, "não cabe"), rejection(8, "não cabe")]).await.unwrap();
    // Antes da entrega, ninguém vê os recusados.
    assert_eq!(state.waiting_dead_letters(&id).await.unwrap(), 0);
    let first = commit(epoch, 1);
    state.save_commit(&id, &first, &DeadLetterChanges::default()).await.unwrap();
    let read = state.load_commit(&id).await.unwrap().unwrap();
    assert_eq!((read.position.clone(), read.totals, read.seq), (first.position.clone(), first.totals, 1));
    assert_eq!(state.waiting_dead_letters(&id).await.unwrap(), 2);

    // A mesma entrega de novo não muda nada: uma decisão tomada depois não volta atrás.
    let path = format!("/pipelines/{id}/dead-letters");
    let page = lab.call(&admin, axum::http::Method::GET, &path, None).await;
    let letter = page.json["items"][0]["id"].as_str().unwrap().to_owned();
    let body = json!({"action": "resend", "ids": [letter]});
    lab.call(&admin, axum::http::Method::POST, &path, Some(body.clone())).await;
    let changes =
        DeadLetterChanges { superseded: vec![("orders".into(), 7), ("orders".into(), 8)], ..Default::default() };
    state.save_commit(&id, &first, &changes).await.unwrap();
    assert_eq!(state.waiting_dead_letters(&id).await.unwrap(), 2);
    assert_eq!(state.take_replays(&id, 10).await.unwrap().len(), 1);

    // O destino recusa de novo, e a pessoa pede outra vez. Repetir aquela entrega não pode desfazer o pedido novo.
    let refused = DeadLetterChanges { refused: vec![(letter.clone(), "ainda não cabe".into())], ..Default::default() };
    let second = commit(epoch, 2);
    state.save_commit(&id, &second, &refused).await.unwrap();
    assert!(state.take_replays(&id, 10).await.unwrap().is_empty());
    lab.call(&admin, axum::http::Method::POST, &path, Some(body)).await;
    state.save_commit(&id, &second, &refused).await.unwrap();
    assert_eq!(state.take_replays(&id, 10).await.unwrap().len(), 1);

    // A entrega seguinte resolve o reenvio e supera o outro. Os recusados dela mesma não mudam.
    state.stage_rejections(&id, epoch, 3, vec![rejection(8, "de novo")]).await.unwrap();
    let changes = DeadLetterChanges {
        resent: vec![letter],
        superseded: vec![("orders".into(), 8), ("orders".into(), 7)],
        ..Default::default()
    };
    state.save_commit(&id, &commit(epoch, 3), &changes).await.unwrap();
    assert_eq!(state.waiting_keys(&id).await.unwrap(), vec![("orders".to_owned(), 8)]);
    assert!(state.take_replays(&id, 10).await.unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn uma_recusa_que_nao_se_confirmou_some_no_recomeco() {
    let lab = Lab::new().await;
    let (id, epoch, state, _) = held(&lab).await;
    state.save_commit(&id, &commit(epoch, 1), &DeadLetterChanges::default()).await.unwrap();
    state.stage_rejections(&id, epoch, 2, (0..500).map(|n| rejection(n, "caiu no meio")).collect()).await.unwrap();
    state.discard_staged(&id, epoch, 1).await.unwrap();
    state.save_commit(&id, &commit(epoch, 2), &DeadLetterChanges::default()).await.unwrap();
    assert_eq!(state.waiting_dead_letters(&id).await.unwrap(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn quem_perdeu_a_posse_nao_grava_nada() {
    let lab = Lab::new().await;
    let (id, old, state, _) = held(&lab).await;
    state.save_commit(&id, &commit(old, 1), &DeadLetterChanges::default()).await.unwrap();
    let name = lease::pipeline(&id);
    // Com o prazo em dia, ninguém assume.
    assert!(lease::claim(&lab.app.db, &name, "b", TTL).await.unwrap().is_none());
    lease::release(&lab.app.db, &name, old).await.unwrap();
    let new = lease::claim(&lab.app.db, &name, "b", TTL).await.unwrap().unwrap();
    assert!(new > old);

    let fenced = |r: pipedeck_core::Result<()>| assert_eq!(r.unwrap_err().kind, ErrorKind::Fenced);
    fenced(state.save_commit(&id, &commit(old, 2), &DeadLetterChanges::default()).await);
    fenced(state.stage_rejections(&id, old, 2, vec![rejection(1, "x")]).await);
    fenced(state.discard_staged(&id, old, 0).await);
    fenced(state.save_memory(&id, old, 2, vec![1, 2].into()).await);
    assert_eq!(state.load_commit(&id).await.unwrap().unwrap().seq, 1);

    // Depois do prazo, nem o dono de direito grava. Outro já pode ter assumido.
    tokio::time::sleep(TTL + Duration::from_millis(100)).await;
    fenced(state.save_commit(&id, &commit(new, 2), &DeadLetterChanges::default()).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn so_um_de_muitos_consegue_a_posse() {
    let lab = Lab::new().await;
    let mut tasks = tokio::task::JoinSet::new();
    for n in 0..20 {
        let db = lab.app.db.clone();
        tasks.spawn(async move { lease::claim(&db, "pipeline:x", &format!("w{n}"), TTL).await.unwrap() });
    }
    assert_eq!(tasks.join_all().await.into_iter().flatten().count(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_renovacao_mantem_a_posse_e_avisa_quando_ela_se_perde() {
    let lab = Lab::new().await;
    let db = &lab.app.db;
    let holdings = Holdings::default();
    let nothing: lease::Beat = Box::new(|_| Box::pin(async { Ok(()) }));
    let keeper = Keeper::start(db, "a", holdings.clone(), TTL, TTL / 6, nothing).unwrap();
    let held = holdings.claim(db, "pipeline:x", "a", TTL).await.unwrap().unwrap();
    tokio::time::sleep(TTL * 3).await;
    assert!(lease::claim(db, "pipeline:x", "b", TTL).await.unwrap().is_none());
    assert!(!held.remaining().is_zero());
    // Alguém tomou a posse por fora. O dono antigo precisa saber.
    lease::release(db, "pipeline:x", held.epoch).await.unwrap();
    tokio::time::timeout(TTL, held.lost()).await.unwrap();
    keeper.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sem_renovacao_o_dono_para_antes_do_prazo() {
    let lab = Lab::new().await;
    let db = &lab.app.db;
    let held = Holdings::default().claim(db, "pipeline:x", "a", TTL).await.unwrap().unwrap();
    held.lost().await;
    // Ainda falta tempo, e por isso ninguém mais pode ter assumido.
    assert!(!held.remaining().is_zero());
    assert!(lease::claim(db, "pipeline:x", "b", TTL).await.unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn as_medidas_viram_minutos_e_horas_sem_perder_a_soma() {
    use pipedeck_server::store::history;
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Continuous).await.id;
    let now = pipedeck_server::db::now_ms();
    let hour = 3_600_000;
    let mut tx = lab.app.db.begin().await.unwrap();
    // Uma medida velha a cada 5 s por 20 minutos, há três horas; outra leva, há três dias.
    for start in [now - 3 * hour, now - 72 * hour] {
        for n in 0..240 {
            sqlx::query(
                "INSERT INTO samples (pipeline_id, width, at, read, delivered, rejected, read_bytes, written_bytes)
                 VALUES ($1, 5000, $2, 2, 1, 0, 0, 0)",
            )
            .bind(id.as_str())
            .bind((start / 5000 + n) * 5000)
            .execute(&mut *tx)
            .await
            .unwrap();
        }
    }
    tx.commit().await.unwrap();
    history::compact_samples(&lab.app.db).await.unwrap();
    history::compact_samples(&lab.app.db).await.unwrap();
    let count = async |sql: &'static str| -> f64 {
        use pipedeck_server::db::Get;
        sqlx::query(sql).fetch_one(lab.app.db.read()).await.unwrap().real("n").unwrap()
    };
    assert_eq!(count("SELECT SUM(read) AS n FROM samples").await, 960.0);
    assert_eq!(count("SELECT CAST(COUNT(*) AS DOUBLE PRECISION) AS n FROM samples WHERE width = 5000").await, 0.0);
    let rows = count("SELECT CAST(COUNT(*) AS DOUBLE PRECISION) AS n FROM samples").await;
    assert!(rows <= 24.0, "{rows} linhas");
    history::sweep(&lab.app.db, 1, 400).await.unwrap();
    assert_eq!(count("SELECT SUM(read) AS n FROM samples").await, 480.0);
}

/// O dono largou a posse sem conseguir soltar no banco. Ela vence, e outro assume.
#[tokio::test(flavor = "multi_thread")]
async fn uma_posse_que_ninguem_mais_usa_vence() {
    let lab = Lab::new().await;
    let db = &lab.app.db;
    let holdings = Holdings::default();
    let nothing: lease::Beat = Box::new(|_| Box::pin(async { Ok(()) }));
    let keeper = Keeper::start(db, "a", holdings.clone(), TTL, TTL / 6, nothing).unwrap();
    let kept = holdings.claim(db, "pipeline:y", "a", TTL).await.unwrap().unwrap();
    // A resposta de um pedido se perdeu, e de outro o dono desistiu no meio.
    lease::claim(db, "pipeline:x", "a", TTL).await.unwrap().unwrap();
    drop(holdings.claim(db, lease::LEADER, "a", TTL).await.unwrap().unwrap());
    tokio::time::sleep(TTL * 2).await;
    for name in ["pipeline:x", lease::LEADER] {
        assert!(lease::claim(db, name, "b", TTL).await.unwrap().is_some(), "{name} ficou sem dono e sem prazo");
    }
    assert!(!kept.remaining().is_zero());
    keeper.stop().await;
}

/// Uma gravação longa de um pipeline não pode custar a posse dos outros do mesmo worker.
#[tokio::test(flavor = "multi_thread")]
async fn uma_gravacao_longa_segura_so_a_propria_posse() {
    let lab = Lab::new().await;
    let db = &lab.app.db;
    if !db.is_postgres() {
        eprintln!("sem PIPEDECK_TEST_STATE: o SQLite tem um escritor só, e este teste não se aplica");
        return;
    }
    let holdings = Holdings::default();
    let nothing: lease::Beat = Box::new(|_| Box::pin(async { Ok(()) }));
    let keeper = Keeper::start(db, "a", holdings.clone(), TTL, TTL / 6, nothing).unwrap();
    let busy = holdings.claim(db, "pipeline:x", "a", TTL).await.unwrap().unwrap();
    let other = holdings.claim(db, "pipeline:y", "a", TTL).await.unwrap().unwrap();
    let mut tx = db.begin().await.unwrap();
    lease::fence(db, &mut tx, &busy.name, busy.epoch).await.unwrap();
    tokio::time::sleep(TTL * 3).await;
    assert!(!other.remaining().is_zero(), "a renovação ficou presa na gravação do outro");
    assert!(!busy.remaining().is_zero());
    keeper.stop().await;
    // Sem renovação o prazo acaba, e quem quer assumir ainda espera a gravação terminar.
    tokio::time::sleep(TTL * 2).await;
    let (thief, name) = (db.clone(), busy.name.clone());
    let taken = tokio::spawn(async move { lease::claim(&thief, &name, "b", TTL).await.unwrap() });
    tokio::time::sleep(TTL).await;
    assert!(!taken.is_finished(), "outro assumiu no meio da gravação");
    tx.commit().await.unwrap();
    assert!(taken.await.unwrap().unwrap() > busy.epoch);
}

#[tokio::test(flavor = "multi_thread")]
async fn um_reenvio_aceito_supera_os_recusados_mais_antigos_da_mesma_chave() {
    let lab = Lab::new().await;
    let (id, epoch, state, admin) = held(&lab).await;
    // Três versões da mesma linha, uma por entrega, e outra linha.
    for (seq, key) in [(1, 7), (2, 7), (3, 7), (4, 8)] {
        state.stage_rejections(&id, epoch, seq, vec![rejection(key, &format!("versão {seq}"))]).await.unwrap();
        state.save_commit(&id, &commit(epoch, seq), &DeadLetterChanges::default()).await.unwrap();
    }
    // Os ids vêm do relógio de quem gravou. O worker da segunda entrega tinha o relógio atrasado.
    let old = "00000000-0000-7000-8000-000000000000";
    sqlx::query("UPDATE dead_letters SET id = $1 WHERE seq = 2").bind(old).execute(lab.app.db.write()).await.unwrap();
    let path = format!("/pipelines/{id}/dead-letters");
    let all = json!({"action": "resend", "all": true});
    lab.call(&admin, axum::http::Method::POST, &path, Some(all)).await;
    let replays = state.take_replays(&id, 10).await.unwrap();
    assert_eq!(replays[1].id, old, "o reenvio sai na ordem das entregas");

    let changes = DeadLetterChanges { resent: vec![old.into()], ..Default::default() };
    state.save_commit(&id, &commit(epoch, 5), &changes).await.unwrap();
    // A versão 1 não volta mais. A 3 é mais nova, e a outra linha não tem nada com isso.
    let left: Vec<String> = state.take_replays(&id, 10).await.unwrap().into_iter().map(|r| r.id).collect();
    assert_eq!(left, [replays[2].id.clone(), replays[3].id.clone()]);
    let page = lab.call(&admin, axum::http::Method::GET, &format!("{path}?state=superseded"), None).await;
    assert_eq!(page.json["items"][0]["reason"], "versão 1", "{}", page.text);
}

/// A pessoa decide sobre o que viu. A lista pode ter mais registros do que cabem na tela, e outros chegam enquanto ela lê.
#[tokio::test(flavor = "multi_thread")]
async fn decidir_sobre_todos_para_no_mais_novo_que_a_pessoa_viu() {
    let lab = Lab::new().await;
    let (id, epoch, state, admin) = held(&lab).await;
    let refuse = async |seq, reason: &str| {
        state.stage_rejections(&id, epoch, seq, vec![rejection(seq as i64, reason)]).await.unwrap();
        state.save_commit(&id, &commit(epoch, seq), &DeadLetterChanges::default()).await.unwrap();
    };
    refuse(1, "visto").await;
    refuse(2, "visto").await;
    let path = format!("/pipelines/{id}/dead-letters");
    let seen = lab.call(&admin, axum::http::Method::GET, &path, None).await;
    refuse(3, "chegou depois").await;
    refuse(4, "chegou depois").await;
    // O id vem do relógio de quem gravou. O worker da última entrega tinha o relógio atrasado.
    let old = "UPDATE dead_letters SET id = '00000000-0000-7000-8000-000000000000' WHERE seq = 4";
    sqlx::query(old).execute(lab.app.db.write()).await.unwrap();
    let body = json!({"action": "discard", "all": true, "until": seen.json["items"][0]["id"]});
    let done = lab.call(&admin, axum::http::Method::POST, &path, Some(body)).await;
    assert_eq!((done.status.as_u16(), done.json["waiting"].as_u64()), (200, Some(2)), "{}", done.text);
    let left = lab.call(&admin, axum::http::Method::GET, &format!("{path}?state=waiting"), None).await;
    assert!(left.json["items"].as_array().unwrap().iter().all(|d| d["reason"] == "chegou depois"), "{}", left.text);
}

/// O motor manda a lista na ordem da origem, e o reenvio depende dela, mesmo com tudo no mesmo milissegundo.
#[tokio::test(flavor = "multi_thread")]
async fn os_recusados_de_uma_entrega_guardam_a_ordem_em_que_vieram() {
    let lab = Lab::new().await;
    let (id, epoch, state, admin) = held(&lab).await;
    let all: Vec<i64> = (0..3_000).rev().collect();
    // O motor guarda, joga fora e guarda de novo a lista inteira quando o destino também recusa.
    for list in [&all[..10], &all[..]] {
        state.discard_staged(&id, epoch, 0).await.unwrap();
        state.stage_rejections(&id, epoch, 1, list.iter().map(|n| rejection(*n, "x")).collect()).await.unwrap();
    }
    state.save_commit(&id, &commit(epoch, 1), &DeadLetterChanges::default()).await.unwrap();
    let path = format!("/pipelines/{id}/dead-letters");
    lab.call(&admin, axum::http::Method::POST, &path, Some(json!({"action": "resend", "all": true}))).await;
    let sent = state.take_replays(&id, 5_000).await.unwrap();
    assert_eq!(sent.iter().map(|r| r.record["id"].as_i64().unwrap()).collect::<Vec<_>>(), all);
}

/// A origem não repete uma coluna grande que não mudou. O recusado mais antigo é o único com o valor dela.
#[tokio::test(flavor = "multi_thread")]
async fn reenviar_a_mudanca_incompleta_leva_junto_quem_tem_a_coluna() {
    let lab = Lab::new().await;
    let (id, epoch, state, admin) = held(&lab).await;
    let mut partial = rejection(7, "nova");
    partial.record = json!({"id": 7});
    let letters = [rejection(7, "velha"), partial, rejection(7, "inteira"), rejection(8, "outra")];
    for (seq, letter) in (1..).zip(letters) {
        state.stage_rejections(&id, epoch, seq, vec![letter]).await.unwrap();
        state.save_commit(&id, &commit(epoch, seq), &DeadLetterChanges::default()).await.unwrap();
    }
    let path = format!("/pipelines/{id}/dead-letters");
    let page = lab.call(&admin, axum::http::Method::GET, &path, None).await;
    // A lista vem do mais novo para o mais antigo.
    let ids: Vec<String> = (0..4).map(|n| page.json["items"][n]["id"].as_str().unwrap().to_owned()).collect();
    let resend = async |ids: &[String]| {
        let mut tx = lab.app.db.begin().await.unwrap();
        let done = store::decide(&mut tx, &id, store::Which::Ids(ids), "resending", "ana").await.unwrap();
        tx.commit().await.unwrap();
        done
    };
    // O registro inteiro não precisa de ninguém, e os mais antigos dele ficam onde estão.
    assert_eq!(resend(&ids[..2]).await, store::Decided { chosen: 2, along: 0 });
    assert_eq!(resend(&ids[2..3]).await, store::Decided { chosen: 1, along: 1 });
    let sent = async || state.take_replays(&id, 10).await.unwrap().into_iter().map(|r| r.id).collect::<Vec<_>>();
    // O incompleto espera a resposta do mais antigo. Se ele fosse aceito antes, o mais antigo estaria superado.
    assert_eq!(sent().await, [&*ids[3], &*ids[1], &*ids[0]]);
    let resent = DeadLetterChanges { resent: vec![ids[3].clone()], ..Default::default() };
    state.save_commit(&id, &commit(epoch, 5), &resent).await.unwrap();
    assert_eq!(sent().await, [&*ids[2], &*ids[1], &*ids[0]]);
}

/// O destino recusou de novo o mais antigo. Quem depende dele, e quem depende de quem depende, volta para a fila.
#[tokio::test(flavor = "multi_thread")]
async fn um_reenvio_recusado_segura_os_incompletos_que_dependem_dele() {
    let lab = Lab::new().await;
    let (id, epoch, state, admin) = held(&lab).await;
    let records = [
        json!({"id": 7, "a": 1, "b": 2}),
        json!({"id": 7, "a": 1}),
        json!({"id": 7}),
        json!({"id": 7, "a": 2, "b": 2}),
    ];
    for (seq, record) in (1..).zip(records) {
        let letter = Rejection { record, ..rejection(7, "x") };
        state.stage_rejections(&id, epoch, seq, vec![letter]).await.unwrap();
        state.save_commit(&id, &commit(epoch, seq), &DeadLetterChanges::default()).await.unwrap();
    }
    let path = format!("/pipelines/{id}/dead-letters");
    lab.call(&admin, axum::http::Method::POST, &path, Some(json!({"action": "resend", "all": true}))).await;
    let oldest = state.take_replays(&id, 10).await.unwrap()[0].id.clone();
    let refused = DeadLetterChanges { refused: vec![(oldest, "não cabe".into())], ..Default::default() };
    state.save_commit(&id, &commit(epoch, 5), &refused).await.unwrap();
    let page = lab.call(&admin, axum::http::Method::GET, &path, None).await;
    let states: Vec<_> = (0..4).map(|n| page.json["items"][n]["state"].as_str().unwrap()).collect();
    // O inteiro não depende de ninguém.
    assert_eq!(states, ["resending", "waiting", "waiting", "waiting"]);
    assert!(page.json["items"][2]["reason"].as_str().unwrap().contains("mais antigo"));
}

/// A auditoria tem um prazo só dela, e quem salvou as configurações antes dele existir fica com o padrão.
#[tokio::test(flavor = "multi_thread")]
async fn a_auditoria_tem_a_propria_retencao() {
    use pipedeck_server::{
        db::Get,
        store::{history, settings},
    };
    let lab = Lab::new().await;
    let old = r#"{"signup_open":false,"session_hours":8,"retention_days":7,"editors_see_records":true}"#;
    sqlx::query("INSERT INTO settings (name, value) VALUES ('platform', $1)")
        .bind(old)
        .execute(lab.app.db.write())
        .await
        .unwrap();
    let saved = settings::load(&mut lab.app.db.read().acquire().await.unwrap()).await.unwrap();
    assert_eq!((saved.session_hours, saved.audit_days), (8, 400));
    let mut tx = lab.app.db.begin().await.unwrap();
    for n in 0..2_500 {
        let days: i64 = if n < 2_300 { 401 } else { 399 };
        sqlx::query(
            "INSERT INTO audit (at, actor, action, message, changes, address) VALUES ($1, 'ana', 'x', '', '[]', '')",
        )
        .bind(pipedeck_server::db::now_ms() - days * 86_400_000)
        .execute(&mut *tx)
        .await
        .unwrap();
    }
    tx.commit().await.unwrap();
    history::sweep(&lab.app.db, saved.retention_days, saved.audit_days).await.unwrap();
    let left = sqlx::query("SELECT COUNT(*) AS n FROM audit").fetch_one(lab.app.db.read()).await.unwrap();
    assert_eq!(left.int("n").unwrap(), 200);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_retencao_guarda_a_ultima_verificacao() {
    use pipedeck_server::{db::Get, store::history};
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Continuous).await.id;
    let day = 86_400_000;
    for (name, days) in [("velha", 90), ("última", 60)] {
        let at = pipedeck_server::db::now_ms() - days * day;
        sqlx::query(
            "INSERT INTO verifications (id, pipeline_id, state, started_at, ended_at, started_by, streams, missing,
                                        extra, message) VALUES ($1, $2, 'match', $3, $3, 'x', '[]', 0, 0, '')",
        )
        .bind(name)
        .bind(id.as_str())
        .bind(at)
        .execute(lab.app.db.write())
        .await
        .unwrap();
    }
    history::sweep(&lab.app.db, 30, 400).await.unwrap();
    let rows = sqlx::query("SELECT id FROM verifications").fetch_all(lab.app.db.read()).await.unwrap();
    let left: Vec<String> = rows.iter().map(|r| r.text("id").unwrap()).collect();
    assert_eq!(left, ["última"]);
}

/// Uma réplica que perdeu o comando pode estar no meio da conta quando outra começa a mesma.
#[tokio::test(flavor = "multi_thread")]
async fn duas_replicas_juntam_as_medidas_sem_contar_duas_vezes() {
    use pipedeck_server::{db::Get, store::history};
    let lab = Lab::new().await;
    let admin = lab.admin().await;
    let id = lab.pipeline(&admin, SyncMode::Continuous).await.id;
    let start = pipedeck_server::db::now_ms() - 5 * 3_600_000;
    let mut tx = lab.app.db.begin().await.unwrap();
    for n in 0..2_000 {
        sqlx::query(
            "INSERT INTO samples (pipeline_id, width, at, read, delivered, rejected, read_bytes, written_bytes)
             VALUES ($1, 5000, $2, 1, 0, 0, 0, 0)",
        )
        .bind(id.as_str())
        .bind((start / 5000 + n) * 5000)
        .execute(&mut *tx)
        .await
        .unwrap();
    }
    tx.commit().await.unwrap();
    let db = &lab.app.db;
    let all = futures::future::join_all((0..6).map(|_| history::compact_samples(db))).await;
    assert!(all.iter().all(Result::is_ok), "{all:?}");
    let row = sqlx::query("SELECT SUM(read) AS n FROM samples").fetch_one(db.read()).await.unwrap();
    assert_eq!(row.real("n").unwrap(), 2_000.0);
}

#[tokio::test(flavor = "multi_thread")]
async fn varios_processos_abrem_um_banco_novo_ao_mesmo_tempo() {
    let lab = Lab::new().await;
    if !lab.app.db.is_postgres() {
        eprintln!("sem PIPEDECK_TEST_STATE: o SQLite serve a um processo só");
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let url = crate::lab::fresh_database(dir.path()).await;
    let opened = futures::future::join_all((0..6).map(|_| pipedeck_server::db::Db::open(&url, 2))).await;
    assert!(opened.iter().all(Result::is_ok), "{:?}", opened.iter().filter_map(|r| r.as_ref().err()).next());
}
