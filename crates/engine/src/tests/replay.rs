use std::time::Duration;

use pipedeck_core::{
    driver::Tuning,
    model::{DeadLetterState, SyncMode},
};
use serde_json::json;

use super::{Lab, SLUG, order, step};
use crate::testkit::{Memory, Point};

fn positive() -> pipedeck_core::model::Step {
    step("validate", json!({"rules": [{"column": "total", "rule": "range", "value": "0.."}]}))
}

fn state_of(lab: &Lab, total: i64) -> DeadLetterState {
    let letters = lab.letters();
    letters.iter().find(|l| l.rejection.record["total"] == total).expect("está na fila").state
}

async fn with_one_rejected() -> (Lab, String) {
    let lab = Lab::new(SyncMode::Continuous, vec![positive()]);
    lab.source.insert("orders", [order(1, "novo", -5), order(2, "novo", 2)]);
    lab.follow().await.unwrap();
    let id = lab.letters()[0].id.clone();
    (lab, id)
}

#[tokio::test]
async fn um_reenvio_consertado_chega_ao_destino() {
    let (lab, id) = with_one_rejected().await;
    lab.state.resend(SLUG, &id, Some(order(1, "novo", 5)));
    lab.follow().await.unwrap();
    assert_eq!(lab.rows(), [order(1, "novo", 5), order(2, "novo", 2)]);
    let totals = lab.totals();
    assert_eq!((totals.read, totals.rejected, totals.resent, totals.imbalance()), (2, 1, 1, 0));
    assert_eq!(lab.letters_in(DeadLetterState::Resent), 1);
}

#[tokio::test]
async fn um_reenvio_com_o_mesmo_erro_volta_a_esperar_uma_vez_so() {
    let (lab, id) = with_one_rejected().await;
    lab.state.resend(SLUG, &id, None);
    lab.follow().await.unwrap();
    assert_eq!(lab.letters().len(), 1);
    assert_eq!(lab.letters_in(DeadLetterState::Waiting), 1);
    lab.state.resend(SLUG, &id, Some(json!({"id": 1, "coluna_nova": 1})));
    lab.follow().await.unwrap();
    assert!(lab.letters()[0].rejection.reason.contains("coluna_nova"));
    lab.state.resend(SLUG, &id, Some(json!({"id": "abc", "total": 1})));
    lab.follow().await.unwrap();
    assert_eq!(lab.letters_in(DeadLetterState::Waiting), 1);
    assert!(!lab.letters()[0].rejection.reason.contains("abc"), "o motivo não cita o valor");
    assert_eq!((lab.totals().rejected, lab.totals().resent), (1, 0));
}

#[tokio::test]
async fn um_reenvio_velho_nao_passa_por_cima_de_uma_versao_nova() {
    // O reenvio e a versão nova correm juntos. Qualquer um pode sair na frente, e a versão nova sempre fica.
    for _ in 0..20 {
        let (lab, id) = with_one_rejected().await;
        lab.state.resend(SLUG, &id, Some(order(1, "velho", 5)));
        lab.source.update("orders", order(1, "pago", 9));
        lab.follow().await.unwrap();
        assert_eq!(lab.rows()[0], order(1, "pago", 9));
        assert_eq!(lab.letters_in(DeadLetterState::Waiting), 0);
        assert_eq!(lab.totals().imbalance(), 0);
    }
}

#[tokio::test]
async fn uma_queda_no_reenvio_nao_o_conta_duas_vezes() {
    for (point, nth) in
        [(Point::BeforeWrite, 1), (Point::AfterWrite, 1), (Point::BeforeSaveCommit, 1), (Point::AfterSaveCommit, 1)]
    {
        let (lab, id) = with_one_rejected().await;
        lab.state.resend(SLUG, &id, Some(order(1, "novo", 5)));
        lab.destination.faults().fail_once(point, nth);
        lab.state.faults().fail_once(point, nth);
        lab.follow().await.unwrap_err();
        lab.follow().await.unwrap();
        assert_eq!(lab.rows()[0], order(1, "novo", 5), "{point:?}");
        assert_eq!((lab.totals().resent, lab.letters_in(DeadLetterState::Resent)), (1, 1), "{point:?}");
    }
}

#[tokio::test]
async fn o_reenvio_funciona_no_fim_de_um_lote_e_com_a_fila_cheia() {
    let mut lab = Lab::new(SyncMode::Batch, vec![positive()]);
    lab.source.insert("orders", (0..4).map(|i| order(i, "novo", if i < 2 { -1 } else { i })));
    lab.once().await.unwrap();
    lab.limits.send_modify(|l| l.max_dead_letters = 2);
    lab.once().await.unwrap_err();
    for letter in lab.letters() {
        let mut fixed = letter.rejection.record.clone();
        fixed["total"] = json!(7);
        lab.state.resend(SLUG, &letter.id, Some(fixed));
    }
    lab.once().await.unwrap();
    assert_eq!(lab.rows().len(), 4);
    assert_eq!(lab.totals().resent, 2);
    (lab.load, lab.fresh) = (2, true);
    lab.once().await.unwrap_err(); // a origem continua errada, e a fila enche de novo
}

#[tokio::test]
async fn um_recusado_antigo_e_superado_dentro_da_mesma_entrega() {
    let lab = Lab::new(SyncMode::Continuous, vec![positive()]);
    lab.follow().await.unwrap();
    lab.source.insert("orders", [order(1, "novo", -5)]);
    lab.source.update("orders", order(1, "novo", 5));
    lab.source.insert("orders", [order(2, "novo", 5)]);
    lab.source.update("orders", order(2, "novo", -5));
    lab.follow().await.unwrap();
    let state = |id: i64| lab.letters().iter().find(|l| l.rejection.record["id"] == id).unwrap().state;
    assert_eq!(state(1), DeadLetterState::Superseded);
    assert_eq!(state(2), DeadLetterState::Waiting);
}

#[tokio::test]
async fn um_reenvio_que_entra_atras_da_versao_nova_e_deixado_de_lado() {
    let (lab, id) = with_one_rejected().await;
    let live = lab.start();
    while !lab.caught_up(&live) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Com o destino lento, a versão nova já está na fila quando o motor pergunta pelos reenvios.
    lab.destination.faults().slow(Point::BeforeWrite, Duration::from_millis(1200));
    lab.source.insert("orders", (50..60).map(|i| order(i, "novo", i)));
    lab.source.update("orders", order(1, "pago", 9));
    tokio::time::sleep(Duration::from_millis(100)).await;
    lab.state.resend(SLUG, &id, Some(order(1, "velho", 5)));
    while !lab.caught_up(&live) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    live.stop().await.unwrap();
    assert_eq!(lab.rows()[0], order(1, "pago", 9));
    assert_eq!((lab.totals().resent, lab.letters_in(DeadLetterState::Superseded)), (0, 1));
}

#[tokio::test]
async fn a_repeticao_de_uma_linha_que_o_destino_recusou_nao_supera_o_recusado() {
    for rows in [1, 5] {
        let lab = Lab::new(SyncMode::Continuous, vec![step("dedup", json!({}))]);
        lab.destination.set_tuning(Tuning { rows, bytes: 1 << 20, wait: Duration::from_millis(5) });
        lab.destination.reject_when(|_, _| Some("Hoje não.".into()));
        lab.follow().await.unwrap();
        // A segunda já foi marcada como repetida quando o destino recusa a primeira.
        lab.destination.faults().slow(Point::BeforeWrite, Duration::from_millis(300));
        lab.source.insert("orders", [order(1, "novo", 1)]);
        lab.source.update("orders", order(1, "novo", 1));
        lab.follow().await.unwrap();
        assert_eq!(lab.totals().duplicated, 1, "lotes de {rows}");
        assert_eq!(lab.letters_in(DeadLetterState::Waiting), 1, "lotes de {rows}: o registro não chegou ao destino");
    }
}

#[tokio::test]
async fn um_recusado_velho_nao_volta_depois_que_o_novo_foi_reenviado() {
    let lab = Lab::new(SyncMode::Continuous, vec![positive()]);
    lab.source.insert("orders", [order(1, "velho", -5)]);
    lab.follow().await.unwrap();
    lab.source.update("orders", order(1, "novo", -9));
    lab.follow().await.unwrap();
    let id = |total: i64| lab.letters().iter().find(|l| l.rejection.record["total"] == total).unwrap().id.clone();
    let (old, new) = (id(-5), id(-9));
    lab.state.resend(SLUG, &new, Some(order(1, "novo", 9)));
    lab.follow().await.unwrap();
    lab.state.resend(SLUG, &old, Some(order(1, "velho", 5)));
    lab.follow().await.unwrap();
    assert_eq!(lab.rows(), [order(1, "novo", 9)], "a linha voltou ao valor antigo");
    assert_eq!(lab.letters_in(DeadLetterState::Superseded), 1);
}

#[tokio::test]
async fn reenviar_o_velho_nao_tira_o_novo_da_fila() {
    let lab = Lab::new(SyncMode::Continuous, vec![positive()]);
    lab.source.insert("orders", [order(1, "velho", -5)]);
    lab.follow().await.unwrap();
    lab.source.update("orders", order(1, "novo", -9));
    lab.follow().await.unwrap();
    let old = lab.letters()[0].id.clone();
    lab.state.resend(SLUG, &old, Some(order(1, "velho", 5)));
    lab.follow().await.unwrap();
    assert_eq!((lab.rows(), state_of(&lab, -9)), (vec![order(1, "velho", 5)], DeadLetterState::Waiting));
}

#[tokio::test]
async fn a_fila_guarda_a_ordem_das_versoes_de_uma_entrega() {
    // O destino recusa a primeira versão, e a etapa recusa a segunda, na mesma entrega.
    let lab = Lab::new(SyncMode::Continuous, vec![positive()]);
    lab.follow().await.unwrap();
    lab.destination.reject_when(|_, row| (row["status"] == "ruim").then(|| "Hoje não.".into()));
    lab.source.insert("orders", [order(1, "ruim", 1)]);
    lab.source.update("orders", order(1, "novo", -2));
    lab.follow().await.unwrap();
    lab.destination.accept_all();
    let totals: Vec<_> = lab.letters().iter().map(|l| l.rejection.record["total"].clone()).collect();
    assert_eq!(totals, [json!(1), json!(-2)], "o reenvio segue a ordem da fila, e a versão velha ficaria por último");
    assert_eq!(lab.totals().imbalance(), 0);
}

#[tokio::test]
async fn um_recusado_da_origem_tambem_e_superado() {
    let lab = Lab::new(SyncMode::Continuous, vec![]);
    lab.source.insert("orders", [order(1, "novo", 1)]);
    lab.follow().await.unwrap();
    lab.source.update("orders", json!({"id": 1, "status": "velho", "total": "não é número"}));
    lab.follow().await.unwrap();
    assert_eq!(lab.letters_in(DeadLetterState::Waiting), 1);
    lab.source.update("orders", order(1, "pago", 9));
    lab.follow().await.unwrap();
    assert_eq!(lab.letters_in(DeadLetterState::Superseded), 1, "reenviar o velho passaria por cima do novo");
}

#[tokio::test]
async fn uma_mudanca_incompleta_nao_supera_o_recusado_que_tem_o_que_falta_nela() {
    for restart in [false, true] {
        let lab = Lab::new(SyncMode::Continuous, vec![positive()]);
        lab.source.insert("orders", [order(1, "antigo", 1)]);
        lab.follow().await.unwrap();
        // `status` muda aqui, e a linha é recusada. A próxima mudança não traz `status`, porque ele não mudou de novo.
        lab.source.update("orders", order(1, "mudou", -5));
        if restart {
            lab.follow().await.unwrap();
        }
        lab.source.update_without("orders", json!({"id": 1, "total": 7}), &["status"]);
        lab.follow().await.unwrap();
        assert_eq!(state_of(&lab, -5), DeadLetterState::Waiting, "o valor de status sumiria sem aviso");
        assert_eq!(lab.rows(), [order(1, "antigo", 1)], "a linha ficaria com uma mistura que a origem nunca teve");
        let ids: Vec<String> = lab.letters().iter().map(|l| l.id.clone()).collect();
        lab.state.resend(SLUG, &ids[0], Some(order(1, "mudou", 5)));
        lab.state.resend(SLUG, &ids[1], None);
        lab.follow().await.unwrap();
        assert_eq!(lab.rows(), [order(1, "mudou", 7)]);
        assert_eq!(lab.totals().imbalance(), 0);
    }
}

#[tokio::test]
async fn uma_mudanca_incompleta_supera_o_recusado_que_tambem_nao_tinha_a_coluna() {
    let lab = Lab::new(SyncMode::Continuous, vec![positive()]);
    lab.source.insert("orders", [order(1, "texto grande", 1)]);
    lab.follow().await.unwrap();
    lab.source.update_without("orders", json!({"id": 1, "total": -5}), &["status"]);
    lab.source.update_without("orders", json!({"id": 1, "total": 7}), &["status"]);
    lab.follow().await.unwrap();
    assert_eq!(lab.rows(), [order(1, "texto grande", 7)]);
    assert_eq!(lab.letters_in(DeadLetterState::Superseded), 1);
}

#[tokio::test]
async fn um_evento_reenviado_nao_passa_de_novo() {
    let mut lab =
        Lab::new(SyncMode::Continuous, vec![step("dedup", json!({"mode": "event", "columns": ["id"]})), positive()]);
    lab.source.create_table("events", Memory::schema(&[("id", "int"), ("total", "int")]), &[]);
    lab.spec.streams = vec![super::stream("events", &[])];
    lab.source.insert("events", [json!({"id": 1, "total": -5})]);
    lab.follow().await.unwrap();
    let id = lab.letters()[0].id.clone();
    lab.state.resend(SLUG, &id, Some(json!({"id": 1, "total": 5})));
    lab.follow().await.unwrap();
    lab.source.insert("events", [json!({"id": 1, "total": 5})]);
    lab.follow().await.unwrap();
    assert_eq!(lab.destination.rows("copy_events").len(), 1, "o mesmo evento chegou duas vezes ao destino");
    assert_eq!((lab.totals().duplicated, lab.totals().imbalance()), (1, 0));
}

#[tokio::test]
async fn um_reenvio_velho_que_ficou_para_depois_nao_passa_por_cima_do_novo() {
    let lab = Lab::new(SyncMode::Continuous, vec![positive()]);
    lab.source.insert("orders", [order(1, "velho", -5)]);
    lab.follow().await.unwrap();
    lab.source.update("orders", order(1, "novo", -9));
    lab.follow().await.unwrap();
    let ids: Vec<String> = lab.letters().iter().map(|l| l.id.clone()).collect();
    lab.state.resend(SLUG, &ids[0], Some(order(1, "velho", 5)));
    lab.state.resend(SLUG, &ids[1], Some(order(1, "novo", 9)));
    // A origem não responde na primeira vez: o velho volta para a lista, e o novo da mesma lista passa.
    let asked = lab.source.faults().hits(Point::Query);
    lab.source.faults().fail_once(Point::Query, 1);
    lab.follow().await.unwrap();
    assert_eq!(lab.source.faults().hits(Point::Query), asked + 2, "o velho falha, e o novo passa");
    assert_eq!((lab.rows(), state_of(&lab, 5)), (vec![order(1, "novo", 9)], DeadLetterState::Superseded));
    lab.follow().await.unwrap();
    assert_eq!((lab.rows(), lab.totals().resent), (vec![order(1, "novo", 9)], 1));
}

#[tokio::test]
async fn uma_queda_no_reenvio_do_novo_ainda_tira_o_velho_da_fila() {
    let lab = Lab::new(SyncMode::Continuous, vec![positive()]);
    lab.source.insert("orders", [order(1, "velho", -5)]);
    lab.follow().await.unwrap();
    lab.source.update("orders", order(1, "novo", -9));
    lab.follow().await.unwrap();
    let new = lab.letters()[1].id.clone();
    lab.state.resend(SLUG, &new, Some(order(1, "novo", 9)));
    // O destino gravou, e o worker caiu antes do estado. A entrega é adotada do destino.
    lab.state.faults().fail_once(Point::BeforeSaveCommit, 1);
    lab.follow().await.unwrap_err();
    lab.follow().await.unwrap();
    assert_eq!((lab.rows(), state_of(&lab, -5)), (vec![order(1, "novo", 9)], DeadLetterState::Superseded));
}
