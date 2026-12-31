use std::time::Duration;

use pipedeck_core::{
    ErrorKind,
    change::NATIVE_TYPE,
    driver::Tuning,
    model::{DeadLetterState, Limits, OnError, Outcome, Phase, SyncMode},
};
use serde_json::json;
use tokio::time::Instant;

use super::{Lab, SLUG, order, step};
use crate::{
    RunEnd,
    testkit::{Fault, Memory, Point},
};

fn orders(lab: &Lab, ids: std::ops::Range<i64>) {
    lab.source.insert("orders", ids.map(|i| order(i, "novo", i)));
}

/// Um esquema como o de um banco, que diz o tipo de cada coluna.
fn native(columns: &[(&str, &str)]) -> arrow::datatypes::SchemaRef {
    let schema = Memory::schema(columns);
    let typed =
        |f: &arrow::datatypes::FieldRef| f.as_ref().clone().with_metadata([(NATIVE_TYPE.to_owned(), "x".to_owned())]);
    std::sync::Arc::new(arrow::datatypes::Schema::new(schema.fields().iter().map(typed).collect::<Vec<_>>()))
}

#[tokio::test]
async fn a_execucao_conta_o_que_fez() {
    let mut lab = Lab::new(SyncMode::Batch, vec![step("filter", json!({"expression": "id <> 13"}))]);
    lab.spec.steps[0].id = "sem-o-13".into();
    orders(&lab, 10..22);
    let live = lab.start();
    let report = live.report.clone();
    assert!(matches!(live.work.await.unwrap().unwrap(), RunEnd::Finished { sweep: None }));
    let report = report.borrow().clone();
    assert_eq!((report.totals.read, report.totals.delivered, report.totals.filtered), (12, 11, 1));
    assert_eq!(report.load_totals, report.totals);
    assert_eq!(report.phase, Phase::Copying);
    let status = &report.streams[0];
    assert_eq!((status.copied, status.read, status.delivered), (true, 12, 11));
    assert_eq!(report.recent.len(), 12);
    assert_eq!(report.recent[0].before["id"], 21, "o mais novo vem primeiro");
    let filtered = report.recent.iter().find(|p| p.before["id"] == 13).unwrap();
    assert_eq!((filtered.outcome, &filtered.after), (Outcome::Filtered, &None));
    assert!(report.last_delivery_at.is_some());
    assert!(report.totals.read_bytes > 0 && report.totals.written_bytes > 0);
}

#[tokio::test]
async fn uma_mudanca_depois_de_uma_pausa_chega_na_hora_e_as_seguintes_saem_juntas() {
    let lab = Lab::new(SyncMode::Continuous, vec![]);
    let wait = Duration::from_millis(800);
    lab.destination.set_tuning(Tuning { rows: 1000, bytes: 1 << 20, wait });
    orders(&lab, 0..3);
    let live = lab.start();
    let until = async |rows: usize| {
        while lab.rows().len() < rows {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    };
    until(3).await;
    tokio::time::sleep(wait + Duration::from_millis(100)).await;
    let changed = Instant::now();
    orders(&lab, 3..4);
    until(4).await;
    assert!(changed.elapsed() < wait / 2, "{:?}", changed.elapsed());
    let before = lab.destination.deliveries().len();
    for id in 4..9 {
        orders(&lab, id..id + 1);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    until(9).await;
    assert_eq!(lab.destination.deliveries().len(), before + 1, "cinco mudanças seguidas, uma entrega");
    live.stop().await.unwrap();
}

#[tokio::test]
async fn uma_mudanca_atravessa_e_o_continuo_segue_vivo() {
    let lab = Lab::new(SyncMode::Continuous, vec![]);
    orders(&lab, 0..3);
    lab.follow().await.unwrap();
    lab.source.update("orders", order(1, "pago", 1));
    lab.source.delete("orders", json!({"id": 2}));
    orders(&lab, 7..8);
    let report = lab.follow().await.unwrap();
    assert_eq!(lab.rows(), [order(0, "novo", 0), order(1, "pago", 1), order(7, "novo", 7)]);
    assert_eq!(report.phase, Phase::Running);
    assert_eq!(report.lag.rows, Some(0));
    assert_eq!(lab.totals().read, 6);
}

#[tokio::test]
async fn uma_origem_parada_sai_da_copia_quando_ela_termina() {
    let lab = Lab::new(SyncMode::Continuous, vec![]);
    orders(&lab, 0..3);
    let live = lab.start();
    while !lab.caught_up(&live) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(live.report.borrow().phase, Phase::Running);
    live.stop().await.unwrap();
}

#[tokio::test]
async fn um_valor_que_nao_veio_fica_como_esta_no_destino() {
    let lab = Lab::new(SyncMode::Continuous, vec![]);
    orders(&lab, 1..2);
    lab.follow().await.unwrap();
    lab.source.update_without("orders", json!({"id": 1, "total": 9}), &["status"]);
    lab.follow().await.unwrap();
    assert_eq!(lab.rows(), [order(1, "novo", 9)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn um_pedido_para_parar_termina_em_ate_cinco_segundos() {
    let stuck = |name: &'static str, side: usize, point: Point| async move {
        let lab = Lab::new(SyncMode::Continuous, vec![step("dedup", json!({}))]);
        orders(&lab, 0..20);
        [lab.source.faults(), lab.destination.faults(), lab.state.faults()][side].always(point, Fault::Hang);
        let live = lab.start();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(!live.work.is_finished(), "{name}");
        let asked = Instant::now();
        assert!(matches!(live.stop().await, Ok(RunEnd::Cancelled)), "{name}");
        assert!(asked.elapsed() <= Duration::from_secs(5), "{name}: {:?}", asked.elapsed());
    };
    tokio::join!(
        stuck("a origem não abre", 0, Point::OpenSource),
        stuck("a origem não envia", 0, Point::SourceUnit),
        stuck("o destino não abre", 1, Point::OpenDestination),
        stuck("o destino não assume", 1, Point::Recover),
        stuck("o destino não grava", 1, Point::BeforeWrite),
        stuck("o estado não confirma", 2, Point::BeforeSaveCommit),
        stuck("o estado não diz os reenvios", 2, Point::TakeReplays),
    );
}

#[tokio::test]
async fn uma_gravacao_lenta_ainda_termina_depois_do_pedido_para_parar() {
    let lab = Lab::new(SyncMode::Batch, vec![]);
    orders(&lab, 0..5);
    lab.destination.faults().slow(Point::BeforeCommit, Duration::from_secs(3));
    let live = lab.start();
    tokio::time::sleep(Duration::from_secs(1)).await;
    live.stop().await.unwrap();
    assert_eq!(lab.totals().delivered, 5);
}

#[tokio::test]
async fn um_panico_vira_erro_deste_pipeline() {
    for (side, point) in [
        (0, Point::OpenSource),
        (0, Point::SourceUnit),
        (1, Point::Recover),
        (1, Point::BeforeWrite),
        (2, Point::LoadCommit),
    ] {
        let lab = Lab::new(SyncMode::Batch, vec![]);
        orders(&lab, 0..3);
        [lab.source.faults(), lab.destination.faults(), lab.state.faults()][side].once(point, 1, Fault::Panic);
        let error = lab.once().await.unwrap_err();
        assert_eq!(error.kind, ErrorKind::Internal, "{point:?}");
        assert!(!error.message.contains("provocado"), "a mensagem do pânico pode citar um dado");
        lab.once().await.unwrap();
        assert_eq!(lab.rows().len(), 3);
    }
}

#[tokio::test]
async fn uma_carga_nova_le_tudo_e_mantem_as_contas() {
    let mut lab = Lab::new(SyncMode::Batch, vec![step("dedup", json!({}))]);
    orders(&lab, 0..12);
    lab.once().await.unwrap();
    let seq = lab.state.commit(SLUG).unwrap().seq;
    // A mesma carga já terminou: nada volta.
    lab.once().await.unwrap();
    assert_eq!(lab.totals().read, 12);
    (lab.load, lab.fresh) = (2, true);
    lab.once().await.unwrap();
    let commit = lab.state.commit(SLUG).unwrap();
    assert_eq!((commit.totals.read, commit.load), (24, 2));
    assert_eq!(commit.totals.duplicated, 0, "uma carga nova copia tudo de novo");
    assert!(commit.seq > seq);
}

#[tokio::test]
async fn o_comeco_de_uma_carga_que_so_o_destino_conhece_nao_se_repete() {
    let mut lab = Lab::new(SyncMode::Batch, vec![]);
    lab.spec.streams[0].keys.clear();
    orders(&lab, 0..12);
    lab.once().await.unwrap();
    (lab.load, lab.fresh) = (2, true);
    // O destino grava o primeiro lote da carga 2, e o estado não fica sabendo. O servidor ainda pede uma carga nova.
    lab.state.faults().fail_once(Point::BeforeSaveCommit, 1);
    lab.once().await.unwrap_err();
    assert_eq!(lab.state.commit(SLUG).unwrap().load, 1);
    lab.once().await.unwrap();
    assert_eq!(lab.rows().len(), 24);
    assert_eq!(lab.totals().read, 24);
}

#[tokio::test]
async fn a_limpeza_apaga_o_que_a_carga_nao_trouxe() {
    let mut lab = Lab::new(SyncMode::Batch, vec![]);
    lab.spec.sync.mirror_deletes = true;
    orders(&lab, 0..12);
    lab.once().await.unwrap();
    lab.source.delete("orders", json!({"id": 4}));
    (lab.load, lab.fresh) = (2, true);
    // Uma queda na limpeza não a perde: a carga terminou, e a próxima execução limpa.
    lab.destination.faults().fail_once(Point::Sweep, 1);
    lab.once().await.unwrap_err();
    let RunEnd::Finished { sweep: Some(sweep) } = lab.once().await.unwrap() else { panic!("sem limpeza") };
    assert_eq!((sweep.removed, sweep.message.as_str()), (Some(1), ""));
    assert_eq!(lab.rows().len(), 11);
}

#[tokio::test]
async fn uma_carga_com_recusados_nao_limpa() {
    let mut lab = Lab::new(
        SyncMode::Batch,
        vec![step("validate", json!({"rules": [{"column": "total", "rule": "range", "value": "0.."}]}))],
    );
    lab.spec.sync.mirror_deletes = true;
    orders(&lab, 0..12);
    lab.once().await.unwrap();
    lab.source.delete("orders", json!({"id": 4}));
    lab.source.update("orders", order(5, "novo", -1));
    (lab.load, lab.fresh) = (2, true);
    // O recusado chega antes da queda, e a execução que termina a carga não o viu.
    lab.destination.faults().fail_once(Point::BeforeWrite, 3);
    lab.once().await.unwrap_err();
    let RunEnd::Finished { sweep: Some(sweep) } = lab.once().await.unwrap() else { panic!("sem limpeza") };
    assert_eq!(sweep.removed, None);
    assert!(sweep.message.contains("recusados"));
    assert_eq!(lab.rows().len(), 12);
}

#[tokio::test]
async fn uma_limpeza_grande_espera_uma_pessoa() {
    let mut lab = Lab::new(SyncMode::Batch, vec![]);
    lab.spec.sync.mirror_deletes = true;
    orders(&lab, 0..120);
    lab.once().await.unwrap();
    for id in 0..100 {
        lab.source.delete("orders", json!({"id": id}));
    }
    (lab.load, lab.fresh) = (2, true);
    let RunEnd::Finished { sweep: Some(sweep) } = lab.once().await.unwrap() else { panic!("sem limpeza") };
    assert!(sweep.removed.is_none() && !sweep.message.is_empty());
    (lab.fresh, lab.confirm_sweep) = (false, true);
    let RunEnd::Finished { sweep: Some(sweep) } = lab.once().await.unwrap() else { panic!("sem limpeza") };
    assert_eq!(sweep.removed, Some(100));
}

#[tokio::test]
async fn a_etapa_que_para_no_erro_entrega_o_que_veio_antes() {
    let mut lab = Lab::new(
        SyncMode::Batch,
        vec![step("validate", json!({"rules": [{"column": "total", "rule": "range", "value": "..17"}]}))],
    );
    lab.spec.steps[0].on_error = OnError::Stop;
    orders(&lab, 10..22);
    let error = lab.once().await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Data);
    assert!(error.message.contains("etapa 1") && error.fix.is_some(), "{error:?}");
    assert_eq!(lab.rows().len(), 5, "o primeiro lote não tinha erro");
    assert!(lab.letters().is_empty());
}

#[tokio::test]
async fn a_fila_de_erros_cheia_para_o_pipeline() {
    let lab = Lab::new(
        SyncMode::Batch,
        vec![step("validate", json!({"rules": [{"column": "total", "rule": "range", "value": "100.."}]}))],
    );
    orders(&lab, 0..12);
    lab.limits.send_replace(Limits { max_dead_letters: 5, ..Limits::default() });
    let error = lab.once().await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Data);
    assert!(error.message.contains("fila de erros"));
    assert_eq!(lab.totals().rejected, 5, "o que já foi lido continua guardado");
    assert_eq!(lab.once().await.unwrap_err().kind, ErrorKind::Data, "continua cheia");
    lab.limits.send_replace(Limits::default());
    lab.once().await.unwrap();
    assert_eq!(lab.letters_in(DeadLetterState::Waiting), 12);
}

#[tokio::test]
async fn contas_que_nao_fecham_param_o_pipeline() {
    use pipedeck_core::state::StateStore;
    let lab = Lab::new(SyncMode::Batch, vec![]);
    orders(&lab, 0..3);
    lab.once().await.unwrap();
    let mut commit = lab.state.commit(SLUG).unwrap();
    commit.seq += 1;
    commit.totals.read += 1;
    lab.state.save_commit(SLUG, &commit, &Default::default()).await.unwrap();
    let error = lab.once().await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Data);
    assert!(error.message.contains("não fecham"));
}

#[tokio::test]
async fn outro_worker_que_assume_faz_este_parar() {
    let lab = Lab::new(SyncMode::Continuous, vec![]);
    orders(&lab, 0..3);
    let mut live = lab.start();
    while !lab.caught_up(&live) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    lab.state.take_over(SLUG, 99);
    orders(&lab, 3..4);
    let end = tokio::time::timeout(Duration::from_secs(20), &mut live.work).await.unwrap().unwrap();
    assert_eq!(end.unwrap_err().kind, ErrorKind::Fenced);
}

#[tokio::test]
async fn uma_posicao_perdida_chega_a_quem_pediu() {
    let lab = Lab::new(SyncMode::Continuous, vec![]);
    orders(&lab, 0..3);
    lab.follow().await.unwrap();
    orders(&lab, 3..6);
    lab.source.truncate_log();
    assert_eq!(lab.follow().await.unwrap_err().kind, ErrorKind::PositionLost);
}

/// O conector de saída passou a levar a outro lugar, e alguém disse que era o mesmo.
#[tokio::test]
async fn um_destino_sem_as_entregas_antigas_para_e_pede_uma_carga() {
    let mut lab = Lab::new(SyncMode::Continuous, vec![]);
    orders(&lab, 0..3);
    lab.follow().await.unwrap();
    // O mesmo destino, sem nada novo e com algo novo, segue.
    lab.follow().await.unwrap();
    let old = lab.destination.clone();
    lab.destination = Memory::new("memory");
    orders(&lab, 3..6);
    let error = lab.follow().await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::PositionLost, "{error}");
    assert!(lab.rows().is_empty(), "nada é gravado pela metade");
    // De volta ao lugar certo, ele continua.
    let empty = std::mem::replace(&mut lab.destination, old);
    lab.follow().await.unwrap();
    assert_eq!(lab.rows().len(), 6);
    // Uma carga nova enche o lugar novo.
    lab.destination = empty;
    (lab.load, lab.fresh) = (2, true);
    lab.follow().await.unwrap();
    assert_eq!(lab.rows().len(), 6);
}

/// Um pipeline que só andou a posição nunca gravou no destino, e isso não é um lugar errado.
#[tokio::test]
async fn um_pipeline_que_filtrou_tudo_continua_sem_entregas_no_destino() {
    let lab =
        Lab::new(SyncMode::Continuous, vec![step("filter", json!({"expression": "id > 100", "emit_delete": false}))]);
    orders(&lab, 0..3);
    lab.follow().await.unwrap();
    assert!(lab.destination.commit(SLUG).is_none());
    lab.follow().await.unwrap();
}

#[tokio::test]
async fn uma_versao_repetida_nao_vai_ao_destino_e_a_que_voltou_vai() {
    let lab = Lab::new(SyncMode::Continuous, vec![step("dedup", json!({}))]);
    lab.follow().await.unwrap();
    for status in ["a", "a", "b", "a"] {
        match lab.rows().is_empty() {
            true => lab.source.insert("orders", [order(1, status, 1)]),
            false => lab.source.update("orders", order(1, status, 1)),
        }
        lab.follow().await.unwrap(); // cada execução depende da memória que a anterior guardou
    }
    assert_eq!((lab.totals().delivered, lab.totals().duplicated), (3, 1));
    assert_eq!(lab.rows(), [order(1, "a", 1)]);
    lab.source.delete("orders", json!({"id": 1}));
    lab.source.insert("orders", [order(1, "a", 1)]);
    lab.follow().await.unwrap();
    assert_eq!(lab.rows(), [order(1, "a", 1)], "depois de uma exclusão a mesma linha é nova");
}

#[tokio::test]
async fn uma_linha_que_o_destino_recusou_nao_faz_a_proxima_parecer_repetida() {
    let lab = Lab::new(SyncMode::Continuous, vec![step("dedup", json!({}))]);
    lab.destination.reject_when(|_, _| Some("Hoje não.".into()));
    orders(&lab, 1..2);
    lab.follow().await.unwrap();
    assert_eq!(lab.letters_in(DeadLetterState::Waiting), 1);
    lab.destination.accept_all();
    lab.source.update("orders", order(1, "novo", 1));
    lab.follow().await.unwrap();
    assert_eq!(lab.rows(), [order(1, "novo", 1)]);
    assert_eq!(lab.letters_in(DeadLetterState::Superseded), 1);
}

#[tokio::test]
async fn uma_posicao_sem_linhas_anda_sem_gravar_a_cada_passo() {
    let lab = Lab::new(SyncMode::Continuous, vec![]);
    lab.source.create_table("other", Memory::schema(&[("id", "int")]), &["id"]);
    orders(&lab, 0..3);
    let live = lab.start();
    while !lab.caught_up(&live) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let (saves, writes) = (lab.state.faults().hits(Point::BeforeSaveCommit), lab.destination.deliveries().len());
    for id in 0..60 {
        lab.source.insert("other", [json!({"id": id})]); // o pipeline não pediu esta tabela
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert_eq!(lab.source.released(SLUG), lab.source.log_len(), "a posição precisa andar");
    let saves = lab.state.faults().hits(Point::BeforeSaveCommit) - saves;
    assert!((1..=3).contains(&saves), "{saves} gravações em 9 s");
    assert_eq!(lab.destination.deliveries().len(), writes);
    live.stop().await.unwrap();
}

#[tokio::test]
async fn a_coluna_mascarada_que_some_da_tabela_para_o_pipeline() {
    let lab = Lab::new(SyncMode::Continuous, vec![step("mask", json!({"columns": ["status"], "method": "redact"}))]);
    lab.source.alter_table("orders", native(&[("id", "int"), ("status", "text"), ("total", "int")]));
    orders(&lab, 0..3);
    let mut live = lab.start();
    while !lab.caught_up(&live) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    lab.source.alter_table("orders", native(&[("id", "int"), ("situacao", "text"), ("total", "int")]));
    lab.source.insert("orders", [json!({"id": 9, "situacao": "segredo", "total": 1})]);
    let end = tokio::time::timeout(Duration::from_secs(20), &mut live.work).await.unwrap().unwrap();
    let error = end.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Invalid);
    assert!(error.message.contains("status") && !error.message.contains("segredo"));
    assert!(lab.rows().iter().all(|r| r.get("situacao").is_none()));
}

#[tokio::test]
async fn os_lotes_mantem_a_ordem_com_etapas_em_paralelo() {
    let lab =
        Lab::new(SyncMode::Continuous, vec![step("compute", json!({"column": "dobro", "expression": "total * 2"}))]);
    lab.destination.set_tuning(Tuning { rows: 3, bytes: 1 << 20, wait: Duration::from_millis(5) });
    lab.follow().await.unwrap();
    lab.source.insert("orders", [order(1, "novo", 0)]);
    for total in 1..=300 {
        lab.source.update("orders", order(1, "novo", total));
    }
    lab.follow().await.unwrap();
    assert_eq!(lab.rows(), [json!({"id": 1, "status": "novo", "total": 300, "dobro": 600})]);
}

/// Uma tabela com um documento que muda de forma, como em uma origem sem tipos.
fn documents() -> Lab {
    let lab = Lab::new(SyncMode::Continuous, vec![step("flatten", json!({"columns": ["doc"]}))]);
    lab.source.create_table("orders", Memory::schema(&[("id", "int"), ("doc", "json")]), &["id"]);
    lab
}

#[tokio::test]
async fn um_campo_que_saiu_do_documento_sai_do_destino() {
    for restart in [false, true] {
        let mut lab = documents();
        lab.source.insert("orders", [json!({"id": 1, "doc": "{\"a\": 1, \"b\": 2}"})]);
        lab.follow().await.unwrap();
        assert_eq!(lab.rows(), [json!({"id": 1, "doc_a": "1", "doc_b": "2"})]);
        if restart {
            // Uma carga nova também passa por cima do que a anterior deixou.
            (lab.load, lab.fresh) = (2, true);
        }
        lab.source.update("orders", json!({"id": 1, "doc": "{\"a\": 3}"}));
        lab.follow().await.unwrap();
        assert_eq!(lab.rows(), [json!({"id": 1, "doc_a": "3", "doc_b": null})], "o valor antigo ficou no destino");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn os_campos_de_um_documento_nao_dependem_de_qual_lote_fica_pronto_antes() {
    for round in 0..20 {
        let lab = documents();
        lab.destination.set_tuning(Tuning { rows: 1, bytes: 1 << 20, wait: Duration::from_millis(1) });
        lab.follow().await.unwrap();
        // O primeiro documento é grande e fica pronto depois do segundo.
        let padding = "x".repeat(400_000);
        lab.source.insert("orders", [json!({"id": 1, "doc": json!({"a": 1, "b": 2, "z": padding}).to_string()})]);
        lab.source.update("orders", json!({"id": 1, "doc": "{\"a\": 3}"}));
        lab.follow().await.unwrap();
        let row = &lab.rows()[0];
        assert_eq!((&row["doc_a"], &row["doc_b"]), (&json!("3"), &json!(null)), "rodada {round}");
    }
}

#[tokio::test]
async fn iniciar_de_novo_nao_deixa_passar_a_coluna_que_perdeu_a_mascara() {
    let mut lab =
        Lab::new(SyncMode::Continuous, vec![step("mask", json!({"columns": ["status"], "method": "redact"}))]);
    lab.source.alter_table("orders", native(&[("id", "int"), ("status", "text"), ("total", "int")]));
    orders(&lab, 0..3);
    lab.follow().await.unwrap();
    lab.source.alter_table("orders", native(&[("id", "int"), ("situacao", "text"), ("total", "int")]));
    lab.source.insert("orders", [json!({"id": 9, "situacao": "segredo", "total": 1})]);
    for _ in 0..2 {
        assert_eq!(lab.follow().await.unwrap_err().kind, ErrorKind::Invalid);
    }
    // Uma carga nova também não.
    (lab.load, lab.fresh) = (2, true);
    assert_eq!(lab.follow().await.unwrap_err().kind, ErrorKind::Invalid);
    assert!(!format!("{:?}", lab.rows()).contains("segredo"));
    // Com o nome novo na etapa, ele segue.
    lab.spec.steps[0].config = json!({"columns": ["situacao"], "method": "redact"});
    lab.follow().await.unwrap();
    assert!(!format!("{:?}", lab.rows()).contains("segredo"));
}
