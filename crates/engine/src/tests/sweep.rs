//! A limpeza do destino quando uma pessoa refaz a carga de um pipeline contínuo.

use pipedeck_core::model::{Phase, Step, SyncMode};
use serde_json::json;

use super::{Lab, SLUG, by_id, order, step, stream};
use crate::{
    Cleaned,
    testkit::{Fault, Memory, MemoryState, Point},
};

/// Um contínuo que já copiou `rows` linhas e seguiu até o fim do log.
async fn following(steps: Vec<Step>, rows: i64) -> Lab {
    let mut lab = Lab::new(SyncMode::Continuous, steps);
    lab.spec.sync.mirror_deletes = true;
    lab.source.insert("orders", (0..rows).map(|i| order(i, "novo", i)));
    lab.follow().await.unwrap();
    lab
}

/// Apaga na origem sem o pipeline ver, e refaz a carga.
fn lose(lab: &mut Lab, ids: impl IntoIterator<Item = i64>) {
    for id in ids {
        lab.source.delete("orders", json!({"id": id}));
    }
    lab.reload();
}

async fn run(lab: &mut Lab) -> Cleaned {
    lab.resume();
    lab.follow().await.unwrap().sweep.expect("a limpeza não foi decidida")
}

fn cleaned(removed: u64) -> Cleaned {
    Cleaned { removed: Some(removed), ..Cleaned::default() }
}

/// O destino tem as linhas da origem, e nada mais.
fn same(lab: &Lab, when: &str) {
    assert_eq!(by_id(lab.rows()), by_id(lab.source.rows("orders")), "{when}");
    assert_eq!(lab.totals().imbalance(), 0, "{when}");
}

/// A limpeza ficou segurada pelo motivo `why`, nada saiu do destino, e ela não roda sozinha depois. `can_confirm` diz se
/// a confirmação de uma pessoa resolve.
async fn held(lab: &mut Lab, why: &str, can_confirm: bool) {
    let before = lab.rows().len();
    let done = run(lab).await;
    assert!(done.removed.is_none() && done.message.contains(why), "{done:?}");
    assert_eq!(done.can_confirm, can_confirm, "{done:?}");
    assert_eq!(lab.rows().len(), before);
    assert_eq!(run(lab).await, done, "a decisão vale para a carga inteira");
    assert_eq!(lab.destination.faults().hits(Point::AfterSweep), 0);
}

#[tokio::test]
async fn refazer_a_carga_apaga_o_que_saiu_enquanto_a_posicao_estava_perdida() {
    let mut lab = following(vec![], 12).await;
    assert_eq!(lab.destination.faults().hits(Point::Sweep), 0, "a primeira carga não tem o que limpar");
    lose(&mut lab, [4, 7]);
    assert_eq!(run(&mut lab).await, cleaned(2));
    same(&lab, "depois da limpeza");
    // O pipeline segue, e a limpeza não se repete.
    lab.source.insert("orders", [order(50, "novo", 1)]);
    lab.source.delete("orders", json!({"id": 1}));
    assert_eq!(run(&mut lab).await, cleaned(2));
    same(&lab, "depois de seguir");
    assert_eq!(lab.destination.faults().hits(Point::Sweep), 1);
}

#[tokio::test]
async fn sem_a_opcao_nada_sai_do_destino() {
    let mut lab = following(vec![], 12).await;
    lab.spec.sync.mirror_deletes = false;
    lose(&mut lab, [4]);
    lab.resume();
    assert_eq!(lab.follow().await.unwrap().sweep, None);
    assert_eq!(lab.rows().len(), 12);
}

#[tokio::test]
async fn a_carga_so_termina_depois_da_limpeza() {
    let mut lab = following(vec![], 12).await;
    lose(&mut lab, [4]);
    lab.resume();
    lab.destination.faults().once(Point::Sweep, 1, Fault::Hang);
    let mut live = lab.start();
    while lab.destination.faults().hits(Point::Sweep) == 0 {
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }
    let report = live.report.borrow_and_update().clone();
    assert!(report.streams.iter().all(|s| s.copied));
    assert_eq!((report.phase, report.sweep), (Phase::Copying, None));
    live.stop().await.unwrap();
    assert_eq!(run(&mut lab).await, cleaned(1));
    same(&lab, "depois da parada");
}

/// O log e a cópia se misturam: uma linha que só o log trouxe também é desta carga.
#[tokio::test]
async fn o_que_chega_pelo_log_durante_a_copia_fica() {
    let mut lab = following(vec![], 30).await;
    lose(&mut lab, [4, 20]);
    lab.source.faults().fail_once(Point::SourceUnit, 3);
    lab.resume();
    lab.follow().await.unwrap_err();
    // A cópia está no meio: a linha 0 já passou, e a 25 não.
    lab.source.insert("orders", [order(-1, "novo", 1), order(99, "novo", 1), order(4, "voltou", 1)]);
    lab.source.update("orders", order(0, "pago", 9));
    lab.source.delete("orders", json!({"id": 1}));
    lab.source.delete("orders", json!({"id": 25}));
    // A 25 saiu antes de a cópia chegar nela, e o log também a apaga. A ordem entre os dois não importa.
    let done = run(&mut lab).await;
    assert!(done.removed.is_some() && done.message.is_empty(), "{done:?}");
    same(&lab, "depois da mistura");
}

#[tokio::test]
async fn uma_queda_em_qualquer_ponto_da_carga_nao_perde_a_limpeza_nem_apaga_linha_nova() {
    let points = Point::DELIVERY.into_iter().chain([Point::Sweep, Point::AfterSweep]);
    for point in points {
        for nth in [1, 2, 4, 6, 7, 8, 9] {
            let when = format!("{point:?}, passagem {nth}");
            let mut lab = Lab::new(SyncMode::Continuous, vec![]);
            lab.source.create_table("events", Memory::schema(&[("n", "int")]), &["n"]);
            lab.spec.streams.push(stream("events", &["n"]));
            lab.spec.sync.mirror_deletes = true;
            lab.source.insert("orders", (0..12).map(|i| order(i, "novo", i)));
            lab.source.insert("events", (0..12).map(|n| json!({"n": n})));
            lab.follow().await.unwrap();
            lab.source.delete("events", json!({"n": 3}));
            lose(&mut lab, [4, 7]);
            for faults in [lab.source.faults(), lab.destination.faults(), lab.state.faults()] {
                faults.fail_once(point, nth);
            }
            let mut falls = 0;
            let report = loop {
                lab.resume();
                match lab.follow().await {
                    Ok(report) => break report,
                    Err(_) => falls += 1,
                }
                // Uma linha nova chega depois de cada queda.
                lab.source.insert("orders", [order(100 + falls, "novo", 0)]);
                assert!(falls < 5, "{when}: não terminou");
            };
            let done = report.sweep.unwrap();
            assert!(done.removed.is_some() && done.message.is_empty(), "{when}: {done:?}");
            same(&lab, &when);
            assert_eq!(lab.destination.rows("copy_events").len(), 11, "{when}");
            assert_eq!(lab.totals().read, lab.totals().delivered, "{when}");
            assert_eq!(lab.state.commit(SLUG).unwrap().load, 2, "{when}");
        }
    }
}

#[tokio::test]
async fn uma_carga_com_recusados_ou_misturada_nao_limpa_nem_com_a_confirmacao() {
    let rule = json!({"rules": [{"column": "total", "rule": "range", "value": "0.."}]});
    for confirm in [false, true] {
        let mut lab = following(vec![step("validate", rule.clone())], 12).await;
        lab.source.update("orders", order(5, "novo", -1));
        lose(&mut lab, [4]);
        lab.confirm_sweep = confirm;
        held(&mut lab, "recusados", false).await;

        let mut lab = following(vec![], 12).await;
        lose(&mut lab, [4]);
        (lab.mixed, lab.confirm_sweep) = (true, confirm);
        held(&mut lab, "A configuração mudou no meio da carga", false).await;
    }
}

#[tokio::test]
async fn uma_limpeza_grande_espera_a_confirmacao_de_outra_carga() {
    let mut lab = following(vec![], 120).await;
    lose(&mut lab, 0..100);
    held(&mut lab, "apagaria 100", true).await;
    // Muitas linhas novas mudam a proporção, e nem assim ela roda sozinha.
    lab.source.insert("orders", (1000..1200).map(|i| order(i, "novo", i)));
    let done = run(&mut lab).await;
    assert!(done.removed.is_none() && done.message.contains("apagaria 100"), "{done:?}");
    assert_eq!(lab.rows().len(), 320);
    lab.reload();
    lab.confirm_sweep = true;
    assert_eq!(run(&mut lab).await, cleaned(100));
    same(&lab, "depois da confirmação");
}

/// Ligar a opção em um pipeline antigo: as linhas de antes não têm a marca, e nenhuma sai por engano.
#[tokio::test]
async fn linhas_de_antes_da_opcao_ficam_e_a_pessoa_fica_sabendo() {
    let mut lab = Lab::new(SyncMode::Continuous, vec![]);
    lab.source.insert("orders", (0..12).map(|i| order(i, "novo", i)));
    lab.follow().await.unwrap();
    lab.spec.sync.mirror_deletes = true;
    lab.resume();
    assert_eq!(lab.follow().await.unwrap().sweep, None, "ligar depois da cópia só vale para a próxima carga");
    lab.source.insert("orders", [order(20, "novo", 1)]);
    lab.follow().await.unwrap();
    lose(&mut lab, [4, 20]);
    let done = run(&mut lab).await;
    assert_eq!(done.removed, Some(1), "só a 20 tinha a marca");
    assert!(done.message.contains("não têm a marca"), "{done:?}");
    assert!(by_id(lab.rows()).contains_key(&4));
    // A ressalva aparece uma vez. As cargas seguintes têm a marca em tudo o que gravaram.
    lose(&mut lab, [5]);
    assert_eq!(run(&mut lab).await, cleaned(1));
}

/// Alguém apaga o pipeline e cria outro por cima da mesma tabela. O número da carga recomeça, e a marca das linhas antigas
/// pode ser menor, igual ou maior que a da carga nova.
#[tokio::test]
async fn um_pipeline_recriado_avisa_das_linhas_que_ja_estavam_la() {
    for loads in [1, 2, 5] {
        let mut lab = following(vec![], 12).await;
        for _ in 1..loads {
            lose(&mut lab, []);
            run(&mut lab).await;
        }
        lab.source.delete("orders", json!({"id": 4}));
        lab.source.truncate_log();
        lab.destination.forget(SLUG);
        (lab.state, lab.load) = (MemoryState::new(), 1);
        // Uma queda antes da primeira entrega não esconde o que havia.
        lab.destination.faults().fail_once(Point::BeforeWrite, 1);
        lab.resume();
        lab.follow().await.unwrap_err();
        let done = run(&mut lab).await;
        assert_eq!(done.removed, Some(0), "{loads} cargas");
        assert!(done.message.starts_with("copy_orders já tinha linhas"), "{loads} cargas: {done:?}");
        assert!(by_id(lab.rows()).contains_key(&4), "nada sai sem a pessoa saber");
        assert_eq!(run(&mut lab).await, done, "o reinício diz o mesmo");
        // A ressalva aparece uma vez.
        lose(&mut lab, [5]);
        assert_eq!(run(&mut lab).await.message, "");
        assert!(!by_id(lab.rows()).contains_key(&5));
    }
}

/// O pipeline passa a gravar em uma tabela que já tinha linhas marcadas por outro. A carga nova tem um número maior, e a
/// limpeza as apagaria.
#[tokio::test]
async fn trocar_para_uma_tabela_com_linhas_de_outro_pede_a_confirmacao() {
    let mut lab = following(vec![], 12).await;
    let old = lab.spec.streams[0].target.clone();
    lab.spec.streams[0].target = "outra".into();
    lab.reload();
    lab.source.insert("orders", [order(77, "de outro", 1)]);
    run(&mut lab).await;
    lab.source.delete("orders", json!({"id": 77}));
    // Agora `outra` tem a linha 77, que a origem não tem, e este pipeline é outro.
    lab.destination.forget(SLUG);
    (lab.state, lab.load) = (MemoryState::new(), 1);
    lab.spec.streams[0].target = old;
    lab.reload();
    run(&mut lab).await;
    lose(&mut lab, []);
    lab.spec.streams[0].target = "outra".into();
    let done = run(&mut lab).await;
    assert!(done.removed.is_none() && done.can_confirm && done.message.contains("outra já tinha linhas"), "{done:?}");
    assert_eq!(lab.destination.rows("outra").len(), 13);
    lab.reload();
    lab.confirm_sweep = true;
    let done = run(&mut lab).await;
    assert!(done.removed == Some(1) && done.message.contains("outra já tinha linhas"), "{done:?}");
    assert_eq!(lab.destination.rows("outra").len(), 12);
}

/// Ligada, desligada, carga nova, ligada de novo no meio: a carga nova tem linhas com a marca da anterior.
#[tokio::test]
async fn ligar_no_meio_da_copia_deixa_a_limpeza_para_a_proxima() {
    let mut lab = following(vec![], 30).await;
    lose(&mut lab, [4]);
    lab.spec.sync.mirror_deletes = false;
    lab.source.faults().fail_once(Point::SourceUnit, 4);
    lab.resume();
    lab.follow().await.unwrap_err();
    lab.spec.sync.mirror_deletes = true;
    held(&mut lab, "no meio da carga", false).await;
    lab.reload();
    let done = run(&mut lab).await;
    assert!(done.removed.is_some() && done.message.contains("não têm a marca"), "{done:?}");
    same(&lab, "depois da próxima carga");
}

#[tokio::test]
async fn uma_etapa_que_mantem_a_linha_antiga_segura_a_limpeza() {
    let filter = |emit: bool| vec![step("filter", json!({"expression": "total < 100", "emit_delete": emit}))];
    for (emit, confirm) in [(false, false), (false, true), (true, false)] {
        let mut lab = following(filter(emit), 12).await;
        lab.source.update("orders", order(5, "novo", 500));
        lose(&mut lab, [4]);
        lab.confirm_sweep = confirm;
        if !emit && !confirm {
            held(&mut lab, "Apagar no destino o que deixou de atender", true).await;
            assert_eq!(lab.rows().len(), 12);
            continue;
        }
        let done = run(&mut lab).await;
        assert!(done.removed.is_some() && done.message.is_empty(), "{done:?}");
        let ids: Vec<i64> = by_id(lab.rows()).into_keys().collect();
        assert_eq!(ids, [0, 1, 2, 3, 6, 7, 8, 9, 10, 11]);
    }
}

/// O mesmo evento em duas chaves: a segunda existe na origem e não chega com a marca nova.
#[tokio::test]
async fn um_evento_repetido_com_outra_chave_segura_a_limpeza() {
    let mut lab = following(vec![step("dedup", json!({"mode": "event", "columns": ["total"]}))], 12).await;
    lab.source.update("orders", order(5, "novo", 3));
    lose(&mut lab, [4]);
    held(&mut lab, "outra chave trouxe o mesmo evento", true).await;
    assert!(by_id(lab.rows()).contains_key(&5));
}

/// A mesma linha duas vezes na cópia: a primeira já levou a marca nova. Isso não é motivo para segurar.
#[tokio::test]
async fn a_mesma_linha_repetida_na_copia_nao_segura_a_limpeza() {
    for config in [json!({"ignore": ["n"]}), json!({"mode": "event", "columns": ["total"]})] {
        let mut lab = Lab::new(SyncMode::Continuous, vec![step("dedup", config.clone())]);
        lab.spec.sync.mirror_deletes = true;
        let columns = Memory::schema(&[("n", "int"), ("id", "int"), ("total", "int")]);
        lab.source.create_table("orders", columns, &["n"]);
        lab.source.insert("orders", (0..12).map(|n| json!({"n": n, "id": n / 2, "total": n / 2})));
        lab.follow().await.unwrap();
        lab.source.delete("orders", json!({"n": 8}));
        lab.source.delete("orders", json!({"n": 9}));
        lab.reload();
        let before = lab.totals().duplicated;
        assert_eq!(run(&mut lab).await, cleaned(1), "{config}");
        assert_eq!(lab.totals().duplicated, before + 5, "{config}");
        assert_eq!(by_id(lab.rows()).into_keys().collect::<Vec<_>>(), [0, 1, 2, 3, 5], "{config}");
    }
}

#[tokio::test]
async fn sem_copia_a_limpeza_nunca_roda() {
    for (option, value) in [("initial_copy", "skip"), ("start", "latest")] {
        let mut lab = following(vec![], 12).await;
        lab.spec.source_options.insert(option.into(), value.into());
        lose(&mut lab, [4]);
        lab.resume();
        let live = lab.start();
        let mut report = live.report.clone();
        let seen = report.wait_for(|r| r.sweep.is_some());
        let seen = tokio::time::timeout(std::time::Duration::from_secs(15), seen).await.expect(option).unwrap().clone();
        let done = seen.sweep.unwrap();
        assert!(done.removed.is_none() && done.message.contains("não copia o que já existe"), "{done:?}");
        assert!(!done.can_confirm);
        live.stop().await.unwrap();
        assert_eq!(lab.rows().len(), 12, "{option}");
        assert_eq!(lab.destination.faults().hits(Point::Sweep), 0);
    }
}

/// O batch usa as mesmas travas.
#[tokio::test]
async fn o_batch_tambem_grava_a_marca_quando_a_carga_e_misturada() {
    let mut lab = Lab::new(SyncMode::Batch, vec![]);
    lab.spec.sync.mirror_deletes = true;
    lab.mixed = true;
    lab.source.insert("orders", (0..12).map(|i| order(i, "novo", i)));
    lab.once().await.unwrap();
    let marks = lab.destination.rows("copy_orders");
    assert!(marks.iter().all(|r| r[pipedeck_core::change::LOAD_COLUMN] == 1), "{marks:?}");
}

#[tokio::test]
async fn as_contagens_da_mensagem_tem_ponto_nos_milhares() {
    let filter = step("filter", json!({"expression": "total < 0", "emit_delete": false}));
    let mut lab = following(vec![], 5).await;
    lab.source.insert("orders", (5..1200).map(|i| order(i, "novo", i)));
    lab.spec.steps = vec![filter];
    lose(&mut lab, []);
    held(&mut lab, "tirou linhas desta carga (1.200)", true).await;
    let mut lab = following(vec![], 1200).await;
    lose(&mut lab, 0..1100);
    held(&mut lab, "apagaria 1.100 de 1.200 linhas de copy_orders. Nada foi apagado.", true).await;
}
