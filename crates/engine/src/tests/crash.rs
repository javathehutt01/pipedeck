//! Quedas em cada ponto entre a leitura e a liberação do log.

use pipedeck_core::model::{DeadLetterState, SyncMode};
use serde_json::json;

use super::{Lab, SLUG, order, step, stream};
use crate::testkit::{Fault, Memory, Point};

const ROWS: i64 = 25;

/// Uma tabela com chave e uma sem. A etapa recusa um em cada cinco registros, e o destino recusa outros.
fn lab(mode: SyncMode) -> Lab {
    let mut lab = Lab::new(
        mode,
        vec![step("validate", json!({"rules": [{"column": "total", "rule": "range", "value": "0.."}]}))],
    );
    lab.source.create_table("events", Memory::schema(&[("n", "int"), ("total", "int")]), &["n"]);
    // Sem chave no destino, uma entrega repetida apareceria como linha a mais.
    lab.spec.streams.push(stream("events", &[]));
    lab.destination.reject_when(|_, row| {
        let id = row.get("id").or_else(|| row.get("n"))?.as_i64()?;
        (id % 5 == 1).then(|| "O destino não quer esta linha.".to_owned())
    });
    fill(&lab, 0);
    lab
}

fn fill(lab: &Lab, from: i64) {
    let total = |i: i64| if i % 5 == 0 { -1 } else { i };
    for i in from..from + ROWS {
        lab.source.insert("orders", [order(i, "novo", total(i))]);
        lab.source.insert("events", [json!({"n": i, "total": total(i)})]);
    }
}

fn check(lab: &Lab, rows: i64, when: &str) {
    let wanted: Vec<i64> = (0..rows).filter(|i| i % 5 > 1).collect();
    let mut orders: Vec<i64> = lab.rows().iter().map(|r| r["id"].as_i64().unwrap()).collect();
    orders.sort_unstable();
    assert_eq!(orders, wanted, "{when}: as linhas com chave");
    let mut events: Vec<i64> = lab.destination.rows("copy_events").iter().map(|r| r["n"].as_i64().unwrap()).collect();
    events.sort_unstable();
    assert_eq!(events, wanted, "{when}: as linhas sem chave, que se repetiriam");
    let totals = lab.totals();
    let refused = 2 * u64::try_from(rows - rows / 5 * 3).unwrap();
    assert_eq!(totals.imbalance(), 0, "{when}");
    assert_eq!((totals.read, totals.rejected), (2 * u64::try_from(rows).unwrap(), refused), "{when}");
    assert_eq!(lab.letters().len() as u64, refused, "{when}: a fila de erros tem cada recusado uma vez");
    assert_eq!(lab.letters_in(DeadLetterState::Waiting) as u64, refused, "{when}");
    assert_eq!(lab.state.staged(SLUG), 0, "{when}");
}

#[tokio::test]
async fn um_lote_termina_igual_depois_de_cair_em_qualquer_ponto() {
    for point in Point::DELIVERY {
        for nth in [1, 2, 8] {
            for fault in [None, Some(Fault::Panic)] {
                let when = format!("{point:?}, passagem {nth}, {fault:?}");
                let lab = lab(SyncMode::Batch);
                for faults in [lab.source.faults(), lab.destination.faults(), lab.state.faults()] {
                    match &fault {
                        Some(fault) => faults.once(point, nth, fault.clone()),
                        None => faults.fail_once(point, nth),
                    }
                }
                let mut falls = 0;
                while lab.once().await.is_err() {
                    falls += 1;
                    assert!(falls < 5, "{when}: não terminou");
                }
                assert!(falls > 0, "{when}: a queda não aconteceu");
                check(&lab, ROWS, &when);
            }
        }
    }
}

#[tokio::test]
async fn o_continuo_continua_de_onde_parou_depois_de_cair_em_qualquer_ponto() {
    for point in Point::DELIVERY {
        for nth in [1, 2, 3] {
            let when = format!("{point:?}, passagem {nth}");
            let lab = lab(SyncMode::Continuous);
            lab.follow().await.unwrap();
            // A cópia terminou. As quedas agora são no meio das mudanças.
            fill(&lab, ROWS);
            for faults in [lab.source.faults(), lab.destination.faults(), lab.state.faults()] {
                faults.fail_once(point, nth);
            }
            let mut falls = 0;
            while lab.follow().await.is_err() {
                falls += 1;
                assert!(falls < 5, "{when}: não terminou");
            }
            assert!(falls > 0, "{when}: a queda não aconteceu");
            check(&lab, 2 * ROWS, &when);
        }
    }
}

#[tokio::test]
async fn a_origem_so_libera_o_que_ja_esta_gravado() {
    for point in [Point::BeforeWrite, Point::AfterWrite, Point::BeforeSaveCommit] {
        let lab = lab(SyncMode::Continuous);
        lab.follow().await.unwrap();
        let before = lab.source.released(SLUG);
        fill(&lab, ROWS);
        let faults = if point == Point::BeforeSaveCommit { lab.state.faults() } else { lab.destination.faults() };
        faults.fail_once(point, 1);
        lab.follow().await.unwrap_err();
        assert_eq!(lab.source.released(SLUG), before, "{point:?}: o log saiu antes da hora");
    }
}

#[tokio::test]
async fn sem_transacao_no_destino_a_chave_absorve_a_repeticao() {
    let mut lab = lab(SyncMode::Batch);
    lab.destination = lab.destination.clone().without_transactions();
    lab.spec.streams.truncate(1);
    lab.destination.faults().fail_once(Point::AfterWrite, 2);
    lab.once().await.unwrap_err();
    lab.once().await.unwrap();
    let ids: Vec<_> = lab.rows().iter().map(|r| r["id"].as_i64().unwrap()).collect();
    assert_eq!(ids.len(), 15);
    assert_eq!((lab.totals().read, lab.totals().imbalance()), (25, 0));
    assert_eq!(lab.letters().len(), 10);
}
