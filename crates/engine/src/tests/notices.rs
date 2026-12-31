//! O que muda na origem sem o log contar: vira um aviso, que não some nem se repete.

use std::time::Duration;

use pipedeck_core::{ErrorKind, model::SyncMode};
use tokio::time::Instant;

use super::{Lab, SLUG, order};
use crate::testkit::{Fault, Point};

fn ids(lab: &Lab) -> Vec<String> {
    lab.state.notices(SLUG).into_iter().map(|n| n.id).collect()
}

/// Segue até o estado ter estes avisos e a origem estar em dia.
async fn until(lab: &Lab, wanted: &[&str]) {
    let mut live = lab.start();
    let deadline = Instant::now() + Duration::from_secs(20);
    while ids(lab) != wanted || !lab.caught_up(&live) {
        assert!(Instant::now() < deadline, "avisos: {:?}", ids(lab));
        tokio::select! {
            end = &mut live.work => panic!("parou antes: {:?}", end.unwrap()),
            () = tokio::time::sleep(Duration::from_millis(5)) => {}
        }
    }
    live.stop().await.unwrap();
}

#[tokio::test]
async fn um_aviso_da_origem_fica_gravado_uma_vez() {
    let lab = Lab::new(SyncMode::Continuous, vec![]);
    lab.source.insert("orders", [order(1, "novo", 1)]);
    lab.follow().await.unwrap();
    lab.source.happen("saiu:1", "A partição p1 saiu da tabela.", "Refaça a carga.");
    lab.source.insert("orders", [order(2, "novo", 1)]);
    until(&lab, &["saiu:1"]).await;
    let notice = &lab.state.notices(SLUG)[0];
    assert_eq!((notice.message.as_str(), notice.fix.as_str()), ("A partição p1 saiu da tabela.", "Refaça a carga."));
    // Outra execução não conta de novo, e outro acontecimento igual conta.
    until(&lab, &["saiu:1"]).await;
    lab.source.happen("saiu:2", "A partição p1 saiu da tabela.", "Refaça a carga.");
    until(&lab, &["saiu:1", "saiu:2"]).await;
}

#[tokio::test]
async fn um_aviso_que_nao_foi_gravado_volta_na_proxima_execucao() {
    let lab = Lab::new(SyncMode::Continuous, vec![]);
    lab.follow().await.unwrap();
    lab.source.happen("saiu:1", "A partição p1 saiu da tabela.", "Refaça a carga.");
    lab.source.insert("orders", [order(1, "novo", 1)]);
    lab.state.faults().fail_once(Point::Notice, 1);
    let error = lab.once().await.unwrap_err();
    assert!(error.retryable(), "{error}");
    assert_eq!((ids(&lab), lab.rows().len()), (vec![], 0), "a leitura passou pelo aviso sem ele estar gravado");
    until(&lab, &["saiu:1"]).await;
    // O aviso está gravado, e a posição ainda não passou por ele.
    lab.source.happen("saiu:2", "A partição p2 saiu da tabela.", "Refaça a carga.");
    lab.state.faults().fail_once(Point::BeforeSaveCommit, 1);
    lab.once().await.unwrap_err();
    until(&lab, &["saiu:1", "saiu:2"]).await;
}

#[tokio::test]
async fn um_estado_mudo_nao_prende_a_origem_no_aviso() {
    let lab = Lab::new(SyncMode::Continuous, vec![]);
    lab.follow().await.unwrap();
    lab.source.happen("saiu:1", "A partição p1 saiu da tabela.", "Refaça a carga.");
    lab.state.faults().once(Point::Notice, 1, Fault::Hang);
    let start = Instant::now();
    assert_eq!(lab.once().await.unwrap_err().kind, ErrorKind::Unavailable);
    assert!(start.elapsed() < Duration::from_secs(10), "{:?}", start.elapsed());
}
