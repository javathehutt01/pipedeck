//! Alguém apaga uma tabela do destino com o pipeline no meio de uma carga.

use pipedeck_core::{ErrorKind, model::SyncMode};

use super::{Lab, SLUG, order, stream};
use crate::testkit::{Memory, Point};

fn lab() -> Lab {
    let mut lab = Lab::new(SyncMode::Continuous, vec![]);
    lab.source.create_table("other", Memory::schema(&[("id", "int")]), &["id"]);
    lab.spec.streams.push(stream("other", &["id"]));
    lab.source.insert("orders", (0..24).map(|i| order(i, "novo", i)));
    lab
}

async fn refused(lab: &Lab) {
    let error = lab.once().await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::PositionLost, "{error}");
    assert_eq!(error.message, "O destino não tem mais copy_orders, que já tinha dados desta carga.");
    assert_eq!(error.fix.as_deref(), Some("Refaça a carga para copiar tudo de novo."));
    assert!(lab.destination.rows("copy_orders").is_empty(), "o destino ficou só com as mudanças novas");
}

#[tokio::test]
async fn uma_tabela_apagada_no_destino_para_o_pipeline() {
    let mut lab = lab();
    // Com o pipeline no ar: nada nesta execução veio de outra.
    let live = lab.start();
    while !lab.caught_up(&live) {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    lab.destination.drop_table("copy_orders");
    lab.source.insert("orders", [order(24, "novo", 24)]);
    assert_eq!(live.work.await.unwrap().unwrap_err().kind, ErrorKind::PositionLost);
    // Em outra execução, só o que o motor lembra diz que a tabela existia.
    refused(&lab).await;
    // Uma carga nova cria a tabela e traz tudo.
    lab.reload();
    lab.resume();
    lab.follow().await.unwrap();
    assert_eq!(lab.rows().len(), 25);
}

#[tokio::test]
async fn uma_tabela_que_nunca_recebeu_linhas_pode_nascer_depois() {
    let lab = lab();
    lab.follow().await.unwrap();
    lab.source.insert("other", [serde_json::json!({"id": 1})]);
    lab.follow().await.unwrap();
    assert_eq!(lab.destination.rows("copy_other").len(), 1);
}

#[tokio::test]
async fn o_destino_a_frente_do_estado_tambem_conta() {
    let lab = lab();
    // A primeira entrega chega ao destino, e o estado não fica sabendo.
    lab.state.faults().fail_once(Point::BeforeSaveCommit, 1);
    while lab.destination.rows("copy_orders").is_empty() {
        lab.once().await.unwrap_err();
    }
    assert!(lab.state.commit(SLUG).is_none());
    lab.destination.drop_table("copy_orders");
    refused(&lab).await;
}
