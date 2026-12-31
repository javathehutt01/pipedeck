use std::sync::Arc;

use pipedeck_core::{
    Config, ErrorKind, Secret,
    model::{StreamVerification, SyncMode},
};
use serde_json::json;
use tokio_util::sync::CancellationToken;

use super::{Lab, order, step};
use crate::{VerifyRequest, testkit::Memory, verify};

async fn compare(lab: &Lab) -> StreamVerification {
    let request = VerifyRequest {
        spec: lab.spec.clone(),
        source: Arc::new(lab.source.clone()),
        source_config: Config::default(),
        destination: Arc::new(lab.destination.clone()),
        destination_config: Config::default(),
        mask_key: Secret::new("chave de teste"),
    };
    verify(request, CancellationToken::new()).await.unwrap().remove(0)
}

async fn loaded(steps: Vec<pipedeck_core::model::Step>, rows: i64) -> Lab {
    let lab = Lab::new(SyncMode::Batch, steps);
    lab.source.insert("orders", (0..rows).map(|i| order(i, "novo", i)));
    lab.once().await.unwrap();
    lab
}

#[tokio::test]
async fn dois_lados_iguais_nao_tem_diferenca() {
    let result = compare(&loaded(vec![], 500).await).await;
    assert_eq!((result.source_rows, result.destination_rows, result.missing, result.extra), (500, 500, 0, 0));
    assert_eq!((result.skipped, result.note), (None, None));
}

/// O formato de um arquivo ou de um tópico está nas opções da entrada, e elas não dizem nada sobre a saída.
#[tokio::test]
async fn so_a_leitura_da_origem_recebe_as_opcoes_da_entrada() {
    let mut lab = loaded(vec![], 3).await;
    lab.spec.source_options.insert("format".into(), "texto".into());
    lab.spec.destination_options.insert("format".into(), "outro".into());
    compare(&lab).await;
    let options = |scans: Vec<(String, Config)>| scans.into_iter().map(|s| s.1.get("format").map(str::to_owned));
    assert_eq!(options(lab.source.scans()).collect::<Vec<_>>(), [Some("texto".to_owned())]);
    assert_eq!(options(lab.destination.scans()).collect::<Vec<_>>(), [None]);
}

/// O MongoDB guarda uma data com fuso como texto quando a pessoa não escolhe outro formato.
#[tokio::test]
async fn uma_data_guardada_como_texto_no_destino_e_a_mesma_chave() {
    let lab = Lab::new(SyncMode::Batch, vec![]);
    let row = |at: &str| json!({"id": at, "status": "novo", "total": 1});
    let columns = |id| Memory::schema(&[("id", id), ("status", "text"), ("total", "int")]);
    lab.source.create_table("orders", columns("stamp"), &["id"]);
    lab.destination.create_table("copy_orders", columns("text"), &["id"]);
    lab.source.insert("orders", [row("2026-05-10T12:00:00.000000Z"), row("2026-05-10T12:00:00.000001Z")]);
    lab.destination.insert("copy_orders", [row("2026-05-10T12:00:00.000000Z"), row("sem data")]);
    let result = compare(&lab).await;
    assert_eq!(result.missing_keys, ["2026-05-10T12:00:00.000001"]);
    assert_eq!(result.extra_keys, ["sem data"]);
}

#[tokio::test]
async fn as_diferencas_vem_com_ate_vinte_exemplos_de_cada_lado() {
    let lab = loaded(vec![], 100).await;
    lab.source.insert("orders", (1000..1030).map(|i| order(i, "novo", i)));
    lab.source.delete("orders", json!({"id": 7}));
    let result = compare(&lab).await;
    assert_eq!((result.source_rows, result.destination_rows), (129, 100));
    assert_eq!((result.missing, result.missing_keys.len()), (30, 20));
    assert!(result.missing_keys.iter().all(|k| k.parse::<i64>().unwrap() >= 1000));
    assert_eq!((result.extra, result.extra_keys), (1, vec!["7".to_owned()]));
}

#[tokio::test]
async fn as_linhas_que_um_filtro_tira_sao_esperadas() {
    let lab = loaded(vec![step("filter", json!({"expression": "id < 60"}))], 100).await;
    let result = compare(&lab).await;
    assert_eq!((result.missing, result.missing_keys.len(), result.extra), (0, 0, 0));
    assert!(result.note.unwrap().contains("40 linhas"));
    // Uma coluna com `where` no nome não é um filtro.
    let lab = loaded(vec![step("sql", json!({"sql": "SELECT id, status AS somewhere FROM input"}))], 10).await;
    lab.source.insert("orders", [order(99, "novo", 1)]);
    let result = compare(&lab).await;
    assert_eq!((result.missing, result.note), (1, None));
}

#[tokio::test]
async fn a_chave_renomeada_convertida_e_mascarada_ainda_se_compara() {
    let mut lab = Lab::new(
        SyncMode::Batch,
        vec![
            step("rename", json!({"columns": {"id": "codigo"}})),
            step("cast", json!({"columns": {"codigo": "string"}})),
            step("mask", json!({"columns": ["codigo"], "method": "hmac"})),
        ],
    );
    lab.spec.streams[0].keys = vec!["codigo".into()];
    lab.source.insert("orders", (0..50).map(|i| order(i, "novo", i)));
    lab.once().await.unwrap();
    let result = compare(&lab).await;
    assert_eq!((result.source_rows, result.missing, result.extra), (50, 0, 0));
    assert_ne!(lab.rows()[0]["codigo"], "0");
}

#[tokio::test]
async fn uma_tabela_que_o_destino_nao_tem_falta_inteira() {
    let lab = Lab::new(SyncMode::Batch, vec![]);
    lab.source.insert("orders", (0..3).map(|i| order(i, "novo", i)));
    let result = compare(&lab).await;
    assert_eq!((result.missing, result.destination_rows), (3, 0));
}

#[tokio::test]
async fn sem_chave_a_tabela_fica_de_fora_e_um_erro_de_rede_nao_vira_diferenca() {
    let mut lab = loaded(vec![], 3).await;
    lab.destination.go_down();
    let request = VerifyRequest {
        spec: lab.spec.clone(),
        source: Arc::new(lab.source.clone()),
        source_config: Config::default(),
        destination: Arc::new(lab.destination.clone()),
        destination_config: Config::default(),
        mask_key: Secret::default(),
    };
    assert_eq!(verify(request, CancellationToken::new()).await.unwrap_err().kind, ErrorKind::Unavailable);
    lab.destination = Memory::new("memory");
    lab.spec.streams[0].keys.clear();
    assert!(compare(&lab).await.skipped.is_some());
}
