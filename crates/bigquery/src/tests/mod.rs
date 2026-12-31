//! O conector inteiro contra um BigQuery de mentira, e o SQL contra o emulador.

mod emulator;
mod lab;
mod odd;

use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Decimal256Array, Float64Array, Int64Array,
    StringArray, Time64MicrosecondArray, TimestampMicrosecondArray, UInt8Array,
};
use arrow::datatypes::i256;
use pipedeck_core::{
    ChangeBatch, Config, ErrorKind, Position,
    driver::{CheckScope, Destination, Driver, Reading, SourceEnd},
    json::encode_rows,
    model::{CheckState, Role, StreamSpec, SyncMode},
};
use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::BigQuery;
use lab::{FaultKind, Lab, Sink, delivery, lines, rows, write};

fn numbers(ids: &[i64], v: &str) -> ChangeBatch {
    let v: ArrayRef = Arc::new(StringArray::from(vec![v; ids.len()]));
    ChangeBatch::inserts("in", rows(vec![("id", Arc::new(Int64Array::from(ids.to_vec()))), ("v", v)]), "teste")
}

fn deletes(ids: &[i64]) -> ChangeBatch {
    let rows = rows(vec![("id", Arc::new(Int64Array::from(ids.to_vec())))]);
    ChangeBatch::new("in", rows, UInt8Array::from(vec![2; ids.len()]), "teste").expect("lote")
}

/// O conteúdo de `out` como `id=v`.
fn out(lab: &Lab) -> Vec<String> {
    let text = |v: Option<&Value>| v.and_then(Value::as_str).unwrap_or("-").to_owned();
    let mut all: Vec<_> =
        lab.state().rows("d.out").iter().map(|r| format!("{}={}", text(r.get("id")), text(r.get("v")))).collect();
    all.sort();
    all
}

fn refused(sink: &Sink) -> Vec<(usize, usize, String)> {
    sink.rows.lock().expect("recusas").iter().map(|r| (r.batch, r.row, r.reason.clone())).collect()
}

// ---------------------------------------------------------------- destino

#[tokio::test]
async fn todos_os_tipos_vao_e_voltam_iguais() {
    let lab = Lab::new().await;
    let decimal = |a: Decimal128Array| a.with_precision_and_scale(38, 9).expect("decimal");
    let wide = |a: Decimal256Array| a.with_precision_and_scale(76, 38).expect("decimal");
    let all = rows(vec![
        ("id", Arc::new(Int64Array::from(vec![i64::MIN, 2]))),
        ("b", Arc::new(BooleanArray::from(vec![Some(true), None]))),
        ("f", Arc::new(Float64Array::from(vec![Some(0.1 + 0.2), None]))),
        ("n", Arc::new(decimal(Decimal128Array::from(vec![Some(-(10_i128.pow(38)) + 1), None])))),
        ("w", Arc::new(wide(Decimal256Array::from(vec![Some(i256::from_i128(i128::MAX)), None])))),
        ("t", Arc::new(StringArray::from(vec![Some("ação \"x\"\n\\ \u{1F600}"), Some("")]))),
        ("x", Arc::new(BinaryArray::from_opt_vec(vec![Some(&[0, 255, 10]), None]))),
        ("d", Arc::new(Date32Array::from(vec![Some(-719_162), None]))),
        ("h", Arc::new(Time64MicrosecondArray::from(vec![Some(86_399_999_999), None]))),
        ("l", Arc::new(TimestampMicrosecondArray::from(vec![Some(-1), None]))),
        ("z", Arc::new(TimestampMicrosecondArray::from(vec![Some(1_798_677_542_448_123), None]).with_timezone("UTC"))),
    ]);
    let mut to = lab.destination(1);
    assert!(to.recover().await.expect("assume").is_none());
    let (one, sink) = delivery(1, 1, &["id"], vec![ChangeBatch::inserts("in", all.clone(), "teste")]);
    write(&mut to, one, &sink).await.expect("grava");
    assert!(refused(&sink).is_empty());
    let body = lab.state().tables["d.out"].body.clone();
    assert_eq!(body["clustering"], json!({"fields": ["id"]}));
    // Lê de volta o que foi gravado, por outro caminho.
    let mut back = lab;
    back.streams[0].source = "out".into();
    let (units, end) = back.read(SyncMode::Batch, None).all().await;
    assert_eq!(end.expect("lê"), SourceEnd::Finished);
    assert_eq!(lines(&units), encode_rows(&all, 0..2).expect("linhas"));
    assert_eq!(units[0].batches[0].rows.columns(), all.columns(), "os tipos também voltam");
}

#[tokio::test]
async fn altera_apaga_e_insere_pela_chave_e_limpa_a_tabela_de_apoio() {
    let lab = Lab::new().await;
    let mut to = lab.destination(1);
    to.recover().await.expect("assume");
    let (one, sink) = delivery(1, 1, &["id"], vec![numbers(&[1, 2, 3], "a")]);
    write(&mut to, one, &sink).await.expect("grava");
    let (two, sink) = delivery(2, 1, &["id"], vec![numbers(&[2, 4], "b"), deletes(&[3, 9]), numbers(&[4], "c")]);
    write(&mut to, two, &sink).await.expect("grava");
    assert_eq!(out(&lab), ["1=a", "2=b", "4=c"]);
    let left: Vec<_> = lab.state().tables.keys().cloned().collect();
    assert_eq!(left, ["d._pipedeck_commits_loja_1", "d.out"]);
}

#[tokio::test]
async fn sem_chave_so_acrescenta() {
    let mut lab = Lab::new().await;
    lab.options = Config::from_values([("partition", "day")]);
    let mut to = lab.destination(1);
    to.recover().await.expect("assume");
    for seq in 1..=2 {
        let (one, sink) = delivery(seq, 1, &[], vec![numbers(&[1, 1], "a")]);
        write(&mut to, one, &sink).await.expect("grava");
    }
    assert_eq!(out(&lab), ["1=a"; 4]);
    let body = lab.state().tables["d.out"].body.clone();
    assert_eq!((&body["timePartitioning"], &body["clustering"]), (&json!({"type": "DAY"}), &Value::Null));
}

#[tokio::test]
async fn linha_ruim_fica_de_fora_e_a_conta_certa_e_gravada() {
    let lab = Lab::new().await;
    lab.table("out", &[("id", "INT64"), ("v", "STRING")], &[]);
    lab.state().tables.get_mut("d.out").expect("tabela").body["schema"]["fields"][1]["maxLength"] = "3".into();
    let mut to = lab.destination(1);
    to.recover().await.expect("assume");
    let batch = rows(vec![
        ("id", Arc::new(Int64Array::from(vec![Some(1), Some(2), None]))),
        ("v", Arc::new(StringArray::from(vec!["abc", "s3nh4", "x"]))),
    ]);
    let (one, sink) = delivery(1, 1, &["id"], vec![ChangeBatch::inserts("in", batch, "teste")]);
    write(&mut to, one, &sink).await.expect("grava");
    assert_eq!(out(&lab), ["1=abc"]);
    let bad = refused(&sink);
    assert_eq!(bad.iter().map(|r| r.1).collect::<Vec<_>>(), [1, 2]);
    assert!(bad.iter().all(|r| !r.2.contains("s3nh4")));
    let last = lab.destination(2).recover().await.expect("assume").expect("entrega");
    assert_eq!((last.totals.delivered, last.totals.rejected), (1, 2));
}

#[tokio::test]
async fn coluna_que_nao_veio_fica_como_estava_e_sem_a_linha_e_recusada() {
    let lab = Lab::new().await;
    let mut to = lab.destination(1);
    to.recover().await.expect("assume");
    let (one, sink) = delivery(1, 1, &["id"], vec![numbers(&[1, 2], "grande")]);
    write(&mut to, one, &sink).await.expect("grava");
    let ids: ArrayRef = Arc::new(Int64Array::from(vec![1, 7]));
    let w: ArrayRef = Arc::new(StringArray::from(vec!["novo", "novo"]));
    let mut partial = ChangeBatch::inserts("in", rows(vec![("id", ids), ("w", w)]), "teste");
    partial.unset = Arc::from(["v".to_owned()]);
    let (two, sink) = delivery(2, 1, &["id"], vec![partial, numbers(&[3], "x")]);
    write(&mut to, two, &sink).await.expect("grava");
    assert_eq!(out(&lab), ["1=grande", "2=grande", "3=x"]);
    let bad = refused(&sink);
    assert_eq!((bad.len(), bad[0].0, bad[0].1), (1, 0, 1));
    assert!(bad[0].2.contains("não mandou v"), "{}", bad[0].2);
    assert_eq!(lab.state().rows("d.out")[0]["w"], "novo");
}

#[tokio::test]
async fn queda_antes_de_confirmar_nao_deixa_nada_e_a_repeticao_grava_uma_vez() {
    let lab = Lab::new().await;
    let mut to = lab.destination(1);
    to.recover().await.expect("assume");
    // A linha sem chave é recusada, e guardar a recusa é o ponto entre a carga e a transação.
    let bad = rows(vec![("id", Arc::new(Int64Array::from(vec![None]))), ("v", Arc::new(StringArray::from(vec!["x"])))]);
    let batches = || vec![numbers(&[1, 2], "a"), ChangeBatch::inserts("in", bad.clone(), "teste")];
    let (one, mut sink) = delivery(1, 1, &["id"], batches());
    sink.broken = true;
    assert_eq!(write(&mut to, one, &sink).await.expect_err("cai").message, "caiu no meio");
    assert!(out(&lab).is_empty());
    drop(to);
    let mut to = lab.destination(2);
    assert!(to.recover().await.expect("assume").is_none(), "nada foi confirmado");
    let (one, sink) = delivery(1, 2, &["id"], batches());
    write(&mut to, one, &sink).await.expect("grava");
    assert_eq!(out(&lab), ["1=a", "2=a"]);
}

#[tokio::test]
async fn queda_depois_de_confirmar_nao_repete() {
    let lab = Lab::new().await;
    let mut to = lab.destination(1);
    to.recover().await.expect("assume");
    let (one, sink) = delivery(1, 1, &[], vec![numbers(&[1], "a")]);
    // A transação entra, e nenhuma resposta sobre ela volta.
    lab.fail("commit_1", 100, FaultKind::Lost);
    let error = write(&mut to, one, &sink).await.expect_err("sem resposta");
    assert_eq!(error.kind, ErrorKind::Unavailable);
    assert_eq!(out(&lab), ["1=a"]);
    lab.state().faults.clear();
    let mut to = lab.destination(2);
    // O motor confia nesta promessa para notar um destino que perdeu entregas.
    assert!(to.keeps_commits());
    let last = to.recover().await.expect("assume").expect("a entrega está lá");
    assert_eq!((last.seq, last.epoch, last.position), (1, 1, Position(json!({"até": 1}))));
    let (again, sink) = delivery(1, 2, &[], vec![numbers(&[1], "a")]);
    write(&mut to, again, &sink).await.expect("não faz nada");
    assert_eq!(out(&lab), ["1=a"]);
}

#[tokio::test]
async fn resposta_perdida_acha_o_mesmo_job() {
    for (path, kind) in [
        ("PUT /session", FaultKind::Mute),
        ("PUT /session", FaultKind::Lost),
        ("POST /upload", FaultKind::Mute),
        ("POST /bigquery/v2/projects/p/jobs", FaultKind::Mute),
        ("POST /bigquery/v2/projects/p/jobs", FaultKind::Lost),
        ("GET /bigquery", FaultKind::Lost),
    ] {
        let lab = Lab::new().await;
        let mut to = lab.destination(1);
        to.recover().await.expect("assume");
        lab.state().slow = 2;
        lab.fail(path, 1, kind);
        // Sem chave, uma repetição apareceria como linha a mais.
        let (one, sink) = delivery(1, 1, &[], vec![numbers(&[1, 2], "a")]);
        write(&mut to, one, &sink).await.expect(path);
        assert_eq!(out(&lab), ["1=a", "2=a"], "{path}");
        assert!(lab.state().faults[0].times == 0, "a falha aconteceu: {path}");
    }
}

#[tokio::test]
async fn carga_sem_noticia_nao_entra_duas_vezes() {
    let lab = Lab::new().await;
    let mut to = lab.destination(1);
    to.recover().await.expect("assume");
    let step = || delivery(1, 1, &[], vec![numbers(&[1, 2], "a")]);
    // A carga entrou, e nenhuma pergunta sobre ela tem resposta.
    lab.fail("GET /bigquery/v2/projects/p/jobs/", 7, FaultKind::Lost);
    let (one, sink) = step();
    assert_eq!(write(&mut to, one, &sink).await.expect_err("sem resposta").kind, ErrorKind::Unavailable);
    let (one, sink) = step();
    write(&mut to, one, &sink).await.expect("grava");
    assert_eq!(out(&lab), ["1=a", "2=a"]);
}

#[tokio::test]
async fn falha_passageira_do_job_ganha_um_job_novo() {
    let lab = Lab::new().await;
    let mut to = lab.destination(1);
    to.recover().await.expect("assume");
    lab.fail("_load_1", 1, FaultKind::Job("backendError", "tente de novo"));
    let text = "Transaction is aborted due to concurrent update against table p.d.out.";
    lab.fail("_commit_", 2, FaultKind::Job("invalidQuery", text));
    let (one, sink) = delivery(1, 1, &[], vec![numbers(&[1], "a")]);
    write(&mut to, one, &sink).await.expect("grava");
    assert_eq!(out(&lab), ["1=a"]);
    assert!(lab.state().faults.iter().all(|f| f.times == 0));
    // Um erro que não passa sozinho não se repete.
    lab.fail("_commit_", 1, FaultKind::Job("invalidQuery", "Bad value: 529.982.247-25"));
    let (two, sink) = delivery(2, 1, &[], vec![numbers(&[2], "a")]);
    let error = write(&mut to, two, &sink).await.expect_err("para");
    assert_eq!(error.kind, ErrorKind::Invalid);
    assert!(!format!("{error:?}").contains("529"));
}

#[tokio::test]
async fn worker_velho_nao_grava_nem_volta_a_ser_o_dono() {
    let lab = Lab::new().await;
    let mut old = lab.destination(1);
    old.recover().await.expect("assume");
    let (one, sink) = delivery(1, 1, &["id"], vec![numbers(&[1], "a")]);
    write(&mut old, one, &sink).await.expect("grava");
    let mut new = lab.destination(2);
    assert_eq!(new.recover().await.expect("assume").expect("entrega").seq, 1);
    let (late, sink) = delivery(2, 1, &["id"], vec![numbers(&[1], "velho")]);
    assert_eq!(write(&mut old, late, &sink).await.expect_err("isolado").kind, ErrorKind::Fenced);
    assert_eq!(old.recover().await.expect_err("isolado").kind, ErrorKind::Fenced);
    let (two, sink) = delivery(2, 2, &["id"], vec![numbers(&[2], "novo")]);
    write(&mut new, two, &sink).await.expect("o dono grava");
    assert_eq!(out(&lab), ["1=a", "2=novo"]);
}

#[tokio::test]
async fn pipeline_novo_com_o_nome_de_um_apagado_comeca_do_zero() {
    let mut lab = Lab::new().await;
    let mut to = lab.destination(7);
    to.recover().await.expect("assume");
    let (one, sink) = delivery(1, 7, &["id"], vec![numbers(&[1], "a")]);
    write(&mut to, one, &sink).await.expect("grava");
    lab.key.id = "id-2".into();
    let mut other = lab.destination(1);
    assert!(other.recover().await.expect("assume").is_none());
    let (one, sink) = delivery(1, 1, &["id"], vec![numbers(&[5], "b")]);
    write(&mut other, one, &sink).await.expect("grava");
    assert_eq!(out(&lab), ["1=a", "5=b"]);
    let (late, sink) = delivery(2, 7, &["id"], vec![numbers(&[1], "velho")]);
    assert_eq!(write(&mut to, late, &sink).await.expect_err("isolado").kind, ErrorKind::Fenced);
}

#[tokio::test]
async fn coluna_nova_amplia_a_tabela_e_as_outras_ficam_como_estao() {
    let lab = Lab::new().await;
    lab.table("out", &[("ID", "INT64"), ("extra", "GEOGRAPHY")], &[vec!["1", "POINT(1 2)"]]);
    lab.state().tables.get_mut("d.out").expect("tabela").body["schema"]["fields"][1]["description"] = "nossa".into();
    let mut to = lab.destination(1);
    to.recover().await.expect("assume");
    lab.fail("PATCH", 1, FaultKind::Say(412, json!({"error": {"errors": [{"reason": "conditionNotMet"}]}})));
    let (one, sink) = delivery(1, 1, &["id"], vec![numbers(&[1], "a")]);
    write(&mut to, one, &sink).await.expect("grava");
    let state = lab.state();
    let fields = state.tables["d.out"].body["schema"]["fields"].clone();
    assert_eq!(fields[1], json!({"name": "extra", "type": "GEOGRAPHY", "description": "nossa"}));
    assert_eq!(fields[2], json!({"name": "v", "type": "STRING", "mode": "NULLABLE"}));
    let row = &state.tables["d.out"].rows[0];
    assert_eq!((&row["ID"], &row["extra"], &row["v"]), (&json!("1"), &json!("POINT(1 2)"), &json!("a")));
}

#[tokio::test]
async fn destino_que_nao_serve_para_antes_de_carregar() {
    let lab = Lab::new().await;
    let mut to = lab.destination(1);
    to.recover().await.expect("assume");
    let expect = async |to: &mut crate::dest::BigQueryDestination, batch: ChangeBatch, text: &str| {
        let (one, sink) = delivery(1, 1, &["id"], vec![batch]);
        let error = write(to, one, &sink).await.expect_err(text);
        assert_eq!(error.kind, ErrorKind::Invalid, "{text}");
        assert!(error.message.contains(text), "{}", error.message);
    };
    lab.table("out", &[("id", "INT64"), ("v", "DATE")], &[]);
    expect(&mut to, numbers(&[1], "a"), "é date no BigQuery").await;
    lab.table("out", &[("id", "INT64"), ("v", "STRING"), ("z", "STRING")], &[]);
    lab.state().tables.get_mut("d.out").expect("tabela").body["schema"]["fields"][2]["mode"] = "REQUIRED".into();
    expect(&mut to, numbers(&[1], "a"), "é obrigatória").await;
    lab.state().tables.get_mut("d.out").expect("tabela").body["type"] = "VIEW".into();
    expect(&mut to, numbers(&[1], "a"), "não é uma tabela comum").await;
    let twin = rows(vec![("id", Arc::new(Int64Array::from(vec![1]))), ("ID", Arc::new(Int64Array::from(vec![1])))]);
    expect(&mut to, ChangeBatch::inserts("in", twin, "teste"), "são a mesma").await;
    assert!(!lab.state().calls.iter().any(|c| c.contains("/upload/")));
}

#[tokio::test]
async fn limpeza_apaga_so_a_carga_velha_e_para_quando_e_demais() {
    let mut lab = Lab::new().await;
    lab.track_load = true;
    let mut to = lab.destination(1);
    to.recover().await.expect("assume");
    assert!(!to.occupied("out").await.expect("olha"));
    let ids: Vec<i64> = (0..150).collect();
    let (one, sink) = delivery(1, 1, &["id"], vec![numbers(&ids, "a")]);
    write(&mut to, one, &sink).await.expect("grava");
    let (mut two, sink) = delivery(2, 1, &["id"], vec![numbers(&ids[..60], "b")]);
    two.commit.load = 2;
    write(&mut to, two, &sink).await.expect("grava");
    let held = to.sweep(2, false).await.expect("conta");
    assert!(held.held.expect("parou").contains("90 de 150"));
    assert_eq!(out(&lab).len(), 150);
    let mut new = lab.destination(2);
    new.recover().await.expect("assume");
    assert_eq!(to.sweep(2, true).await.expect_err("isolado").kind, ErrorKind::Fenced);
    assert_eq!(new.sweep(2, true).await.expect("apaga").removed, 90);
    assert_eq!(out(&lab).len(), 60);
    assert_eq!(new.sweep(2, false).await.expect("nada").removed, 0);
    assert!(new.occupied("out").await.expect("olha"));
}

// ---------------------------------------------------------------- origem

fn ids(lines: &[Value]) -> Vec<i64> {
    lines.iter().map(|l| l["id"].as_i64().expect("id")).collect()
}

#[tokio::test]
async fn lote_continua_na_linha_em_que_parou() {
    let mut lab = Lab::new().await;
    let cells: Vec<String> = (0..35).map(|i| i.to_string()).collect();
    let data: Vec<Vec<&str>> = cells.iter().map(|c| vec![c.as_str()]).collect();
    lab.table("in", &[("id", "INT64")], &data);
    lab.state().page = 7;
    lab.state().slow = 1;
    let mut running = lab.read(SyncMode::Batch, None);
    let mut units = vec![running.next().await.expect("passo"), running.next().await.expect("passo")];
    running.stop().await;
    // A tabela muda, e a carga continua com a foto do começo.
    lab.table("in", &[("id", "INT64")], &[vec!["99"]]);
    let from = Some(units[1].position.clone());
    let (rest, end) = lab.read(SyncMode::Batch, from.clone()).all().await;
    assert_eq!(end.expect("termina"), SourceEnd::Finished);
    units.extend(rest);
    assert_eq!(ids(&lines(&units)), (0..35).collect::<Vec<_>>());
    assert!(units.iter().all(|u| u.reading == Reading::Copy));
    let last = units.last().expect("fim");
    assert_eq!((last.copied.len(), last.lag.rows), (1, Some(0)));
    // Uma carga que já terminou não lê de novo.
    let (again, _) = lab.read(SyncMode::Batch, Some(last.position.clone())).all().await;
    assert!(again.is_empty());
    // Depois de 24 horas, o resultado some.
    lab.state().expire_results();
    let (_, end) = lab.read(SyncMode::Batch, from).all().await;
    assert_eq!(end.expect_err("sumiu").kind, ErrorKind::PositionLost);
    // Outro conjunto de dados com o mesmo nome de tabela não continua desta posição.
    let mut moved = units[0].position.clone();
    moved.0["in"]["table"] = json!("p.antigo.in");
    let (_, end) = lab.read(SyncMode::Batch, Some(moved)).all().await;
    let error = end.expect_err("outro lugar");
    assert!(error.kind == ErrorKind::PositionLost && error.message.contains("outra tabela"), "{error:?}");
    lab.streams.push(StreamSpec { source: "nada".into(), target: "x".into(), keys: vec![] });
    let (_, end) = lab.read(SyncMode::Batch, None).all().await;
    assert_eq!(end.expect_err("não existe").kind, ErrorKind::NotFound);
}

#[tokio::test]
async fn tabela_vazia_termina_a_copia() {
    let lab = Lab::new().await;
    lab.table("in", &[("id", "INT64")], &[]);
    let (units, _) = lab.read(SyncMode::Batch, None).all().await;
    assert_eq!((units.len(), units[0].copied.len(), units[0].batches.len()), (1, 1, 0));
}

#[tokio::test]
async fn continuo_acha_o_novo_e_o_atrasado_sem_repetir() {
    let mut lab = Lab::new().await;
    lab.options = Config::from_values([("cursor", "em"), ("interval", "1"), ("window", "1")]);
    let columns = [("id", "INT64"), ("em", "TIMESTAMP")];
    let base = 1_700_000_000_000_000_i64;
    let at = |s: i64| (base + s * 1_000_000).to_string();
    let future = (chrono::Utc::now().timestamp_micros() + 3_600_000_000).to_string();
    let (a, b, c) = (at(0), at(100), at(110));
    let first = vec![vec!["1", &a], vec!["2", &b], vec!["3", &b], vec!["3", &b], vec!["4", "NULL"], vec!["9", &future]];
    lab.table("in", &columns, &first);
    let mut running = lab.read(SyncMode::Continuous, None);
    let unit = running.next().await.expect("cópia");
    assert_eq!((unit.reading, unit.copied.len()), (Reading::Copy, 1));
    assert_eq!(ids(&lines(std::slice::from_ref(&unit))), [4, 1, 2, 3, 3], "a linha do futuro espera");
    assert!(unit.batches[0].rows.column_by_name("_pipedeck_cursor").is_none());
    // Parada, a tabela não custa outra consulta.
    let queries = lab.state().queries.len();
    assert!(running.silent().await);
    assert_eq!(lab.state().queries.len(), queries);
    // Chegam: uma atrasada dentro da janela, uma nova, e mais uma igual às duas que já saíram.
    let late = at(60);
    let second = vec![
        vec!["1", &a],
        vec!["2", &b],
        vec!["3", &b],
        vec!["3", &b],
        vec!["3", &b],
        vec!["4", "NULL"],
        vec!["5", &late],
        vec!["6", &c],
    ];
    lab.table("in", &columns, &second);
    let unit = running.next().await.expect("volta");
    assert_eq!(unit.reading, Reading::Follow);
    assert_eq!(ids(&lines(std::slice::from_ref(&unit))), [5, 3, 6]);
    running.stop().await;
    // Outro worker continua da posição e não repete.
    let mut running = lab.read(SyncMode::Continuous, Some(unit.position.clone()));
    assert!(running.silent().await);
    // A linha mais nova some, e a posição não volta.
    lab.table("in", &columns, &second[..7]);
    if let Some(unit) = tokio::time::timeout(std::time::Duration::from_secs(3), running.next()).await.ok().flatten() {
        assert!(lines(&[unit]).is_empty());
    }
    running.stop().await;
    lab.options = Config::from_values([("cursor", "id")]);
    let (_, end) = lab.read(SyncMode::Continuous, Some(unit.position)).all().await;
    assert_eq!(end.expect_err("outra coluna").kind, ErrorKind::PositionLost);
}

#[tokio::test]
async fn queda_no_meio_de_uma_volta_nao_repete_nem_perde() {
    let mut lab = Lab::new().await;
    lab.options = Config::from_values([("cursor", "n"), ("interval", "1")]);
    // Muitos empates no maior valor: só a memória da volta separa as linhas.
    let data: Vec<[String; 2]> = (0..30).map(|i| [i.to_string(), (i / 10).to_string()]).collect();
    let mut data: Vec<Vec<&str>> = data.iter().map(|r| vec![r[0].as_str(), r[1].as_str()]).collect();
    lab.table("in", &[("id", "INT64"), ("n", "INT64")], &data);
    lab.state().page = 4;
    let (mut from, mut all) = (None, Vec::new());
    for _ in 0..8 {
        // Cada worker entrega um passo e cai.
        let mut running = lab.read(SyncMode::Continuous, from.clone());
        let unit = running.next().await.expect("passo");
        from = Some(unit.position.clone());
        all.push(unit);
        running.stop().await;
    }
    assert_eq!(ids(&lines(&all)), (0..30).collect::<Vec<_>>());
    data.push(vec!["30", "2"]);
    lab.table("in", &[("id", "INT64"), ("n", "INT64")], &data);
    let mut running = lab.read(SyncMode::Continuous, from);
    let mut more = Vec::new();
    while lines(&more).is_empty() {
        more.push(running.next().await.expect("volta"));
    }
    assert_eq!(ids(&lines(&more)), [30]);
    running.stop().await;
}

#[tokio::test]
async fn linha_que_nao_cabe_no_tipo_e_recusada_com_o_lugar_dela() {
    let lab = Lab::new().await;
    let big = "5".repeat(39);
    lab.table("in", &[("id", "INT64"), ("b", "BIGNUMERIC")], &[vec!["1", "1.5"], vec!["2", &big], vec!["3", "2"]]);
    let (units, _) = lab.read(SyncMode::Batch, None).all().await;
    assert_eq!(ids(&lines(&units)), [1, 3]);
    let bad = &units[0].rejects[0];
    assert_eq!((bad.origin.as_str(), &bad.record["id"]), ("in, linha 2 da leitura", &json!("2")));
}

#[tokio::test]
async fn continuo_sem_coluna_de_cursor_nao_comeca() {
    let lab = Lab::new().await;
    assert_eq!(lab.try_source(SyncMode::Continuous).err().expect("sem cursor").kind, ErrorKind::Invalid);
}

// ---------------------------------------------------------------- conector

#[tokio::test]
async fn teste_de_conexao_separa_cada_problema() {
    let lab = Lab::new().await;
    lab.table("in", &[("id", "INT64")], &[]);
    let state = |checks: &[pipedeck_core::model::Check]| checks.iter().map(|c| c.state).collect::<Vec<_>>();
    use CheckState::{Failed, Ok, Skipped};
    let scope = CheckScope { mode: None, objects: vec!["in".into()] };
    for role in [Role::Source, Role::Destination] {
        let checks = BigQuery.check(role, &lab.config(), &scope).await;
        assert_eq!(state(&checks), [Ok; 4], "{checks:?}");
    }
    assert_eq!(lab.state().tables.keys().collect::<Vec<_>>(), ["d.in"], "a tabela de teste some");
    let text = "Access Denied: User does not have bigquery.jobs.create permission in project p.";
    let denied = json!({"error": {"message": text, "errors": [{"reason": "accessDenied"}]}});
    lab.fail("POST /bigquery/v2/projects/p/jobs", 1, FaultKind::Say(403, denied));
    let checks = BigQuery.check(Role::Destination, &lab.config(), &scope).await;
    assert_eq!(state(&checks), [Ok, Ok, Failed, Skipped]);
    assert!(checks[2].message.contains("Falta a permissão bigquery.jobs.create."), "{}", checks[2].message);
    let mut config = lab.config();
    config.values.insert("dataset".into(), "outro".into());
    let checks = BigQuery.check(Role::Source, &config, &scope).await;
    assert_eq!(state(&checks), [Ok, Failed, Skipped, Skipped]);
    assert!(checks[1].message.contains("outro não existe em p"));
}

#[tokio::test]
async fn lista_amostra_e_chaves_vem_das_tabelas() {
    let lab = Lab::new().await;
    let rows = [vec!["1", "a"], vec!["2", "b"], vec!["NULL", "c"]];
    lab.table("in", &[("id", "INT64"), ("v", "STRING")], &rows);
    lab.table("visao", &[("id", "INT64"), ("v", "STRING")], &rows);
    lab.table("_pipedeck_commits_x", &[("id", "INT64")], &[]);
    {
        let mut state = lab.state();
        let table = &mut state.tables.get_mut("d.in").expect("tabela").body;
        table["tableConstraints"] = json!({"primaryKey": {"columns": ["id"]}});
        state.tables.get_mut("d.visao").expect("visão").body["type"] = "VIEW".into();
    }
    let config = lab.config();
    let found = BigQuery.discover(&config).await.expect("lista");
    assert_eq!(found.iter().map(|o| o.name.as_str()).collect::<Vec<_>>(), ["in", "visao"]);
    assert_eq!((found[0].rows, &found[0].keys[..], found[0].columns.len()), (Some(3), &["id".to_owned()][..], 2));
    assert_eq!((found[1].rows, found[1].note.is_some()), (None, true));
    lab.state().queries.clear();
    let sample = BigQuery.sample(&config, &Config::default(), "in", 2).await.expect("amostra");
    assert_eq!(sample.len(), 2);
    assert!(lab.state().queries.is_empty(), "a amostra de uma tabela é de graça");
    assert_eq!(BigQuery.sample(&config, &Config::default(), "visao", 9).await.expect("amostra").len(), 3);
    let (send, mut batches) = mpsc::channel(8);
    BigQuery.scan_keys(&config, &Config::default(), "in", &["v".into(), "id".into()], send).await.expect("chaves");
    let batch = batches.recv().await.expect("lote");
    assert_eq!((batch.num_rows(), batch.schema().field(0).name().as_str()), (3, "v"));
    assert_eq!(batch.column(1).null_count(), 1);
}

#[tokio::test]
async fn erro_de_um_proxy_nunca_diz_que_a_tabela_nao_existe() {
    let lab = Lab::new().await;
    lab.table("in", &[("id", "INT64")], &[]);
    lab.fail("/tables/in", 100, FaultKind::Say(404, json!("não é da API")));
    let (_, end) = lab.read(SyncMode::Batch, None).all().await;
    assert_eq!(end.expect_err("sem resposta").kind, ErrorKind::Unavailable);
}

#[test]
fn nome_curto_e_nome_longo_sao_a_mesma_tabela() {
    let config = Config::from_values([("project", "p"), ("dataset", "d")]);
    for name in ["t", "d.t", "p.d.t"] {
        assert_eq!(BigQuery.object_id(&config, name), "p.d.t");
    }
}

#[test]
fn formulario_aponta_o_campo_com_problema() {
    let good = Config::from_values([("project", "p"), ("dataset", "d")]);
    assert!(BigQuery.validate(Role::Source, &good).is_empty());
    let fields = |c: Config| BigQuery.validate(Role::Source, &c).into_iter().map(|p| p.0).collect::<Vec<_>>();
    assert_eq!(fields(good.clone().with_secret("credentials", "{}")), ["credentials"]);
    assert_eq!(fields(Config::from_values([("project", "p"), ("dataset", "a-b")])), ["dataset"]);
}
