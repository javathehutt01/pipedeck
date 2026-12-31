//! O que quase nunca acontece: tentativas que se cruzam, tabelas que somem, e leituras em que a tabela muda de forma.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use arrow::array::{Int64Array, StringArray};
use pipedeck_core::{
    ChangeBatch, Config, ErrorKind, Position,
    change::LOGICAL_TYPE,
    driver::{CheckScope, Destination, Driver},
    model::{CheckState, Role, StreamSpec, SyncMode},
};
use serde_json::{Value, json};

use super::{
    deletes, ids,
    lab::{FaultKind, Lab, Running, delivery, lines, rows, write},
    numbers, out, refused,
};
use crate::BigQuery;

const SECOND: i64 = 1_000_000;
const BASE: i64 = 1_700_000_000_000_000;

fn at(second: i64) -> String {
    (BASE + second * SECOND).to_string()
}

/// O próximo passo que tem linhas, ou nada se a leitura ficar quieta.
async fn next_rows(running: &mut Running) -> Vec<Value> {
    let work = async {
        loop {
            let unit = running.next().await.expect("passo");
            let found = lines(&[unit]);
            if !found.is_empty() {
                return found;
            }
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(3), work).await.unwrap_or_default()
}

// ---------------------------------------------------------------- destino

#[tokio::test]
async fn nova_tentativa_com_a_mesma_posse_nao_usa_a_carga_da_anterior() {
    let lab = Lab::new().await;
    let mut to = lab.destination(1);
    to.recover().await.expect("assume");
    let bad = rows(vec![("id", Arc::new(Int64Array::from(vec![None])))]);
    let bad = || ChangeBatch::inserts("in", bad.clone(), "teste");
    let (one, mut sink) = delivery(1, 1, &["id"], vec![numbers(&[1, 2], "a"), bad()]);
    sink.broken = true;
    write(&mut to, one, &sink).await.expect_err("cai entre a carga e a transação");
    // O servidor tenta de novo com a mesma posse, e a origem junta outras linhas na entrega de mesmo número.
    let mut to = lab.destination(1);
    assert!(to.recover().await.expect("assume").is_none());
    let (one, sink) = delivery(1, 1, &["id"], vec![numbers(&[3, 4], "b"), bad()]);
    write(&mut to, one, &sink).await.expect("grava");
    assert_eq!(out(&lab), ["3=b", "4=b"]);
}

#[tokio::test]
async fn entrega_que_outra_tentativa_gravou_nao_conta_como_esta() {
    let lab = Lab::new().await;
    let (mut old, mut new) = (lab.destination(1), lab.destination(1));
    old.recover().await.expect("assume");
    // A tentativa nova assume antes de a transação da anterior terminar.
    new.recover().await.expect("assume");
    let (one, sink) = delivery(1, 1, &[], vec![numbers(&[1], "a")]);
    write(&mut old, one, &sink).await.expect("termina atrasada");
    let (mut two, mut sink) = delivery(1, 1, &[], vec![numbers(&[2], "a")]);
    two.commit.position = Position(json!({"até": 2}));
    sink.commit = two.commit.clone();
    let error = write(&mut new, two, &sink).await.expect_err("a linha 2 não entrou");
    assert_eq!(error.kind, ErrorKind::Unavailable);
    let mut last = lab.destination(1);
    assert_eq!(last.recover().await.expect("assume").expect("entrega").position, Position(json!({"até": 1})));
    assert_eq!(out(&lab), ["1=a"]);
}

#[tokio::test]
async fn tabela_que_sumiu_no_meio_da_carga_para_o_pipeline() {
    let mut lab = Lab::new().await;
    let mut to = lab.destination(1);
    to.recover().await.expect("assume");
    let (one, sink) = delivery(1, 1, &["id"], vec![numbers(&[1], "a")]);
    write(&mut to, one, &sink).await.expect("grava");
    lab.state().tables.remove("d.out");
    let step = || delivery(2, 1, &["id"], vec![numbers(&[2], "a")]);
    let (two, sink) = step();
    assert_eq!(write(&mut to, two, &sink).await.expect_err("sumiu").kind, ErrorKind::PositionLost);
    lab.written = vec!["out".into()];
    for epoch in [1, 2] {
        let mut to = lab.destination(epoch);
        to.recover().await.expect("assume");
        let (two, sink) = step();
        assert_eq!(write(&mut to, two, &sink).await.expect_err("sumiu").kind, ErrorKind::PositionLost);
    }
    assert!(!lab.state().tables.contains_key("d.out"), "uma tabela nova esconderia a falta das linhas");
}

#[tokio::test]
async fn tabela_de_controle_nao_vence() {
    let lab = Lab::new().await;
    lab.state().expires = true;
    lab.destination(1).recover().await.expect("assume");
    assert_eq!(lab.state().tables["d._pipedeck_commits_loja_1"].body["expirationTime"], Value::Null);
    let scope = CheckScope { mode: None, objects: vec![] };
    let checks = BigQuery.check(Role::Destination, &lab.config(), &scope).await;
    assert_eq!(checks[1].state, CheckState::Warning, "{checks:?}");
    assert!(checks[1].message.contains("60 dias"), "{}", checks[1].message);
}

#[tokio::test]
async fn chaves_que_o_bigquery_le_como_iguais_sao_uma_linha() {
    let lab = Lab::new().await;
    let keys = ["0", "-0", "-0.00", "7", "+7", "007.0"];
    let field = arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Utf8, true)
        .with_metadata(std::collections::HashMap::from([(LOGICAL_TYPE.to_owned(), "decimal".to_owned())]));
    let schema = Arc::new(arrow::datatypes::Schema::new(vec![field]));
    let batch =
        arrow::array::RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(keys.to_vec()))]).expect("lote");
    for kind in ["BIGNUMERIC", "INT64"] {
        lab.table("out", &[("id", kind)], &[]);
        let mut to = lab.destination(1);
        let seq = to.recover().await.expect("assume").map_or(1, |c| c.seq + 1);
        let batch = ChangeBatch::inserts("in", batch.clone(), "teste");
        let (one, sink) = delivery(seq, 1, &["id"], vec![batch]);
        write(&mut to, one, &sink).await.expect("grava");
        assert_eq!(refused(&sink), [], "{kind}");
        assert_eq!(out(&lab).len(), 2, "{kind}: {:?}", out(&lab));
    }
}

#[tokio::test]
async fn chave_que_ignora_maiusculas_e_recusada() {
    let lab = Lab::new().await;
    lab.table("out", &[("id", "INT64"), ("v", "STRING")], &[]);
    lab.state().tables.get_mut("d.out").expect("tabela").body["schema"]["fields"][1]["collation"] = "und:ci".into();
    let mut to = lab.destination(1);
    to.recover().await.expect("assume");
    let (one, sink) = delivery(1, 1, &["v"], vec![numbers(&[1], "a"), numbers(&[2], "A")]);
    let error = write(&mut to, one, &sink).await.expect_err("a e A seriam a mesma linha");
    assert!(error.kind == ErrorKind::Invalid && error.message.contains("maiúsculas"), "{error:?}");
}

#[tokio::test]
async fn linha_grande_demais_nao_leva_a_anterior_junto() {
    let lab = Lab::new().await;
    let mut to = lab.destination(1);
    to.recover().await.expect("assume");
    let huge = "\u{1}".repeat(crate::dest::ROW / 4);
    let (one, sink) = delivery(1, 1, &["id"], vec![numbers(&[1], "a"), numbers(&[1, 2], &huge)]);
    write(&mut to, one, &sink).await.expect("grava");
    assert_eq!(refused(&sink).iter().map(|r| (r.0, r.1)).collect::<Vec<_>>(), [(1, 0), (1, 1)]);
    assert_eq!(out(&lab), ["1=a"]);
    let (two, sink) = delivery(2, 1, &["id"], vec![numbers(&[1], &huge)]);
    let loads = |lab: &Lab| lab.state().job_names().iter().filter(|n| n.contains("_load_")).count();
    let before = loads(&lab);
    write(&mut to, two, &sink).await.expect("não há o que gravar");
    assert_eq!((refused(&sink).len(), loads(&lab)), (1, before), "uma carga vazia não vai ao BigQuery");
}

#[tokio::test]
async fn limites_de_uma_transacao_tem_um_erro_claro() {
    let lab = Lab::new().await;
    let mut to = lab.destination(1);
    to.recover().await.expect("assume");
    let (mut one, sink) = delivery(1, 1, &["id"], vec![numbers(&[1], "a")]);
    let table = one.tables.pop().expect("tabela");
    one.tables = (0..100)
        .map(|i| pipedeck_core::driver::TableChanges { target: format!("t{i}").into(), ..table.clone() })
        .collect();
    let error = write(&mut to, one, &sink).await.expect_err("passa do limite");
    assert!(error.kind == ErrorKind::Invalid && error.message.contains("100 tabelas"), "{error:?}");
}

#[tokio::test]
async fn tabela_que_exige_filtro_de_particao_diz_o_que_fazer() {
    let mut lab = Lab::new().await;
    for name in ["in", "out"] {
        lab.table(name, &[("id", "INT64"), ("em", "TIMESTAMP"), ("v", "STRING")], &[]);
        let mut state = lab.state();
        let body = &mut state.tables.get_mut(&format!("d.{name}")).expect("tabela").body;
        body["requirePartitionFilter"] = true.into();
        body["timePartitioning"] = json!({"type": "DAY", "field": "em"});
    }
    let (_, end) = lab.read(SyncMode::Batch, None).all().await;
    assert!(end.expect_err("sem filtro").message.contains("exige um filtro"));
    let check = async |mode| {
        let scope = CheckScope { mode, objects: vec!["in".into()] };
        BigQuery.check(Role::Source, &lab.config(), &scope).await[3].clone()
    };
    assert_eq!(check(Some(SyncMode::Batch)).await.state, CheckState::Failed);
    let warned = check(Some(SyncMode::Continuous)).await;
    assert!(warned.state == CheckState::Warning && warned.message.contains("em"), "{warned:?}");
    let mut to = lab.destination(1);
    to.recover().await.expect("assume");
    let (one, sink) = delivery(1, 1, &["id"], vec![numbers(&[1], "a")]);
    assert!(write(&mut to, one, &sink).await.expect_err("sem filtro").message.contains("exige um filtro"));
    lab.options = Config::from_values([("cursor", "id"), ("interval", "1")]);
    let (_, end) = lab.read(SyncMode::Continuous, None).all().await;
    assert!(end.expect_err("outra coluna").message.contains("exige um filtro"));
    lab.options = Config::from_values([("cursor", "em"), ("interval", "1")]);
    let mut running = lab.read(SyncMode::Continuous, None);
    assert_eq!(running.next().await.expect("cópia").copied.len(), 1);
    running.stop().await;
}

#[tokio::test]
async fn endereco_de_envio_que_venceu_ganha_outro() {
    let lab = Lab::new().await;
    let mut to = lab.destination(1);
    to.recover().await.expect("assume");
    lab.fail("PUT /session", 1, FaultKind::Say(410, json!({"error": {"message": "Gone"}})));
    let (one, sink) = delivery(1, 1, &[], vec![numbers(&[1], "a")]);
    write(&mut to, one, &sink).await.expect("grava");
    assert_eq!(out(&lab), ["1=a"]);
}

#[tokio::test]
async fn limpeza_de_muitas_tabelas_cabe_em_mais_de_uma_transacao() {
    let mut lab = Lab::new().await;
    lab.track_load = true;
    lab.streams = (0..150)
        .map(|i| StreamSpec { source: format!("s{i}"), target: format!("t{i}"), keys: vec!["id".into()] })
        .collect();
    for i in 0..150 {
        lab.table(&format!("t{i}"), &[("id", "INT64"), ("_pipedeck_load", "INT64")], &[vec!["1", "1"], vec!["2", "2"]]);
    }
    let mut to = lab.destination(1);
    to.recover().await.expect("assume");
    assert_eq!(to.sweep(2, false).await.expect("limpa").removed, 150);
    let most = lab.state().queries.iter().map(|q| q.matches("DELETE FROM").count()).max();
    assert_eq!(most, Some(99), "uma transação altera até 100 tabelas");
}

/// Uma tabela com `v` obrigatória, e um lote que traz só `id`.
fn demanding(lab: &Lab, rows: &[Vec<&str>]) {
    lab.table("out", &[("id", "INT64"), ("v", "STRING"), ("w", "STRING")], rows);
    let mut state = lab.state();
    let fields = &mut state.tables.get_mut("d.out").expect("tabela").body["schema"]["fields"];
    fields[1]["mode"] = "REQUIRED".into();
    fields[2]["mode"] = "REQUIRED".into();
    fields[2]["defaultValueExpression"] = "'x'".into();
}

fn bare(ids: &[i64]) -> ChangeBatch {
    ChangeBatch::inserts("in", rows(vec![("id", Arc::new(Int64Array::from(ids.to_vec())))]), "teste")
}

#[tokio::test]
async fn coluna_obrigatoria_que_falta_em_um_lote_so_recusa_as_linhas_dele() {
    for keys in [&["id"][..], &[]] {
        let mut lab = Lab::new().await;
        lab.streams[0].keys = keys.iter().map(|k| (*k).to_owned()).collect();
        demanding(&lab, &[]);
        let mut to = lab.destination(1);
        to.recover().await.expect("assume");
        let (one, sink) = delivery(1, 1, keys, vec![numbers(&[1, 2], "a"), bare(&[7, 8])]);
        write(&mut to, one, &sink).await.expect("a entrega não cai");
        assert_eq!(out(&lab), ["1=a", "2=a"]);
        let bad = refused(&sink);
        assert_eq!(bad.iter().map(|r| (r.0, r.1)).collect::<Vec<_>>(), [(1, 0), (1, 1)]);
        assert!(bad[0].2.contains("coluna v é obrigatória"), "{}", bad[0].2);
        // A coluna já veio nesta carga: uma entrega inteira sem ela também não derruba o pipeline.
        let (two, sink) = delivery(2, 1, keys, vec![bare(&[9])]);
        write(&mut to, two, &sink).await.expect("a entrega não cai");
        assert_eq!((out(&lab).len(), refused(&sink).len()), (2, 1));
    }
}

#[tokio::test]
async fn linha_que_ja_existe_nao_precisa_da_coluna_obrigatoria() {
    let lab = Lab::new().await;
    demanding(&lab, &[vec!["1", "fica", "x"]]);
    let mut to = lab.destination(1);
    to.recover().await.expect("assume");
    // A linha 2 ganha `v` na mesma entrega, e a 3 foi apagada antes: nada do destino vale para ela.
    let batches = vec![numbers(&[2, 3], "a"), bare(&[1, 2]), deletes(&[3]), bare(&[3])];
    let (one, sink) = delivery(1, 1, &["id"], batches);
    write(&mut to, one, &sink).await.expect("grava");
    assert_eq!(out(&lab), ["1=fica", "2=a"]);
    assert_eq!(refused(&sink).iter().map(|r| (r.0, r.1)).collect::<Vec<_>>(), [(3, 0)]);
}

#[tokio::test]
async fn validade_de_cada_tabela_de_destino_vira_um_aviso() {
    let lab = Lab::new().await;
    for name in ["a", "b", "c"] {
        lab.table(name, &[("id", "INT64")], &[]);
    }
    let set = |name: &str, field: &str, value: Value| {
        lab.state().tables.get_mut(name).expect("tabela").body[field] = value;
    };
    set("d.a", "timePartitioning", json!({"type": "DAY", "expirationMs": "2592000000"}));
    set("d.b", "expirationTime", json!("1798677542448"));
    let objects = ["a", "b", "c", "nova"].map(String::from).to_vec();
    let checks = BigQuery.check(Role::Destination, &lab.config(), &CheckScope { mode: None, objects }).await;
    let warned: Vec<_> = checks.iter().filter(|c| c.state == CheckState::Warning).collect();
    assert_eq!(warned.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(), ["Validade de d.a", "Validade de d.b"]);
    assert!(warned[0].message.contains("30 dia"), "{}", warned[0].message);
    assert!(warned[1].message.contains("31/12/2026"), "{}", warned[1].message);
    let fix = |i: usize| format!("{:?}", warned[i]);
    assert!(fix(0).contains("partition_expiration_days = NULL") && fix(1).contains("expiration_timestamp = NULL"));
    assert_eq!(checks.last().expect("gravação").state, CheckState::Ok);
}

// ---------------------------------------------------------------- pedidos

static TOKENS: AtomicUsize = AtomicUsize::new(0);

/// Cada fonte de tokens dá um só, até o prazo dele, como a biblioteca do Google.
struct Given(usize);

#[async_trait::async_trait]
impl gcp_auth::TokenProvider for Given {
    async fn token(&self, _: &[&str]) -> Result<Arc<gcp_auth::Token>, gcp_auth::Error> {
        let token = json!({"access_token": if self.0 == 0 { "velho" } else { "novo" }, "expires_in": 3600});
        Ok(Arc::new(serde_json::from_value(token).expect("token")))
    }
    async fn project_id(&self) -> Result<Arc<str>, gcp_auth::Error> {
        Ok("p".into())
    }
}

#[tokio::test]
async fn token_recusado_antes_do_prazo_e_renovado_uma_vez() {
    let lab = Lab::new().await;
    lab.table("in", &[("id", "INT64")], &[]);
    let mut client = lab.client();
    client.impersonate(|| Arc::new(Given(TOKENS.fetch_add(1, Ordering::SeqCst))));
    let table = client.table("in").expect("nome");
    lab.state().token = Some("novo");
    client.demand(&table).await.expect("o token novo vale");
    client.demand(&table).await.expect("e continua valendo");
    assert_eq!((TOKENS.load(Ordering::SeqCst), lab.state().calls.len()), (2, 3), "só um pedido se repetiu");
    // Uma conta que perdeu o acesso para na segunda recusa.
    lab.state().token = Some("outro");
    assert_eq!(client.demand(&table).await.expect_err("sem acesso").kind, ErrorKind::Denied);
    assert_eq!((TOKENS.load(Ordering::SeqCst), lab.state().calls.len()), (3, 5));
}

#[tokio::test]
async fn parar_no_meio_de_uma_consulta_cancela_o_job_sem_esperar() {
    // Um job que terminou não recebe o pedido.
    let lab = Lab::new().await;
    lab.table("in", &[("id", "INT64")], &[vec!["1"]]);
    let (units, _) = lab.read(SyncMode::Batch, None).all().await;
    assert_eq!(ids(&lines(&units)), [1]);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let calls = lab.state().calls.clone();
    assert!(!calls.iter().any(|c| c.contains("/cancel")), "{calls:?}");
    for broken in [false, true] {
        let lab = Lab::new().await;
        lab.table("in", &[("id", "INT64")], &[vec!["1"]]);
        lab.state().slow = usize::MAX;
        if broken {
            lab.fail("/cancel", 100, FaultKind::Lost);
        }
        let running = lab.read(SyncMode::Batch, None);
        let wait = async |what: &str| {
            for _ in 0..400 {
                if lab.state().calls.iter().any(|c| c.contains(what)) {
                    return true;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            false
        };
        assert!(wait("/queries/").await, "a consulta começou");
        let started = std::time::Instant::now();
        running.stop().await;
        assert!(started.elapsed().as_millis() < 500, "a parada esperou {:?}", started.elapsed());
        assert!(wait("/cancel").await, "o BigQuery não soube da parada");
    }
}

// ---------------------------------------------------------------- origem

#[tokio::test]
async fn conferencia_do_continuo_diz_o_limite_do_datetime() {
    let lab = Lab::new().await;
    lab.table("in", &[("id", "INT64"), ("criado", "DATETIME"), ("em", "TIMESTAMP")], &[]);
    let check = async |mode| {
        let scope = CheckScope { mode: Some(mode), objects: vec!["in".into()] };
        BigQuery.check(Role::Source, &lab.config(), &scope).await[3].clone()
    };
    let text = check(SyncMode::Continuous).await.message;
    assert!(text.contains("criado de d.in") && text.contains("UTC") && !text.contains("em de d.in"), "{text}");
    assert!(!check(SyncMode::Batch).await.message.contains("UTC"));
}

#[tokio::test]
async fn linha_do_futuro_entra_quando_a_data_chega_mesmo_com_a_tabela_parada() {
    let mut lab = Lab::new().await;
    lab.options = Config::from_values([("cursor", "em"), ("interval", "1")]);
    let soon = (chrono::Utc::now().timestamp_micros() + 2 * SECOND).to_string();
    lab.table("in", &[("id", "INT64"), ("em", "TIMESTAMP")], &[vec!["1", &at(0)], vec!["2", &soon]]);
    let mut running = lab.read(SyncMode::Continuous, None);
    assert_eq!(ids(&next_rows(&mut running).await), [1]);
    assert_eq!(ids(&next_rows(&mut running).await), [2]);
    running.stop().await;
    // Sem nada para chegar, a tabela parada volta a não custar uma consulta.
    let last = lab.state().queries.len();
    assert!(last < 12, "{last} consultas");
}

#[tokio::test]
async fn coluna_nova_na_origem_nao_repete_a_janela() {
    let mut lab = Lab::new().await;
    lab.options = Config::from_values([("cursor", "em"), ("interval", "1")]);
    let (a, b) = (at(0), at(5));
    lab.table("in", &[("id", "INT64"), ("em", "TIMESTAMP")], &[vec!["1", &a], vec!["2", &a]]);
    let mut running = lab.read(SyncMode::Continuous, None);
    assert_eq!(ids(&next_rows(&mut running).await), [1, 2]);
    let columns = [("id", "INT64"), ("em", "TIMESTAMP"), ("nova", "STRING")];
    lab.table("in", &columns, &[vec!["1", &a, "NULL"], vec!["2", &a, "x"], vec!["3", &b, "NULL"]]);
    assert_eq!(ids(&next_rows(&mut running).await), [2, 3], "a linha 1 não mudou");
    running.stop().await;
}

#[tokio::test]
async fn janela_maior_nao_repete_o_que_ja_saiu() {
    let mut lab = Lab::new().await;
    let columns = [("id", "INT64"), ("em", "TIMESTAMP")];
    let (a, b, c) = (at(0), at(300), at(310));
    lab.table("in", &columns, &[vec!["1", &a], vec!["2", &b]]);
    lab.options = Config::from_values([("cursor", "em"), ("interval", "1"), ("window", "1")]);
    let mut running = lab.read(SyncMode::Continuous, None);
    let unit = running.next().await.expect("cópia");
    running.stop().await;
    lab.table("in", &columns, &[vec!["1", &a], vec!["2", &b], vec!["3", &c]]);
    lab.options = Config::from_values([("cursor", "em"), ("interval", "1"), ("window", "60")]);
    let mut running = lab.read(SyncMode::Continuous, Some(unit.position));
    assert_eq!(ids(&next_rows(&mut running).await), [3]);
    running.stop().await;
}

#[tokio::test]
async fn janela_trocada_no_meio_de_uma_volta_nao_repete() {
    let mut lab = Lab::new().await;
    let columns = [("id", "INT64"), ("em", "TIMESTAMP")];
    let times: Vec<String> = (0..6).map(|i| at(i * 100)).collect();
    let names: Vec<String> = (0..6).map(|i| i.to_string()).collect();
    let data: Vec<Vec<&str>> = names.iter().zip(&times).map(|(n, t)| vec![n.as_str(), t.as_str()]).collect();
    lab.table("in", &columns, &data);
    lab.state().page = 5;
    let options = |window| Config::from_values([("cursor", "em"), ("interval", "1"), ("window", window)]);
    lab.options = options("1");
    let mut running = lab.read(SyncMode::Continuous, None);
    let unit = running.next().await.expect("primeira página");
    running.stop().await;
    lab.options = options("60");
    let mut running = lab.read(SyncMode::Continuous, Some(unit.position));
    assert_eq!(ids(&next_rows(&mut running).await), [5]);
    let late = [data.clone(), vec![vec!["6", &times[5]]]].concat();
    lab.table("in", &columns, &late);
    assert_eq!(ids(&next_rows(&mut running).await), [6]);
    running.stop().await;
}

#[tokio::test]
async fn versao_atrasada_nao_passa_por_cima_da_mais_nova() {
    let mut lab = Lab::new().await;
    lab.options = Config::from_values([("cursor", "em"), ("interval", "1")]);
    // Uma tabela de histórico: a mesma chave tem uma linha por versão.
    let columns = [("id", "INT64"), ("em", "TIMESTAMP"), ("v", "STRING")];
    let (a, b, c) = (at(0), at(60), at(120));
    let mut data = vec![vec!["1", &a, "velha"], vec!["1", &c, "nova"], vec!["2", &c, "outra"]];
    lab.table("in", &columns, &data);
    lab.state().page = 2;
    let mut running = lab.read(SyncMode::Continuous, None);
    while ids(&next_rows(&mut running).await) != [2] {}
    data.insert(1, vec!["1", &b, "atrasada"]);
    lab.table("in", &columns, &data);
    let mut seen = next_rows(&mut running).await;
    seen.extend(next_rows(&mut running).await);
    let versions: Vec<_> = seen.iter().map(|l| l["v"].as_str().expect("texto")).collect();
    assert_eq!(versions, ["atrasada", "nova"], "a última versão de cada chave fica por último");
    running.stop().await;
}
