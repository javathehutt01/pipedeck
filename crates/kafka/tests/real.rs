//! O que só um Kafka de verdade prova: transação, posição, compactação e quedas.

mod lab;

use std::{collections::BTreeSet, time::Duration};

use arrow::array::AsArray;
use lab::{Lab, PATIENCE, Row, text};
use pipedeck_core::{
    Config, ErrorKind, Position,
    driver::{CheckScope, Driver, PipelineKey, Reading, SourceContext, SourceEnd, SourcePlan, Tuning},
    model::{Check, CheckState, Op, Role, StreamSpec, SyncMode},
};
use pipedeck_kafka::Kafka;
use rdkafka::{
    ClientConfig,
    admin::{AdminOptions, NewPartitions},
    producer::{BaseProducer, BaseRecord, Producer},
};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

fn person(id: usize) -> Row {
    (Some(id.to_string()), Some(format!(r#"{{"id":{id},"nome":"Pessoa {id}"}}"#)))
}
fn free(rows: impl IntoIterator<Item = Row>) -> Vec<(Option<i32>, Row)> {
    rows.into_iter().map(|r| (None, r)).collect()
}
fn ids(rows: &[Row]) -> Vec<u64> {
    let mut ids: Vec<u64> = rows
        .iter()
        .filter_map(|r| r.1.as_ref())
        .map(|v| serde_json::from_str::<serde_json::Value>(v).expect("json")["id"].as_u64().expect("id"))
        .collect();
    ids.sort_unstable();
    ids
}
fn upto(n: u64) -> Vec<u64> {
    (0..n).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn continuo_copia_segue_e_leva_a_exclusao() {
    let Some(mut lab) = Lab::new("segue", 3, &[], &["id"]).await else { return };
    lab.produce(free((0..200).map(person)));
    let mut running = lab.start(SyncMode::Continuous, 1).await.expect("começa");
    lab.until(&mut running, |lab| lab.rows(&lab.target()).len() == 200).await;
    lab.produce(free([(text("7"), None), (text("8"), text(r#"{"id":8,"nome":"Outro","novo":{"n":1.10}}"#))]));
    lab.until(&mut running, |lab| lab.rows(&lab.target()).len() == 202).await;
    let rows = lab.rows(&lab.target());
    assert_eq!(rows.iter().rfind(|r| r.0.as_deref() == Some(r#"{"id":7}"#)).expect("7").1, None);
    assert!(rows.contains(&(text(r#"{"id":8}"#), text(r#"{"id":8,"nome":"Outro","novo":{"n":1.10}}"#))), "{rows:?}");
    // Quem lê com a chave acha as duas mensagens na mesma partição.
    let places: BTreeSet<i32> =
        lab.read(&lab.target()).into_iter().filter(|r| r.2.0.as_deref() == Some(r#"{"id":7}"#)).map(|r| r.0).collect();
    assert_eq!(places.len(), 1);
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn tipos_atravessam_sem_mudar() {
    let Some(mut lab) = Lab::new("tipos", 1, &[], &["id"]).await else { return };
    let line = r#"{"id":1,"i":9007199254740993,"f":0.1,"d":1.10000000000000000001,"b":true,"t":"ação \"x\"","l":[1,2.50],"o":{"a":null}}"#;
    lab.produce(free([
        (text("1"), text(line)),
        (text("2"), text(r#"{"id":2,"t":null}"#)),
        (text("3"), text("{quebrada")),
    ]));
    lab.load(1).await.expect("carga").stop_destination().await;
    let rows = lab.rows(&lab.target());
    let find = |id: &str| {
        let row = rows.iter().find(|r| r.0.as_deref() == Some(id)).expect("linha");
        serde_json::from_str::<serde_json::Value>(row.1.as_ref().expect("corpo")).expect("json")
    };
    let sent = find(r#"{"id":1}"#);
    // Um número que o JSON dos outros arredondaria sai como texto, com todos os dígitos.
    assert_eq!(sent["i"], "9007199254740993");
    assert_eq!(sent["d"], "1.10000000000000000001");
    assert_eq!((&sent["f"], &sent["b"], &sent["t"]), (&0.1.into(), &true.into(), &"ação \"x\"".into()));
    assert_eq!((sent["l"].to_string(), sent["o"].to_string()), ("[1,2.5]".to_owned(), r#"{"a":null}"#.to_owned()));
    assert!(find(r#"{"id":2}"#)["t"].is_null());
    assert_eq!(lab.source_rejects.len(), 1);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn bytes_passam_sem_mexer() {
    let Some(mut lab) = Lab::new("bytes", 1, &[], &[]).await else { return };
    lab.options = Config::from_values([("format", "binary"), ("metadata", "false")]);
    let rows = [(text("a"), text(" {\"x\": 1.0}\n")), (None, text("solto")), (text("a"), None)];
    lab.produce(free(rows.clone()));
    lab.load(1).await.expect("carga").stop_destination().await;
    let mut sent = lab.rows(&lab.target());
    let mut expected = rows.to_vec();
    sent.sort();
    expected.sort();
    assert_eq!(sent, expected);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn transacao_desfeita_nao_aparece_e_o_lote_termina() {
    let Some(mut lab) = Lab::new("desfeita", 2, &[], &["id"]).await else { return };
    let on = |p: i32, ids: std::ops::Range<usize>| ids.map(move |i| (Some(p), person(i))).collect::<Vec<_>>();
    lab.transaction(on(0, 0..10), true);
    lab.transaction(on(0, 100..110), false);
    // As duas partições terminam em marcadores, e a segunda não tem nenhuma mensagem que valha.
    lab.transaction(on(1, 200..210), false);
    let running = lab.load(1).await.expect("carga");
    assert_eq!(running.totals.read, 10);
    running.stop_destination().await;
    assert_eq!(ids(&lab.rows(&lab.target())), upto(10));
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn continuo_anda_ate_depois_dos_marcadores() {
    let Some(mut lab) = Lab::new("marcador", 1, &[], &["id"]).await else { return };
    lab.transaction((0..5).map(|i| (Some(0), person(i))), true);
    let mut reading = lab.source(SyncMode::Continuous, None, 4).await.expect("origem");
    let input = lab.input();
    // Cinco mensagens e um marcador: o próximo número é 6. Sem isso, a retenção que apaga tudo pareceria uma perda.
    let mut last = None;
    while last != Some(6) {
        let unit = tokio::time::timeout(PATIENCE, reading.units.recv()).await.expect("a tempo").expect("passo");
        last = unit.position.0["topics"][&input]["next"]["0"].as_i64();
    }
    reading.stop().await;
    lab.output = Config::default();
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lote_termina_em_topico_compactado() {
    let settings = [
        ("cleanup.policy", "compact"),
        ("segment.ms", "200"),
        ("min.cleanable.dirty.ratio", "0.01"),
        ("max.compaction.lag.ms", "500"),
        ("delete.retention.ms", "100"),
    ];
    let Some(mut lab) = Lab::new("compacto", 1, &settings, &["id"]).await else { return };
    let round = |n: usize| (0..5).map(move |i| (text(&i.to_string()), Some(format!(r#"{{"id":{i},"volta":{n}}}"#))));
    let end = std::time::Instant::now() + PATIENCE;
    let mut n = 0;
    // A compactação roda quando quer. Só vale continuar depois que há buracos.
    let holes = loop {
        lab.produce(free(round(n)));
        n += 1;
        tokio::time::sleep(Duration::from_secs(1)).await;
        let found = lab.read(&lab.input());
        let last = found.last().expect("mensagens").1;
        if found.len() as i64 <= last {
            break last + 1 - found.len() as i64;
        }
        assert!(std::time::Instant::now() < end, "o Kafka não compactou");
    };
    assert!(holes > 0);
    lab.transaction(free(round(n)), true);
    let running = lab.load(1).await.expect("carga");
    assert!(running.totals.read < (n as u64 + 1) * 5, "leu {} de {}", running.totals.read, (n + 1) * 5);
    running.stop_destination().await;
    let newest: BTreeSet<String> = lab.rows(&lab.target()).into_iter().filter_map(|r| r.1).collect();
    for i in 0..5 {
        assert!(newest.contains(&format!(r#"{{"id":{i},"volta":{n}}}"#)));
    }
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn queda_antes_de_confirmar_nao_repete_nem_perde() {
    let Some(mut lab) = Lab::new("antes", 2, &[], &["id"]).await else { return };
    // Sem compressão, o tópico recusa a linha grande, e guardar a recusa é o ponto entre os dados e a confirmação.
    lab.output = Config::from_values([("compression", "none")]);
    let big = (text("999"), Some(format!(r#"{{"id":999,"x":"{}"}}"#, "a".repeat(1_100_000))));
    let (one, two) = (lab.input(), "4000000");
    lab.end_topic(&one).await;
    lab.create(&one, 2, &[("max.message.bytes", two)]).await;
    lab.tuning.rows = 1000;
    lab.produce(free((0..100).map(person).chain([big])));
    let mut running = lab.start(SyncMode::Batch, 1).await.expect("começa");
    let mut fell = false;
    while let Some(unit) = running.reading.units.recv().await {
        if let Err(e) = lab.deliver(&mut running, &unit, true).await {
            assert_eq!(e.message, "caiu no meio");
            fell = true;
            break;
        }
    }
    assert!(fell, "a entrega precisava cair");
    let seen = lab.rows(&lab.target()).len();
    drop(running);
    let running = lab.load(2).await.expect("retoma");
    assert_eq!(running.totals.imbalance(), 0);
    running.stop_destination().await;
    let rows = lab.rows(&lab.target());
    assert_eq!(ids(&rows), upto(100), "antes da queda havia {seen}");
    assert_eq!(lab.refused.lock().expect("trava").len(), 1);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn queda_depois_de_confirmar_nao_repete() {
    let Some(mut lab) = Lab::new("depois", 3, &[], &["id"]).await else { return };
    lab.produce(free((0..500).map(person)));
    // Cada volta entrega alguns passos e some sem contar a ninguém. A posição só existe no Kafka.
    for epoch in 1..=4 {
        let mut running = lab.start(SyncMode::Batch, epoch).await.expect("retoma");
        for _ in 0..3 {
            lab.step(&mut running).await.expect("entrega");
        }
    }
    let running = lab.load(5).await.expect("termina");
    assert_eq!((running.totals.read, running.totals.imbalance()), (500, 0));
    running.stop_destination().await;
    assert_eq!(ids(&lab.rows(&lab.target())), upto(500));
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_ultima_entrega_volta_ao_reabrir() {
    let Some(mut lab) = Lab::new("reabre", 1, &[], &["id"]).await else { return };
    lab.produce(free((0..200).map(person)));
    let mut running = lab.start(SyncMode::Batch, 1).await.expect("começa");
    lab.step(&mut running).await.expect("entrega");
    lab.step(&mut running).await.expect("entrega");
    let (seq, totals) = (running.seq, running.totals);
    running.stop_destination().await;
    let mut again = lab.destination(2).await;
    // O motor confia nesta promessa para notar um destino que perdeu entregas.
    assert!(again.keeps_commits());
    let last = again.recover().await.expect("assume").expect("a última entrega");
    assert_eq!((last.seq, last.epoch, last.totals), (seq, 1, totals));
    drop(again);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn worker_velho_nao_grava_mais() {
    let Some(mut lab) = Lab::new("velho", 1, &[], &["id"]).await else { return };
    lab.produce(free((0..200).map(person)));
    let mut old = lab.start(SyncMode::Batch, 1).await.expect("começa");
    lab.step(&mut old).await.expect("entrega");
    lab.step(&mut old).await.expect("entrega");
    let mut new = lab.start(SyncMode::Batch, 2).await.expect("assume");
    assert_eq!(new.seq, old.seq);
    let error = lab.step(&mut old).await.expect_err("o velho não grava");
    assert_eq!(error.kind, ErrorKind::Fenced, "{error:?}");
    // Nem quando ele começa de novo, e isso não derruba o dono de verdade.
    let error = lab.destination(1).await.recover().await.expect_err("o velho não assume");
    assert_eq!(error.kind, ErrorKind::Fenced, "{error:?}");
    while lab.step(&mut new).await.expect("o novo grava") {}
    assert_eq!(ids(&lab.rows(&lab.target())), upto(200));
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn mensagem_que_a_retencao_apagou_para_o_pipeline() {
    let Some(lab) = Lab::new("retencao", 1, &[], &["id"]).await else { return };
    lab.produce(free((0..100).map(person)));
    let reading = lab.source(SyncMode::Batch, None, 100).await.expect("origem");
    let (units, end) = reading.all().await;
    assert_eq!(end.expect("fim"), SourceEnd::Finished);
    let middle = units[1].position.clone();
    lab.expire(0, 80).await;
    for mode in [SyncMode::Batch, SyncMode::Continuous] {
        let (units, end) = lab.source(mode, Some(middle.clone()), 100).await.expect("origem").all().await;
        assert_eq!(end.expect_err("perdeu").kind, ErrorKind::PositionLost);
        assert!(units.is_empty());
    }
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn topico_que_nao_existe_e_uma_resposta_do_kafka() {
    let Some(mut lab) = Lab::new("falta", 1, &[], &["id"]).await else { return };
    lab.streams[0].source.push_str("-nenhum");
    let (_, end) = lab.source(SyncMode::Batch, None, 1).await.expect("origem").all().await;
    assert_eq!(end.expect_err("não existe").kind, ErrorKind::NotFound);
    let config = Config::from_values([("brokers", "127.0.0.1:1")]);
    assert_eq!(Kafka.discover(&config).await.expect_err("fora do ar").kind, ErrorKind::Unavailable);
}

#[tokio::test(flavor = "multi_thread")]
async fn particao_nova_entra_sozinha() {
    let Some(mut lab) = Lab::new("cresce", 1, &[], &["id"]).await else { return };
    lab.options = Config::from_values([("start", "latest")]);
    lab.produce([(Some(0), person(0))]);
    let mut running = lab.start(SyncMode::Continuous, 1).await.expect("começa");
    assert!(lab.step(&mut running).await.expect("o começo"));
    lab.admin.create_partitions(&[NewPartitions::new(&lab.input(), 2)], &AdminOptions::new()).await.expect("cresce");
    tokio::time::sleep(Duration::from_secs(1)).await;
    lab.produce([(Some(1), person(1)), (Some(0), person(2))]);
    lab.until(&mut running, |lab| ids(&lab.rows(&lab.target())) == [1, 2]).await;
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn destino_lento_nao_perde_mensagem() {
    let Some(lab) = Lab::new("lento", 2, &[], &["id"]).await else { return };
    lab.produce(free((0..5000).map(person)));
    let mut reading = lab.source(SyncMode::Continuous, None, 1).await.expect("origem");
    let mut seen = Vec::new();
    let mut copied = 0;
    while seen.len() < 5000 {
        if seen.len() == 500 {
            tokio::time::sleep(Duration::from_secs(12)).await;
        }
        let unit = tokio::time::timeout(PATIENCE, reading.units.recv()).await.expect("a tempo").expect("passo");
        assert!(unit.reading == Reading::Copy || copied > 0);
        copied += unit.copied.len();
        for batch in &unit.batches {
            assert!(batch.len() <= 50);
            seen.extend(batch.rows["id"].as_primitive::<arrow::datatypes::Int64Type>().values().iter().copied());
        }
    }
    seen.sort_unstable();
    assert_eq!(seen, (0..5000).collect::<Vec<i64>>());
    assert_eq!(copied, 1);
    // Um canal cheio não segura quem pede para parar.
    lab.produce(free((0..500).map(person)));
    tokio::time::sleep(Duration::from_secs(1)).await;
    reading.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lista_amostra_e_chaves() {
    let Some(mut lab) = Lab::new("mostra", 2, &[], &["id"]).await else { return };
    lab.produce(free((0..300).map(person).chain([
        (text("5"), None),
        (text("5"), None),
        (None, text(r#"{"nome":"x"}"#)),
    ])));
    // Outro teste pode apagar um tópico no meio da lista, e ela sai sem a contagem.
    let mut found = Kafka.discover(&lab.config).await.expect("lista");
    for _ in 0..10 {
        if found.iter().any(|o| o.rows.is_some()) {
            break;
        }
        found = Kafka.discover(&lab.config).await.expect("lista");
    }
    let own = found.iter().find(|o| o.name == lab.input()).expect("está na lista");
    assert_eq!(own.rows, Some(303));
    assert!(found.iter().all(|o| !o.name.starts_with("_pipedeck.") && !o.name.starts_with("__")));
    let sample = Kafka.sample(&lab.config, &Config::default(), &lab.input(), 20).await.expect("amostra");
    assert!((15..=20).contains(&sample.len()), "{}", sample.len());
    assert!(sample.column("nome").is_some());
    let keys = async |lab: &Lab, topic: &str| {
        let (out, mut batches) = mpsc::channel(10);
        let (config, topic, keys) = (lab.config.clone(), topic.to_owned(), lab.streams[0].keys.clone());
        let scan = tokio::spawn(async move { Kafka.scan_keys(&config, &Config::default(), &topic, &keys, out).await });
        let (mut found, mut nulls) = (BTreeSet::new(), 0);
        while let Some(batch) = batches.recv().await {
            if batch.column(0).null_count() > 0 {
                nulls += batch.num_rows();
                continue;
            }
            found.extend(batch.column(0).as_primitive::<arrow::datatypes::Int64Type>().values().iter().copied());
        }
        scan.await.expect("tarefa").expect("chaves");
        (found, nulls)
    };
    let expected: BTreeSet<i64> = (0..300).filter(|i| *i != 5).collect();
    assert_eq!(keys(&lab, &lab.input()).await, (expected.clone(), 1));
    lab.load(1).await.expect("carga").stop_destination().await;
    assert_eq!(keys(&lab, &lab.target()).await.0, expected);
    lab.end().await;
}

async fn run(config: &Config, role: Role, objects: Vec<String>) -> Vec<Check> {
    Kafka.check(role, config, &CheckScope { mode: None, objects }).await
}

/// Os itens que falharam, cada um com o seu conserto.
fn broken(checks: &[Check]) -> Vec<&str> {
    let failed = checks.iter().filter(|c| c.state == CheckState::Failed);
    failed.inspect(|c| assert!(c.fix.is_some(), "{c:?}")).map(|c| c.name.as_str()).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn teste_de_conexao_separa_as_causas() {
    let Some(lab) = Lab::new("teste", 1, &[], &["id"]).await else { return };
    for role in [Role::Source, Role::Destination] {
        let checks = run(&lab.config, role, vec![lab.input()]).await;
        assert!(checks.iter().all(|c| c.state == CheckState::Ok), "{checks:?}");
    }
    let config = |brokers: &str, security: &str| Config::from_values([("brokers", brokers), ("security", security)]);
    assert_eq!(broken(&run(&lab.config, Role::Source, vec!["nenhum".into()]).await), ["Leitura dos tópicos"]);
    assert_eq!(broken(&run(&config("127.0.0.1:1", "plaintext"), Role::Source, vec![]).await), ["Porta"]);
    assert_eq!(
        broken(&run(&config("nao-existe.invalid:9092", "plaintext"), Role::Source, vec![]).await),
        ["Nome dos servidores"]
    );
    assert_eq!(broken(&run(&config(&lab.brokers, "tls"), Role::Source, vec![]).await), ["Resposta do Kafka"]);
    lab.end().await;
}

/// Uma mudança que a origem marca como exclusão chega com a operação certa.
#[tokio::test(flavor = "multi_thread")]
async fn exclusao_chega_como_exclusao() {
    let Some(lab) = Lab::new("apaga", 1, &[], &["id"]).await else { return };
    lab.produce(free([person(1), (text("1"), None)]));
    let (units, end) = lab.source(SyncMode::Batch, None, 10).await.expect("origem").all().await;
    end.expect("fim");
    let ops: Vec<Op> =
        units.iter().flat_map(|u| &u.batches).flat_map(|b| (0..b.len()).map(|r| b.op(r).expect("op"))).collect();
    assert_eq!(ops, [Op::Insert, Op::Delete]);
    lab.end().await;
}

/// O cliente conta o fim da partição antes de entregar o que ainda está na fila dele.
#[tokio::test(flavor = "multi_thread")]
async fn aviso_do_cliente_no_meio_da_fila_nao_pula_mensagem() {
    let Some(mut lab) = Lab::new("fila", 1, &[], &["id"]).await else { return };
    // Sem espera, toda volta que só traz uma estatística parece uma fila vazia.
    lab.tuning.wait = Duration::ZERO;
    lab.produce(free((0..5000).map(person)));
    let mut reading = lab.source(SyncMode::Batch, None, 1).await.expect("origem");
    let mut seen = 0;
    while let Some(unit) = tokio::time::timeout(PATIENCE, reading.units.recv()).await.expect("a tempo") {
        seen += unit.batches.iter().map(|b| b.len()).sum::<usize>();
        // O destino lento dá tempo de a partição inteira entrar na fila e de sair uma estatística.
        if seen < 10 {
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }
    reading.task.await.expect("tarefa").expect("fim");
    assert_eq!(seen, 5000);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn topico_recriado_com_mais_mensagens_pede_carga_nova() {
    let Some(lab) = Lab::new("recriado", 1, &[], &["id"]).await else { return };
    lab.produce(free((0..10).map(person)));
    let (units, end) = lab.source(SyncMode::Batch, None, 100).await.expect("origem").all().await;
    end.expect("fim");
    let last = units.last().expect("passos").position.clone();
    // O mesmo tópico segue de onde parou.
    lab.produce(free((10..12).map(person)));
    let mut same = lab.source(SyncMode::Continuous, Some(last.clone()), 100).await.expect("origem");
    let unit = tokio::time::timeout(PATIENCE, same.units.recv()).await.expect("a tempo").expect("passo");
    assert_eq!(unit.batches[0].len(), 2);
    same.stop().await;
    lab.end_topic(&lab.input()).await;
    lab.create(&lab.input(), 1, &[]).await;
    lab.produce(free((500..530).map(person)));
    let mut other = lab.source(SyncMode::Continuous, Some(last), 100).await.expect("origem");
    let unit = tokio::time::timeout(Duration::from_secs(20), other.units.recv()).await.expect("a tempo");
    assert!(unit.is_none(), "seguiu outro tópico: {:?}", unit.map(|u| u.batches));
    assert_eq!(other.task.await.expect("tarefa").expect_err("outro tópico").kind, ErrorKind::PositionLost);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn topico_recriado_durante_a_leitura_nao_e_seguido() {
    let Some(lab) = Lab::new("troca", 1, &[], &["id"]).await else { return };
    lab.produce(free((0..10).map(person)));
    let mut reading = lab.source(SyncMode::Continuous, None, 100).await.expect("origem");
    let mut last = None;
    while last.as_ref().is_none_or(|p: &Position| p.0["topics"][&lab.input()]["next"]["0"] != 10) {
        let unit = tokio::time::timeout(PATIENCE, reading.units.recv()).await.expect("a tempo").expect("passo");
        last = Some(unit.position);
    }
    lab.end_topic(&lab.input()).await;
    lab.create(&lab.input(), 1, &[]).await;
    lab.produce(free((500..530).map(person)));
    // O cliente segue o tópico novo do meio. A leitura para na próxima conferência, e nenhuma posição esconde a troca.
    while let Some(unit) = tokio::time::timeout(PATIENCE, reading.units.recv()).await.expect("a leitura precisa parar")
    {
        last = Some(unit.position);
    }
    assert_eq!(reading.task.await.expect("tarefa").expect_err("outro tópico").kind, ErrorKind::PositionLost);
    let (units, end) = lab.source(SyncMode::Continuous, last, 100).await.expect("origem").all().await;
    assert_eq!((units.len(), end.expect_err("outro tópico").kind), (0, ErrorKind::PositionLost));
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn topico_de_controle_criado_a_mao() {
    let Some(mut lab) = Lab::new("controle", 1, &[], &["id"]).await else { return };
    // Quem cuida do Kafka criou o tópico com o número de partições padrão do cluster.
    lab.create(&lab.commits(), 6, &[("cleanup.policy", "compact")]).await;
    lab.produce(free((0..60).map(person)));
    let running = lab.load(1).await.expect("carga");
    let seq = running.seq;
    running.stop_destination().await;
    let last = lab.destination(2).await.recover().await.expect("assume");
    assert_eq!(last.expect("a última entrega").seq, seq);
    let error = lab.destination(1).await.recover().await.expect_err("o velho não assume");
    assert_eq!(error.kind, ErrorKind::Fenced);
    // Um tópico que apaga por tempo perderia a posição de um pipeline parado.
    lab.end_topic(&lab.commits()).await;
    lab.create(&lab.commits(), 1, &[("cleanup.policy", "delete")]).await;
    let error = lab.destination(3).await.recover().await.expect_err("apaga a posição");
    assert_eq!(error.kind, ErrorKind::Invalid);
    assert!(error.fix.expect("conserto").contains("cleanup.policy=compact"));
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn topico_da_saida_apagado_nao_continua_pela_metade() {
    let Some(mut lab) = Lab::new("sumiu", 1, &[], &["id"]).await else { return };
    lab.produce(free((0..60).map(person)));
    lab.load(1).await.expect("carga").stop_destination().await;
    lab.end_topic(&lab.target()).await;
    // O motor compara esta resposta com o que o estado sabe, e para.
    assert_eq!(lab.destination(2).await.recover().await.expect("assume"), None);
    // Uma nova tentativa não esconde a falta. Só uma carga nova grava de novo.
    assert_eq!(lab.destination(3).await.recover().await.expect("assume"), None);
    lab.load(4).await.expect("carga nova").stop_destination().await;
    assert_eq!(ids(&lab.rows(&lab.target())), upto(60));
    assert!(lab.destination(5).await.recover().await.expect("assume").is_some());
    lab.end().await;
}

/// O que o motor sabe depois de uma carga: este tópico já recebeu linhas, e ninguém pode criar outro no lugar.
#[tokio::test(flavor = "multi_thread")]
async fn topico_da_saida_que_ja_recebeu_linhas_nao_e_criado_de_novo() {
    let Some(mut lab) = Lab::new("refeito", 1, &[], &["id"]).await else { return };
    lab.output = Config::from_values([("partitions", "1")]);
    lab.produce(free((0..60).map(person)));
    lab.load(1).await.expect("carga").stop_destination().await;
    lab.written = vec![lab.target()];
    assert!(lab.destination(2).await.recover().await.expect("o mesmo tópico").is_some());
    let vanished = async |lab: &Lab, epoch: i64| {
        let error = lab.destination(epoch).await.recover().await.expect_err("o tópico não é mais o mesmo");
        assert_eq!(error.kind, ErrorKind::PositionLost, "{error:?}");
        assert!(error.message.contains(&lab.target()));
    };
    lab.end_topic(&lab.target()).await;
    vanished(&lab, 3).await;
    let found = Kafka.discover(&lab.config).await.expect("lista");
    assert!(found.iter().all(|o| o.name != lab.target()), "o tópico voltou a existir");
    // Alguém criou outro com o mesmo nome: primeiro vazio, e depois com mais mensagens que o antigo.
    lab.create(&lab.target(), 1, &[]).await;
    vanished(&lab, 4).await;
    lab.produce_to(&lab.target(), free((0..200).map(person)));
    vanished(&lab, 5).await;
    // Uma carga nova começa sem nenhum, e grava no tópico que existe.
    lab.written.clear();
    assert_eq!(lab.destination(6).await.recover().await.expect("assume"), None);
    lab.load(7).await.expect("carga nova").stop_destination().await;
    assert_eq!(lab.rows(&lab.target()).len(), 260);
    lab.end().await;
}

/// Muitos servidores criam sozinhos um tópico que falta quando alguém grava nele.
#[tokio::test(flavor = "multi_thread")]
async fn topico_da_saida_apagado_durante_a_gravacao_para_o_pipeline() {
    lose_target("some", false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn topico_da_saida_recriado_durante_a_gravacao_para_o_pipeline() {
    lose_target("some-volta", true).await;
}

async fn lose_target(name: &str, again: bool) {
    let Some(mut lab) = Lab::new(name, 1, &[], &["id"]).await else { return };
    lab.output = Config::from_values([("partitions", "1")]);
    lab.produce(free((0..10).map(person)));
    let mut running = lab.start(SyncMode::Continuous, 1).await.expect("começa");
    lab.until(&mut running, |lab| lab.rows(&lab.target()).len() == 10).await;
    lab.end_topic(&lab.target()).await;
    if again {
        lab.create(&lab.target(), 1, &[]).await;
    }
    lab.produce(free((10..20).map(person)));
    let error = loop {
        match lab.step(&mut running).await {
            Ok(more) => assert!(more, "a origem parou"),
            Err(e) => break e,
        }
        let listed = Kafka.discover(&lab.config).await.expect("lista");
        let rows = listed.iter().find(|o| o.name == lab.target()).and_then(|o| o.rows);
        assert!(rows.is_none_or(|n| n == 0), "gravou só o que veio depois");
    };
    // Uma falha que se tenta de novo termina no mesmo lugar: quem assume também nota a falta.
    lab.written = vec![lab.target()];
    assert!(error.kind == ErrorKind::PositionLost || (!again && error.retryable()), "{error:?}");
    drop(running);
    let error = lab.destination(2).await.recover().await.expect_err("outro tópico");
    assert_eq!(error.kind, ErrorKind::PositionLost, "{error:?}");
    lab.end().await;
}

/// Os números do tópico novo passaram dos antigos, e só a conferência de tempos em tempos nota.
#[tokio::test(flavor = "multi_thread")]
async fn topico_da_saida_trocado_por_um_maior_para_a_gravacao() {
    let Some(mut lab) = Lab::new("maior", 1, &[], &["id"]).await else { return };
    lab.output = Config::from_values([("partitions", "1")]);
    lab.produce(free((0..10).map(person)));
    let mut running = lab.start(SyncMode::Continuous, 1).await.expect("começa");
    lab.until(&mut running, |lab| lab.rows(&lab.target()).len() == 10).await;
    lab.end_topic(&lab.target()).await;
    lab.create(&lab.target(), 1, &[]).await;
    lab.produce_to(&lab.target(), free((0..200).map(person)));
    let end = std::time::Instant::now() + PATIENCE;
    let error = loop {
        assert!(std::time::Instant::now() < end, "seguiu outro tópico");
        lab.produce(free([person(10)]));
        if let Err(e) = lab.step(&mut running).await {
            break e;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    };
    assert_eq!(error.kind, ErrorKind::PositionLost, "{error:?}");
    lab.end().await;
}

/// Quem lê só o que está confirmado vê o tópico terminar antes da nossa última mensagem.
#[tokio::test(flavor = "multi_thread")]
async fn transacao_aberta_de_outro_programa_nao_parece_um_topico_novo() {
    let Some(mut lab) = Lab::new("aberta", 1, &[], &["id"]).await else { return };
    // Neste tópico, a hora da mensagem é a do Kafka, e não a nossa. A marca precisa guardar a que ficou lá.
    lab.create(&lab.target(), 1, &[("message.timestamp.type", "LogAppendTime")]).await;
    let other: BaseProducer = ClientConfig::new()
        .set("bootstrap.servers", &lab.brokers)
        .set("transactional.id", format!("aberta-{}", lab.key.slug))
        .create()
        .expect("produtor");
    other.init_transactions(PATIENCE).expect("assume");
    other.begin_transaction().expect("abre");
    let target = lab.target();
    other.send(BaseRecord::<str, str>::to(&target).payload("{}")).map_err(|e| e.0).expect("envia");
    other.flush(PATIENCE).expect("chegou");
    lab.produce(free((0..10).map(person)));
    lab.load(1).await.expect("carga").stop_destination().await;
    lab.written = vec![target];
    assert!(lab.destination(2).await.recover().await.expect("o tópico é o mesmo").is_some());
    other.abort_transaction(PATIENCE).expect("desiste");
    lab.end().await;
}

/// Sem as partições que faltava ler, o lote esperaria para sempre.
#[tokio::test(flavor = "multi_thread")]
async fn lote_para_quando_o_topico_volta_com_menos_particoes() {
    let Some(lab) = Lab::new("lote-menos", 2, &[], &["id"]).await else { return };
    // Mais do que cabe na fila do cliente: a leitura ainda precisa do tópico depois da troca.
    let long = "a".repeat(10_000);
    lab.produce((0..8000).map(|i| (Some(1), (None, Some(format!(r#"{{"id":{i},"x":"{long}"}}"#))))));
    let mut reading = lab.source(SyncMode::Batch, None, 1).await.expect("origem");
    tokio::time::timeout(PATIENCE, reading.units.recv()).await.expect("a tempo").expect("passo");
    lab.end_topic(&lab.input()).await;
    lab.create(&lab.input(), 1, &[]).await;
    let end = tokio::time::timeout(PATIENCE, reading.all()).await.expect("a leitura precisa parar").1;
    assert_eq!(end.expect_err("outro tópico").kind, ErrorKind::PositionLost);
    lab.end().await;
}

/// As chaves de um tópico, com o tipo da coluna. Em bytes, cada uma sai em hexadecimal.
async fn keys_of(lab: &Lab, options: &[(&str, &str)], topic: &str, keys: &[&str]) -> Vec<String> {
    let (out, mut batches) = mpsc::channel(10);
    let (config, options, topic) = (lab.config.clone(), Config::from_values(options.iter().copied()), topic.to_owned());
    let keys: Vec<String> = keys.iter().map(|k| (*k).to_owned()).collect();
    let scan = tokio::spawn(async move { Kafka.scan_keys(&config, &options, &topic, &keys, out).await });
    let mut found = Vec::new();
    while let Some(batch) = batches.recv().await {
        for row in 0..batch.num_rows() {
            let cell = |c: &arrow::array::ArrayRef| {
                let text = arrow::util::display::array_value_to_string(c, row).expect("texto");
                format!("{} {text}", c.data_type())
            };
            found.push(batch.columns().iter().map(cell).collect::<Vec<_>>().join(", "));
        }
    }
    scan.await.expect("tarefa").expect("chaves");
    found.sort();
    found
}

#[tokio::test(flavor = "multi_thread")]
async fn a_verificacao_le_a_chave_no_formato_do_pipeline() {
    let Some(mut lab) = Lab::new("formato", 1, &[], &["key"]).await else { return };
    lab.produce(free([
        (text("a"), text(r#"{"key":"outra"}"#)),
        (text("b"), text(r#"{"key":"b"}"#)),
        (text("b"), None),
        (text("c"), text("{quebrada")),
    ]));
    for (format, expected) in [("text", ["Utf8 a", "Utf8 c"]), ("binary", ["Binary 61", "Binary 63"])] {
        let input = keys_of(&lab, &[("format", format)], &lab.input(), &["key"]).await;
        assert_eq!(input, expected, "{format}");
        // A saída tem os mesmos bytes, e as opções dela não dizem o formato.
        lab.options = Config::from_values([("format", format)]);
        lab.load(1).await.expect("carga").stop_destination().await;
        assert_eq!(keys_of(&lab, &[], &lab.target(), &["key"]).await, expected, "saída em {format}");
        lab.end_topic(&lab.target()).await;
        lab.end_topic(&lab.commits()).await;
    }
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_verificacao_entende_uma_coluna_chamada_key_no_json() {
    let Some(mut lab) = Lab::new("coluna", 1, &[], &["key"]).await else { return };
    let row = |n: i32| text(&format!(r#"{{"key":{n}}}"#));
    lab.produce(free([(row(5), row(5)), (row(6), row(6)), (row(5), None)]));
    for options in [&[("format", "json")][..], &[]] {
        assert_eq!(keys_of(&lab, options, &lab.input(), &["key"]).await, ["Int64 6"]);
    }
    lab.load(1).await.expect("carga").stop_destination().await;
    assert_eq!(keys_of(&lab, &[], &lab.target(), &["key"]).await, ["Int64 6"]);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_verificacao_acha_o_lugar_da_mensagem_dos_dois_lados() {
    let place = ["kafka_partition", "kafka_offset"];
    let Some(mut lab) = Lab::new("lugar", 1, &[], &place).await else { return };
    lab.options = Config::from_values([("metadata", "true")]);
    lab.produce(free((0..3).map(person)));
    lab.expire(0, 1).await;
    let expected = ["Int32 0, Int64 1", "Int32 0, Int64 2"];
    assert_eq!(keys_of(&lab, &[("metadata", "true")], &lab.input(), &place).await, expected);
    lab.load(1).await.expect("carga").stop_destination().await;
    // Na saída, o lugar da origem está no corpo. O lugar da mensagem da saída é outro.
    let sent = keys_of(&lab, &[], &lab.target(), &place).await;
    assert_eq!(sent, ["Int64 0, Int64 1", "Int64 0, Int64 2"]);
    lab.end().await;
}

/// Lê até a posição chegar a `next`.
async fn read_to(lab: &Lab, partition: i32, next: i64) -> Position {
    let mut reading = lab.source(SyncMode::Continuous, None, 100).await.expect("origem");
    loop {
        let unit = tokio::time::timeout(PATIENCE, reading.units.recv()).await.expect("a tempo").expect("passo");
        if unit.position.0["topics"][&lab.input()]["next"][partition.to_string()] == next {
            reading.stop().await;
            return unit.position;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn mensagem_que_venceu_em_uma_particao_nova_vira_um_aviso() {
    let Some(lab) = Lab::new("venceu", 1, &[], &["id"]).await else { return };
    lab.produce((0..10).map(|i| (Some(0), person(i))));
    let last = read_to(&lab, 0, 10).await;
    lab.admin.create_partitions(&[NewPartitions::new(&lab.input(), 2)], &AdminOptions::new()).await.expect("cresce");
    tokio::time::sleep(Duration::from_secs(1)).await;
    lab.produce((10..15).map(|i| (Some(1), person(i))));
    lab.expire(1, 3).await;
    // Sem o aviso gravado, nenhuma posição passa pela falta.
    lab.board.broken.store(true, std::sync::atomic::Ordering::Relaxed);
    let reading = lab.source(SyncMode::Continuous, Some(last.clone()), 100).await.expect("origem");
    let (units, end) = tokio::time::timeout(PATIENCE, reading.all()).await.expect("a leitura precisa parar");
    assert_eq!((units.len(), end.expect_err("sem o aviso").kind), (0, ErrorKind::Unavailable));
    lab.board.broken.store(false, std::sync::atomic::Ordering::Relaxed);
    // Depois de uma queda, o mesmo acontecimento tem o mesmo código.
    for _ in 0..2 {
        let mut reading = lab.source(SyncMode::Continuous, Some(last.clone()), 100).await.expect("origem");
        let unit = tokio::time::timeout(PATIENCE, reading.units.recv()).await.expect("a tempo").expect("passo");
        assert_eq!(unit.batches[0].len(), 2);
        reading.stop().await;
    }
    let notices = lab.board.notices.lock().expect("trava").clone();
    assert_eq!(notices.len(), 2);
    assert_eq!(notices[0], notices[1]);
    assert!(notices[0].message.contains(&lab.input()) && notices[0].message.contains("partição 1"), "{notices:?}");
    lab.end().await;
}

/// O mesmo, com a leitura no ar. Uma partição nova que ainda tem tudo não avisa nada.
#[tokio::test(flavor = "multi_thread")]
async fn particao_nova_avisa_so_quando_perdeu_mensagens() {
    let Some(lab) = Lab::new("avisa", 1, &[], &["id"]).await else { return };
    let mut reading = lab.source(SyncMode::Continuous, None, 100).await.expect("origem");
    tokio::time::timeout(PATIENCE, reading.units.recv()).await.expect("a tempo").expect("o começo");
    lab.admin.create_partitions(&[NewPartitions::new(&lab.input(), 3)], &AdminOptions::new()).await.expect("cresce");
    tokio::time::sleep(Duration::from_secs(1)).await;
    lab.produce((0..5).flat_map(|i| [(Some(1), person(i)), (Some(2), person(10 + i))]));
    lab.expire(2, 4).await;
    let mut seen = 0;
    while seen < 6 {
        let unit = tokio::time::timeout(PATIENCE, reading.units.recv()).await.expect("a tempo").expect("passo");
        seen += unit.batches.iter().map(|b| b.len()).sum::<usize>();
    }
    reading.stop().await;
    let notices = lab.board.notices.lock().expect("trava").clone();
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert!(notices[0].message.contains("partição 2"));
    lab.end().await;
}

/// A mensagem que marcava o tópico estava em uma partição que não existe mais.
#[tokio::test(flavor = "multi_thread")]
async fn topico_recriado_com_menos_particoes_para_a_leitura() {
    let Some(lab) = Lab::new("menos", 2, &[], &["id"]).await else { return };
    lab.produce((0..10).map(|i| (Some(1), person(i))));
    let mut reading = lab.source(SyncMode::Continuous, None, 100).await.expect("origem");
    let mut seen = 0;
    while seen < 10 {
        let unit = tokio::time::timeout(PATIENCE, reading.units.recv()).await.expect("a tempo").expect("passo");
        seen += unit.batches.iter().map(|b| b.len()).sum::<usize>();
    }
    lab.end_topic(&lab.input()).await;
    lab.create(&lab.input(), 1, &[]).await;
    lab.produce(free((500..530).map(person)));
    let end = tokio::time::timeout(PATIENCE, reading.all()).await.expect("a leitura precisa parar").1;
    assert_eq!(end.expect_err("outro tópico").kind, ErrorKind::PositionLost);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn vazio_e_ausente_sao_diferentes() {
    let Some(mut lab) = Lab::new("vazio", 1, &[], &[]).await else { return };
    lab.options = Config::from_values([("format", "binary")]);
    let rows = [(text(""), text("")), (None, text("")), (text(""), None), (text("a"), text("b"))];
    lab.produce(free(rows.clone()));
    lab.load(1).await.expect("carga").stop_destination().await;
    let (mut sent, mut expected) = (lab.rows(&lab.target()), rows.to_vec());
    sent.sort();
    expected.sort();
    assert_eq!(sent, expected);
    lab.end().await;
}

/// Um servidor que aceita a conexão e nunca responde. Não precisa de um Kafka.
#[tokio::test(flavor = "multi_thread")]
async fn servidor_mudo_nao_segura_quem_pede_para_parar() {
    let mute = std::net::TcpListener::bind("127.0.0.1:0").expect("porta");
    let config = Config::from_values([("brokers", mute.local_addr().expect("endereço").to_string())]);
    let stream = StreamSpec { source: "t".into(), target: "t".into(), keys: vec![] };
    let plan = SourcePlan {
        pipeline: PipelineKey { id: "x".into(), slug: "mudo".into() },
        streams: vec![stream],
        mode: SyncMode::Continuous,
        options: Config::default(),
        load: 1,
        tuning: Tuning::default(),
    };
    let source = Kafka.source(&config, plan).await.expect("origem");
    let ((out, _units), (_acked, acked)) = (mpsc::channel(1), watch::channel(None));
    let cancel = CancellationToken::new();
    let task = tokio::spawn(source.run(SourceContext { from: None, out, acked, cancel: cancel.clone() }));
    tokio::time::sleep(Duration::from_millis(500)).await;
    cancel.cancel();
    let end = tokio::time::timeout(Duration::from_secs(5), task).await.expect("parou em 5 s");
    assert_eq!(end.expect("tarefa").expect("sem erro"), SourceEnd::Cancelled);
}

/// Precisa do servidor de `tests/secure-broker.sh`.
#[tokio::test(flavor = "multi_thread")]
async fn tls_senha_e_permissao_tem_cada_um_o_seu_item() {
    let Some(brokers) = lab::address("PIPEDECK_TEST_KAFKA_TLS") else { return };
    let Some(lab) = Lab::new("fechado", 1, &[], &["id"]).await else { return };
    let topic = lab.input();
    let ca = std::env::var("PIPEDECK_TEST_KAFKA_CA").expect("PIPEDECK_TEST_KAFKA_CA acompanha o endereço");
    let ca = std::fs::read_to_string(ca).expect("certificado");
    let config = |user: &str, password: &str, ca: &str| {
        let fields = [
            ("brokers", brokers.as_str()),
            ("security", "sasl_tls"),
            ("mechanism", "PLAIN"),
            ("user", user),
            ("ca", ca),
        ];
        Config::from_values(fields).with_secret("password", password)
    };
    let good = config("admin", "pipedeck", &ca);
    for role in [Role::Source, Role::Destination] {
        let checks = run(&good, role, vec![topic.clone()]).await;
        assert!(checks.iter().all(|c| c.state == CheckState::Ok), "{checks:?}");
    }
    let checks = run(&config("admin", "errada", &ca), Role::Source, vec![]).await;
    assert_eq!(broken(&checks), ["Usuário e senha"]);
    assert!(checks.iter().any(|c| c.name == "TLS" && c.state == CheckState::Ok));
    assert_eq!(broken(&run(&config("admin", "pipedeck", ""), Role::Source, vec![]).await), ["TLS"]);
    // Este usuário entra, mas não tem permissão em nada.
    let limited = config("leitor", "pipedeck", &ca);
    let checks = run(&limited, Role::Source, vec![topic.clone()]).await;
    assert_eq!(broken(&checks), ["Leitura dos tópicos"]);
    assert!(checks.iter().any(|c| c.message.contains("permissão")), "{checks:?}");
    let checks = run(&limited, Role::Destination, vec![topic.clone()]).await;
    assert_eq!(broken(&checks), ["Gravação com transação", "Criação de tópicos", "Tópicos da saída"], "{checks:?}");
    let error = Kafka.sample(&limited, &Config::default(), &topic, 5).await.expect_err("sem permissão");
    assert_eq!(error.kind, ErrorKind::Denied);
    lab.end().await;
}
