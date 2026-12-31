//! O conector inteiro contra um MongoDB de verdade, em um replica set de um nó.
//!
//! Precisa de `PIPEDECK_TEST_MONGODB`. Com `PIPEDECK_TEST_MONGODB_ALONE`, um servidor sem replica set, também confere o
//! caminho sem transação.

mod lab;

use std::{
    collections::HashSet,
    sync::Arc,
    time::{Duration, Instant},
};

use arrow::{
    array::{ArrayRef, AsArray, Int64Array, RecordBatch, StringArray, UInt8Array},
    datatypes::{DataType, Field, Int64Type, Schema},
};
use chrono::Utc;
use lab::{Lab, all, stream};
use mongodb::{
    IndexModel,
    bson::{
        Binary, Bson, DateTime as BsonDate, Decimal128, Document, Regex, Timestamp, doc, oid::ObjectId,
        spec::BinarySubtype,
    },
    options::IndexOptions,
};
use pipedeck_core::{
    ChangeBatch, Commit, Config, ErrorKind, Op, Position,
    change::{LOAD_COLUMN, Totals},
    driver::{CheckScope, Delivery, Driver, TableChanges},
    model::{CheckState, Role, SyncMode},
};
use pipedeck_mongodb::MongoDb;

const CONTINUOUS: SyncMode = SyncMode::Continuous;
const BATCH: SyncMode = SyncMode::Batch;

fn people() -> [pipedeck_core::model::StreamSpec; 1] {
    [stream("people", "people", &["_id"])]
}

fn person(id: i32) -> Document {
    doc! { "_id": id, "name": format!("Pessoa {id}"), "age": id % 90 }
}

async fn fill(lab: &Lab, count: i32) {
    lab.from("people").insert_many((0..count).map(person)).await.expect("insere");
}

fn decimal(text: &str) -> Bson {
    Bson::Decimal128(text.parse::<Decimal128>().expect("decimal"))
}

fn everything(id: impl Into<Bson>) -> Document {
    doc! {
        "_id": id, "oid": ObjectId::parse_str("65a1b2c3d4e5f60718293a4b").expect("id"), "text": "çã \"a\" \n \u{1F600}",
        "yes": true, "small": 7_i32, "big": i64::MAX, "real": 0.1 + 0.2, "nan": f64::NAN,
        "decimal": decimal("1234567890123456789012345678.901230"), "date": BsonDate::from_millis(1_709_208_000_123),
        "old": BsonDate::from_millis(-62_000_000_000_000), "bytes": Binary { subtype: BinarySubtype::Generic, bytes: vec![0, 255] },
        "uuid": Binary { subtype: BinarySubtype::Uuid, bytes: (0..16).collect() }, "null": Bson::Null,
        "list": [1_i32, "a", { "b": decimal("1.10") }], "doc": { "x": { "y": BsonDate::from_millis(0) }, "$odd.name": 1 },
        "stamp": Timestamp { time: 5, increment: 2 }, "regex": Regex { pattern: "^a\"".into(), options: "i".into() },
        "min": Bson::MinKey, "max": Bson::MaxKey,
    }
}

// ------------------------------------------------------------------------------------------------ tipos

#[tokio::test(flavor = "multi_thread")]
async fn todos_os_tipos_chegam_exatos_na_copia_e_no_seguimento() {
    let Some(mut lab) = Lab::new("types", &[stream("t", "t", &["_id"])]).await else { return };
    lab.from("t").insert_one(everything(1)).await.expect("insere");
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| all(&l.to("t"), &[]).await.len() == 1).await;
    lab.from("t").insert_one(everything(2)).await.expect("insere");
    lab.until(&mut running, async |l| all(&l.to("t"), &[]).await.len() == 2).await;
    running.stop().await;
    assert!(lab.source_rejects.is_empty() && lab.refused.lock().expect("trava").is_empty());
    for id in [1, 2] {
        let doc = lab.to("t").find_one(doc! { "_id": id }).await.expect("lê").expect("existe");
        assert_eq!(doc.get("oid"), Some(&"65a1b2c3d4e5f60718293a4b".into()));
        assert_eq!(doc.get("text"), Some(&"çã \"a\" \n \u{1F600}".into()));
        assert_eq!((doc.get("yes"), doc.get("small")), (Some(&true.into()), Some(&Bson::Int64(7))));
        assert_eq!((doc.get("big"), doc.get("real")), (Some(&Bson::Int64(i64::MAX)), Some(&Bson::Double(0.1 + 0.2))));
        assert!(doc.get_f64("nan").expect("nan").is_nan());
        assert_eq!(doc.get("decimal"), Some(&decimal("1234567890123456789012345678.901230")));
        assert_eq!(doc.get("date"), Some(&"2024-02-29T12:00:00.123000Z".into()));
        assert_eq!(doc.get("old"), Some(&"0005-04-19T09:46:40.000000Z".into()));
        assert_eq!(doc.get("bytes"), everything(0).get("bytes"));
        assert_eq!(doc.get("uuid"), everything(0).get("uuid"));
        assert_eq!(doc.get("null"), None, "um campo que só teve nulos não vira coluna");
        let list = doc.get_array("list").expect("lista");
        assert_eq!(list[2], Bson::Document(doc! { "b": "1.10" }));
        let inner = doc.get_document("doc").expect("documento");
        assert_eq!(inner.get_document("x").expect("x").get_str("y"), Ok("1970-01-01T00:00:00.000Z"));
        assert_eq!(inner.get("$odd.name"), Some(&Bson::Int64(1)));
    }
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn documento_inteiro_volta_com_os_tipos_do_mongodb() {
    let Some(mut lab) = Lab::new("whole", &[stream("t", "t", &["_id"])]).await else { return };
    lab.options = Config::from_values([("shape", "document")]);
    lab.from("t").insert_one(everything("a")).await.expect("insere");
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| all(&l.to("t"), &[]).await.len() == 1).await;
    lab.from("t").insert_one(everything("b")).await.expect("insere");
    lab.from("t").delete_one(doc! { "_id": "a" }).await.expect("apaga");
    lab.until(&mut running, async |l| l.same("t", &[]).await).await;
    running.stop().await;
    let saved = lab.to("t").find_one(doc! { "_id": "b" }).await.expect("lê").expect("existe");
    let saved = saved.get_document("document").expect("documento");
    for (name, value) in everything("b") {
        if name == "nan" {
            assert!(saved.get_f64("nan").expect("nan").is_nan());
        } else {
            assert_eq!(saved.get(&name), Some(&value), "{name}");
        }
    }
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ids_de_varios_tipos_e_faixas_nao_perdem_nenhum_documento() {
    let Some(mut lab) = Lab::new("ids", &people()).await else { return };
    lab.tuning.rows = 10_000;
    // Os cortes caem dentro de cada tipo e entre eles.
    let docs: Vec<Document> = (0..120_000_i32)
        .map(|n| match n % 4 {
            0 => doc! { "_id": n, "n": n },
            1 => doc! { "_id": n.to_string(), "n": n },
            2 => doc! { "_id": { "a": n }, "n": n },
            _ => doc! { "_id": BsonDate::from_millis(n.into()), "n": n },
        })
        .collect();
    lab.from("people").insert_many(docs).await.expect("insere");
    let mut running = lab.start(BATCH, 1, false).await.expect("começa");
    for _ in 0..5 {
        lab.step(&mut running).await.expect("entrega");
    }
    running.crash();
    let before = lab.to("people").count_documents(doc! {}).await.expect("conta");
    assert!(before > 0 && before < 120_000, "{before}");
    lab.units.clear();
    let running = lab.load(2, false).await.expect("termina");
    assert_eq!(running.totals.read, 120_000, "retomar não lê nada duas vezes");
    let stats = [doc! { "$group": { "_id": null, "count": { "$sum": 1 }, "sum": { "$sum": "$n" } } }];
    let mut cursor = lab.to("people").aggregate(stats).await.expect("soma");
    assert!(cursor.advance().await.expect("soma"));
    let got = cursor.deserialize_current().expect("soma");
    assert_eq!(got.get("count"), Some(&Bson::Int32(120_000)));
    assert_eq!(got.get_i64("sum"), Ok((0..120_000_i64).sum()));
    assert!(lab.source_rejects.is_empty());
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn documento_perto_do_limite_passa_e_o_que_passa_do_limite_e_recusado() {
    let Some(mut lab) = Lab::new("large", &people()).await else { return };
    let text = |size: usize| "x".repeat(size);
    lab.from("people")
        .insert_many([doc! { "_id": 1, "t": text(15 << 20) }, doc! { "_id": 2, "t": "a" }])
        .await
        .expect("insere");
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same("people", &["t"]).await).await;
    // O evento leva o documento inteiro, mesmo quando a mudança é pequena.
    lab.from("people")
        .update_one(doc! { "_id": 1 }, doc! { "$set": { "t": text((16 << 20) - 60) } })
        .await
        .expect("muda");
    lab.until(&mut running, async |l| {
        let refused = l.refused.lock().expect("trava").len();
        refused == 1 || l.same("people", &["t"]).await
    })
    .await;
    // Com a coluna `_extra`, o documento passa de 16 MB no destino. Os outros seguem.
    lab.from("people").insert_one(person(3)).await.expect("insere");
    lab.until(&mut running, async |l| l.to("people").find_one(doc! { "_id": 3 }).await.expect("lê").is_some()).await;
    for reject in lab.refused.lock().expect("trava").iter() {
        assert!(reject.reason.contains("16 MB"), "{}", reject.reason);
    }
    running.stop().await;
    lab.end().await;
}

// ------------------------------------------------------------------------------------------------ cópia e seguimento

#[tokio::test(flavor = "multi_thread")]
async fn mudancas_durante_a_copia_chegam_todas() {
    let Some(mut lab) = Lab::new("during", &people()).await else { return };
    fill(&lab, 5_000).await;
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    let people = lab.from("people");
    for round in 0..4 {
        lab.step(&mut running).await.expect("entrega");
        let edges = [round * 7, 4_999 - round * 7];
        people
            .update_many(
                doc! { "_id": { "$in": edges.to_vec() } },
                doc! { "$set": { "name": format!("Nova {round}") } },
            )
            .await
            .expect("muda");
        people.delete_many(doc! { "_id": { "$in": [round * 7 + 1, 4_998 - round * 7] } }).await.expect("apaga");
        people.insert_one(person(10_000 + round)).await.expect("insere");
        people.insert_one(person(-1 - round)).await.expect("insere");
    }
    lab.until(&mut running, async |l| l.same("people", &["name", "age"]).await).await;
    // Agora só o seguimento, também com uma transação da origem.
    let mut session = lab.client.start_session().await.expect("sessão");
    session.start_transaction().await.expect("abre");
    people.replace_one(doc! { "_id": 100 }, doc! { "name": "Trocada" }).session(&mut session).await.expect("troca");
    people.delete_one(doc! { "_id": 101 }).session(&mut session).await.expect("apaga");
    people.insert_one(person(101).tap("name", "De volta")).session(&mut session).await.expect("insere");
    session.commit_transaction().await.expect("confirma");
    lab.until(&mut running, async |l| l.same("people", &["name", "age"]).await).await;
    running.stop().await;
    lab.end().await;
}

trait Tap {
    fn tap(self, name: &str, value: &str) -> Self;
}
impl Tap for Document {
    fn tap(mut self, name: &str, value: &str) -> Self {
        self.insert(name, value);
        self
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn queda_no_meio_da_copia_e_do_seguimento_continua_de_onde_parou() {
    let Some(mut lab) = Lab::new("crash", &people()).await else { return };
    fill(&lab, 4_000).await;
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    for _ in 0..4 {
        lab.step(&mut running).await.expect("entrega");
    }
    // Um passo chega ao motor e a queda vem antes da entrega dele.
    running.units.recv().await.expect("passo");
    running.crash();
    let people = lab.from("people");
    people.delete_many(doc! { "_id": { "$lt": 50 } }).await.expect("apaga o que já foi copiado");
    people.update_many(doc! { "_id": { "$gte": 3_900 } }, doc! { "$set": { "name": "Muda" } }).await.expect("muda");
    lab.units.clear();
    let mut running = lab.start(CONTINUOUS, 2, false).await.expect("retoma");
    lab.until(&mut running, async |l| l.same("people", &["name", "age"]).await).await;
    let read: usize = lab.units.iter().sum();
    assert!(read < 3_000, "a retomada leu {read} linhas, e a cópia já tinha passado de 1.500");
    // Queda no seguimento: o passo saiu da origem e não chegou ao destino.
    people.insert_many((20_000..21_200).map(person)).await.expect("insere");
    let unit = running.units.recv().await.expect("passo");
    assert!(unit.batches.iter().map(|b| b.len()).sum::<usize>() > 0 || running.units.recv().await.is_some());
    running.crash();
    people.delete_one(doc! { "_id": 20_001 }).await.expect("apaga");
    let mut running = lab.start(CONTINUOUS, 3, false).await.expect("retoma");
    lab.until(&mut running, async |l| l.same("people", &["name", "age"]).await).await;
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn colecao_vazia_aprende_as_colunas_com_os_primeiros_documentos() {
    let Some(mut lab) = Lab::new("empty", &people()).await else { return };
    lab.source.create_collection("people").await.expect("cria");
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.step(&mut running).await.expect("começo");
    lab.from("people").insert_one(person(1)).await.expect("insere");
    lab.until(&mut running, async |l| l.same("people", &["name", "age"]).await).await;
    // Depois disso as colunas não mudam: um campo novo vai para `_extra`, e outro tipo recusa a linha.
    lab.from("people").insert_one(person(2).tap("city", "Recife")).await.expect("insere");
    lab.from("people").insert_one(doc! { "_id": "texto", "name": "segredo" }).await.expect("insere");
    lab.until(&mut running, async |l| l.to("people").find_one(doc! { "_id": 2 }).await.expect("lê").is_some()).await;
    let doc = lab.to("people").find_one(doc! { "_id": 2 }).await.expect("lê").expect("existe");
    assert_eq!(doc.get("_extra"), Some(&Bson::Document(doc! { "city": "Recife" })));
    lab.until(&mut running, async |l| l.source_rejects.len() == 1).await;
    assert!(!lab.source_rejects[0].reason.contains("segredo"));
    assert_eq!(lab.source_rejects[0].record["name"], "segredo");
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn so_as_mudancas_novas_quando_a_pessoa_pede() {
    let Some(mut lab) = Lab::new("skip", &people()).await else { return };
    lab.options = Config::from_values([("initial_copy", "skip")]);
    fill(&lab, 10).await;
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.step(&mut running).await.expect("começo");
    lab.from("people").insert_one(person(50)).await.expect("insere");
    lab.until(&mut running, async |l| all(&l.to("people"), &[]).await.len() == 1).await;
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn chave_que_nao_e_o_id_so_vale_no_batch() {
    let Some(mut lab) = Lab::new("keys", &[stream("people", "people", &["name"])]).await else { return };
    fill(&lab, 5).await;
    let error = lab.start(CONTINUOUS, 1, false).await.expect("começa").failure().await;
    assert_eq!(error.kind, ErrorKind::Invalid, "{error}");
    // No batch, o `_id` da origem precisa sair ou trocar de nome antes de chegar ao destino.
    let error = lab.load(2, false).await.err().expect("dois valores para o _id");
    assert!(error.message.contains("_id") && error.fix.is_some(), "{error}");
    lab.end().await;
}

// ------------------------------------------------------------------------------------------------ posição perdida

#[tokio::test(flavor = "multi_thread")]
async fn colecao_apagada_trocada_ou_com_outro_nome_para_o_pipeline() {
    let Some(mut lab) = Lab::new("gone", &people()).await else { return };
    let mut epoch = 0;
    for change in ["drop", "rename", "out"] {
        for people in [lab.from("people"), lab.to("people")] {
            people.drop().await.expect("limpa");
        }
        fill(&lab, 10).await;
        epoch += 1;
        let mut running = lab.start(CONTINUOUS, epoch, true).await.expect("começa");
        lab.until(&mut running, async |l| l.same("people", &["name"]).await).await;
        lab.from("people").insert_one(person(77)).await.expect("insere");
        match change {
            "drop" => lab.from("people").drop().await.expect("apaga"),
            "rename" => {
                let (from, to) = (format!("{}.people", lab.source.name()), format!("{}.old{epoch}", lab.source.name()));
                let rename = doc! { "renameCollection": from, "to": to };
                lab.client.database("admin").run_command(rename).await.map(|_| ()).expect("troca o nome");
            }
            _ => {
                lab.from("other").insert_one(person(1)).await.expect("insere");
                let stages = [doc! { "$out": "people" }];
                lab.from("other").aggregate(stages).await.map(|_| ()).expect("troca a coleção");
            }
        }
        let error = running.failure().await;
        assert_eq!(error.kind, ErrorKind::PositionLost, "{change}: {error}");
        assert!(error.message.contains("people"));
    }
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn posicao_de_outro_lugar_ou_fora_do_oplog_pede_carga_nova() {
    let Some(mut lab) = Lab::new("place", &people()).await else { return };
    fill(&lab, 10).await;
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same("people", &["name"]).await).await;
    running.stop().await;

    // O mesmo nome de coleção, em outro banco.
    let elsewhere = lab.client.database("pd_place_other");
    elsewhere.drop().await.expect("limpa");
    let home = std::mem::replace(&mut lab.from, lab::config(&lab::address().expect("endereço"), "pd_place_other"));
    let error = lab.start(CONTINUOUS, 2, false).await.expect("começa").failure().await;
    assert_eq!(error.kind, ErrorKind::PositionLost, "sem a coleção: {error}");
    elsewhere.collection::<Document>("people").insert_one(person(1)).await.expect("insere");
    let error = lab.start(CONTINUOUS, 3, false).await.expect("começa").failure().await;
    assert_eq!(error.kind, ErrorKind::PositionLost, "outra coleção com o mesmo nome: {error}");
    elsewhere.drop().await.expect("limpa");
    lab.from = home;

    // Posições que este servidor não reconhece.
    let commits = lab.to("_pipedeck_commits");
    let saved = commits.find_one(doc! {}).await.expect("lê").expect("existe");
    let good: serde_json::Value = serde_json::from_str(saved.get_str("position").expect("posição")).expect("json");
    let mut epoch = 3;
    for (name, change) in
        [("place", serde_json::json!("outro")), ("log", serde_json::json!({"time": {"t": u32::MAX - 1, "i": 1}}))]
    {
        let mut position = good.clone();
        position[name] = change.clone();
        let set = doc! { "$set": { "position": position.to_string() } };
        commits.update_one(doc! {}, set).await.expect("muda");
        epoch += 1;
        let error = lab.start(CONTINUOUS, epoch, false).await.expect("começa").failure().await;
        assert_eq!(error.kind, ErrorKind::PositionLost, "{change}: {error}");
        assert!(error.fix.is_some());
    }
    // Com a posição boa, ele continua.
    commits.update_one(doc! {}, doc! { "$set": { "position": good.to_string() } }).await.expect("volta");
    lab.from("people").insert_one(person(90)).await.expect("insere");
    let mut running = lab.start(CONTINUOUS, epoch + 1, false).await.expect("continua");
    lab.until(&mut running, async |l| l.same("people", &["name"]).await).await;
    running.stop().await;
    lab.end().await;
}

// ------------------------------------------------------------------------------------------------ destino

fn rows(ids: &[i64], names: &[Option<&str>], ops: &[Op]) -> ChangeBatch {
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("name", DataType::Utf8, true)]);
    let columns: Vec<ArrayRef> =
        vec![Arc::new(Int64Array::from(ids.to_vec())), Arc::new(StringArray::from(names.to_vec()))];
    let rows = RecordBatch::try_new(Arc::new(schema), columns).expect("lote");
    ChangeBatch::new("s", rows, UInt8Array::from_iter_values(ops.iter().map(|o| *o as u8)), "teste").expect("lote")
}

fn inserts(ids: &[i64], names: &[&str]) -> ChangeBatch {
    rows(ids, &names.iter().map(|n| Some(*n)).collect::<Vec<_>>(), &vec![Op::Insert; ids.len()])
}

fn delivery(epoch: i64, seq: u64, keys: &[&str], batches: Vec<ChangeBatch>) -> Delivery {
    let count = batches.iter().map(|b| b.len() as u64).sum();
    let commit = Commit {
        epoch,
        seq,
        position: Position(serde_json::json!({"at": seq, "texto": "çã $x"})),
        totals: Totals { read: count, delivered: count, ..Totals::default() },
        load: 1,
        // O texto guarda até os microssegundos.
        at: chrono::DateTime::from_timestamp_micros(Utc::now().timestamp_micros()).expect("hora"),
    };
    let keys = keys.iter().map(|k| (*k).to_owned()).collect();
    Delivery { commit, tables: vec![TableChanges { target: "t".into(), keys, batches }] }
}

async fn names(lab: &Lab) -> Vec<(i64, String)> {
    let docs = all(&lab.to("t"), &["id", "name"]).await;
    let mut all: Vec<_> =
        docs.iter().map(|d| (d.get_i64("id").expect("id"), d.get_str("name").unwrap_or("-").to_owned())).collect();
    all.sort();
    all
}

fn pairs(want: &[(i64, &str)]) -> Vec<(i64, String)> {
    want.iter().map(|(i, n)| (*i, (*n).to_owned())).collect()
}

fn table(keys: &[&str]) -> [pipedeck_core::model::StreamSpec; 1] {
    [stream("s", "t", keys)]
}

#[tokio::test(flavor = "multi_thread")]
async fn a_ultima_entrega_volta_igual_e_repetir_nao_muda_nada() {
    let Some(lab) = Lab::new("again", &table(&["id"])).await else { return };
    let mut destination = lab.destination(1).await;
    assert_eq!(destination.recover().await.expect("assume"), None);
    let first = delivery(1, 1, &["id"], vec![inserts(&[1, 2], &["a", "b"])]);
    lab.write(destination.as_mut(), first.clone()).await.expect("grava");
    lab.to("t").update_one(doc! { "_id": 1 }, doc! { "$set": { "name": "depois" } }).await.expect("muda");
    // A resposta da primeira confirmação se perdeu, e o motor manda de novo.
    lab.write(destination.as_mut(), first.clone()).await.expect("repete");
    assert_eq!(names(&lab).await, pairs(&[(1, "depois"), (2, "b")]));
    destination.close().await.expect("fecha");
    let mut next = lab.destination(2).await;
    assert_eq!(next.recover().await.expect("reabre"), Some(first.commit));
    assert!(next.keeps_commits());
    // Sem a coleção de controle, o destino não conhece nenhuma entrega, e o motor para.
    lab.to("_pipedeck_commits").drop().await.expect("apaga");
    assert_eq!(lab.destination(3).await.recover().await.expect("reabre"), None);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn chave_que_muda_troca_o_documento_e_a_ultima_mudanca_vence() {
    let Some(lab) = Lab::new("moves", &table(&["id"])).await else { return };
    let mut destination = lab.destination(1).await;
    destination.recover().await.expect("assume");
    let unique =
        IndexModel::builder().keys(doc! { "name": 1 }).options(IndexOptions::builder().unique(true).build()).build();
    lab.to("t").create_index(unique).await.expect("índice");
    lab.write(destination.as_mut(), delivery(1, 1, &["id"], vec![inserts(&[1, 2, 3], &["a", "b", "c"])]))
        .await
        .expect("grava");
    // A linha 1 vira a 9 com o mesmo nome único, e a 2 muda duas vezes, sai e volta.
    let some = |names: &[&'static str]| names.iter().map(|n| Some(*n)).collect::<Vec<_>>();
    let moved = vec![
        rows(&[1, 9], &[None, Some("a")], &[Op::Delete, Op::Insert]),
        rows(&[2, 2], &some(&["x", "y"]), &[Op::Update, Op::Delete]),
        rows(&[2, 3], &[Some("z"), None], &[Op::Insert, Op::Delete]),
    ];
    lab.write(destination.as_mut(), delivery(1, 2, &["id"], moved)).await.expect("grava");
    assert_eq!(names(&lab).await, pairs(&[(2, "z"), (9, "a")]));
    assert!(lab.refused.lock().expect("trava").is_empty());
    // A chave é o `_id`, e a coluna dela continua no documento.
    let doc = lab.to("t").find_one(doc! { "_id": 9 }).await.expect("lê").expect("existe");
    assert_eq!(doc.get_i64("id"), Ok(9));
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn worker_antigo_nao_grava_e_nao_segura_o_novo() {
    let Some(lab) = Lab::new("fence", &table(&["id"])).await else { return };
    let mut old = lab.destination(1).await;
    old.recover().await.expect("assume");
    lab.write(old.as_mut(), delivery(1, 1, &["id"], vec![inserts(&[1], &["a"])])).await.expect("grava");
    // Um worker que morreu com uma transação aberta: ela segura o documento do dono por até um minuto.
    let commits = lab.to("_pipedeck_commits");
    let mut dead = lab.client.start_session().await.expect("sessão");
    commits.update_one(doc! {}, doc! { "$set": { "session": dead.id().clone() } }).await.expect("anota");
    dead.start_transaction().await.expect("abre");
    commits.update_one(doc! {}, doc! { "$inc": { "turn": 1 } }).session(&mut dead).await.expect("segura");
    lab.to("t").insert_one(doc! { "_id": 66 }).session(&mut dead).await.expect("grava");

    let start = Instant::now();
    let mut new = lab.destination(2).await;
    assert_eq!(new.recover().await.expect("assume").map(|c| c.seq), Some(1));
    assert!(start.elapsed() < Duration::from_secs(15), "esperou {:?}", start.elapsed());
    assert!(dead.commit_transaction().await.is_err(), "a transação morta não confirma");

    for (batch, seq) in [(vec![inserts(&[5], &["velho"])], 2), (vec![], 3)] {
        let error = lab.write(old.as_mut(), delivery(1, seq, &["id"], batch)).await.expect_err("antigo");
        assert_eq!(error.kind, ErrorKind::Fenced, "{error}");
    }
    assert_eq!(old.sweep(9, true).await.expect_err("antigo").kind, ErrorKind::Fenced);
    assert_eq!(lab.destination(1).await.recover().await.expect_err("antigo").kind, ErrorKind::Fenced);
    lab.write(new.as_mut(), delivery(2, 2, &["id"], vec![inserts(&[2], &["b"])])).await.expect("grava");
    assert_eq!(names(&lab).await, pairs(&[(1, "a"), (2, "b")]));
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn documento_recusado_sai_sozinho_e_as_contas_fecham() {
    let Some(lab) = Lab::new("refuse", &table(&["id"])).await else { return };
    let rule = doc! { "$jsonSchema": { "properties": { "name": { "pattern": "^[a-z]" } } } };
    lab.target.create_collection("t").validator(rule).await.expect("cria");
    let unique =
        IndexModel::builder().keys(doc! { "name": 1 }).options(IndexOptions::builder().unique(true).build()).build();
    lab.to("t").create_index(unique).await.expect("índice");
    let mut destination = lab.destination(1).await;
    destination.recover().await.expect("assume");
    // Um em cada dez não passa na regra, e dois repetem o nome.
    let ids: Vec<i64> = (0..300).collect();
    let texts: Vec<String> = ids
        .iter()
        .map(|i| match i {
            7 | 8 => "igual".to_owned(),
            i if i % 10 == 0 => format!("SEGREDO {i}"),
            i => format!("n{i}"),
        })
        .collect();
    let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
    let half = vec![inserts(&ids[..150], &texts[..150]), inserts(&ids[150..], &texts[150..])];
    lab.write(destination.as_mut(), delivery(1, 1, &["id"], half)).await.expect("grava");
    assert_eq!(names(&lab).await.len(), 300 - 30 - 1);
    {
        let refused = lab.refused.lock().expect("trava");
        assert_eq!(refused.len(), 31);
        let places: HashSet<(usize, usize)> = refused.iter().map(|r| (r.batch, r.row)).collect();
        let want = ids.iter().filter(|i| *i % 10 == 0).map(|i| ((*i / 150) as usize, (*i % 150) as usize));
        assert!(want.chain([(0, 8)]).all(|p| places.contains(&p)), "{places:?}");
        assert!(refused.iter().all(|r| !r.reason.contains("SEGREDO") && !r.reason.contains("igual")));
        assert!(refused.iter().any(|r| r.reason.contains("name_1")), "o motivo cita o índice");
    }
    let last = lab.destination(2).await.recover().await.expect("reabre").expect("entrega");
    assert_eq!((last.totals.read, last.totals.delivered, last.totals.rejected), (300, 269, 31));
    assert_eq!(last.totals.imbalance(), 0);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn valor_ausente_mantem_o_que_o_destino_tem() {
    let Some(lab) = Lab::new("unset", &table(&["id"])).await else { return };
    let mut destination = lab.destination(1).await;
    destination.recover().await.expect("assume");
    lab.write(destination.as_mut(), delivery(1, 1, &["id"], vec![inserts(&[1, 2], &["longo", "outro"])]))
        .await
        .expect("grava");
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("city", DataType::Utf8, true)]);
    let columns: Vec<ArrayRef> =
        vec![Arc::new(Int64Array::from(vec![1, 7])), Arc::new(StringArray::from(vec!["Recife", "Natal"]))];
    let partial = RecordBatch::try_new(Arc::new(schema), columns).expect("lote");
    let mut partial = ChangeBatch::new("s", partial, UInt8Array::from(vec![1, 1]), "teste").expect("lote");
    partial.unset = Arc::from(["name".to_owned()]);
    // A linha 3 entra na mesma entrega, antes da mudança incompleta dela.
    let mut third = partial.take(&arrow::array::UInt32Array::from(vec![0])).expect("linha");
    let ids: ArrayRef = Arc::new(Int64Array::from(vec![3]));
    third.rows = RecordBatch::try_new(third.schema(), vec![ids, third.rows.column(1).clone()]).expect("lote");
    lab.write(destination.as_mut(), delivery(1, 2, &["id"], vec![inserts(&[3], &["novo"]), partial, third]))
        .await
        .expect("grava");
    assert_eq!(names(&lab).await, pairs(&[(1, "longo"), (2, "outro"), (3, "novo")]));
    let first = lab.to("t").find_one(doc! { "_id": 1 }).await.expect("lê").expect("existe");
    assert_eq!(first.get_str("city"), Ok("Recife"));
    let refused = lab.refused.lock().expect("trava").clone();
    assert_eq!(
        refused.iter().map(|r| (r.batch, r.row)).collect::<Vec<_>>(),
        [(1, 1)],
        "a linha 7 não existe no destino"
    );
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sem_chave_so_acrescenta_e_chave_composta_vira_um_documento() {
    let Some(lab) = Lab::new("shapes", &table(&[])).await else { return };
    let mut destination = lab.destination(1).await;
    destination.recover().await.expect("assume");
    for seq in [1, 2] {
        lab.write(destination.as_mut(), delivery(1, seq, &[], vec![inserts(&[1, 1], &["a", "a"])]))
            .await
            .expect("grava");
    }
    assert_eq!(names(&lab).await.len(), 4);
    let mut pair = delivery(1, 3, &["name", "id"], vec![inserts(&[1, 1], &["a", "b"]), inserts(&[1], &["a"])]);
    pair.tables[0].target = "pair".into();
    lab.write(destination.as_mut(), pair).await.expect("grava");
    assert_eq!(lab.to("pair").count_documents(doc! {}).await.expect("conta"), 2);
    let want = doc! { "_id": { "name": "a", "id": 1_i64 } };
    assert!(lab.to("pair").find_one(want).await.expect("lê").is_some());
    // Um destino que o MongoDB não aceita para antes de gravar.
    for target in ["a$b", "system.x", ""] {
        let mut bad = delivery(1, 4, &["id"], vec![inserts(&[1], &["a"])]);
        bad.tables[0].target = target.into();
        assert_eq!(lab.write(destination.as_mut(), bad).await.expect_err(target).kind, ErrorKind::Invalid);
    }
    lab.target
        .create_collection("loose")
        .collation(
            mongodb::options::Collation::builder()
                .locale("pt")
                .strength(mongodb::options::CollationStrength::Primary)
                .build(),
        )
        .await
        .expect("cria");
    let mut loose = delivery(1, 4, &["name"], vec![inserts(&[1, 2], &["a", "A"])]);
    loose.tables[0].target = "loose".into();
    assert!(
        lab.write(destination.as_mut(), loose).await.expect_err("compara sem maiúsculas").message.contains("loose")
    );
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn limpeza_tira_o_que_a_carga_nova_nao_trouxe() {
    let Some(mut lab) = Lab::new("sweep", &people()).await else { return };
    lab.track_load = true;
    fill(&lab, 12_500).await;
    let mut before = lab.destination(1).await;
    assert!(!before.occupied("people").await.expect("olha"));
    before.close().await.expect("fecha");
    lab.load(1, false).await.expect("carga");
    // Documentos de outra pessoa, sem o número da carga, ficam.
    lab.to("people").insert_one(doc! { "_id": "meu" }).await.expect("insere");
    lab.from("people").delete_many(doc! { "_id": { "$lt": 10_500 } }).await.expect("apaga");
    let mut second = lab.load(2, true).await.expect("carga");
    assert_eq!(second.load, 2);
    let held = second.destination.sweep(2, false).await.expect("limpa");
    assert!(held.held.is_some_and(|h| h.contains("people")) && held.removed == 0);
    let done = second.destination.sweep(2, true).await.expect("limpa");
    assert_eq!((done.removed, done.held), (10_500, None));
    assert_eq!(lab.to("people").count_documents(doc! {}).await.expect("conta"), 2_001);
    let kept = lab.to("people").find_one(doc! { "_id": 12_000 }).await.expect("lê").expect("existe");
    assert_eq!(kept.get_i64(LOAD_COLUMN), Ok(2));
    assert_eq!(second.destination.sweep(2, false).await.expect("nada").removed, 0);
    assert!(second.destination.occupied("people").await.expect("olha"));
    lab.end().await;
}

/// Falhas provocadas no servidor. Precisa de `--setParameter enableTestCommands=1`.
#[tokio::test(flavor = "multi_thread")]
async fn resposta_perdida_e_transacao_grande_demais_nao_perdem_nem_repetem() {
    let _alone = lab::SERVER.write().await;
    let Some(address) = lab::address() else { return };
    let mut lab = Lab::at(&address, "faults", &people()).await;
    let admin = lab.client.database("admin");
    let fail = async |times: i32, data: Document| {
        let mut data = data;
        data.insert("appName", "pipedeck");
        admin.run_command(doc! { "configureFailPoint": "failCommand", "mode": { "times": times }, "data": data }).await
    };
    if fail(0, doc! { "failCommands": ["ping"], "errorCode": 1 }).await.is_err() {
        eprintln!("O servidor não aceita falhas provocadas (enableTestCommands). O teste não rodou.");
        return lab.end().await;
    }
    fill(&lab, 1_000).await;
    let faults = [
        // A confirmação chegou, e a resposta não.
        (
            1,
            doc! { "failCommands": ["commitTransaction"], "writeConcernError": { "code": 91, "errmsg": "x" }, "errorLabels": ["UnknownTransactionCommitResult"] },
        ),
        (2, doc! { "failCommands": ["commitTransaction"], "closeConnection": true }),
        (2, doc! { "failCommands": ["update"], "closeConnection": true }),
        (1, doc! { "failCommands": ["update"], "errorCode": 112, "errorLabels": ["TransientTransactionError"] }),
        // Não coube na memória do servidor: a entrega entra em partes.
        (1, doc! { "failCommands": ["update"], "errorCode": 388 }),
        (1, doc! { "failCommands": ["find"], "closeConnection": true }),
    ];
    for (round, (times, fault)) in (0..).zip(faults) {
        fail(times, fault.clone()).await.expect("provoca");
        let mut running = lab.load(round + 1, true).await.unwrap_or_else(|e| panic!("{fault}: {e}"));
        lab.assert_same("people", &["name", "age"]).await;
        running.destination.close().await.expect("fecha");
        lab.from("people").insert_one(person(5_000 + round as i32)).await.expect("insere");
    }
    // A conexão cai no meio da cópia, e ela continua do último `_id`. O servidor manda até 16 MB por vez.
    lab.from("people").drop().await.expect("limpa");
    lab.to("people").drop().await.expect("limpa");
    lab.from("people")
        .insert_many((0..24_000).map(|id| person(id).tap("pad", &"x".repeat(1_000))))
        .await
        .expect("insere");
    let mut running = lab.start(BATCH, 10, true).await.expect("começa");
    let before = running.totals.read;
    lab.step(&mut running).await.expect("entrega");
    fail(1, doc! { "failCommands": ["getMore"], "closeConnection": true }).await.expect("provoca");
    while lab.step(&mut running).await.expect("entrega").is_some() {}
    (&mut running.task).await.expect("tarefa").expect("a cópia continua sozinha");
    let off = admin.run_command(doc! { "configureFailPoint": "failCommand", "mode": "off" }).await.expect("desliga");
    assert!(off.get_i32("count").is_ok_and(|n| n > 0), "a falha não aconteceu: {off}");
    assert_eq!(running.totals.read - before, 24_000);
    lab.assert_same("people", &["name", "age"]).await;

    // O ponto do change stream já saiu do oplog. Em um servidor novo, isso só acontece de propósito.
    let mut running = lab.start(CONTINUOUS, 20, true).await.expect("começa");
    lab.until(&mut running, async |l| l.same("people", &["name"]).await).await;
    running.crash();
    fail(5, doc! { "failCommands": ["aggregate"], "errorCode": 286 }).await.expect("provoca");
    let error = lab.start(CONTINUOUS, 21, false).await.expect("começa").failure().await;
    assert_eq!(error.kind, ErrorKind::PositionLost, "{error}");
    admin.run_command(doc! { "configureFailPoint": "failCommand", "mode": "off" }).await.expect("desliga");
    lab.end().await;
}

// ------------------------------------------------------------------------------------------------ catálogo e testes de conexão

#[tokio::test(flavor = "multi_thread")]
async fn catalogo_amostra_e_chaves() {
    let Some(lab) = Lab::new("catalog", &people()).await else { return };
    fill(&lab, 2_500).await;
    lab.source
        .create_collection("view")
        .view_on("people")
        .pipeline([doc! { "$project": { "name": 1 } }])
        .await
        .expect("visão");
    lab.source.create_collection("empty").await.expect("vazia");
    let series = mongodb::options::TimeseriesOptions::builder().time_field("at").build();
    lab.source.create_collection("series").timeseries(series).await.expect("série");
    lab.from("series").insert_one(doc! { "at": BsonDate::now(), "v": 1.5 }).await.expect("insere");

    let found = MongoDb.discover(&lab.from).await.expect("lista");
    let names: Vec<&str> = found.iter().map(|o| o.name.as_str()).collect();
    assert_eq!(names, ["empty", "people", "series", "view"]);
    let people = &found[1];
    assert_eq!((people.rows, people.keys.as_slice()), (Some(2_500), &["_id".to_owned()][..]));
    let columns: Vec<&str> = people.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(columns, ["_id", "name", "age", "_extra"]);
    assert!(found[2].note.is_some() && found[3].note.is_some());

    let sample = MongoDb.sample(&lab.from, &Config::default(), "people", 7).await.expect("amostra");
    assert_eq!(sample.len(), 7);
    let whole = Config::from_values([("shape", "document")]);
    assert_eq!(MongoDb.sample(&lab.from, &whole, "people", 1).await.expect("amostra").rows.num_columns(), 2);
    assert_eq!(MongoDb.sample(&lab.from, &whole, "empty", 1).await.expect("amostra").len(), 0);
    assert_eq!(MongoDb.sample(&lab.from, &whole, "nada", 1).await.expect_err("não existe").kind, ErrorKind::NotFound);

    let (out, mut batches) = tokio::sync::mpsc::channel(1);
    let config = lab.from.clone();
    let keys = ["age".to_owned(), "_id".to_owned()];
    let scan = tokio::spawn(async move { MongoDb.scan_keys(&config, &Config::default(), "people", &keys, out).await });
    let mut ids = HashSet::new();
    while let Some(batch) = batches.recv().await {
        assert_eq!(batch.schema().field(0).name(), "age");
        ids.extend(batch.column(1).as_primitive::<Int64Type>().values().iter().copied());
    }
    scan.await.expect("tarefa").expect("lê");
    assert_eq!(ids.len(), 2_500);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn visao_e_serie_temporal_so_valem_no_batch() {
    let streams = [stream("view", "view", &["_id"]), stream("series", "series", &[])];
    let Some(mut lab) = Lab::new("views", &streams).await else { return };
    fill(&lab, 1_200).await;
    lab.source
        .create_collection("view")
        .view_on("people")
        .pipeline([doc! { "$project": { "name": 1 } }])
        .await
        .expect("visão");
    let series = mongodb::options::TimeseriesOptions::builder().time_field("at").build();
    lab.source.create_collection("series").timeseries(series).await.expect("série");
    lab.from("series")
        .insert_many((0..50).map(|n| doc! { "_id": 1, "at": BsonDate::from_millis(n), "v": n }))
        .await
        .expect("insere");
    let error = lab.start(CONTINUOUS, 1, false).await.expect("começa").failure().await;
    assert!(error.kind == ErrorKind::Invalid && error.fix.is_some_and(|f| f.contains("batch")));
    // Uma série repete o `_id`, e sem chave o destino não aceita a coluna.
    lab.streams.pop();
    lab.load(2, false).await.expect("carga");
    assert_eq!(lab.to("view").count_documents(doc! {}).await.expect("conta"), 1_200);
    let sample = MongoDb.sample(&lab.from, &Config::default(), "series", 100).await.expect("amostra");
    assert_eq!(sample.len(), 50);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn teste_de_conexao_diz_o_que_falta() {
    let Some(lab) = Lab::new("check", &people()).await else { return };
    fill(&lab, 5).await;
    let scope =
        |mode, objects: &[&str]| CheckScope { mode, objects: objects.iter().map(|o| (*o).to_owned()).collect() };
    let checks = MongoDb.check(Role::Source, &lab.from, &scope(Some(CONTINUOUS), &["people"])).await;
    assert_eq!(checks.len(), 5, "{checks:?}");
    assert!(checks[..4].iter().all(|c| c.state == CheckState::Ok), "{checks:?}");
    let checks = MongoDb.check(Role::Source, &lab.from, &scope(Some(BATCH), &["people", "nada"])).await;
    assert_eq!(checks.last().map(|c| c.state), Some(CheckState::Failed));
    let checks = MongoDb.check(Role::Destination, &lab.to, &scope(None, &["people"])).await;
    assert!(checks.len() == 5 && checks.iter().all(|c| c.state == CheckState::Ok), "{checks:?}");
    let unique =
        IndexModel::builder().keys(doc! { "x": 1 }).options(IndexOptions::builder().unique(true).build()).build();
    lab.to("people").create_index(unique).await.expect("índice");
    let checks = MongoDb.check(Role::Destination, &lab.to, &scope(None, &["people"])).await;
    assert_eq!(checks.last().map(|c| c.state), Some(CheckState::Warning));
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cada_falha_de_conexao_tem_mensagem_e_conserto() {
    if lab::address().is_none() {
        return;
    }
    let mut seen = HashSet::new();
    for (uri, kind) in [
        ("mongodb://nao-existe.invalid", ErrorKind::Unavailable),
        ("mongodb://127.0.0.1:1", ErrorKind::Unavailable),
        ("mongodb://127.0.0.1/?replicaSet", ErrorKind::Invalid),
        ("mongodb://169.254.169.254", ErrorKind::Invalid),
    ] {
        let config = lab::config(uri, "x");
        let error = MongoDb.discover(&config).await.expect_err("falha");
        assert_eq!(error.kind, kind, "{uri}: {error}");
        assert!(error.fix.is_some());
        assert!(seen.insert(error.message.clone()), "mensagem repetida: {}", error.message);
        let checks = MongoDb.check(Role::Source, &config, &CheckScope::default()).await;
        assert_eq!(checks[0].state, CheckState::Failed);
        assert!(checks[1..].iter().all(|c| c.state == CheckState::Skipped));
    }
}

/// Precisa de um servidor com `--auth` em `PIPEDECK_TEST_MONGODB`, com um usuário `root`.
#[tokio::test(flavor = "multi_thread")]
async fn permissoes_minimas_bastam_e_a_falta_delas_aparece() {
    let Some(mut lab) = Lab::new("grants", &people()).await else { return };
    let Some(root) = lab.from.secret("password").cloned() else {
        eprintln!("O servidor não pede usuário. O teste não rodou.");
        return lab.end().await;
    };
    let mut wrong = lab.from.clone();
    wrong = wrong.with_secret("password", format!("{}x", root.expose()));
    let error = MongoDb.discover(&wrong).await.expect_err("senha errada");
    assert_eq!(error.kind, ErrorKind::Denied, "{error}");
    fill(&lab, 1_500).await;
    let admin = lab.client.database("admin");
    let (from, to) = (lab.source.name().to_owned(), lab.target.name().to_owned());
    let user = async |name: &str, role: &str, db: &str| {
        _ = admin.run_command(doc! { "dropUser": name }).await;
        let roles = if role.is_empty() { vec![] } else { vec![doc! { "role": role, "db": db }] };
        admin.run_command(doc! { "createUser": name, "pwd": "fraca", "roles": roles }).await.expect("cria");
    };
    user("pd_reader", "read", &from).await;
    user("pd_writer", "readWrite", &to).await;
    user("pd_nobody", "", "").await;
    let login = |config: &Config, name: &str| {
        let mut config = config.clone().with_secret("password", "fraca");
        config.values.insert("user".into(), name.into());
        config
    };
    let scope = CheckScope { mode: Some(CONTINUOUS), objects: vec!["people".into()] };
    let bad = |checks: &[pipedeck_core::model::Check]| checks.iter().filter(|c| c.state == CheckState::Failed).count();
    let nobody = MongoDb.check(Role::Source, &login(&lab.from, "pd_nobody"), &scope).await;
    assert!(bad(&nobody) > 0 && nobody.iter().all(|c| c.state != CheckState::Failed || c.fix.is_some()), "{nobody:?}");
    let reader = MongoDb.check(Role::Destination, &login(&lab.from, "pd_reader"), &scope).await;
    assert!(bad(&reader) > 0, "{reader:?}");
    lab.from = login(&lab.from, "pd_reader");
    lab.to = login(&lab.to, "pd_writer");
    assert_eq!(bad(&MongoDb.check(Role::Source, &lab.from, &scope).await), 0);
    assert_eq!(bad(&MongoDb.check(Role::Destination, &lab.to, &scope).await), 0);
    // Com só essas permissões, o pipeline inteiro funciona.
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same("people", &["name"]).await).await;
    lab.from("people").delete_one(doc! { "_id": 3 }).await.expect("apaga");
    lab.until(&mut running, async |l| l.same("people", &["name"]).await).await;
    running.stop().await;
    let mut next = lab.destination(2).await;
    assert!(next.recover().await.expect("assume").is_some());
    for name in ["pd_reader", "pd_writer", "pd_nobody"] {
        admin.run_command(doc! { "dropUser": name }).await.expect("apaga");
    }
    lab.end().await;
}

// ------------------------------------------------------------------------------------------------ sem replica set

#[tokio::test(flavor = "multi_thread")]
async fn sem_replica_set_o_batch_funciona_e_repetir_a_entrega_nao_muda_nada() {
    let Ok(address) = std::env::var("PIPEDECK_TEST_MONGODB_ALONE") else {
        eprintln!("PIPEDECK_TEST_MONGODB_ALONE não está definida. O teste não rodou.");
        return;
    };
    let mut lab = Lab::at(&address, "alone", &people()).await;
    lab.track_load = true;
    fill(&lab, 3_000).await;
    let error = lab.start(CONTINUOUS, 1, false).await.expect("começa").failure().await;
    assert!(error.message.contains("replica set") && error.fix.is_some(), "{error}");
    let mut running = lab.start(BATCH, 2, false).await.expect("começa");
    for _ in 0..3 {
        lab.step(&mut running).await.expect("entrega");
    }
    running.crash();
    let mut running = lab.load(3, false).await.expect("termina");
    lab.assert_same("people", &["name", "age"]).await;
    assert_eq!(running.totals.read, 3_000);
    lab.from("people").delete_many(doc! { "_id": { "$lt": 1_000 } }).await.expect("apaga");
    running.destination.close().await.expect("fecha");
    let mut running = lab.load(4, true).await.expect("carga");
    assert_eq!(running.destination.sweep(2, false).await.expect("limpa").removed, 1_000);
    lab.assert_same("people", &["name", "age"]).await;

    // Documentos recusados, entrega repetida e worker antigo.
    let rule = doc! { "$jsonSchema": { "properties": { "name": { "pattern": "^[a-z]" } } } };
    lab.target.create_collection("t").validator(rule).await.expect("cria");
    let mut old = lab.destination(5).await;
    let seq = old.recover().await.expect("assume").expect("entrega").seq;
    let next = delivery(5, seq + 1, &["id"], vec![inserts(&[1, 2, 3], &["a", "B", "c"])]);
    lab.write(old.as_mut(), next.clone()).await.expect("grava");
    lab.write(old.as_mut(), next).await.expect("repete");
    assert_eq!(names(&lab).await, pairs(&[(1, "a"), (3, "c")]));
    assert_eq!(lab.refused.lock().expect("trava").iter().map(|r| r.row).collect::<Vec<_>>(), [1]);
    let mut new = lab.destination(6).await;
    assert_eq!(new.recover().await.expect("assume").map(|c| c.totals.rejected), Some(1));
    let late = delivery(5, seq + 2, &["id"], vec![inserts(&[9], &["x"])]);
    assert_eq!(lab.write(old.as_mut(), late).await.expect_err("antigo").kind, ErrorKind::Fenced);
    assert_eq!(names(&lab).await.len(), 2);
    lab.end().await;
}

// ------------------------------------------------------------------------------------------------ o que some, repete ou muda

/// Apaga, troca o nome ou apaga e cria de novo.
async fn lose(lab: &Lab, how: &str) {
    match how {
        "rename" => {
            let name = lab.target.name();
            let rename =
                doc! { "renameCollection": format!("{name}.t"), "to": format!("{name}.old"), "dropTarget": true };
            lab.client.database("admin").run_command(rename).await.expect("troca o nome");
        }
        _ => lab.to("t").drop().await.expect("apaga"),
    }
    if how == "again" {
        lab.to("t").insert_one(doc! { "_id": 50, "id": 50_i64, "name": "de fora" }).await.expect("cria de novo");
    }
}

/// O que o pipeline não pode fazer com uma coleção que sumiu: criar outra e seguir.
async fn vanishes(lab: &mut Lab, how: &str, running: bool, epoch: &mut i64) {
    _ = lab.to("t").drop().await;
    _ = lab.to("_pipedeck_commits").drop().await;
    lab.written.clear();
    *epoch += 1;
    let mut destination = lab.destination(*epoch).await;
    destination.recover().await.expect("assume");
    lab.write(destination.as_mut(), delivery(*epoch, 1, &["id"], vec![inserts(&[1, 2], &["a", "b"])]))
        .await
        .expect("grava");
    if !running {
        destination.close().await.expect("fecha");
    }
    lose(lab, how).await;
    let left = lab.to("t").count_documents(doc! {}).await.expect("conta");
    let error = if running {
        lab.write(destination.as_mut(), delivery(*epoch, 2, &["id"], vec![inserts(&[3], &["c"])])).await.err()
    } else {
        lab.written = vec!["t".into()];
        *epoch += 1;
        destination = lab.destination(*epoch).await;
        match destination.recover().await {
            Ok(_) => {
                lab.write(destination.as_mut(), delivery(*epoch, 2, &["id"], vec![inserts(&[3], &["c"])])).await.err()
            }
            Err(e) => Some(e),
        }
    };
    let error = error.unwrap_or_else(|| panic!("{how}, rodando {running}: gravou em outra coleção"));
    assert_eq!(error.kind, ErrorKind::PositionLost, "{how}, rodando {running}: {error}");
    assert!(error.message.contains(" t,") && error.fix.is_some(), "{error}");
    assert_eq!(lab.to("t").count_documents(doc! {}).await.expect("conta"), left, "{how}: nada entrou");
    // Uma carga nova começa sem nada, e aí a coleção que está lá serve.
    lab.written.clear();
    *epoch += 1;
    let mut fresh = lab.destination(*epoch).await;
    fresh.recover().await.expect("assume");
    lab.write(fresh.as_mut(), delivery(*epoch, 3, &["id"], vec![inserts(&[1, 2, 3], &["a", "b", "c"])]))
        .await
        .expect("carga nova");
    assert!(names(lab).await.len() >= 3);
    fresh.close().await.expect("fecha");
}

#[tokio::test(flavor = "multi_thread")]
async fn colecao_que_some_do_destino_para_o_pipeline_em_vez_de_voltar_vazia() {
    let Some(mut lab) = Lab::new("vanish", &table(&["id"])).await else { return };
    let mut epoch = 0;
    for how in ["drop", "rename", "again"] {
        for running in [true, false] {
            vanishes(&mut lab, how, running, &mut epoch).await;
        }
    }
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn apagar_a_colecao_durante_uma_gravacao_nunca_esconde_o_que_ja_estava_la() {
    let Some(mut lab) = Lab::new("race", &table(&["id"])).await else { return };
    let ids: Vec<i64> = (10..1_010).collect();
    let texts: Vec<String> = ids.iter().map(|i| format!("n{i}")).collect();
    let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
    let (mut kept, mut lost) = (0, 0);
    for round in 0..24_u64 {
        lab.written.clear();
        _ = lab.to("t").drop().await;
        let epoch = round as i64 + 1;
        let mut destination = lab.destination(epoch).await;
        destination.recover().await.expect("assume");
        let first = delivery(epoch, round * 2 + 1, &["id"], vec![inserts(&[1, 2], &["a", "b"])]);
        lab.write(destination.as_mut(), first).await.expect("grava");
        let coll = lab.to("t");
        let drop = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(round * 2)).await;
            coll.drop().await.expect("apaga");
        });
        let second = delivery(epoch, round * 2 + 2, &["id"], vec![inserts(&ids, &texts)]);
        let done = lab.write(destination.as_mut(), second).await;
        drop.await.expect("apagou");
        // Se a segunda passou, a coleção era a primeira. Ela sumiu depois, e a terceira precisa dizer isso.
        let error = match done {
            Ok(()) => {
                kept += 1;
                let third = delivery(epoch, round * 2 + 3, &["id"], vec![inserts(&[5], &["c"])]);
                lab.write(destination.as_mut(), third).await.expect_err("a coleção sumiu")
            }
            Err(e) => {
                lost += 1;
                e
            }
        };
        assert_eq!(error.kind, ErrorKind::PositionLost, "{round}: {error}");
        assert_eq!(lab.to("t").count_documents(doc! {}).await.expect("conta"), 0, "{round}: nada entrou depois");
        destination.close().await.expect("fecha");
    }
    println!("{kept} gravações antes de apagar, {lost} depois");
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sem_replica_set_a_colecao_que_some_tambem_para_o_pipeline() {
    let Ok(address) = std::env::var("PIPEDECK_TEST_MONGODB_ALONE") else {
        eprintln!("PIPEDECK_TEST_MONGODB_ALONE não está definida. O teste não rodou.");
        return;
    };
    let mut lab = Lab::at(&address, "alone_vanish", &table(&["id"])).await;
    let mut epoch = 0;
    for how in ["drop", "again"] {
        for running in [true, false] {
            vanishes(&mut lab, how, running, &mut epoch).await;
        }
    }
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_mesma_colecao_segue_depois_de_reabrir_e_a_que_some_nao_passa_pela_limpeza() {
    let Some(mut lab) = Lab::new("kept", &table(&["id"])).await else { return };
    lab.track_load = true;
    let mut destination = lab.destination(1).await;
    destination.recover().await.expect("assume");
    lab.write(destination.as_mut(), delivery(1, 1, &["id"], vec![inserts(&[1, 2], &["a", "b"])])).await.expect("grava");
    destination.close().await.expect("fecha");
    lab.written = vec!["t".into()];
    let mut next = lab.destination(2).await;
    assert_eq!(next.recover().await.expect("assume").map(|c| c.seq), Some(1));
    // Esvaziar não é apagar a coleção, e um índice novo também não muda qual ela é.
    lab.to("t").delete_many(doc! {}).await.expect("esvazia");
    lab.to("t").create_index(IndexModel::builder().keys(doc! { "name": 1 }).build()).await.expect("índice");
    lab.write(next.as_mut(), delivery(2, 2, &["id"], vec![inserts(&[3], &["c"])])).await.expect("segue");
    assert_eq!(names(&lab).await, pairs(&[(3, "c")]));
    // A última entrega já passou, e a carga não pode terminar bem com a coleção apagada.
    lab.to("t").drop().await.expect("apaga");
    assert_eq!(next.sweep(1, false).await.expect_err("sumiu").kind, ErrorKind::PositionLost);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn colecao_de_tamanho_fixo_no_destino_e_recusada() {
    let mut labs = Vec::new();
    labs.extend(Lab::new("capped", &table(&["id"])).await);
    if let Ok(address) = std::env::var("PIPEDECK_TEST_MONGODB_ALONE") {
        labs.push(Lab::at(&address, "alone_capped", &table(&["id"])).await);
    }
    for lab in labs {
        lab.target.run_command(doc! { "create": "t", "capped": true, "size": 4096, "max": 2 }).await.expect("cria");
        let mut destination = lab.destination(1).await;
        destination.recover().await.expect("assume");
        let error = lab
            .write(destination.as_mut(), delivery(1, 1, &["id"], vec![inserts(&[1, 2, 3], &["a", "b", "c"])]))
            .await
            .expect_err("o MongoDB apagaria os documentos mais antigos sozinho");
        assert_eq!(error.kind, ErrorKind::Invalid, "{error}");
        assert!(error.message.contains("tamanho fixo"), "{error}");
        lab.end().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn chave_com_tipos_misturados_nao_junta_documentos() {
    let Some(lab) = Lab::new("mixed_keys", &[stream("c", "c", &["code"])]).await else { return };
    let id = ObjectId::new();
    for (first, second) in [(Bson::Int32(1), Bson::from("1")), (Bson::ObjectId(id), Bson::from(id.to_hex()))] {
        _ = lab.from("c").drop().await;
        lab.from("c")
            .insert_many([doc! { "code": first.clone() }, doc! { "code": second.clone() }])
            .await
            .expect("insere");
        let running = lab.start(BATCH, 1, false).await.expect("começa");
        let error = running.failure().await;
        assert!(error.kind == ErrorKind::Invalid && error.message.contains("code"), "{error}");
    }
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn campo_com_nome_de_tipo_do_mongodb_nao_troca_o_valor() {
    let Some(mut lab) = Lab::new("dollar", &[stream("t", "t", &["_id"])]).await else { return };
    lab.options = Config::from_values([("shape", "document")]);
    let odd = [
        doc! { "_id": 1, "v": { "$oid": "65a1b2c3d4e5f60718293a4b" } },
        doc! { "_id": 2, "v": [{ "$date": "2024-01-01T00:00:00Z" }] },
        doc! { "_id": 3, "v": { "$numberLong": "7" } },
        // Nomes com cifrão que não são de um tipo passam.
        doc! { "_id": 4, "v": { "$ref": "outra", "$id": 1, "$set": { "a": 1 } } },
    ];
    // O driver leria estes nomes como tipos. O comando cru manda o documento como está.
    lab.source.run_command(doc! { "insert": "t", "documents": odd.to_vec() }).await.expect("insere");
    let running = lab.load(1, false).await.expect("carga");
    let saved = all(&lab.to("t"), &["document"]).await;
    for doc in &saved {
        let document = doc.get_document("document").expect("documento");
        let id = document.get_i32("_id").expect("id");
        assert_eq!(document, &odd[id as usize - 1], "o documento {id} mudou");
    }
    assert_eq!((saved.len(), lab.source_rejects.len()), (1, 3));
    assert_eq!(running.totals.imbalance(), 0);
    for reject in &lab.source_rejects {
        assert!(!reject.reason.contains("65a1") && reject.record.get("bson").is_some(), "{reject:?}");
    }
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sem_chave_o_que_foi_lido_duas_vezes_vira_um_aviso() {
    let Some(lab) = Lab::new("repeats", &[stream("people", "people", &[])]).await else { return };
    // Sem chave, o `_id` da origem precisa sair. Aqui só a leitura importa.
    fill(&lab, 1_200).await;
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    let take = async |running: &mut lab::Running| {
        let unit =
            tokio::time::timeout(Duration::from_secs(10), running.units.recv()).await.expect("passo").expect("passo");
        running.acked.send_replace(Some(unit.position.clone()));
        unit
    };
    take(&mut running).await;
    // Depois do ponto do change stream e antes de a cópia acabar.
    lab.from("people").insert_one(person(5_000)).await.expect("insere");
    let mut seen = 0;
    while seen < 1_202 {
        seen += take(&mut running).await.batches.iter().map(|b| b.len()).sum::<usize>();
    }
    let told = std::mem::take(&mut *lab.notices.lock().expect("trava"));
    assert_eq!(told.len(), 1, "o documento 5000 veio na cópia e no seguimento: {told:?}");
    assert!(told[0].message.contains("people") && !told[0].fix.is_empty());
    // O que vem depois da cópia chega uma vez só, e não avisa de novo.
    lab.from("people").insert_one(person(5_001)).await.expect("insere");
    while take(&mut running).await.batches.is_empty() {}
    assert!(lab.notices.lock().expect("trava").is_empty());
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn visao_sem_chave_que_recomeca_avisa() {
    let Some(mut lab) = Lab::new("view_again", &[stream("view", "view", &[])]).await else { return };
    fill(&lab, 2_000).await;
    lab.source
        .create_collection("view")
        .view_on("people")
        .pipeline([doc! { "$project": { "_id": 0 } }])
        .await
        .expect("visão");
    let mut running = lab.start(BATCH, 1, false).await.expect("começa");
    lab.step(&mut running).await.expect("entrega");
    running.crash();
    lab.load(2, false).await.expect("termina");
    assert!(lab.to("view").count_documents(doc! {}).await.expect("conta") > 2_000);
    let told = lab.notices.lock().expect("trava").clone();
    assert_eq!(told.len(), 1, "a parte lida antes da queda entrou de novo: {told:?}");
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn mudanca_depois_de_uma_pausa_sai_na_hora_e_as_seguintes_saem_juntas() {
    let Some(mut lab) = Lab::new("due", &people()).await else { return };
    fill(&lab, 10).await;
    lab.tuning.wait = Duration::from_millis(800);
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same("people", &["name"]).await).await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let filled = async |running: &mut lab::Running| loop {
        let unit =
            tokio::time::timeout(Duration::from_secs(10), running.units.recv()).await.expect("passo").expect("passo");
        let rows: usize = unit.batches.iter().map(|b| b.len()).sum();
        if rows > 0 {
            return rows;
        }
    };
    let start = Instant::now();
    lab.from("people").insert_one(person(100)).await.expect("insere");
    assert_eq!(filled(&mut running).await, 1);
    assert!(start.elapsed() < Duration::from_millis(500), "esperou {:?}", start.elapsed());
    for id in 101..105 {
        lab.from("people").insert_one(person(id)).await.expect("insere");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(filled(&mut running).await, 4, "as que vêm logo atrás saem juntas");
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn chaves_saem_com_as_opcoes_do_pipeline() {
    let Some(lab) = Lab::new("scan", &people()).await else { return };
    lab.from("people").insert_one(doc! { "_id": 1, "document": "um campo", "novo": 5 }).await.expect("insere");
    let scan = async |options: Config, key: &str| {
        let (out, mut batches) = tokio::sync::mpsc::channel(4);
        MongoDb.scan_keys(&lab.from, &options, "people", &[key.to_owned()], out).await.expect("lê");
        let batch = batches.recv().await.expect("lote");
        batch.column(0).as_string::<i32>().value(0).to_owned()
    };
    let whole = Config::from_values([("shape", "document")]);
    let text = scan(whole, "document").await;
    assert!(text.contains("\"novo\":5"), "a coluna document é o documento inteiro: {text}");
    assert_eq!(scan(Config::default(), "document").await, "um campo");
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn colecao_apagada_ou_trocada_no_meio_do_batch_nao_termina_como_completa() {
    let Some(mut lab) = Lab::new("swapped", &people()).await else { return };
    for (epoch, change) in [(1, "drop"), (2, "out")] {
        for people in [lab.from("people"), lab.to("people")] {
            people.drop().await.expect("limpa");
        }
        // Mais do que cabe em uma resposta do servidor, para a leitura precisar voltar à coleção.
        lab.from("people")
            .insert_many((0..30_000).map(|id| person(id).tap("pad", &"x".repeat(1_000))))
            .await
            .expect("insere");
        let mut running = lab.start(BATCH, epoch, true).await.expect("começa");
        lab.step(&mut running).await.expect("entrega");
        if change == "drop" {
            lab.from("people").drop().await.expect("apaga");
        } else {
            lab.from("other").insert_many((40_000..40_100).map(person)).await.expect("insere");
            lab.from("other").aggregate([doc! { "$out": "people" }]).await.map(|_| ()).expect("troca a coleção");
        }
        let error = running.failure().await;
        assert_eq!(error.kind, ErrorKind::PositionLost, "{change}: {error}");
        assert!(error.message.contains("people") && error.fix.is_some());
    }
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn eventos_pequenos_nao_esperam_o_prazo_de_um_destino_de_arquivos() {
    let Some(mut lab) = Lab::new("small", &people()).await else { return };
    fill(&lab, 10).await;
    // Como o BigQuery e os arquivos pedem, com uma espera menor para o teste.
    lab.tuning = pipedeck_core::driver::Tuning { rows: 1_000_000, bytes: 64 << 20, wait: Duration::from_secs(12) };
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same("people", &["name"]).await).await;
    lab.from("people").insert_many((100..50_100).map(|id| doc! { "_id": id })).await.expect("insere");
    let start = Instant::now();
    let mut seen = 0;
    while seen < 50_000 {
        let unit = tokio::time::timeout(Duration::from_secs(20), running.units.recv()).await.expect("passo");
        seen += unit.expect("passo").batches.iter().map(|b| b.len()).sum::<usize>();
    }
    assert!(start.elapsed() < Duration::from_secs(8), "esperou {:?}", start.elapsed());
    running.stop().await;
    lab.end().await;
}

/// Retomar longe do fim do oplog: o servidor lê tudo até lá antes de responder.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "espera mais de um minuto"]
async fn abertura_demorada_do_change_stream_nao_recomeca_para_sempre() {
    let _alone = lab::SERVER.write().await;
    let Some(address) = lab::address() else { return };
    let mut lab = Lab::at(&address, "far", &people()).await;
    fill(&lab, 10).await;
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    // A cópia precisa ter acabado, ou o documento novo viria por ela.
    while lab.step(&mut running).await.expect("entrega").expect("passo").copied.is_empty() {}
    running.crash();
    lab.from("people").insert_one(person(50)).await.expect("insere");
    let data =
        doc! { "failCommands": ["aggregate"], "blockConnection": true, "blockTimeMS": 63_000, "appName": "pipedeck" };
    let fault = doc! { "configureFailPoint": "failCommand", "mode": { "times": 1 }, "data": data };
    if lab.client.database("admin").run_command(fault).await.is_err() {
        eprintln!("O servidor não aceita falhas provocadas (enableTestCommands). O teste não rodou.");
        return lab.end().await;
    }
    let mut running = lab.start(CONTINUOUS, 2, false).await.expect("retoma");
    let arrives = async {
        while let Some(unit) = running.units.recv().await {
            if unit.batches.iter().any(|b| !b.is_empty()) {
                return true;
            }
        }
        false
    };
    let arrived = tokio::time::timeout(Duration::from_secs(80), arrives).await.expect("prazo");
    assert!(arrived, "{:?}", (&mut running.task).await);
    running.stop().await;
    lab.end().await;
}

/// Tira do caminho o documento que segurava o valor único, depois de a recusa já estar guardada.
struct Unblocks<'a>(lab::Sink, &'a mongodb::Collection<Document>);

#[async_trait::async_trait]
impl pipedeck_core::driver::RejectSink for Unblocks<'_> {
    async fn reject(&self, rows: Vec<pipedeck_core::driver::RowReject>) -> pipedeck_core::Result<Commit> {
        self.1.delete_one(doc! { "_id": 90 }).await.expect("apaga");
        self.0.reject(rows).await
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn linha_recusada_continua_recusada_quando_a_entrega_se_repete() {
    let _alone = lab::SERVER.write().await;
    let Some(address) = lab::address() else { return };
    let lab = Lab::at(&address, "sticky", &table(&["id"])).await;
    let admin = lab.client.database("admin");
    let unique =
        IndexModel::builder().keys(doc! { "name": 1 }).options(IndexOptions::builder().unique(true).build()).build();
    lab.to("t").create_index(unique).await.expect("índice");
    lab.to("t").insert_one(doc! { "_id": 90, "id": 90_i64, "name": "b" }).await.expect("insere");
    let mut destination = lab.destination(1).await;
    destination.recover().await.expect("assume");
    // A transação não coube, e a entrega volta em partes.
    let position = format!("{}._pipedeck_commits", lab.target.name());
    let data = doc! { "failCommands": ["update"], "errorCode": 388, "appName": "pipedeck", "namespace": position };
    let fault = doc! { "configureFailPoint": "failCommand", "mode": { "times": 1 }, "data": data };
    if admin.run_command(fault).await.is_err() {
        eprintln!("O servidor não aceita falhas provocadas (enableTestCommands). O teste não rodou.");
        return lab.end().await;
    }
    let next = delivery(1, 1, &["id"], vec![inserts(&[1, 2, 3], &["a", "b", "c"])]);
    let sink = lab::Sink { commit: next.commit.clone(), rows: lab.refused.clone() };
    destination.write(next, &Unblocks(sink, &lab.to("t"))).await.expect("grava");
    assert_eq!(names(&lab).await, pairs(&[(1, "a"), (3, "c")]), "a linha 2 já está na fila de erros");
    let last = lab.destination(2).await.recover().await.expect("reabre").expect("entrega");
    assert_eq!((last.totals.delivered, last.totals.rejected), (2, 1));
    lab.end().await;
}

/// `cargo test -p pipedeck-mongodb --test real -- --ignored --nocapture linhas_por_segundo`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "medida de velocidade"]
async fn linhas_por_segundo() {
    let Some(mut lab) = Lab::new("speed", &[stream("big", "big", &["_id"])]).await else { return };
    let docs = (0..200_000_i64).map(|n| {
        doc! { "_id": n, "name": format!("Pessoa {n}"), "email": format!("pessoa{n}@exemplo.com"), "amount": n as f64 * 1.37,
               "active": n % 2 == 0, "at": BsonDate::from_millis(1_704_067_200_000 + n), "tags": ["a", "b"] }
    });
    lab.from("big").insert_many(docs).await.expect("insere");
    lab.tuning = lab.destination(0).await.tuning();
    for (epoch, label) in [(1, "coleção nova"), (2, "por cima da coleção cheia")] {
        let start = Instant::now();
        lab.load(epoch, epoch > 1).await.expect("termina");
        let took = start.elapsed().as_secs_f64();
        println!("200 mil documentos, {label}: {took:.2} s, {:.0} por segundo", 2e5 / took);
    }
    assert_eq!(lab.to("big").count_documents(doc! {}).await.expect("conta"), 200_000);
    lab.end().await;
}
