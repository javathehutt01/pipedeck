//! A leitura e a gravação de ponta a ponta.

mod lab;
mod odd;

use std::{io::Write, sync::Arc, time::Duration};

use arrow::{
    array::{
        ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Decimal256Array, Float64Array, Int16Array,
        Int64Array, RecordBatch, StringArray, Time64MicrosecondArray, TimestampMicrosecondArray, UInt8Array,
        UInt64Array,
    },
    datatypes::{DataType, Field, Schema, i256},
};
use chrono::Utc;
use lab::{Lab, Sink, each, ids, lines, rejects, s3_config};
use object_store::{ObjectStoreExt, memory::InMemory};
use pipedeck_core::{
    ChangeBatch, Commit, Config, ErrorKind, Position,
    change::{LOGICAL_TYPE, Totals},
    driver::{CheckScope, Delivery, Destination, Driver, SourceEnd, TableChanges, Tuning},
    json::json_field,
    model::{CheckState, Op, Role, SyncMode},
};
use serde_json::json;
use tokio::sync::mpsc;

use crate::{
    S3, check,
    conn::{Place, Store},
    folder::{File, Reached},
    format::Choice,
    keys,
    read::{Event, start},
};

fn gzip(text: &str) -> Vec<u8> {
    let mut out = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    out.write_all(text.as_bytes()).expect("gzip");
    out.finish().expect("gzip")
}
fn jsonl(ids: std::ops::Range<u64>) -> String {
    ids.map(|i| format!("{{\"id\":{i},\"nome\":\"Pessoa {i}\"}}\n")).collect()
}
fn csv(ids: std::ops::Range<u64>) -> String {
    std::iter::once("id,nome\n".to_owned()).chain(ids.map(|i| format!("{i},\"Pessoa, {i}\"\n"))).collect()
}
fn parquet(ids: std::ops::Range<u64>) -> Vec<u8> {
    let names: ArrayRef = Arc::new(ids.clone().map(|i| Some(format!("Pessoa {i}"))).collect::<StringArray>());
    let ids: ArrayRef = Arc::new(ids.map(|i| i as i64).collect::<Int64Array>());
    let rows = RecordBatch::try_from_iter([("id", ids), ("nome", names)]).expect("lote");
    // Grupos pequenos, para a leitura fazer mais de um pedido.
    let properties =
        parquet::file::properties::WriterProperties::builder().set_max_row_group_row_count(Some(7)).build();
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(Vec::new(), rows.schema(), Some(properties)).expect("parquet");
    writer.write(&rows).expect("parquet");
    writer.into_inner().expect("parquet")
}
/// A data do arquivo decide a ordem, e alguns serviços só guardam milissegundos.
async fn tick() {
    tokio::time::sleep(Duration::from_millis(15)).await;
}
fn upto(n: u64) -> Vec<u64> {
    (0..n).collect()
}

/// Uma entrega montada à mão.
fn delivery(seq: u64, epoch: i64, rows: RecordBatch) -> (Delivery, Sink) {
    let commit = Commit {
        epoch,
        seq,
        position: Position(json!({"seq": seq})),
        totals: Totals::default(),
        load: 1,
        at: Utc::now(),
    };
    let sink = Sink { commit: commit.clone(), rows: Arc::default(), broken: false };
    let batches = vec![ChangeBatch::inserts("in", rows, "x")];
    (Delivery { commit, tables: vec![TableChanges { target: "out".into(), keys: vec!["id".into()], batches }] }, sink)
}
fn numbers(ids: std::ops::Range<i64>) -> RecordBatch {
    let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(ids));
    RecordBatch::try_from_iter([("id", ids)]).expect("lote")
}

#[tokio::test(flavor = "multi_thread")]
async fn formatos_misturados_saem_em_ordem_com_as_linhas_quebradas_a_parte() {
    each("mistura", async |lab: &mut Lab| {
        lab.put("in/a.csv.gz", gzip(&csv(0..25))).await;
        tick().await;
        let broken = format!("{}{{quebrada 529\n\n{}", jsonl(25..30), jsonl(30..50));
        lab.put("in/b/b.jsonl.zst", zstd::bulk::compress(broken.as_bytes(), 3).expect("zstd")).await;
        tick().await;
        lab.put("in/c.parquet", parquet(50..75)).await;
        tick().await;
        lab.put("in/d.csv", "id,nome\n75,ok\n76\n77,ok,sobra\n78,\"duas\nlinhas\"\n79,\n").await;
        lab.put("in/_SUCCESS", "x").await;
        lab.put("in/leia-me.txt", "x").await;
        let (units, end) = lab.source(SyncMode::Batch, None, 4).all().await;
        assert_eq!(end.expect("fim"), SourceEnd::Finished);
        let lines = lines(&units);
        let expected: Vec<u64> = (0..76).chain([78, 79]).collect();
        assert_eq!(ids(&lines), expected);
        assert_eq!((&lines[0]["nome"], &lines[75]["nome"]), (&json!("Pessoa, 0"), &json!("ok")));
        assert_eq!((&lines[76]["nome"], &lines[77]["nome"]), (&json!("duas\nlinhas"), &json!(null)));
        let rejects = rejects(&units);
        let origins: Vec<&str> = rejects.iter().map(|r| r.origin.rsplit('/').next().expect("nome")).collect();
        assert_eq!(origins, ["b.jsonl.zst, linha 6", "d.csv, linha 3", "d.csv, linha 4", "leia-me.txt, linha 0"]);
        assert!(rejects.iter().all(|r| !r.reason.contains("529")));
        assert_eq!(units.last().expect("fim").copied.len(), 1);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn queda_no_meio_de_um_arquivo_retoma_na_linha_certa() {
    each("meio", async |lab: &mut Lab| {
        lab.put("in/a.jsonl.gz", gzip(&jsonl(0..95))).await;
        tick().await;
        lab.put("in/b.csv", csv(95..190)).await;
        tick().await;
        lab.put("in/c.parquet", parquet(190..285)).await;
        let mut seen = Vec::new();
        let mut from = None;
        // Cada volta lê três passos e some. A posição do último é tudo o que sobra.
        for _ in 0..100 {
            let mut reading = lab.source(SyncMode::Batch, from.clone(), 1);
            for _ in 0..3 {
                let Some(unit) = reading.next().await else { break };
                from = Some(unit.position.clone());
                seen.extend(ids(&lines(&[unit])));
            }
            reading.task.abort();
            if seen.len() >= 285 {
                break;
            }
        }
        assert_eq!(seen, upto(285));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn arquivo_que_muda_no_meio_recomeca_na_versao_nova() {
    each("muda", async |lab: &mut Lab| {
        lab.put("in/a.jsonl", jsonl(0..95)).await;
        let mut reading = lab.source(SyncMode::Batch, None, 1);
        let first = reading.next().await.expect("passo");
        reading.task.abort();
        assert_eq!(ids(&lines(std::slice::from_ref(&first))).len(), 10);
        tick().await;
        lab.put("in/a.jsonl", jsonl(1000..1040)).await;
        let (units, _) = lab.source(SyncMode::Batch, Some(first.position), 4).all().await;
        assert_eq!(ids(&lines(&units)), (1000..1040).collect::<Vec<_>>());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn arquivo_trocado_entre_a_lista_e_a_leitura_e_percebido() {
    each("troca", async |lab: &mut Lab| {
        for (name, old, new) in [
            ("in/a.jsonl", jsonl(0..5).into_bytes(), jsonl(50..70).into_bytes()),
            ("in/b.parquet", parquet(0..5), parquet(50..70)),
        ] {
            lab.put(name, old).await;
            let listed = File::from(lab.store.inner.head(&lab.path(name)).await.expect("existe"));
            lab.put(name, new).await;
            let choice = Choice::new(&Config::default()).expect("opções");
            let mut events = start(&lab.store, listed.clone(), 3, choice, lab.tuning);
            let (mut changed, mut rows) = (0, 0);
            loop {
                match events.recv().await.expect("evento").expect("sem erro") {
                    Event::Changed(file) => {
                        assert_ne!(file.id(), listed.id());
                        changed += 1;
                    }
                    Event::Piece(piece) => rows += piece.rows(),
                    Event::End => break,
                    Event::Gone => panic!("o arquivo existe"),
                }
            }
            assert_eq!((changed, rows), (1, 20), "{name}");
            lab.remove(name).await;
            let mut events = start(&lab.store, listed, 0, choice, lab.tuning);
            assert!(matches!(events.recv().await, Some(Ok(Event::Gone))));
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn continuo_acha_arquivo_novo_e_arquivo_que_mudou() {
    each("novo", async |lab: &mut Lab| {
        lab.put("in/a.jsonl", jsonl(0..5)).await;
        let mut reading = lab.source(SyncMode::Continuous, None, 4);
        let mut seen = Vec::new();
        let mut copied = 0;
        while copied == 0 {
            let unit = reading.next().await.expect("passo");
            copied += unit.copied.len();
            seen.extend(ids(&lines(&[unit])));
        }
        tick().await;
        lab.put("in/b.jsonl", jsonl(5..10)).await;
        lab.put("in/a.jsonl", jsonl(20..22)).await;
        while seen.len() < 12 {
            seen.extend(ids(&lines(&[reading.next().await.expect("passo")])));
        }
        seen.sort_unstable();
        assert_eq!(seen, (0..10).chain(20..22).collect::<Vec<_>>());
        // Nada se repete nas voltas seguintes.
        let more = tokio::time::timeout(Duration::from_millis(2500), reading.units.recv()).await;
        assert!(more.is_err(), "{more:?}");
        reading.stop().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pasta_vazia_e_arquivo_cortado_param_com_motivo() {
    each("para", async |lab: &mut Lab| {
        let (_, end) = lab.source(SyncMode::Batch, None, 4).all().await;
        assert_eq!(end.expect_err("vazia").kind, ErrorKind::NotFound);
        let mut cut = gzip(&jsonl(0..1000));
        cut.truncate(cut.len() / 2);
        lab.put("in/a.jsonl.gz", cut).await;
        let (_, end) = lab.source(SyncMode::Batch, None, 100).all().await;
        assert_eq!(end.expect_err("cortado").kind, ErrorKind::Data);
        lab.put("in/a.jsonl.gz", gzip(&jsonl(0..3))).await;
        lab.put("in/b.parquet", "não é").await;
        let (_, end) = lab.source(SyncMode::Batch, None, 100).all().await;
        assert_eq!(end.expect_err("não é Parquet").kind, ErrorKind::Data);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn colunas_saem_de_varios_arquivos() {
    each("colunas", async |lab: &mut Lab| {
        lab.put("in/a.jsonl", "{\"id\":1,\"v\":1}\n").await;
        tick().await;
        lab.put("in/b.jsonl", "{\"id\":2,\"v\":1.5,\"novo\":{\"n\":1.10}}\n").await;
        // Um registro por passo: o primeiro sai antes de o segundo arquivo ser lido.
        lab.tuning.rows = 1;
        let (units, _) = lab.source(SyncMode::Batch, None, 4).all().await;
        assert!(rejects(&units).is_empty());
        assert!(units[0].batches[0].rows.column_by_name("novo").is_some());
        let lines = lines(&units);
        assert_eq!((&lines[0]["v"], &lines[1]["v"]), (&json!(1.0), &json!(1.5)));
        assert_eq!(lines[1]["novo"], json!("{\"n\":1.10}"));
    })
    .await;
}

fn everything() -> RecordBatch {
    let logical = |name: &str, kind: &str| {
        Field::new(name, DataType::Utf8, true).with_metadata([(LOGICAL_TYPE.to_owned(), kind.to_owned())])
    };
    let columns: Vec<(Field, ArrayRef)> = vec![
        (Field::new("id", DataType::Int64, false), Arc::new(Int64Array::from(vec![1, i64::MIN]))),
        (Field::new("b", DataType::Boolean, true), Arc::new(BooleanArray::from(vec![Some(true), None]))),
        (Field::new("s", DataType::Int16, true), Arc::new(Int16Array::from(vec![Some(-7), None]))),
        (Field::new("u", DataType::UInt64, true), Arc::new(UInt64Array::from(vec![Some(u64::MAX), None]))),
        (Field::new("f", DataType::Float64, true), Arc::new(Float64Array::from(vec![Some(f64::NAN), None]))),
        (
            Field::new("d", DataType::Decimal128(38, 10), true),
            Arc::new(
                Decimal128Array::from(vec![Some(i128::from(i64::MAX) * 1000), None])
                    .with_precision_and_scale(38, 10)
                    .expect("decimal"),
            ),
        ),
        (
            Field::new("g", DataType::Decimal256(76, 20), true),
            Arc::new(
                Decimal256Array::from(vec![Some(i256::from_i128(i128::MAX)), None])
                    .with_precision_and_scale(76, 20)
                    .expect("decimal"),
            ),
        ),
        (Field::new("t", DataType::Utf8, true), Arc::new(StringArray::from(vec![Some("ação, \"x\"\n"), None]))),
        (Field::new("y", DataType::Binary, true), Arc::new(BinaryArray::from(vec![Some(&[0_u8, 255][..]), None]))),
        (Field::new("dt", DataType::Date32, true), Arc::new(Date32Array::from(vec![Some(-1), None]))),
        (
            Field::new("h", DataType::Time64(arrow::datatypes::TimeUnit::Microsecond), true),
            Arc::new(Time64MicrosecondArray::from(vec![Some(86_399_999_999), None])),
        ),
        (
            Field::new("n", DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None), true),
            Arc::new(TimestampMicrosecondArray::from(vec![Some(-1), None])),
        ),
        (
            Field::new("z", DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, Some("UTC".into())), true),
            Arc::new(TimestampMicrosecondArray::from(vec![Some(1_700_000_000_123_456), None]).with_timezone("UTC")),
        ),
        (json_field("j", true), Arc::new(StringArray::from(vec![Some("{\"n\":1.10}"), None]))),
        (logical("uu", "uuid"), Arc::new(StringArray::from(vec![Some("8c4e6f0a-0000-4000-8000-000000000001"), None]))),
        (
            logical("dd", "decimal"),
            Arc::new(StringArray::from(vec![Some("1.000000000000000000000000000000000000000000001"), None])),
        ),
    ];
    let (fields, columns): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("lote")
}

#[tokio::test(flavor = "multi_thread")]
async fn posicao_de_outro_lugar_para_o_pipeline() {
    each("lugar", async |lab: &mut Lab| {
        let place = |name: &str, endpoint: &str| Place { name: name.into(), endpoint: endpoint.into() };
        lab.store.place = place("s3://loja/", "");
        // Uma posição que ainda não leu nada serve em qualquer lugar.
        let empty = Reached::default().write().expect("posição");
        lab.put("in/a.jsonl", jsonl(0..5)).await;
        let (units, end) = lab.source(SyncMode::Batch, Some(empty), 4).all().await;
        end.expect("lê");
        assert_eq!(ids(&lines(&units)), upto(5));
        let from = units.last().expect("passo").position.clone();
        let resume = async |lab: &Lab| {
            let (units, end) = lab.source(SyncMode::Batch, Some(from.clone()), 4).all().await;
            end.map(|_| lines(&units).len())
        };
        assert_eq!(resume(lab).await.expect("o mesmo lugar"), 0);
        // Os arquivos são os mesmos. Mesmo assim, outro bucket é outro lugar.
        lab.store.place = place("s3://outra/", "");
        let error = resume(lab).await.expect_err("outro bucket");
        assert!(error.kind == ErrorKind::PositionLost && error.fix.is_some(), "{error:?}");
        // Um proxy na frente do mesmo serviço mostra os mesmos arquivos.
        lab.store.place = place("s3://loja/", "https://proxy");
        assert_eq!(resume(lab).await.expect("o mesmo lugar por outro endereço"), 0);
        // Outro servidor com um bucket de mesmo nome tem uma cópia dos arquivos, com outra data.
        lab.remove("in/a.jsonl").await;
        tick().await;
        lab.put("in/a.jsonl", format!("{}\n", jsonl(0..5))).await;
        assert_eq!(resume(lab).await.expect_err("outro servidor").kind, ErrorKind::PositionLost);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_ultima_entrega_volta_ao_reabrir() {
    each("reabre", async |lab: &mut Lab| {
        let mut destination = lab.destination(1);
        assert!(destination.recover().await.expect("assume").is_none());
        for seq in 1..=2 {
            let (delivery, sink) = delivery(seq, 1, numbers(1..4));
            destination.write(delivery, &sink).await.expect("grava");
        }
        let mut again = lab.destination(2);
        // O motor confia nesta promessa para notar um destino que perdeu entregas.
        assert!(again.keeps_commits());
        let last = again.recover().await.expect("assume").expect("a última entrega");
        assert_eq!((last.seq, last.load, last.position.0), (2, 1, json!({"seq": 2})));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn todos_os_tipos_voltam_iguais_do_parquet() {
    each("tipos", async |lab: &mut Lab| {
        for compression in ["zstd", "gzip", "none"] {
            lab.output = Config::from_values([("compression", compression)]);
            let mut destination = lab.destination(1);
            let seq = destination.recover().await.expect("assume").map_or(0, |c| c.seq);
            let (delivery, sink) = delivery(seq + 1, 1, everything());
            destination.write(delivery, &sink).await.expect("grava");
            lab.streams[0].source = "out".into();
            let (units, end) = lab.source(SyncMode::Batch, None, 4).all().await;
            end.expect("lê");
            let batch = units.iter().flat_map(|u| &u.batches).next().expect("lote");
            assert_eq!(batch.rows, everything());
            for name in lab.names("out").await {
                lab.remove(&name).await;
            }
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn exclusao_vira_linha_com_a_operacao_em_todo_formato() {
    each("apaga", async |lab: &mut Lab| {
        for (format, compression) in
            [("parquet", "zstd"), ("jsonl", "gzip"), ("jsonl", "zstd"), ("csv", "none"), ("csv", "gzip")]
        {
            lab.output = Config::from_values([("format", format), ("compression", compression), ("partition", "hour")]);
            let mut destination = lab.destination(1);
            let seq = destination.recover().await.expect("assume").map_or(0, |c| c.seq);
            let (mut delivery, sink) = delivery(seq + 1, 1, numbers(1..4));
            delivery.tables[0].batches[0].ops = UInt8Array::from(vec![0, 1, 2]);
            destination.write(delivery, &sink).await.expect("grava");
            let names = lab.names("out").await;
            assert!(names[0].starts_with("out/date=20") && names[0].contains("/hour="), "{names:?}");
            lab.streams[0].source = "out".into();
            let (units, end) = lab.source(SyncMode::Batch, None, 4).all().await;
            end.expect("lê");
            let batch = units.iter().flat_map(|u| &u.batches).next().expect("lote");
            assert_eq!(batch.ops.values(), &[Op::Insert as u8, Op::Update as u8, Op::Delete as u8], "{format}");
            assert!(batch.schema().fields().iter().all(|f| !f.name().starts_with("_pipedeck")));
            lab.remove(&names[0]).await;
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn arquivo_grande_vai_em_partes() {
    each("grande", async |lab: &mut Lab| {
        lab.output = Config::from_values([("format", "jsonl"), ("compression", "none")]);
        let mut destination = lab.destination(1);
        destination.recover().await.expect("assume");
        let text: ArrayRef = Arc::new(StringArray::from_iter_values((0..200).map(|i| format!("{i}").repeat(50_000))));
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..200));
        let rows = RecordBatch::try_from_iter([("id", ids), ("t", text)]).expect("lote");
        let (delivery, sink) = delivery(1, 1, rows);
        let receipt = destination.write(delivery, &sink).await.expect("grava");
        assert!(receipt.bytes > 20 << 20, "{}", receipt.bytes);
        let lines = lab.lines("out").await;
        assert_eq!(ids_of(&lines), upto(200));
        assert_eq!(lines[199]["t"].as_str().map(str::len), Some(150_000));
    })
    .await;
}
fn ids_of(lines: &[serde_json::Value]) -> Vec<u64> {
    ids(lines)
}

#[tokio::test(flavor = "multi_thread")]
async fn queda_antes_de_confirmar_apaga_e_grava_de_novo() {
    each("antes", async |lab: &mut Lab| {
        lab.put("in/a.jsonl", jsonl(0..10)).await;
        let mut running = lab.start(1).await.expect("começa");
        let mut unit = running.reading.next().await.expect("passo");
        // Uma coluna que não veio recusa as linhas, e guardar a recusa é o ponto entre os arquivos e a confirmação.
        let mut lacking = unit.batches[0].clone();
        lacking.unset = Arc::from(["foto".to_owned()]);
        unit.batches.push(lacking);
        let error = lab.deliver(&mut running, &unit, true).await.expect_err("cai");
        assert_eq!(error.message, "caiu no meio");
        let lost = lab.names("out").await;
        assert_eq!(lost.len(), 1);
        drop(running);
        // Assumir já apaga, sem esperar a próxima entrega.
        let running = lab.start(2).await.expect("assume");
        assert_eq!(lab.names("out").await, [""; 0]);
        drop(running);
        let running = lab.load(3).await.expect("retoma");
        assert_eq!(ids(&lab.lines("out").await), upto(10));
        let names = lab.names("out").await;
        assert!(!names.contains(&lost[0]), "{names:?}");
        // Um envio perdido do worker velho chega agora, e a próxima entrega o apaga.
        lab.put(&lost[0], "atrasado").await;
        let mut destination = running.destination;
        let (delivery, sink) = delivery(running.seq + 1, 3, numbers(10..12));
        destination.write(delivery, &sink).await.expect("grava");
        assert!(!lab.names("out").await.contains(&lost[0]));
        assert_eq!(ids(&lab.lines("out").await), upto(12));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn queda_depois_de_confirmar_nao_repete() {
    each("depois", async |lab: &mut Lab| {
        lab.put("in/a.csv", csv(0..100)).await;
        // Cada volta entrega dois passos e some sem contar a ninguém. A posição só existe no bucket.
        for epoch in 1..=3 {
            let mut running = lab.start(epoch).await.expect("retoma");
            for _ in 0..2 {
                lab.step(&mut running).await.expect("entrega");
            }
        }
        let running = lab.load(4).await.expect("termina");
        assert_eq!((running.totals.read, running.totals.imbalance()), (100, 0));
        assert_eq!(ids(&lab.lines("out").await), upto(100));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn worker_velho_nao_confirma_e_o_arquivo_dele_some() {
    each("velho", async |lab: &mut Lab| {
        let mut old = lab.destination(1);
        old.recover().await.expect("assume");
        let (first, sink) = delivery(1, 1, numbers(0..3));
        old.write(first, &sink).await.expect("grava");
        let mut new = lab.destination(2);
        assert_eq!(new.recover().await.expect("assume").expect("entrega").seq, 1);
        let (lost, sink) = delivery(2, 1, numbers(100..103));
        assert_eq!(old.write(lost, &sink).await.expect_err("o velho não grava").kind, ErrorKind::Fenced);
        assert_eq!(lab.destination(1).recover().await.expect_err("nem assume").kind, ErrorKind::Fenced);
        let (next, sink) = delivery(2, 2, numbers(3..6));
        new.write(next, &sink).await.expect("o novo grava");
        assert_eq!(ids(&lab.lines("out").await), upto(6));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn dois_donos_ao_mesmo_tempo_so_um_confirma() {
    each("corrida", async |lab: &mut Lab| {
        // O velho já anunciou os arquivos e está enviando quando o novo assume: só a condição na gravação do controle
        // separa os dois.
        let mut old = lab.destination(1);
        old.recover().await.expect("assume");
        let (slow, sink) = delivery(1, 1, numbers(100..103));
        struct Steal<'a>(&'a Lab, Sink);
        #[async_trait::async_trait]
        impl pipedeck_core::driver::RejectSink for Steal<'_> {
            async fn reject(&self, _: Vec<pipedeck_core::driver::RowReject>) -> pipedeck_core::Result<Commit> {
                let taken = self.0.destination(2).recover().await?;
                assert!(taken.is_none());
                Ok(self.1.commit.clone())
            }
        }
        let mut slow = slow;
        let mut lacking = slow.tables[0].batches[0].clone();
        lacking.unset = Arc::from(["foto".to_owned()]);
        slow.tables[0].batches.push(lacking);
        let error = old.write(slow, &Steal(lab, sink)).await.expect_err("perdeu");
        assert_eq!(error.kind, ErrorKind::Fenced);
        assert!(lab.names("out").await.is_empty());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn teste_de_conexao_e_chaves() {
    each("teste", async |lab: &mut Lab| {
        lab.put("in/a.jsonl", jsonl(0..50)).await;
        tick().await;
        lab.put("in/b.jsonl", "{\"id\":7,\"_pipedeck_op\":\"delete\"}\n{\"nome\":\"sem id\"}\n").await;
        for role in [Role::Source, Role::Destination] {
            let scope = CheckScope { mode: None, objects: vec!["in".into()] };
            let checks = check::run(Ok(lab.store.clone()), role, &scope).await;
            assert!(checks.iter().all(|c| c.state == CheckState::Ok), "{checks:?}");
        }
        assert!(lab.names("_pipedeck").await.is_empty(), "o arquivo de teste ficou");
        let scope = CheckScope { mode: None, objects: vec!["nenhuma".into()] };
        let checks = check::run(Ok(lab.store.clone()), Role::Source, &scope).await;
        assert_eq!(checks.last().expect("item").state, CheckState::Failed);
        let (out, mut batches) = mpsc::channel(10);
        keys::scan(&lab.store, &Config::default(), "in", &["id".into()], &out).await.expect("chaves");
        drop(out);
        let (mut found, mut nulls) = (Vec::new(), 0);
        while let Some(batch) = batches.recv().await {
            if batch.column(0).null_count() > 0 {
                nulls += batch.num_rows();
                continue;
            }
            found.extend(ids(&pipedeck_core::json::encode_rows(&batch, 0..batch.num_rows()).expect("linhas")));
        }
        found.sort_unstable();
        assert_eq!(found, (0..50).filter(|i| *i != 7).collect::<Vec<_>>());
        assert_eq!(nulls, 1);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn conector_lista_pastas_e_separa_as_falhas() {
    let Ok(url) = std::env::var("PIPEDECK_TEST_S3") else { return };
    let mut config = s3_config(&url);
    let prefix = format!("lista-{}", Utc::now().timestamp_micros());
    config.values.insert("prefix".into(), prefix.clone());
    let store = Store::open(crate::conn::Flavor::S3, &config).expect("bucket");
    let put = async |name: &str, text: &str| {
        let path = store.at(name).expect("nome").expect("nome");
        store.inner.put(&path, text.to_owned().into()).await.expect("grava");
        path
    };
    let paths = [
        put("pedidos/a.jsonl", &jsonl(0..9)).await,
        put("_oculta/a.jsonl", "x").await,
        put("solto.csv", "id\n1\n").await,
    ];
    let names: Vec<String> = S3.discover(&config).await.expect("lista").into_iter().map(|o| o.name).collect();
    assert_eq!(names, [".", "pedidos"]);
    assert_eq!(S3.sample(&config, &Config::default(), "pedidos", 4).await.expect("amostra").len(), 4);
    for path in &paths {
        store.inner.delete(path).await.expect("apaga");
    }
    let failure = async |change: &dyn Fn(&mut Config)| {
        let mut wrong = config.clone();
        change(&mut wrong);
        S3.discover(&wrong).await.expect_err("falha").kind
    };
    let secret = failure(&|c| c.secrets.extend(Config::default().with_secret("secret_key", "outra").secrets)).await;
    assert_eq!(secret, ErrorKind::Denied);
    assert_eq!(failure(&|c| _ = c.values.insert("bucket".into(), "nao-existe".into())).await, ErrorKind::NotFound);
    let away = failure(&|c| _ = c.values.insert("endpoint".into(), "http://127.0.0.1:1".into())).await;
    assert_eq!(away, ErrorKind::Unavailable);
}

#[tokio::test]
async fn nome_de_controle_nao_serve_de_saida() {
    let store = Store::new(Arc::new(InMemory::new()), "").expect("memória");
    let plan = |target: &str| pipedeck_core::driver::DestinationPlan {
        pipeline: pipedeck_core::driver::PipelineKey { id: "x".into(), slug: "x".into() },
        epoch: 1,
        streams: vec![pipedeck_core::model::StreamSpec { source: "a".into(), target: target.into(), keys: vec![] }],
        options: Config::default(),
        track_load: false,
        written: Vec::new(),
    };
    for bad in ["_pipedeck/x", "a/../b", ".", "a/_b"] {
        assert!(crate::dest::FileDestination::new(store.clone(), plan(bad)).is_err(), "{bad}");
    }
    assert!(crate::dest::FileDestination::new(store, plan("loja/pedidos")).is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn muitos_arquivos_pequenos_viram_poucos_passos() {
    each("muitos", async |lab: &mut Lab| {
        for i in 0..60 {
            lab.put(&format!("in/{i:03}.jsonl"), jsonl(i..i + 1)).await;
        }
        lab.tuning = Tuning { rows: 20, wait: Duration::from_secs(5), ..lab.tuning };
        let (units, _) = lab.source(SyncMode::Batch, None, 4).all().await;
        let mut seen = ids(&lines(&units));
        seen.sort_unstable();
        assert_eq!(seen, upto(60));
        assert!(units.len() <= 4, "{} passos", units.len());
    })
    .await;
}

#[test]
fn as_tres_origens_declaram_que_um_arquivo_pode_vencer() {
    let all = [S3.expiry(), crate::Gcs.expiry(), crate::AzureBlob.expiry()];
    assert!(all.iter().all(|fix| fix.is_some_and(|f| f.contains("arquivos antigos"))), "{all:?}");
}
