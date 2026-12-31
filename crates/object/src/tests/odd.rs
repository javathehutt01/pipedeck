//! O que um serviço de verdade faz de estranho, com um serviço de mentira que faz só isso.

use std::{
    fmt,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use arrow::{
    array::{
        ArrayRef, Float64Array, Int32Array, Int32Builder, Int64Array, MapBuilder, RecordBatch, StringArray,
        StringBuilder, StructArray, TimestampNanosecondArray,
    },
    datatypes::{DataType, Field},
};
use async_trait::async_trait;
use chrono::Utc;
use futures::stream::BoxStream;
use object_store::{
    CopyOptions, Error as StoreError, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, path::Path,
};
use parquet::{
    data_type::{Int96, Int96Type},
    file::{properties::WriterProperties, writer::SerializedFileWriter},
    schema::parser::parse_message_type,
};
use pipedeck_core::{
    ChangeBatch, Config, ErrorKind,
    driver::{CheckScope, Destination, Driver, SourceEnd, Tuning},
    json::json_field,
    model::{CheckState, Op, Role, SyncMode},
};
use serde_json::json;

use super::{delivery, jsonl, tick};
use super::{
    lab::{Lab, each, ids, lines, rejects},
    numbers, upto,
};
use crate::{
    S3, check,
    columns::normalize,
    control::{Abandoned, Control},
    encode::encode,
    folder::File,
    format::{Choice, Format, Packing},
    read::{Event, start},
};

#[derive(Debug, Clone, Copy, PartialEq)]
enum Quirk {
    /// Um arquivo cujo nome termina assim demora para chegar.
    Slow(&'static str),
    /// Aceita gravar por cima de qualquer versão. Só respeita "crie se não existe".
    ForgetsVersions,
    /// A lista tem milissegundos, e a resposta sobre um arquivo só tem segundos, como no GCS e no MinIO.
    CoarseHead,
    /// Nenhuma versão serve, como atrás de um proxy que troca o código dela.
    NeverMatches,
}

#[derive(Debug)]
struct Odd {
    inner: Arc<dyn ObjectStore>,
    quirk: Quirk,
    gets: AtomicUsize,
}

impl Odd {
    fn put(lab: &mut Lab, quirk: Quirk) -> Arc<Self> {
        let odd = Arc::new(Self { inner: Arc::clone(&lab.store.inner), quirk, gets: AtomicUsize::new(0) });
        lab.store.inner = Arc::clone(&odd) as Arc<dyn ObjectStore>;
        odd
    }
}

impl fmt::Display for Odd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

#[async_trait]
impl ObjectStore for Odd {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        mut opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        match self.quirk {
            Quirk::Slow(end) if path.as_ref().ends_with(end) => tokio::time::sleep(Duration::from_millis(100)).await,
            Quirk::ForgetsVersions if matches!(opts.mode, PutMode::Update(_)) => opts.mode = PutMode::Overwrite,
            _ => {}
        }
        self.inner.put_opts(path, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, opts).await
    }
    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        if self.quirk == Quirk::NeverMatches && options.if_match.is_some() {
            return Err(StoreError::Precondition { path: path.to_string(), source: "outra versão".into() });
        }
        let mut got = self.inner.get_opts(path, options).await?;
        if self.quirk == Quirk::CoarseHead {
            let seconds = got.meta.last_modified.timestamp();
            got.meta.last_modified = chrono::DateTime::from_timestamp(seconds, 0).expect("data");
        }
        Ok(got)
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(paths)
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn nova_tentativa_com_a_mesma_posse_nao_apaga_o_que_gravou() {
    each("tentativa", async |lab: &mut Lab| {
        lab.put("in/a.jsonl", jsonl(0..10)).await;
        // O supervisor tenta de novo com a mesma posse: o dono e a entrega têm os mesmos números.
        let mut running = lab.start(1).await.expect("começa");
        let mut unit = running.reading.next().await.expect("passo");
        let mut lacking = unit.batches[0].clone();
        lacking.unset = Arc::from(["foto".to_owned()]);
        unit.batches.push(lacking);
        lab.deliver(&mut running, &unit, true).await.expect_err("cai");
        let lost = lab.names("out").await;
        drop(running);
        lab.load(1).await.expect("tenta de novo");
        assert_eq!(ids(&lab.lines("out").await), upto(10));
        // Um envio perdido da primeira tentativa não pode cair em cima do arquivo que vale.
        assert!(!lab.names("out").await.contains(&lost[0]), "o nome se repetiu");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn arquivo_abandonado_some_mesmo_depois_de_uma_parada_longa() {
    each("parada", async |lab: &mut Lab| {
        // O dono anterior caiu depois de assumir e antes de apagar, e ninguém voltou por três horas.
        lab.put("out/perdido.jsonl", jsonl(0..3)).await;
        let at = Utc::now().timestamp_millis() - 3 * 60 * 60 * 1000;
        let control = Control {
            epoch: 1,
            abandoned: vec![Abandoned { path: lab.path("out/perdido.jsonl").to_string(), at }],
            ..Control::default()
        };
        let text = serde_json::to_vec(&control).expect("controle");
        lab.put(&format!("_pipedeck/{}/commit.json", lab.key.slug), text).await;
        lab.destination(2).recover().await.expect("assume");
        assert_eq!(lab.names("out").await, [""; 0]);
    })
    .await;
}

#[tokio::test]
async fn dois_nomes_da_mesma_pasta_nao_gravam_um_por_cima_do_outro() {
    let config = |prefix: &str| Config::from_values([("bucket", "b"), ("prefix", prefix)]);
    let id = |prefix: &str, name: &str| S3.object_id(&config(prefix), name);
    assert_eq!(id("", "/pedidos/"), id("", "pedidos"));
    assert_ne!(id("", "pedidos"), id("", "itens"));
    // Dois conectores do mesmo bucket chegam à mesma pasta por caminhos diferentes.
    assert_eq!(id("loja", "pedidos"), id("", "loja/pedidos"));
    assert!(!S3.place_fields().contains(&"prefix"), "a pasta do conector já entra no nome do objeto");
    each("nomes", async |lab: &mut Lab| {
        lab.streams.push(lab.streams[0].clone());
        lab.streams[1].target = "/out/".into();
        assert_eq!(lab.try_destination(1).map(|_| ()).expect_err("a mesma pasta").kind, ErrorKind::Invalid);
    })
    .await;
}

#[test]
fn texto_e_documento_na_mesma_coluna_ficam_em_arquivos_separados() {
    let batch = |field: Field| {
        let text: ArrayRef = Arc::new(StringArray::from(vec!["123"]));
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![field]));
        ChangeBatch::inserts("in", RecordBatch::try_new(schema, vec![text]).expect("lote"), "x")
    };
    let changes = pipedeck_core::driver::TableChanges {
        target: "out".into(),
        keys: vec![],
        batches: vec![batch(json_field("v", true)), batch(Field::new("v", DataType::Utf8, true))],
    };
    let (files, _) = encode(&changes, Utc::now(), Format::Jsonl, Packing::None).expect("monta");
    let text: String = files.iter().map(|f| String::from_utf8_lossy(&f.bytes).into_owned()).collect();
    let values: Vec<serde_json::Value> =
        text.lines().map(|l| serde_json::from_str::<serde_json::Value>(l).expect("JSON")["v"].clone()).collect();
    assert_eq!(values, [json!(123), json!("123")], "o texto virou número");
}

#[tokio::test(flavor = "multi_thread")]
async fn partes_da_mesma_tabela_chegam_na_ordem() {
    each("ordem", async |lab: &mut Lab| {
        // Quem lê esta pasta segue a data dos arquivos. A coluna muda de tipo no meio da entrega, e ela vira dois.
        Odd::put(lab, Quirk::Slow("-00.jsonl"));
        lab.output = Config::from_values([("format", "jsonl"), ("compression", "none")]);
        let mut destination = lab.destination(1);
        destination.recover().await.expect("assume");
        let (mut delivery, sink) = delivery(1, 1, numbers(1..2));
        let small: ArrayRef = Arc::new(Int32Array::from(vec![2]));
        let small = RecordBatch::try_from_iter([("id", small)]).expect("lote");
        delivery.tables[0].batches.push(ChangeBatch::inserts("in", small, "x"));
        destination.write(delivery, &sink).await.expect("grava");
        assert_eq!(ids(&lab.lines("out").await), [1, 2]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn servico_que_ignora_a_versao_nao_passa_no_teste_de_conexao() {
    each("versao", async |lab: &mut Lab| {
        Odd::put(lab, Quirk::ForgetsVersions);
        let checks = check::run(Ok(lab.store.clone()), Role::Destination, &CheckScope::default()).await;
        let condition = checks.iter().find(|c| c.name == "Gravação com condição").expect("item");
        assert_eq!(condition.state, CheckState::Failed, "{checks:?}");
        assert!(lab.names("_pipedeck").await.is_empty(), "o arquivo de teste ficou");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn arquivo_que_mudou_durante_a_leitura_entra_uma_vez_so() {
    each("dobro", async |lab: &mut Lab| {
        Odd::put(lab, Quirk::CoarseHead);
        lab.tuning = Tuning { rows: 1, ..lab.tuning };
        lab.options = Config::from_values([("interval", "1"), ("readers", "1")]);
        lab.put("in/a.jsonl", jsonl(0..20)).await;
        tick().await;
        lab.put("in/b.jsonl", jsonl(100..105)).await;
        let mut reading = lab.source(SyncMode::Continuous, None, 1);
        let mut seen = ids(&lines(&[reading.next().await.expect("passo")]));
        // `b` já está na lista e muda antes da vez dele. Longe da virada do segundo, a data curta é outra.
        while Utc::now().timestamp_subsec_millis() < 200 {
            tick().await;
        }
        lab.put("in/b.jsonl", jsonl(200..205)).await;
        while !seen.contains(&204) {
            seen.extend(ids(&lines(&[reading.next().await.expect("passo")])));
        }
        let mut more = Vec::new();
        let voltas = tokio::time::sleep(Duration::from_millis(2500));
        tokio::pin!(voltas);
        loop {
            tokio::select! {
                () = &mut voltas => break,
                Some(unit) = reading.units.recv() => more.extend(ids(&lines(&[unit]))),
            }
        }
        assert_eq!(more, [0; 0], "a versão nova entrou de novo");
        reading.stop().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn versao_que_nunca_serve_para_com_erro() {
    each("nunca", async |lab: &mut Lab| {
        let odd = Odd::put(lab, Quirk::NeverMatches);
        lab.put("in/a.jsonl", jsonl(0..3)).await;
        let file = File::from(lab.store.inner.head(&lab.path("in/a.jsonl")).await.expect("existe"));
        let mut events = start(&lab.store, file, 0, Choice::new(&Config::default()).expect("opções"), lab.tuning);
        let end = async {
            loop {
                match events.recv().await.expect("evento") {
                    Ok(Event::Changed(_)) => {}
                    other => break other,
                }
            }
        };
        let end = tokio::time::timeout(Duration::from_secs(3), end).await;
        let pedidos = odd.gets.load(Ordering::Relaxed);
        let error = end.unwrap_or_else(|_| panic!("{pedidos} pedidos sem fim")).expect_err("não há versão");
        assert_eq!(error.kind, ErrorKind::Unavailable);
        assert!(pedidos < 10, "{pedidos} pedidos");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn aspa_que_nao_fecha_para_em_vez_de_engolir_linhas() {
    each("aspa", async |lab: &mut Lab| {
        for text in ["id,nome\n1,ok\n2,\"aberta\n3,ok\n4,ok\n", "id,nome\n1,ok\n2,\"aberta"] {
            lab.put("in/a.csv", text).await;
            let (units, end) = lab.source(SyncMode::Batch, None, 100).all().await;
            let error = end.expect_err("a aspa não fecha");
            assert!(error.kind == ErrorKind::Data && error.message.contains("aspa"), "{error:?}");
            assert!(ids(&lines(&units)).iter().all(|id| *id == 1), "uma linha engoliu as outras");
        }
        // O que é certo continua certo: BOM antes de aspas, aspas dobradas, e a última linha sem fim de linha.
        let last =
            ["\u{feff}\"id\",\"nome\"\r\n1,\"a \"\"b\"\"\"\r\n2,\"c\nd\"", "id,nome\n1,x\n2,\"\"", "id\n1\n\n2\n"];
        for text in last {
            lab.put("in/a.csv", text).await;
            let (units, end) = lab.source(SyncMode::Batch, None, 100).all().await;
            assert_eq!(end.expect("lê"), SourceEnd::Finished, "{text:?}");
            assert_eq!((ids(&lines(&units)), rejects(&units).len()), (vec![1, 2], 0), "{text:?}");
        }
    })
    .await;
}

/// Um Parquet do Spark: a data vai em 96 bits, com o dia juliano e os nanossegundos do dia.
fn int96(values: &[(u32, u64)]) -> Vec<u8> {
    let schema = Arc::new(parse_message_type("message m { required int96 t; }").expect("esquema"));
    let mut file = SerializedFileWriter::new(Vec::new(), schema, Arc::new(WriterProperties::new())).expect("parquet");
    let mut group = file.next_row_group().expect("grupo");
    let mut column = group.next_column().expect("coluna").expect("coluna");
    let values: Vec<Int96> = values
        .iter()
        .map(|(day, nanos)| {
            let mut v = Int96::new();
            v.set_data(*nanos as u32, (*nanos >> 32) as u32, *day);
            v
        })
        .collect();
    column.typed::<Int96Type>().write_batch(&values, None, None).expect("grava");
    column.close().expect("coluna");
    group.close().expect("grupo");
    file.into_inner().expect("arquivo")
}

#[tokio::test(flavor = "multi_thread")]
async fn data_antiga_do_spark_nao_muda_de_valor() {
    each("spark", async |lab: &mut Lab| {
        // 0001-01-01, 1970-01-01 00:00:00.000001, 9999-12-31 e um valor com nanossegundos.
        let days = [(1_721_426, 0), (2_440_588, 1_000), (5_373_484, 0), (2_440_588, 1_001)];
        lab.put("in/a.parquet", int96(&days)).await;
        let (units, end) = lab.source(SyncMode::Batch, None, 4).all().await;
        end.expect("lê");
        let seen: Vec<_> = lines(&units).iter().map(|l| l["t"].clone()).collect();
        let expected = ["0001-01-01T00:00:00.000000", "1970-01-01T00:00:00.000001", "9999-12-31T00:00:00.000000"]
            .map(|t| json!(t));
        assert_eq!(seen, expected);
        assert_eq!(rejects(&units).len(), 1, "o nanossegundo não cabe");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn data_antiga_dentro_de_uma_lista_nao_da_a_volta() {
    each("lista96", async |lab: &mut Lab| {
        let text = "message m { optional group l (LIST) { repeated group list { optional int96 element; } } }";
        let schema = Arc::new(parse_message_type(text).expect("esquema"));
        let mut file =
            SerializedFileWriter::new(Vec::new(), schema, Arc::new(WriterProperties::new())).expect("parquet");
        let mut group = file.next_row_group().expect("grupo");
        let mut column = group.next_column().expect("coluna").expect("coluna");
        // Três linhas: duas datas, uma lista nula, e uma data com nanossegundos.
        let values = [(1_721_426, 0), (5_373_484, 0), (1_721_426, 7)].map(|(day, nanos)| {
            let mut v = Int96::new();
            v.set_data(nanos, 0, day);
            v
        });
        let levels = (Some(&[3_i16, 3, 0, 3][..]), Some(&[0_i16, 1, 0, 0][..]));
        column.typed::<Int96Type>().write_batch(&values, levels.0, levels.1).expect("grava");
        column.close().expect("coluna");
        group.close().expect("grupo");
        lab.put("in/a.parquet", file.into_inner().expect("arquivo")).await;
        let (units, end) = lab.source(SyncMode::Batch, None, 4).all().await;
        end.expect("lê");
        let seen: Vec<_> = lines(&units).iter().map(|l| l["l"].clone()).collect();
        assert_eq!(seen, [json!(r#"["0001-01-01T00:00:00","9999-12-31T00:00:00"]"#), json!(null)]);
        assert_eq!(rejects(&units).iter().map(|r| r.origin.rsplit(' ').next()).collect::<Vec<_>>(), [Some("3")]);
    })
    .await;
}

#[test]
fn documento_do_parquet_guarda_nan_e_chave_que_nao_e_texto() {
    let inner: ArrayRef = Arc::new(Float64Array::from(vec![Some(f64::NAN), Some(1.5), None]));
    let document: ArrayRef =
        Arc::new(StructArray::from(vec![(Arc::new(Field::new("x", DataType::Float64, true)), inner)]));
    let (rows, _, refused) =
        normalize(&RecordBatch::try_from_iter([("s", document)]).expect("lote"), None).expect("lê");
    let texts: Vec<_> = pipedeck_core::json::encode_rows(&rows, 0..rows.num_rows())
        .expect("linhas")
        .iter()
        .map(|l| l["s"].clone())
        .collect();
    assert!(refused.is_empty());
    assert_eq!(texts, [json!(r#"{"x":"NaN"}"#), json!(r#"{"x":1.5}"#), json!(r#"{"x":null}"#)]);

    let mut map = MapBuilder::new(None, Int32Builder::new(), StringBuilder::new());
    map.keys().append_value(7);
    map.values().append_value("a");
    map.append(true).expect("mapa");
    let map: ArrayRef = Arc::new(map.finish());
    // Se não der para ler, é um problema do arquivo, e não uma falha que o motor repete para sempre.
    match normalize(&RecordBatch::try_from_iter([("m", map)]).expect("lote"), None) {
        Ok((rows, ..)) => {
            let line = pipedeck_core::json::encode_row(&rows, 0).expect("linha");
            assert_eq!(line["m"], json!(r#"{"7":"a"}"#));
        }
        Err(e) => assert!(!e.retryable() && e.message.contains('m'), "{e:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn gravacao_que_parou_no_meio_nao_fica_a_vista() {
    each("fecha", async |lab: &mut Lab| {
        lab.put("in/a.jsonl", jsonl(0..10)).await;
        let mut running = lab.start(1).await.expect("começa");
        let mut unit = running.reading.next().await.expect("passo");
        lab.deliver(&mut running, &unit, false).await.expect("grava");
        let good = lab.names("out").await;
        let mut lacking = unit.batches[0].clone();
        lacking.unset = Arc::from(["foto".to_owned()]);
        unit.batches.push(lacking);
        lab.deliver(&mut running, &unit, true).await.expect_err("para no meio");
        assert_eq!(lab.names("out").await.len(), 2);
        // A pessoa parou o pipeline, e ninguém volta para limpar.
        running.destination.close().await.expect("fecha");
        assert_eq!(lab.names("out").await, good);
        assert_eq!(lab.destination(1).recover().await.expect("assume").expect("entrega").seq, 1);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn linha_recusada_guarda_a_operacao_e_o_documento_dela() {
    each("recusa", async |lab: &mut Lab| {
        let inner: ArrayRef = Arc::new(Int32Array::from(vec![1, 2]));
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("id", Arc::new(Int64Array::from(vec![1, 2]))),
            ("at", Arc::new(TimestampNanosecondArray::from(vec![1_001, 2_000]))),
            ("doc", Arc::new(StructArray::from(vec![(Arc::new(Field::new("x", DataType::Int32, true)), inner)]))),
            ("_pipedeck_op", Arc::new(StringArray::from(vec!["delete", "insert"]))),
        ];
        let rows = RecordBatch::try_from_iter(columns).expect("lote");
        let mut writer = parquet::arrow::ArrowWriter::try_new(Vec::new(), rows.schema(), None).expect("parquet");
        writer.write(&rows).expect("parquet");
        lab.put("in/a.parquet", writer.into_inner().expect("parquet")).await;
        let (units, end) = lab.source(SyncMode::Batch, None, 4).all().await;
        end.expect("lê");
        let rejects = rejects(&units);
        assert_eq!((rejects.len(), rejects[0].op), (1, Op::Delete), "a exclusão voltaria como linha nova");
        // Quem reenvia manda isto. O valor que não coube aparece inteiro.
        let expected = json!({"id": 1, "at": "1970-01-01T00:00:00.000001001", "doc": "{\"x\":1}"});
        assert_eq!(rejects[0].record, expected);
    })
    .await;
}

/// Quanto da leitura de uma pasta passou na única thread do tokio. É uma proporção: uma máquina ocupada atrasa os dois
/// lados.
async fn share(lab: &Lab) -> f64 {
    let metrics = tokio::runtime::Handle::current().metrics();
    tokio::task::yield_now().await;
    let (busy, began) = (metrics.worker_total_busy_duration(0), std::time::Instant::now());
    let mut reading = lab.source(SyncMode::Batch, None, 4);
    while reading.next().await.is_some() {}
    let busy = metrics.worker_total_busy_duration(0) - busy;
    busy.as_secs_f64() / began.elapsed().as_secs_f64()
}

#[tokio::test]
async fn ler_linhas_json_nao_ocupa_a_thread_do_tokio() {
    each("cpu-json", async |lab: &mut Lab| {
        lab.put("in/a.jsonl", jsonl(0..60_000)).await;
        lab.tuning = Tuning::default();
        let share = share(lab).await;
        assert!(share < 0.25, "{share}");
    })
    .await;
}

/// Um Parquet que custa CPU para abrir.
fn heavy() -> Vec<u8> {
    let n = 400_000_i64;
    let ids: ArrayRef = Arc::new((0..n).collect::<Int64Array>());
    let text: ArrayRef =
        Arc::new((0..n).map(|i| Some(format!("{:x}", i.wrapping_mul(0x9E37_79B9_7F4A)))).collect::<StringArray>());
    let rows = RecordBatch::try_from_iter([("id", ids), ("t", text)]).expect("lote");
    let properties = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_compression(parquet::basic::Compression::ZSTD(parquet::basic::ZstdLevel::default()))
        .build();
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(Vec::new(), rows.schema(), Some(properties)).expect("parquet");
    writer.write(&rows).expect("parquet");
    writer.into_inner().expect("parquet")
}

#[tokio::test]
async fn ler_parquet_nao_ocupa_a_thread_do_tokio() {
    each("cpu-parquet", async |lab: &mut Lab| {
        lab.put("in/a.parquet", heavy()).await;
        lab.tuning = Tuning::default();
        let share = share(lab).await;
        assert!(share < 0.25, "{share}");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn arquivo_de_controle_que_sumiu_para_o_pipeline() {
    each("sumiu", async |lab: &mut Lab| {
        let put = async |seq: u64, to: &mut crate::dest::FileDestination| {
            let (one, sink) = delivery(seq, 1, numbers(seq as i64..seq as i64 + 1));
            to.write(one, &sink).await
        };
        let mut to = lab.destination(1);
        assert!(to.recover().await.expect("assume").is_none());
        put(1, &mut to).await.expect("grava");
        // Mover os arquivos de dados é uso normal.
        for name in lab.names("out").await {
            lab.remove(&name).await;
        }
        lab.written = vec!["out".into()];
        let mut to = lab.destination(1);
        assert_eq!(to.recover().await.expect("assume").expect("entrega").seq, 1);
        put(2, &mut to).await.expect("grava");
        let control = lab.names("_pipedeck").await;
        lab.remove(&control[0]).await;
        put(3, &mut to).await.expect_err("o controle mudou");
        for error in [to.close().await.err(), lab.destination(2).recover().await.err()] {
            let error = error.expect("sumiu");
            assert!(error.kind == ErrorKind::PositionLost && error.message.contains("commit.json"), "{error:?}");
        }
        assert!(lab.names("_pipedeck").await.is_empty(), "um controle novo esconderia a falta do antigo");
        // Uma carga nova começa sem nada gravado.
        lab.written.clear();
        assert!(lab.destination(3).recover().await.expect("assume").is_none());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn chaves_seguem_as_opcoes_do_pipeline_e_o_nome_do_que_nos_gravamos() {
    each("opcoes", async |lab: &mut Lab| {
        lab.put("in/a.csv", "id;nome\n1;a\n2;b\n").await;
        lab.put("in/dados.txt", "id;nome\n3;c\n").await;
        lab.put("in/000001-000000000042-000003-0007-00.jsonl", "{\"id\":\"4\"}\n").await;
        let options = Config::from_values([("format", "csv"), ("delimiter", "semicolon")]);
        let (out, mut batches) = tokio::sync::mpsc::channel(10);
        crate::keys::scan(&lab.store, &options, "in", &["id".into()], &out).await.expect("chaves");
        drop(out);
        let mut found = Vec::new();
        while let Some(batch) = batches.recv().await {
            assert_eq!(batch.column(0).null_count(), 0);
            found.extend(ids(&pipedeck_core::json::encode_rows(&batch, 0..batch.num_rows()).expect("linhas")));
        }
        found.sort_unstable();
        assert_eq!(found, [1, 2, 3, 4]);
    })
    .await;
}

#[test]
fn uma_pasta_contem_as_de_dentro() {
    let place = |prefix: &str, name: &str| S3.object_id(&Config::from_values([("prefix", prefix)]), name);
    for (outer, inner, expected) in [
        (place("", "."), place("loja", "saida"), true),
        (place("", "loja"), place("loja", "saida"), true),
        (place("loja", "."), place("", "loja/saida/"), true),
        (place("", "loja"), place("", "/loja/"), true),
        (place("", "loja"), place("", "loja-2"), false),
        (place("", "loja/saida"), place("", "loja"), false),
        (place("loja", "."), place("", "."), false),
    ] {
        assert_eq!(S3.contains(&outer, &inner), expected, "{outer} e {inner}");
    }
}
