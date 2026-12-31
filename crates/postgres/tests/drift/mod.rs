//! O que muda na origem sem passar pelo log, ou enquanto ninguém lê.

use std::{
    fmt::Debug,
    sync::{Mutex, Once, atomic::Ordering},
    time::{Duration, Instant},
};

use pipedeck_core::{
    ErrorKind,
    driver::{CheckScope, Driver},
    model::{CheckState, Role, SyncMode},
};
use pipedeck_postgres::Postgres;
use tokio::time::sleep;
use tracing::field::{Field, Visit};
use tracing_subscriber::{
    Layer,
    layer::{Context, SubscriberExt},
    registry::LookupSpan,
    util::SubscriberInitExt,
};

use crate::lab::{Lab, Running, lines, one, stream};

const CONTINUOUS: SyncMode = SyncMode::Continuous;
const T: &str = "SELECT * FROM t ORDER BY id";
/// Mais que uma volta de quem vigia a origem.
const ROUND: Duration = Duration::from_secs(12);

// ---------------------------------------------------------------- avisos

/// Os avisos de cada pipeline, achados pelo span, como o servidor faz para a tela.
static WARNINGS: Mutex<Vec<(String, String)>> = Mutex::new(Vec::new());

struct Ear;
struct Pipeline(String);

#[derive(Default)]
struct Fields(Option<String>, String);

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        if field.name() == "pipeline_id" {
            self.0 = Some(format!("{value:?}"));
        }
        self.1.push_str(&format!("{}={value:?} ", field.name()));
    }
}

impl<S: tracing::Subscriber + for<'a> LookupSpan<'a>> Layer<S> for Ear {
    fn on_new_span(&self, attributes: &tracing::span::Attributes<'_>, id: &tracing::Id, context: Context<'_, S>) {
        let mut fields = Fields::default();
        attributes.record(&mut fields);
        if let (Some(id), Some(span)) = (fields.0, context.span(id)) {
            span.extensions_mut().insert(Pipeline(id));
        }
    }
    fn on_event(&self, event: &tracing::Event<'_>, context: Context<'_, S>) {
        let pipeline = context
            .event_scope(event)
            .and_then(|mut scope| scope.find_map(|s| s.extensions().get::<Pipeline>().map(|p| p.0.clone())));
        if let (Some(pipeline), tracing::Level::WARN) = (pipeline, *event.metadata().level()) {
            let mut fields = Fields::default();
            event.record(&mut fields);
            WARNINGS.lock().expect("trava").push((pipeline, fields.1));
        }
    }
}

pub fn listen() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| tracing_subscriber::registry().with(Ear).init());
}

fn warnings(lab: &Lab) -> Vec<String> {
    let all = WARNINGS.lock().expect("trava");
    all.iter().filter(|(p, _)| *p == lab.key.slug).map(|(_, text)| text.clone()).collect()
}

// ---------------------------------------------------------------- batch

async fn halfway(name: &str, sql: &str) -> Option<Lab> {
    let mut lab = Lab::new(name, sql, &[stream("public.t", "t", &["id"])]).await?;
    interrupt_copy(&mut lab).await;
    Some(lab)
}

async fn interrupt_copy(lab: &mut Lab) {
    let mut running = lab.start(SyncMode::Batch, 1, false).await.expect("começa");
    for _ in 0..4 {
        lab.step(&mut running).await.expect("passo");
    }
    running.crash();
    lab.units.clear();
}

#[tokio::test(flavor = "multi_thread")]
async fn linha_que_muda_de_chave_entre_a_queda_e_a_retomada_chega() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, v text)";
    let Some(mut lab) = Lab::new("moved", sql, &[stream("public.t", "t", &["id"])]).await else { return };
    // Uma transação antiga em outro banco não pode fazer a retomada reler tudo.
    lab.target.batch_execute("BEGIN; CREATE TEMP TABLE old (id int)").await.expect("abre");
    lab.source.batch_execute("INSERT INTO t SELECT g, 'a' FROM generate_series(1, 5000) g").await.expect("grava");
    interrupt_copy(&mut lab).await;
    // A linha 4000 ainda não passou, e a chave nova já ficou para trás. Congelar não pode esconder a mudança.
    lab.source
        .batch_execute("UPDATE t SET id = -4000 WHERE id = 4000; UPDATE t SET v = 'b' WHERE id = 3")
        .await
        .expect("muda");
    lab.source.batch_execute("VACUUM (FREEZE) t").await.expect("congela");
    lab.load(2, false).await.expect("termina");
    lab.target.batch_execute("ROLLBACK").await.expect("fecha");
    lab.assert_same(T, T).await;
    let rows: usize = lab.units.iter().map(|u| u.rows).sum();
    assert!(rows <= 3003, "a retomada releu o que não mudou: {rows} linhas");
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sem_saber_a_idade_das_linhas_a_tabela_recomeca() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY); INSERT INTO t SELECT g FROM generate_series(1, 5000) g";
    // O servidor voltou no tempo, passou mais de uma volta, ou a posição é de antes desta conta.
    for since in ["99999999999", "null"] {
        let Some(mut lab) = halfway("ageless", sql).await else { return };
        let forge = format!(
            "UPDATE _pipedeck_commits SET position = jsonb_set(position::jsonb, '{{tables,public.t,since}}', '{since}')::text::json"
        );
        lab.target.batch_execute(&forge).await.expect("posição");
        lab.source.batch_execute("UPDATE t SET id = -4000 WHERE id = 4000").await.expect("muda");
        lab.load(2, false).await.expect("termina");
        assert_eq!(lab.units.iter().map(|u| u.rows).sum::<usize>(), 5000, "{since}");
        assert_eq!(one::<i64>(&lab.target, "SELECT count(*) FROM t WHERE id = -4000").await, 1);
        lab.end().await;
    }
}

const PARTS: &str = "CREATE TABLE t (id int PRIMARY KEY, v text) PARTITION BY RANGE (id); \
     CREATE TABLE t_a PARTITION OF t FOR VALUES FROM (0) TO (10000); \
     CREATE TABLE t_b PARTITION OF t FOR VALUES FROM (10000) TO (20000); \
     CREATE TABLE t_c PARTITION OF t FOR VALUES FROM (20000) TO (30000)";

#[tokio::test(flavor = "multi_thread")]
async fn particao_que_entra_entre_a_queda_e_a_retomada_do_batch_chega() {
    let sql = format!(
        "CREATE TABLE late (id int PRIMARY KEY, v text); INSERT INTO late VALUES (-5, 'x'); {PARTS}; \
         INSERT INTO t SELECT g, 'a' FROM generate_series(1, 5000) g"
    );
    let Some(mut lab) = halfway("latepart", &sql).await else { return };
    lab.source.batch_execute("ALTER TABLE t ATTACH PARTITION late FOR VALUES FROM (-10) TO (0)").await.expect("junta");
    lab.load(2, false).await.expect("termina");
    lab.assert_same(T, T).await;
    lab.end().await;
}

// ---------------------------------------------------------------- partições no contínuo

async fn parts(name: &str, more: &str) -> Option<(Lab, Running)> {
    let sql = format!("{PARTS}; INSERT INTO t VALUES (1, 'a'), (10001, 'b'), (20001, 'c'); {more}");
    let mut lab = Lab::new(name, &sql, &[stream("public.t", "t", &["id"])]).await?;
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same(T, T).await).await;
    Some((lab, running))
}

/// Entrega o que chegar por um tempo.
async fn during(lab: &mut Lab, running: &mut Running, time: Duration) {
    let end = Instant::now() + time;
    lab.until(running, async |_| Instant::now() > end).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn particao_que_entra_com_linhas_para_o_pipeline() {
    let attach = "ALTER TABLE t ATTACH PARTITION late FOR VALUES FROM (30000) TO (40000)";
    let late = "CREATE TABLE late (id int PRIMARY KEY, v text)";
    let fill = "INSERT INTO late VALUES (30001, 'x')";
    for (paused, change) in [
        (false, format!("{late}; {fill}; {attach}")),
        (true, format!("{late}; {fill}; {attach}")),
        // Tudo em uma transação só: a linha e a entrada têm a mesma idade.
        (true, format!("BEGIN; {late}; {fill}; {attach}; COMMIT")),
        // Uma linha nova pelo log não esconde a que faltou.
        (
            true,
            format!("{late}; {fill}; {attach}; INSERT INTO t VALUES (30002, 'y'); UPDATE t SET v = 'z' WHERE id = 1"),
        ),
        // A partição entra dentro de outra.
        (
            true,
            format!(
                "CREATE TABLE mid (id int PRIMARY KEY, v text) PARTITION BY RANGE (id); {late}; {fill}; \
                 ALTER TABLE mid ATTACH PARTITION late FOR VALUES FROM (30000) TO (40000); \
                 ALTER TABLE t ATTACH PARTITION mid FOR VALUES FROM (30000) TO (50000)"
            ),
        ),
    ] {
        let Some((lab, running)) = parts("attached", "").await else { return };
        let error = if paused {
            running.stop().await;
            lab.source.batch_execute(&change).await.expect("muda");
            lab.start(CONTINUOUS, 2, false).await.expect("volta").failure().await
        } else {
            lab.source.batch_execute(&change).await.expect("muda");
            running.failure().await
        };
        assert_eq!(error.kind, ErrorKind::PositionLost, "{change}: {error}");
        assert!(error.message.contains("public.late") && error.message.contains("ATTACH"), "{error}");
        lab.end().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn particao_que_entra_vazia_nao_para_nada() {
    let Some((mut lab, running)) = parts("emptypart", "").await else { return };
    running.stop().await;
    // O jeito do pg_partman, e o comum. As linhas chegam pelo log, também na transação que cria a partição.
    lab.source
        .batch_execute(
            "CREATE TABLE late (LIKE t INCLUDING ALL); ALTER TABLE t ATTACH PARTITION late FOR VALUES FROM (30000) TO (40000); \
             INSERT INTO t SELECT g, 'x' FROM generate_series(30000, 31000) g; \
             BEGIN; CREATE TABLE t_e PARTITION OF t FOR VALUES FROM (40000) TO (50000); INSERT INTO t VALUES (40001, 'y'); COMMIT",
        )
        .await
        .expect("muda");
    let mut running = lab.start(CONTINUOUS, 2, false).await.expect("volta");
    lab.until(&mut running, async |l| l.same(T, T).await).await;
    // Uma transação aberta não deixa o ponto conferido andar, e a partição nova é vista de novo.
    lab.source.batch_execute("BEGIN; SELECT txid_current()").await.expect("abre");
    during(&mut lab, &mut running, ROUND).await;
    lab.source.batch_execute("COMMIT").await.expect("fecha");
    lab.source.batch_execute("VACUUM (FREEZE) t").await.expect("congela");
    during(&mut lab, &mut running, ROUND).await;
    lab.assert_same(T, T).await;
    assert_eq!(warnings(&lab), Vec::<String>::new());
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn particao_que_sai_ou_e_esvaziada_vira_aviso() {
    let Some((mut lab, mut running)) = parts("detached", "").await else { return };
    lab.source.batch_execute("ALTER TABLE t DETACH PARTITION t_a; TRUNCATE t_b").await.expect("muda");
    lab.source.batch_execute("INSERT INTO t VALUES (10002, 'depois')").await.expect("grava");
    // Reescrever os arquivos não muda nenhuma linha.
    lab.source.batch_execute("VACUUM FULL t_c").await.expect("reescreve");
    during(&mut lab, &mut running, ROUND).await;
    let found = warnings(&lab);
    assert_eq!(found.len(), 2, "{found:?}");
    assert!(found.iter().any(|w| w.contains("public.t_a") && w.contains("DETACH")), "{found:?}");
    assert!(found.iter().any(|w| w.contains("public.t_b") && w.contains("TRUNCATE")), "{found:?}");
    // A pessoa recebe os mesmos dois, com o conserto.
    let told = lab.board.all();
    assert_eq!(told.len(), 2, "{told:?}");
    assert!(told[0].message.contains("public.t_a saiu de public.t (DETACH ou DROP)"), "{told:?}");
    assert!(told[1].message.contains("a partição public.t_b de public.t com TRUNCATE"), "{told:?}");
    assert!(told.iter().all(|n| n.fix.contains("Refletir exclusões")), "{told:?}");
    // O histórico continua no destino, e a leitura segue.
    let ids = lines(&lab.target, "SELECT id FROM t ORDER BY id").await.expect("linhas");
    assert_eq!(ids, ["(1)", "(10001)", "(10002)", "(20001)"]);
    running.stop().await;
    lab.end().await;
}

/// O aviso sai uma vez, também se a mudança veio com tudo parado ou se o banco de estado falhou na hora.
#[tokio::test(flavor = "multi_thread")]
async fn aviso_de_particao_nao_se_perde_nem_se_repete() {
    let Some((mut lab, running)) = parts("offline", "").await else { return };
    running.stop().await;
    lab.source
        .batch_execute(
            "DROP TABLE t_a; TRUNCATE t_b; BEGIN; ALTER TABLE t DETACH PARTITION t_c; TRUNCATE t_c; \
             ALTER TABLE t ATTACH PARTITION t_c FOR VALUES FROM (20000) TO (30000); COMMIT",
        )
        .await
        .expect("muda");
    lab.board.failing.store(true, Ordering::SeqCst);
    let mut running = lab.start(CONTINUOUS, 2, false).await.expect("volta");
    // A mudança chega ao destino, e a posição anda sem dizer que as partições já foram conferidas.
    lab.source.batch_execute("INSERT INTO t VALUES (10002, 'depois')").await.expect("grava");
    lab.until(&mut running, async |l| one::<bool>(&l.target, "SELECT EXISTS (SELECT 1 FROM t WHERE id = 10002)").await)
        .await;
    during(&mut lab, &mut running, Duration::from_secs(3)).await;
    assert!(lab.board.all().is_empty());
    running.crash();
    lab.board.failing.store(false, Ordering::SeqCst);
    let mut running = lab.start(CONTINUOUS, 3, false).await.expect("volta");
    during(&mut lab, &mut running, Duration::from_secs(3)).await;
    let told = lab.board.all();
    assert_eq!(told.len(), 2, "{told:?}");
    assert!(told[0].message.contains("2 partições") && told[0].message.contains("public.t_a, public.t_c"), "{told:?}");
    assert!(told[1].message.contains("public.t_b"), "{told:?}");
    // Uma linha nova leva a lista conferida para a posição, e a próxima volta não repete nada.
    lab.source.batch_execute("INSERT INTO t VALUES (10003, 'depois')").await.expect("grava");
    lab.until(&mut running, async |l| one::<bool>(&l.target, "SELECT EXISTS (SELECT 1 FROM t WHERE id = 10003)").await)
        .await;
    running.stop().await;
    let mut running = lab.start(CONTINUOUS, 4, false).await.expect("volta");
    during(&mut lab, &mut running, Duration::from_secs(3)).await;
    assert_eq!(lab.board.all(), told);
    running.stop().await;
    lab.end().await;
}

/// Quem lê a tabela raiz não ganha, com isso, a permissão de ler uma partição direto.
#[tokio::test(flavor = "multi_thread")]
async fn particao_que_o_usuario_so_le_pela_raiz_tambem_e_conferida() {
    let Some(mut lab) = Lab::new("rootonly", PARTS, &[stream("public.t", "t", &["id"])]).await else { return };
    let role = "DO $$ BEGIN CREATE ROLE pd_rootonly LOGIN REPLICATION PASSWORD 'pd'; EXCEPTION WHEN duplicate_object THEN NULL; END $$; \
                GRANT SELECT ON t TO pd_rootonly; INSERT INTO t VALUES (1, 'a'); \
                CREATE PUBLICATION pipedeck_rootonly FOR TABLE t WITH (publish_via_partition_root = true)";
    lab.source.batch_execute(role).await.expect("usuário");
    let owner = lab.from.clone();
    lab.from.values.insert("user".into(), "pd_rootonly".into());
    lab.from = lab.from.clone().with_secret("password", "pd".to_owned());
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same(T, T).await).await;
    running.stop().await;
    lab.source
        .batch_execute("CREATE TABLE late (id int PRIMARY KEY, v text); ALTER TABLE t ATTACH PARTITION late FOR VALUES FROM (30000) TO (40000); INSERT INTO t VALUES (30001, 'x')")
        .await
        .expect("vazia");
    let mut running = lab.start(CONTINUOUS, 2, false).await.expect("volta");
    lab.until(&mut running, async |l| l.same(T, T).await).await;
    during(&mut lab, &mut running, Duration::from_secs(2)).await;
    lab.source
        .batch_execute("CREATE TABLE full_one (id int PRIMARY KEY, v text); INSERT INTO full_one VALUES (40001, 'y'); ALTER TABLE t ATTACH PARTITION full_one FOR VALUES FROM (40000) TO (50000)")
        .await
        .expect("cheia");
    let error = running.failure().await;
    assert!(error.kind == ErrorKind::PositionLost && error.message.contains("full_one"), "{error}");
    lab.from = owner;
    lab.source.batch_execute("DROP OWNED BY pd_rootonly; DROP ROLE pd_rootonly").await.expect("limpa");
    lab.end().await;
}

// ---------------------------------------------------------------- colunas

#[tokio::test(flavor = "multi_thread")]
async fn coluna_que_muda_as_linhas_antigas_sem_o_log_vira_aviso() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, code int, tag varchar(5)); INSERT INTO t VALUES (1, 1, 'a')";
    let Some(mut lab) = Lab::new("columns", sql, &[stream("public.t", "t", &["id"])]).await else { return };
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same(T, T).await).await;
    let mut id = 1;
    for (change, column) in [
        // Nenhum valor antigo muda.
        ("ALTER TABLE t ADD COLUMN plain int", None),
        ("ALTER TABLE t ALTER COLUMN tag TYPE varchar(50)", None),
        ("ALTER TABLE t ADD COLUMN later int; ALTER TABLE t ALTER COLUMN later SET DEFAULT 5", None),
        // O valor padrão fica só no catálogo, ou o Postgres reescreve a tabela.
        ("ALTER TABLE t ADD COLUMN fixed int DEFAULT 7", Some("fixed")),
        ("ALTER TABLE t ADD COLUMN moving timestamptz DEFAULT clock_timestamp()", Some("moving")),
        ("ALTER TABLE t ALTER COLUMN code TYPE bigint USING code * 10", Some("code")),
    ] {
        let before = (warnings(&lab).len(), lab.board.all().len());
        id += 1;
        lab.source.batch_execute(&format!("{change}; INSERT INTO t (id) VALUES ({id})")).await.expect(change);
        let arrived = format!("SELECT EXISTS (SELECT 1 FROM t WHERE id = {id})");
        lab.until(&mut running, async |l| one::<bool>(&l.target, &arrived).await).await;
        let new = warnings(&lab).split_off(before.0);
        let told = lab.board.all().split_off(before.1);
        match column {
            None => assert!(new.is_empty() && told.is_empty(), "{change}: {new:?} {told:?}"),
            Some(column) => {
                assert!(new.len() == 1 && new[0].contains(&format!("column={column} ")), "{change}: {new:?}");
                assert!(told.len() == 1 && told[0].message.contains(&format!(" {column} de public.t ")), "{told:?}");
                assert!(told[0].fix.contains("Refaça a carga"), "{told:?}");
            }
        }
    }
    running.stop().await;
    lab.end().await;
}

/// Uma coluna com outro nome é, para o log, uma que sumiu e outra que nasceu. No destino, a nova fica vazia nas linhas
/// antigas, e na origem elas têm valor.
#[tokio::test(flavor = "multi_thread")]
async fn coluna_que_muda_de_nome_vira_aviso() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, a text, z int); INSERT INTO t VALUES (1, 'x', 1)";
    let Some(mut lab) = Lab::new("renamed", sql, &[stream("public.t", "t", &["id"])]).await else { return };
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same(T, T).await).await;
    let mut id = 1;
    for (change, paused, columns) in [
        ("ALTER TABLE t RENAME a TO b", false, Some("a de public.t agora se chama b")),
        // Uma que sai e outra que entra: a nova está vazia nos dois lados.
        ("ALTER TABLE t DROP COLUMN b; ALTER TABLE t ADD COLUMN c text", false, None),
        ("ALTER TABLE t ADD COLUMN d text", false, None),
        ("ALTER TABLE t RENAME d TO e", false, Some("d de public.t agora se chama e")),
        // O catálogo já está à frente do log: a coluna que nasce aqui muda de nome depois.
        (
            "ALTER TABLE t ADD COLUMN f text; INSERT INTO t (id) VALUES (100); ALTER TABLE t RENAME f TO g",
            true,
            Some("f de public.t agora se chama g"),
        ),
        ("ALTER TABLE t RENAME z TO y", true, Some("z de public.t agora se chama y")),
        // As duas já saíram do catálogo quando o log chega na segunda, e uma não é a outra.
        (
            "ALTER TABLE t DROP COLUMN g; ALTER TABLE t ADD COLUMN h text; INSERT INTO t (id) VALUES (101); \
             ALTER TABLE t DROP COLUMN h",
            true,
            None,
        ),
    ] {
        let before = lab.board.all().len();
        id += 1;
        let epoch = running.epoch + 1;
        let sql = format!("{change}; INSERT INTO t (id) VALUES ({id})");
        if paused {
            running.stop().await;
            lab.source.batch_execute(&sql).await.expect(change);
            running = lab.start(CONTINUOUS, epoch, false).await.expect("volta");
        } else {
            lab.source.batch_execute(&sql).await.expect(change);
        }
        let arrived = format!("SELECT EXISTS (SELECT 1 FROM t WHERE id = {id})");
        lab.until(&mut running, async |l| one::<bool>(&l.target, &arrived).await).await;
        let told = lab.board.all().split_off(before);
        match columns {
            None => assert!(told.is_empty(), "{change}: {told:?}"),
            Some(text) => {
                assert!(told.len() == 1 && told[0].message.contains(text), "{change}: {told:?}");
                assert!(told[0].fix.contains("Refaça a carga"), "{told:?}");
            }
        }
    }
    running.stop().await;
    lab.end().await;
}

/// A posição guarda como as colunas eram. Sem isso, quem volta não teria com o que comparar.
#[tokio::test(flavor = "multi_thread")]
async fn coluna_que_muda_com_o_pipeline_parado_vira_aviso() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, code int); INSERT INTO t VALUES (1, 1)";
    let Some(mut lab) = Lab::new("coldcolumns", sql, &[stream("public.t", "t", &["id"])]).await else { return };
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same(T, T).await).await;
    // Uma linha pelo log prova que a cópia já terminou.
    lab.source.batch_execute("INSERT INTO t VALUES (0, 0)").await.expect("grava");
    lab.until(&mut running, async |l| l.same(T, T).await).await;
    running.stop().await;
    // Duas mudanças antes da linha, e outra depois dela: o catálogo já está à frente do log.
    lab.source
        .batch_execute(
            "ALTER TABLE t ADD COLUMN fixed int DEFAULT 7; ALTER TABLE t ALTER COLUMN code TYPE bigint; \
             INSERT INTO t VALUES (2, 2); ALTER TABLE t ADD COLUMN moving timestamptz DEFAULT clock_timestamp(); \
             INSERT INTO t VALUES (3, 3)",
        )
        .await
        .expect("muda");
    // O aviso não ficou gravado, e a linha não pode passar por ele.
    lab.board.failing.store(true, Ordering::SeqCst);
    let mut running = lab.start(CONTINUOUS, 2, false).await.expect("volta");
    let failed = loop {
        match lab.step(&mut running).await {
            Ok(Some(unit)) => assert!(unit.batches.is_empty(), "a linha passou sem o aviso gravado"),
            Ok(None) => break running.failure().await,
            Err(e) => panic!("{e}"),
        }
    };
    assert!(failed.message.contains("banco de estado"), "{failed}");
    assert_eq!(lines(&lab.target, "SELECT id FROM t ORDER BY id").await.expect("linhas"), ["(0)", "(1)"]);
    lab.board.failing.store(false, Ordering::SeqCst);
    let mut running = lab.start(CONTINUOUS, 3, false).await.expect("volta");
    lab.until(&mut running, async |l| one::<i64>(&l.target, "SELECT count(*) FROM t").await == 4).await;
    let told = lab.board.all();
    for text in
        ["A coluna nova fixed", "A coluna code de public.t mudou de integer para bigint", "A coluna nova moving"]
    {
        assert_eq!(told.iter().filter(|n| n.message.contains(text)).count(), 1, "{text}: {told:?}");
    }
    assert_eq!(told.len(), 3, "{told:?}");
    running.stop().await;
    let mut running = lab.start(CONTINUOUS, 4, false).await.expect("volta");
    lab.source.batch_execute("INSERT INTO t VALUES (4, 4)").await.expect("grava");
    lab.until(&mut running, async |l| one::<i64>(&l.target, "SELECT count(*) FROM t").await == 5).await;
    assert_eq!(lab.board.all(), told);
    running.stop().await;
    lab.end().await;
}

// ---------------------------------------------------------------- parar

/// Uma tabela que mudou antes de a cópia dela começar chega ao destino já como ela ficou, e não há o que avisar.
#[tokio::test(flavor = "multi_thread")]
async fn mudanca_antes_de_a_copia_da_tabela_comecar_nao_vira_aviso() {
    let sql = "CREATE TABLE a (id int PRIMARY KEY); INSERT INTO a SELECT generate_series(1, 5000); \
               CREATE TABLE t (id int PRIMARY KEY, old text, v int) PARTITION BY RANGE (id); \
               CREATE TABLE t_a PARTITION OF t FOR VALUES FROM (0) TO (100); \
               CREATE TABLE t_b PARTITION OF t FOR VALUES FROM (100) TO (200); \
               INSERT INTO t VALUES (1, 'x', 1), (101, 'y', 2)";
    let streams = [stream("public.a", "a", &["id"]), stream("public.t", "t", &["id"])];
    let Some(mut lab) = Lab::new("untouched", sql, &streams).await else { return };
    // Um leitor só: `t` espera a vez dela.
    lab.options = pipedeck_core::Config::from_values([("readers", "1")]);
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    for _ in 0..2 {
        lab.step(&mut running).await.expect("passo");
    }
    running.crash();
    // A linha 2 vem antes da mudança, e o log ainda a traz com as colunas antigas.
    lab.source
        .batch_execute(
            "INSERT INTO t VALUES (2, 'z', 3); ALTER TABLE t ADD COLUMN extra int DEFAULT 7; \
             ALTER TABLE t RENAME old TO new; ALTER TABLE t ALTER COLUMN v TYPE bigint; \
             ALTER TABLE t DETACH PARTITION t_b; INSERT INTO t VALUES (3, 'w', 4, 5)",
        )
        .await
        .expect("muda");
    // A linha 2 passa também com o nome antigo, e o destino ganha essa coluna.
    const NOW: &str = "SELECT id, new, v, extra FROM t ORDER BY id";
    let mut running = lab.start(CONTINUOUS, 2, false).await.expect("volta");
    lab.until(&mut running, async |l| l.same(NOW, NOW).await).await;
    lab.source.batch_execute("INSERT INTO t VALUES (4, 'k', 5, 6)").await.expect("grava");
    lab.until(&mut running, async |l| l.same(NOW, NOW).await).await;
    during(&mut lab, &mut running, Duration::from_secs(2)).await;
    assert_eq!(lab.board.all(), []);
    // O que muda depois da cópia continua com aviso.
    lab.source
        .batch_execute("ALTER TABLE t ADD COLUMN late int DEFAULT 8; INSERT INTO t (id) VALUES (5)")
        .await
        .expect("muda");
    lab.until(&mut running, async |l| one::<bool>(&l.target, "SELECT EXISTS (SELECT 1 FROM t WHERE id = 5)").await)
        .await;
    let told = lab.board.all();
    assert!(told.len() == 1 && told[0].message.contains("A coluna nova late"), "{told:?}");
    running.stop().await;
    lab.end().await;
}

/// A posição vai inteira em cada entrega, duas vezes: no destino e no Pipedeck.
#[tokio::test(flavor = "multi_thread")]
async fn mil_particoes_cabem_em_uma_posicao_pequena() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, v text) PARTITION BY RANGE (id); \
               DO $$ BEGIN FOR i IN 0..999 LOOP \
                 EXECUTE format('CREATE TABLE t_2024_%s PARTITION OF t FOR VALUES FROM (%s) TO (%s)', i, i * 10, i * 10 + 10); \
               END LOOP; END $$; INSERT INTO t VALUES (1, 'a'), (5000, 'b')";
    let Some(mut lab) = Lab::new("thousand", sql, &[stream("public.t", "t", &["id"])]).await else { return };
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same(T, T).await).await;
    lab.source.batch_execute("INSERT INTO t VALUES (2, 'c')").await.expect("grava");
    let position = loop {
        let unit = lab.step(&mut running).await.expect("passo").expect("a origem acabou");
        if unit.batches.iter().any(|b| !b.is_empty()) {
            break unit.position.0.to_string();
        }
    };
    println!("posição com mil partições: {} bytes", position.len());
    assert!(position.len() < 10_000, "{} bytes", position.len());
    running.stop().await;
    lab.source.batch_execute("DROP TABLE t_2024_7; TRUNCATE t_2024_500").await.expect("muda");
    let mut running = lab.start(CONTINUOUS, 2, false).await.expect("volta");
    during(&mut lab, &mut running, Duration::from_secs(3)).await;
    let told = lab.board.all();
    assert_eq!(told.len(), 2, "{told:?}");
    assert!(told[0].message.contains("public.t_2024_7") && told[1].message.contains("public.t_2024_500"), "{told:?}");
    running.stop().await;
    lab.end().await;
}

/// Espera as conexões do Pipedeck saírem do banco da origem.
async fn gone(lab: &Lab) {
    let sql = "SELECT backend_type, state, wait_event, query FROM pg_stat_activity \
               WHERE application_name LIKE 'pipedeck%' AND datname = 'pd_interrupted_src'";
    let end = Instant::now() + Duration::from_secs(3);
    loop {
        // Dentro de uma transação, a origem veria sempre a mesma lista.
        let left = lines(&lab.target, sql).await.expect("atividade");
        if left.is_empty() {
            return;
        }
        assert!(Instant::now() < end, "a consulta continua na origem depois de parar: {left:?}");
        sleep(Duration::from_millis(100)).await;
    }
}

async fn waiting(lab: &Lab, what: &str) {
    let sql = format!(
        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = 'pd_interrupted_src' AND wait_event_type = 'Lock' \
         AND application_name LIKE 'pipedeck%' AND query LIKE '%{what}%')"
    );
    let end = Instant::now() + Duration::from_secs(30);
    while !one::<bool>(&lab.target, &sql).await {
        assert!(Instant::now() < end, "a origem não chegou a esperar");
        sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn parar_encerra_a_consulta_na_origem() {
    let sql = "CREATE TABLE a (id int PRIMARY KEY); INSERT INTO a SELECT g FROM generate_series(1, 5000) g; \
               CREATE TABLE b (id int PRIMARY KEY); INSERT INTO b VALUES (1)";
    let streams = [stream("public.a", "a", &["id"]), stream("public.b", "b", &["id"])];
    let Some(mut lab) = Lab::new("interrupted", sql, &streams).await else { return };
    lab.options.values.insert("readers".into(), "1".into());
    // A única leitura ainda está na primeira tabela quando a segunda trava.
    let mut running = lab.start(SyncMode::Batch, 1, false).await.expect("começa");
    lab.step(&mut running).await.expect("passo");
    lab.source.batch_execute("BEGIN; LOCK TABLE b IN ACCESS EXCLUSIVE MODE").await.expect("trava");
    for _ in 0..9 {
        lab.step(&mut running).await.expect("passo");
    }
    waiting(&lab, "LOCK TABLE").await;
    running.stop().await;
    gone(&lab).await;
    lab.source.batch_execute("ROLLBACK").await.expect("solta");
    // A criação do slot espera as transações abertas. Sem o pedido, ela terminaria depois, com um slot sem dono.
    lab.source.batch_execute("BEGIN; SELECT txid_current()").await.expect("abre");
    let running = lab.start(CONTINUOUS, 3, true).await.expect("começa");
    waiting(&lab, "CREATE_REPLICATION_SLOT").await;
    running.stop().await;
    gone(&lab).await;
    lab.source.batch_execute("ROLLBACK").await.expect("fecha");
    sleep(Duration::from_millis(500)).await;
    let slots = "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'pipedeck_interrupted'";
    assert_eq!(one::<i64>(&lab.source, slots).await, 0, "sobrou um slot");
    lab.end().await;
}

// ---------------------------------------------------------------- teste de conexão

#[tokio::test(flavor = "multi_thread")]
async fn teste_de_conexao_diz_o_que_acontece_sem_chave() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY); CREATE TABLE u (v int); ALTER TABLE u REPLICA IDENTITY FULL";
    let Some(lab) = Lab::new("keyless", sql, &[]).await else { return };
    for mode in [SyncMode::Batch, CONTINUOUS] {
        for (objects, state) in
            [(vec!["public.t"], CheckState::Ok), (vec!["public.t", "public.u"], CheckState::Warning)]
        {
            let scope = CheckScope { mode: Some(mode), objects: objects.into_iter().map(str::to_owned).collect() };
            let checks = Postgres.check(Role::Source, &lab.from, &scope).await;
            let found = checks.iter().find(|c| c.name == "Chave das tabelas").expect("item");
            assert_eq!(found.state, state, "{found:?}");
            assert!(state == CheckState::Ok || found.message.contains("public.u"), "{found:?}");
        }
    }
    lab.end().await;
}
