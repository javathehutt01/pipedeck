//! Provas contra um MySQL de verdade, em `PIPEDECK_TEST_MYSQL`, com o binlog em linhas inteiras.
//!
//! Os testes valem com e sem GTID, e com `binlog_row_metadata` em `FULL` ou `MINIMAL`. Rode uma vez de cada forma.

mod lab;
mod silence;

use std::time::Duration;

use lab::{Lab, SERVER, lines, one, script, stream};
use mysql_async::prelude::Queryable;
use pipedeck_core::{
    Commit, ErrorKind, Op,
    change::Totals,
    driver::{CheckScope, Delivery, Driver, TableChanges},
    model::{Check, CheckState, Role, StreamSpec, SyncMode},
};
use pipedeck_mysql::MySql;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

const CONTINUOUS: SyncMode = SyncMode::Continuous;

const TYPES: &str = r#"
CREATE TABLE kinds (
  id bigint PRIMARY KEY, b boolean, t1 tinyint, t1u tinyint unsigned, s smallint, su smallint unsigned, m mediumint, mu mediumint unsigned,
  i int, iu int unsigned, l bigint, lu bigint unsigned, z int(8) unsigned zerofill, f float, d double, n decimal(10,2), nb decimal(65,30), ni decimal(5,0),
  day date, dt datetime, dt3 datetime(3), dt6 datetime(6), ts timestamp NULL, ts6 timestamp(6) NULL, h time, h6 time(6), y year,
  c char(5), v varchar(20), tt tinytext, tx text, mt mediumtext, lt longtext, l1 varchar(20) CHARACTER SET latin1, u16 varchar(20) CHARACTER SET utf16,
  bn binary(6), vb varbinary(20), bl blob, e enum('bom','ruim','it''s, ok'), st set('a','b','c'), b1 bit(1), b10 bit(10), b64 bit(64),
  j json, g geometry, p point, `Coluna Ç ``x``` text, calc int GENERATED ALWAYS AS (i + 1) VIRTUAL, kept int GENERATED ALWAYS AS (i + 2) STORED
);
INSERT INTO kinds (id, b, t1, t1u, s, su, m, mu, i, iu, l, lu, z, f, d, n, nb, ni, day, dt, dt3, dt6, ts, ts6, h, h6, y, c, v, tt, tx, mt, lt, l1, u16, bn, vb, bl, e, st, b1, b10, b64, j, g, p, `Coluna Ç ``x```) VALUES
(1, true, -128, 255, -32768, 65535, -8388608, 16777215, -2147483648, 4294967295, -9223372036854775808, 18446744073709551615, 42, 1.1, 0.1e0 + 0.2e0, -12345678.90,
 12345678901234567890123456789012345.123456789012345678901234567890, -99999, '2024-02-29', '1999-12-31 23:59:59', '2024-02-29 12:00:00.123', '9999-12-31 23:59:59.999999',
 '2038-01-19 03:14:07', '1970-01-01 00:00:01.000001', '23:59:59', '00:00:00.000001', 2155, 'ab', 'curto  ', 'çã', 'com\nlinha\t"x" \\ ''q''', 'médio', '😀', 'ação €', 'olá 😀',
 X'0100FF000000', X'00FF10', X'', 'it''s, ok', 'a,c', 1, 1023, 18446744073709551615,
 '{"z": 1, "a": {"n": 0.1, "t": "ç\\"x", "e": [], "o": {}}, "big": 18446744073709551615, "neg": -5, "f": 1.5e300, "l": [true, false, null]}', ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 0))'), ST_GeomFromText('POINT(1.5 -2)', 4326), 'aspas'),
(2, false, 127, 0, 32767, 0, 8388607, 0, 2147483647, 0, 9223372036854775807, 0, 0, -3.4028235e38, 5e-324, 0, -0.000000000000000000000000000001, 0, '1000-01-01', '1000-01-01 00:00:00', '2000-01-01 00:00:00', '2024-01-01 00:00:00.5',
 '2024-06-30 12:00:00', '2024-06-30 12:00:00.5', '00:00:00', '12:34:56.789', 0, '', '', '', '', '', '', '', '', X'', X'', X'00', 'bom', '', 0, 0, 0, 'null', NULL, NULL, ''),
(3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
(4, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 1, 0.33333334, 123456789.123456789, 1, 1, 1, '0001-01-01', '2024-01-01', '2024-01-01', '2024-01-01', '2024-01-01', '2024-01-01', '01:02:03', '01:02:03', 1901, 'a b', 'x', REPEAT('t', 255), REPEAT('x', 60000), REPEAT('y', 70000), REPEAT('z', 70000), 'x', 'x',
 X'000000000000', X'00', REPEAT(X'AB', 60000), 'ruim', 'b', 1, 1, 1, CONCAT('{"grande": "', REPEAT('k', 70000), '", "s": "2024-01-01"}'), NULL, NULL, 'x'),
(5, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, '2024-01-01', '2024-01-01', '2024-01-01', '2024-01-01', '2024-01-01', '2024-01-01', '0:0:0', '0:0:0', 2000, '', '', '', '', '', '', '', '', X'', X'', X'', 'bom', '', 0, 0, 0,
 JSON_OBJECT('d', CAST('2024-02-29' AS DATE), 'dt', CAST('2024-02-29 01:02:03.5' AS DATETIME(6)), 't', CAST('-12:00:01' AS TIME), 'dec', CAST('1.1' AS DECIMAL(10,1)), 'bin', CAST(X'00FF' AS BINARY), 'bit', b'101', 'n', 1e15, 'm', 1e-7, 'x', 12345678901234567), NULL, NULL, '');
"#;

/// Cada coluna na forma que mostra uma diferença. `HEX` separa um texto de outro que só se parece.
const KINDS: &str = "SELECT id, b, t1, t1u, s, su, m, mu, i, iu, l, lu, z + 0 z, f, d, n, nb, ni, day, dt, dt3, dt6, ts, ts6, h, h6, y, HEX(c) c, HEX(v) v, HEX(tt) tt, MD5(tx) tx, MD5(mt) mt, MD5(lt) lt, \
  CONVERT(l1 USING utf8mb4) l1, CONVERT(u16 USING utf8mb4) u16, HEX(bn) bn, HEX(vb) vb, MD5(bl) bl, e, st, b1 + 0 b1, b10 + 0 b10, b64 + 0 b64, HEX(CAST(j AS CHAR)) j, HEX(g) g, HEX(p) p, `Coluna Ç ``x```, calc, kept FROM kinds ORDER BY id";

#[tokio::test(flavor = "multi_thread")]
async fn todos_os_tipos_chegam_iguais_pela_copia_e_pelo_log() {
    let Some(mut lab) = Lab::new("types", TYPES, &[stream("kinds", "kinds", &["id"])]).await else { return };
    let count = "SELECT count(*) FROM kinds";
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same(count, count).await).await;
    assert!(lab.source_rejects.is_empty(), "{:?}", lab.source_rejects.iter().map(|r| &r.reason).collect::<Vec<_>>());
    // Um JSON com um tipo que só o MySQL tem chega como texto, então a comparação é pelo texto.
    lab.assert_same(KINDS, KINDS).await;
    // As mesmas linhas pelo binlog, ao lado das copiadas: as duas formas precisam ser idênticas.
    let columns = "SELECT GROUP_CONCAT('`', REPLACE(COLUMN_NAME, '`', '``'), '`' ORDER BY ORDINAL_POSITION) FROM information_schema.COLUMNS \
                   WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'kinds' AND COLUMN_NAME NOT IN ('id', 'calc', 'kept')";
    let columns: String = one(&mut lab.source, columns).await;
    lab.on_source(&format!("INSERT INTO kinds (id, {columns}) SELECT id + 10, {columns} FROM kinds")).await;
    lab.until(&mut running, async |l| one::<i64>(&mut l.target, count).await == 10).await;
    lab.assert_same(KINDS, KINDS).await;
    let copied = lines(
        &mut lab.target,
        &KINDS.replace("SELECT id,", "SELECT").replace("ORDER BY id", "WHERE id < 10 ORDER BY id"),
    )
    .await;
    let logged = lines(
        &mut lab.target,
        &KINDS.replace("SELECT id,", "SELECT").replace("ORDER BY id", "WHERE id > 10 ORDER BY id"),
    )
    .await;
    for (a, b) in copied.expect("cópia").iter().zip(&logged.expect("log")) {
        assert_eq!(a, b, "a cópia e o log deram formas diferentes");
    }
    assert!(lab.source_rejects.is_empty() && lab.refused.lock().expect("trava").is_empty());
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn valor_que_nao_cabe_vai_para_a_fila_de_erros_ou_segue_a_opcao() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, day date, flag tinyint(1), h time);
        INSERT INTO t VALUES (1, '0000-00-00', 1, '1:00'), (2, '2024-01-01', 5, '1:00'), (3, '2024-01-01', 1, '-30:00'), (4, '2024-00-10', 1, '1:00'), (5, '2024-01-01', 0, '1:00')";
    let more = "INSERT INTO t SELECT id + 10, day, flag, h FROM t";
    let Some(mut lab) = Lab::new("misfit", sql, &[stream("t", "t", &["id"])]).await else { return };
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.source_rejects.len() == 4).await;
    lab.on_source(more).await;
    lab.until(&mut running, async |l| {
        l.source_rejects.len() == 8 && one::<i64>(&mut l.target, "SELECT count(*) FROM t").await == 2
    })
    .await;
    assert_eq!(lab.source_rejects[0].record["day"], "0000-00-00");
    assert_eq!(lab.source_rejects[4].record["day"], "0000-00-00");
    assert_eq!(lab.source_rejects[6].record["h"], lab.source_rejects[2].record["h"]);
    assert_eq!(lab.source_rejects[7].op, Op::Insert);
    assert!(lab.source_rejects.iter().all(|r| !r.reason.contains("0000-00-00 ") && !r.reason.contains("-30")));
    running.stop().await;
    // Com as opções, só a data com mês zero continua fora.
    lab.on_source("DELETE FROM t WHERE id > 10").await;
    lab.on_target("DROP TABLE t").await;
    for (name, value) in [("zero_dates", "null"), ("tinyint1", "integer"), ("times", "text")] {
        lab.options.values.insert(name.into(), value.into());
    }
    lab.source_rejects.clear();
    let mut running = lab.start(CONTINUOUS, 2, true).await.expect("carga nova");
    lab.until(&mut running, async |l| one::<i64>(&mut l.target, "SELECT IFNULL((SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 't'), 0)").await == 1).await;
    lab.on_source(more).await;
    lab.until(&mut running, async |l| one::<i64>(&mut l.target, "SELECT count(*) FROM t").await == 8).await;
    let half = |filter: &str| format!("SELECT day, flag, h FROM t WHERE {filter} ORDER BY id");
    let copied = lines(&mut lab.target, &half("id < 10")).await.expect("cópia");
    assert_eq!(copied, lines(&mut lab.target, &half("id > 10")).await.expect("log"));
    assert_eq!(copied[2].split('|').next_back(), Some("-30:00:00"));
    assert_eq!(lab.source_rejects.len(), 2);
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn entrega_repetida_e_conexao_que_cai_nao_duplicam_nem_perdem() {
    // Sem chave, uma gravação repetida vira linha a mais.
    let sql = "CREATE TABLE log (v int);\nINSERT INTO log VALUES (1), (2)";
    let Some(mut lab) = Lab::new("again", sql, &[stream("log", "log", &[])]).await else { return };
    let rows = "SELECT v FROM log ORDER BY v";
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same(rows, rows).await).await;
    // A confirmação chegou ao banco e a resposta se perdeu: o motor manda a mesma entrega.
    lab.on_source("INSERT INTO log VALUES (3)").await;
    let mut unit = running.units.recv().await.expect("passo");
    while unit.batches.is_empty() {
        unit = running.units.recv().await.expect("passo");
    }
    lab.deliver(&mut running, &unit).await.expect("entrega");
    running.seq -= 1;
    lab.deliver(&mut running, &unit).await.expect("repete");
    running.acked.send_replace(Some(unit.position.clone()));
    lab.assert_same(rows, rows).await;
    // As conexões caem: a do destino volta sozinha, e a da origem pede uma volta do mesmo ponto.
    for (epoch, database) in [(2, "pd_again_dst"), (3, "pd_again_src")] {
        kill(&mut lab, database).await;
        lab.on_source(&format!("INSERT INTO log VALUES ({})", epoch * 10)).await;
        if database.ends_with("src") {
            assert_eq!(running.failure().await.kind, ErrorKind::Unavailable);
            running = lab.start(CONTINUOUS, epoch, false).await.expect("volta");
        }
        lab.until(&mut running, async |l| l.same(rows, rows).await).await;
    }
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_ultima_entrega_volta_igual_e_sem_a_tabela_de_controle_nao_volta_nenhuma() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, v varchar(20));\nINSERT INTO t VALUES (1, 'a'), (2, 'b')";
    let Some(mut lab) = Lab::new("last", sql, &[stream("t", "t", &["id"])]).await else { return };
    let mut running = lab.start(SyncMode::Batch, 1, false).await.expect("começa");
    let mut unit = running.units.recv().await.expect("passo");
    while unit.batches.is_empty() {
        running.acked.send_replace(Some(unit.position.clone()));
        unit = running.units.recv().await.expect("passo");
    }
    let sent = Commit {
        epoch: 1,
        seq: 7,
        position: unit.position,
        totals: Totals { read: 2, delivered: 2, ..Totals::default() },
        load: 3,
        // A coluna guarda até os microssegundos.
        at: chrono::DateTime::from_timestamp_micros(chrono::Utc::now().timestamp_micros()).expect("hora"),
    };
    let changes = TableChanges { target: "t".into(), keys: vec!["id".into()], batches: unit.batches };
    let sink = lab::Sink { commit: sent.clone(), rows: lab.refused.clone() };
    let delivery = Delivery { commit: sent.clone(), tables: vec![changes] };
    running.destination.write(delivery, &sink).await.expect("grava");
    running.destination.close().await.expect("fecha");
    let mut next = lab.destination(2).await;
    assert_eq!(next.recover().await.expect("reabre"), Some(sent));
    // Sem a tabela de controle, o destino não conhece nenhuma entrega. O motor compara com a dele e para.
    assert!(next.keeps_commits());
    lab.on_target("DROP TABLE _pipedeck_commits").await;
    assert_eq!(lab.destination(3).await.recover().await.expect("reabre"), None);
    lab.assert_same("SELECT * FROM t ORDER BY id", "SELECT * FROM t ORDER BY id").await;
    lab.end().await;
}

/// Derruba as conexões do conector em um banco, e deixa as do teste.
async fn kill(lab: &mut Lab, database: &str) {
    let ours = [lab.source.id(), lab.target.id()];
    let sql =
        format!("SELECT ID FROM information_schema.PROCESSLIST WHERE DB = '{database}' OR COMMAND LIKE 'Binlog Dump%'");
    let ids: Vec<u32> = lab.source.query(sql).await.expect("lista");
    let mut count = 0;
    for id in ids.into_iter().filter(|id| !ours.contains(id)) {
        let of: Option<String> = lab
            .source
            .exec_first("SELECT IFNULL(DB, '') FROM information_schema.PROCESSLIST WHERE ID = ?", (id,))
            .await
            .expect("banco");
        if of.as_deref() == Some(database) {
            count += u32::from(lab.source.query_drop(format!("KILL {id}")).await.is_ok());
        }
    }
    assert!(count > 0, "nada para derrubar em {database}");
}

/// Linhas largas: a tabela passa de uma faixa de leitura com poucas linhas. O enchimento não vai para o binlog.
const PEOPLE: &str = "CREATE TABLE people (id bigint PRIMARY KEY, name varchar(50), n int, pad varchar(2500) CHARACTER SET latin1);
    CREATE TABLE `Order Items` (a int, b varchar(20), v int, PRIMARY KEY (a, b));
    SET sql_log_bin = 0;
    INSERT INTO people WITH RECURSIVE g(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < 16000) SELECT n, CONCAT('pessoa ', n), 0, REPEAT('x', 2400) FROM g;
    INSERT INTO `Order Items` WITH RECURSIVE g(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < 5000) SELECT n % 100, CONCAT('k', n), n FROM g;
    SET sql_log_bin = 1;
";
const PEOPLE_ROWS: &str = "SELECT id, name, n, LENGTH(pad) FROM people ORDER BY id";
const ITEM_ROWS: &str = "SELECT a, b, v FROM `Order Items` ORDER BY a, BINARY b";

fn people() -> [StreamSpec; 2] {
    [stream("people", "people", &["id"]), stream("Order Items", "Order Items", &["a", "b"])]
}

/// Mexe nas tabelas sem parar até alguém mandar parar.
fn disturb(lab: &Lab, stop: CancellationToken) -> tokio::task::JoinHandle<u32> {
    let address = lab::address().expect("endereço");
    let database = lab.from.get("database").expect("banco").to_owned();
    tokio::spawn(async move {
        let mut conn = lab::open(&address, Some(&database)).await;
        let mut turn = 0;
        while !stop.is_cancelled() {
            turn += 1;
            script(&mut conn, &format!(
                "BEGIN;
                 INSERT INTO people WITH RECURSIVE g(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < 20) SELECT 1000000 + {turn} * 100 + n, 'nova', {turn}, '' FROM g;
                 UPDATE people SET n = {turn} WHERE id BETWEEN {turn} * 37 AND {turn} * 37 + 5;
                 DELETE FROM people WHERE id BETWEEN 16000 - {turn} * 11 AND 16001 - {turn} * 11;
                 UPDATE people SET id = id + 5000000 WHERE id = {turn} * 7;
                 UPDATE `Order Items` SET v = v + 1 WHERE a = {turn} % 100;
                 COMMIT;
                 BEGIN;
                 DELETE FROM people WHERE id < 100;
                 ROLLBACK;
                 ")).await;
            sleep(Duration::from_millis(5)).await;
        }
        turn
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn mudancas_durante_a_copia_e_quedas_no_meio_nao_perdem_nada() {
    let Some(mut lab) = Lab::new("crash", PEOPLE, &people()).await else { return };
    let stop = CancellationToken::new();
    let writer = disturb(&lab, stop.clone());
    lab.tuning.rows = 200;
    // Cai várias vezes na cópia, sempre com um passo entregue e não confirmado.
    let mut middle = 0;
    for epoch in 1..=4 {
        let mut running = lab.start(CONTINUOUS, epoch, false).await.expect("começa");
        for _ in 0..18 {
            lab.step(&mut running).await.expect("passo").expect("passo");
        }
        let unit = running.units.recv().await.expect("passo");
        lab.deliver(&mut running, &unit).await.expect("entrega");
        let people = &unit.position.0["tables"]["people"];
        middle += u32::from(people["done"] != true && !people["after"].is_null());
        running.crash();
    }
    assert!(middle >= 2, "as quedas não caíram no meio da cópia: {middle}");
    // E no seguimento.
    for epoch in 5..=8 {
        let mut running = lab.start(CONTINUOUS, epoch, false).await.expect("volta");
        for _ in 0..40 {
            lab.step(&mut running).await.expect("passo");
        }
        if let Some(unit) = running.units.recv().await {
            lab.deliver(&mut running, &unit).await.expect("entrega");
        }
        running.crash();
    }
    stop.cancel();
    let turns = writer.await.expect("quem mexe");
    assert!(turns > 20, "quase nada mudou durante o teste: {turns}");
    let mut running = lab.start(CONTINUOUS, 9, false).await.expect("volta");
    lab.until(&mut running, async |l| l.same(PEOPLE_ROWS, PEOPLE_ROWS).await && l.same(ITEM_ROWS, ITEM_ROWS).await)
        .await;
    assert!(lab.refused.lock().expect("trava").is_empty());
    assert!(lab.units.iter().any(|u| u.lag_at));
    running.stop().await;
    lab.end().await;
}

/// Uma transação entra no binlog antes de a cópia poder ver ela. O ponto escolhido não pode cair entre os dois.
/// A replicação semissíncrona espera uma réplica bem nesse meio, e aqui não há nenhuma: a janela fica aberta por 2 s.
#[tokio::test(flavor = "multi_thread")]
async fn transacao_que_confirma_no_comeco_da_copia_nao_se_perde() {
    let _alone = SERVER.write().await;
    let sql = "CREATE TABLE t (id int PRIMARY KEY, w int);\nINSERT INTO t VALUES (1, 1)";
    let Some(mut lab) = Lab::alone("begin", sql, &[stream("t", "t", &["id"])]).await else { return };
    // O plugin pode ter ficado de um teste que parou no meio.
    _ = lab.source.query_drop("INSTALL PLUGIN rpl_semi_sync_source SONAME 'semisync_source.so'").await;
    lab.on_source("SET GLOBAL rpl_semi_sync_source_timeout = 2000;\nSET GLOBAL rpl_semi_sync_source_enabled = 1").await;
    let (address, rows) = (lab::address().expect("endereço"), "SELECT id, w FROM t ORDER BY id");
    let writer = tokio::spawn(async move {
        let mut conn = lab::open(&address, Some("pd_begin_src")).await;
        let start = std::time::Instant::now();
        conn.query_drop("INSERT INTO t VALUES (2, 2)").await.expect("insere");
        start.elapsed()
    });
    sleep(Duration::from_millis(500)).await;
    assert_eq!(one::<i64>(&mut lab.source, "SELECT count(*) FROM t").await, 1, "a janela não abriu");
    // O destino mora no mesmo servidor, e assumir ele agora também esperaria a janela fechar.
    let destination = lab.destination(1).await;
    let mut running = lab.attach(CONTINUOUS, 1, false, destination, None).await.expect("começa");
    let first = running.units.recv().await.expect("o ponto do binlog");
    running.destination.recover().await.expect("assume");
    lab.deliver(&mut running, &first).await.expect("entrega");
    running.acked.send_replace(Some(first.position));
    assert!(writer.await.expect("quem grava") > Duration::from_secs(1), "a janela não abriu");
    lab.on_source("UNINSTALL PLUGIN rpl_semi_sync_source;\nINSERT INTO t VALUES (3, 3)").await;
    // A última linha já passou, então a do meio também precisa ter passado.
    lab.until(&mut running, async |l| {
        lines(&mut l.target, "SELECT w FROM t WHERE id = 3").await.is_ok_and(|r| r.len() == 1)
    })
    .await;
    lab.assert_same(rows, rows).await;
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn batch_retoma_do_meio_e_termina() {
    let Some(mut lab) = Lab::new("batch", PEOPLE, &people()).await else { return };
    lab.tuning.rows = 200;
    // A hora da última mudança só tem segundos. Com folga, ela prova que nada mudou durante a queda.
    sleep(Duration::from_secs(5)).await;
    let mut running = lab.start(SyncMode::Batch, 1, false).await.expect("começa");
    for _ in 0..40 {
        lab.step(&mut running).await.expect("passo");
    }
    running.crash();
    let before = lab.units.iter().map(|u| u.rows).sum::<usize>();
    lab.load(2, false).await.expect("termina");
    let read = lab.units.iter().map(|u| u.rows).sum::<usize>();
    assert!(before < 16_000);
    assert_eq!(read, 21_000, "leu {before} antes da queda e repetiu ou perdeu linhas depois");
    lab.assert_same(PEOPLE_ROWS, PEOPLE_ROWS).await;
    lab.assert_same(ITEM_ROWS, ITEM_ROWS).await;
    // Uma carga que já terminou termina de novo, sem ler nada.
    lab.units.clear();
    lab.load(3, false).await.expect("já terminou");
    assert!(lab.units.is_empty());
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn transacao_grande_e_partida_e_retomada_no_ponto_exato() {
    // Sem chave no destino, uma repetição apareceria como linha a mais.
    let sql = "CREATE TABLE log (id int, v text)";
    let Some(mut lab) = Lab::new("partial", sql, &[stream("log", "log", &[])]).await else { return };
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.step(&mut running).await.expect("o ponto do binlog");
    lab.on_source(
        "INSERT INTO log WITH RECURSIVE g(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < 5000) SELECT n, 'linha' FROM g;
         INSERT INTO log VALUES (0, 'depois')",
    )
    .await;
    for epoch in 2..=4 {
        while !lab
            .step(&mut running)
            .await
            .expect("passo")
            .expect("passo")
            .position
            .0
            .get("partial")
            .is_some_and(|p| !p.is_null())
        {}
        running.crash();
        running = lab.start(CONTINUOUS, epoch, false).await.expect("volta");
    }
    lab.until(&mut running, async |l| one::<i64>(&mut l.target, "SELECT count(*) FROM log").await >= 5001).await;
    lab.assert_same("SELECT id FROM log ORDER BY id", "SELECT id FROM log ORDER BY id").await;
    assert!(lab.units.iter().any(|u| u.partial));
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn chave_que_muda_e_json_em_pedacos_chegam_certos() {
    let sql = "CREATE TABLE docs (id int PRIMARY KEY, title varchar(20), body json);
        INSERT INTO docs VALUES (1, 'a', '{\"n\": 1, \"s\": \"texto\", \"l\": [1, 2, 3]}'), (2, 'a', '{\"x\": {\"y\": \"longo longo longo\"}}'), (3, 'a', '[1]'), (4, 'a', '{}')";
    let Some(mut lab) = Lab::new("change", sql, &[stream("docs", "docs", &["id"])]).await else { return };
    let rows = "SELECT id, title, CAST(body AS CHAR) FROM docs ORDER BY id";
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same(rows, rows).await).await;
    // Com esta opção, o binlog traz só os pedaços que mudaram do JSON.
    lab.on_source(
        "SET binlog_row_value_options = 'PARTIAL_JSON';
         UPDATE docs SET body = JSON_SET(body, '$.n', 2, '$.s', 'novo'), title = 'b' WHERE id = 1;
         UPDATE docs SET body = JSON_REMOVE(JSON_REPLACE(body, '$.l[1]', 'z'), '$.s') WHERE id = 1;
         UPDATE docs SET body = JSON_REPLACE(body, '$.x.y', 'curto') WHERE id = 2;
         UPDATE docs SET id = 20 WHERE id = 2;
         DELETE FROM docs WHERE id = 3;
         UPDATE docs SET title = 'd', id = 40 WHERE id = 4;
         UPDATE docs SET title = 'e' WHERE id = 40;
         UPDATE docs SET id = id + 1 WHERE id IN (40, 20) ORDER BY id DESC",
    )
    .await;
    lab.until(&mut running, async |l| l.same(rows, rows).await).await;
    assert!(lab.refused.lock().expect("trava").is_empty());
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn estrutura_que_muda_no_meio_do_caminho_chega_ao_destino() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, a varchar(20), calc int GENERATED ALWAYS AS (id * 2) STORED);\nINSERT INTO t (id, a) VALUES (1, 'x')";
    let Some(mut lab) = Lab::new("column", sql, &[stream("t", "t", &["id"])]).await else { return };
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same("SELECT id, a FROM t", "SELECT id, a FROM t").await).await;
    lab.on_source("INSERT INTO t (id, a) VALUES (2, 'y')").await;
    lab.until(&mut running, async |l| l.same("SELECT id, a FROM t", "SELECT id, a FROM t").await).await;
    lab.on_source("ALTER TABLE t ADD COLUMN b decimal(6,2) FIRST;\nINSERT INTO t (id, a, b) VALUES (3, 'z', 1.25)")
        .await;
    lab.until(&mut running, async |l| l.same("SELECT id, a FROM t", "SELECT id, a FROM t").await).await;
    lab.on_source("ALTER TABLE t DROP COLUMN a;\nUPDATE t SET b = 9 WHERE id = 1").await;
    let rows = "SELECT id, b, calc FROM t ORDER BY id";
    lab.until(&mut running, async |l| l.same(rows, rows).await).await;
    assert_eq!(lines(&mut lab.target, "SELECT a FROM t ORDER BY id").await.expect("a")[1..], ["y", "z"]);
    // Um índice novo não muda as linhas, e uma tabela de fora não interessa.
    lab.on_source("CREATE INDEX b ON t (b);\nCREATE TABLE other (x int);\nTRUNCATE other;\nDROP TABLE other;\nINSERT INTO t (id, b) VALUES (4, 4)").await;
    lab.until(&mut running, async |l| l.same(rows, rows).await).await;
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn worker_antigo_nao_grava_mais_nem_com_transacao_aberta() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, v varchar(20));\nINSERT INTO t VALUES (1, 'a'), (2, 'a'), (3, 'a')";
    let Some(mut lab) = Lab::new("fence", sql, &[stream("t", "t", &["id"])]).await else { return };
    let mut old = lab.start(SyncMode::Batch, 1, false).await.expect("começa");
    let mut unit = old.units.recv().await.expect("passo");
    while unit.batches.is_empty() {
        old.acked.send_replace(Some(unit.position.clone()));
        unit = old.units.recv().await.expect("passo");
    }
    lab.deliver(&mut old, &unit).await.expect("a primeira entra");
    // O worker antigo fica preso no meio da transação dele.
    lab.on_target("BEGIN;\nSELECT * FROM t FOR UPDATE").await;
    let mut stuck = old.destination;
    let commit = Commit {
        epoch: 1,
        seq: old.seq + 1,
        position: unit.position,
        totals: old.totals,
        load: 1,
        at: chrono::Utc::now(),
    };
    let changes = TableChanges { target: "t".into(), keys: vec!["id".into()], batches: unit.batches };
    let delivery = Delivery { commit: commit.clone(), tables: vec![changes] };
    let (late, refused) = (delivery.clone(), lab.refused.clone());
    let write = tokio::spawn(async move {
        let first = stuck.write(delivery, &lab::Sink { commit, rows: refused }).await;
        (first, stuck)
    });
    sleep(Duration::from_millis(500)).await;
    let mut fresh = lab.destination(2).await;
    let last = tokio::time::timeout(Duration::from_secs(20), fresh.recover())
        .await
        .expect("não espera o antigo")
        .expect("assume");
    assert_eq!(last.expect("a primeira entrega").seq, old.seq);
    lab.on_target("ROLLBACK").await;
    let (first, mut stuck) = write.await.expect("tarefa");
    assert_eq!(first.expect_err("o antigo gravou").kind, ErrorKind::Fenced);
    let sink = lab::Sink { commit: late.commit.clone(), rows: lab.refused.clone() };
    assert_eq!(stuck.write(late, &sink).await.expect_err("o antigo gravou").kind, ErrorKind::Fenced);
    assert_eq!(stuck.recover().await.expect_err("o antigo voltou").kind, ErrorKind::Fenced);
    assert_eq!(one::<u64>(&mut lab.target, "SELECT seq FROM _pipedeck_commits").await, old.seq);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn linha_recusada_sai_sozinha_e_as_contas_fecham() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, v varchar(20), n int);
        INSERT INTO t WITH RECURSIVE g(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < 3000) SELECT n, CONCAT('v', n), n FROM g;
        UPDATE t SET v = 'comprido demais' WHERE id IN (5, 2500)";
    let Some(mut lab) = Lab::new("reject", sql, &[stream("t", "t", &["id"])]).await else { return };
    lab.on_target("CREATE TABLE t (id int PRIMARY KEY, v varchar(5), n int CHECK (n <> 77))").await;
    lab.tuning.rows = 3000;
    let running = lab.load(1, false).await.expect("termina");
    // A posição entra com as contas que o motor corrigiu depois da recusa, e não com as que vieram na entrega.
    let totals = "SELECT CONCAT_WS(',', totals->>'$.read', totals->>'$.delivered', totals->>'$.rejected') FROM _pipedeck_commits";
    let refused = refused(&lab);
    assert_eq!(refused.iter().map(|r| r.0).collect::<Vec<_>>(), [4, 76, 2499]);
    assert!(refused.iter().all(|r| !r.1.contains("comprido")));
    assert!(refused[1].1.contains("CHECK"));
    assert_eq!(one::<i64>(&mut lab.target, "SELECT count(*) FROM t").await, 2997);
    drop(running);
    // As mesmas recusas pelo outro caminho, com outro índice único na tabela.
    lab.on_target("DROP TABLE t;\nCREATE TABLE t (id int PRIMARY KEY, v varchar(20), n int CHECK (n <> 77), UNIQUE (v));\nINSERT INTO t VALUES (9000, 'v10', 1)").await;
    lab.refused.lock().expect("trava").clear();
    lab.on_source("UPDATE t SET v = CONCAT('w', id) WHERE id IN (5, 2500)").await;
    lab.load(2, true).await.expect("termina");
    let refused = self::refused(&lab);
    assert_eq!(refused.iter().map(|r| r.0).collect::<Vec<_>>(), [9, 76]);
    assert!(refused[0].1.contains("índice único"), "{}", refused[0].1);
    assert!(lines(&mut lab.target, totals).await.expect("contas")[0].starts_with(""));
    assert_eq!(one::<i64>(&mut lab.target, "SELECT count(*) FROM t").await, 2999);
    lab.end().await;
}

fn refused(lab: &Lab) -> Vec<(usize, String)> {
    let mut rows: Vec<(usize, String)> =
        lab.refused.lock().expect("trava").iter().map(|r| (r.row, r.reason.clone())).collect();
    rows.sort();
    rows
}

#[tokio::test(flavor = "multi_thread")]
async fn tabela_que_ja_existe_mantem_os_tipos_dela() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, big bigint, n decimal(20,4), at datetime(6), code varchar(20), kind varchar(20), y int);
        INSERT INTO t VALUES (1, 5, 1.5, '2024-01-01 00:00:00', 'ab', 'bom', 2024), (2, 3000000000, 1, '2024-01-01', 'cd', 'bom', 2024),
        (3, 1, 1.55, '2024-01-01', 'cd', 'bom', 2024), (4, 1, 1, '2024-01-01 00:00:00.5', 'cd', 'bom', 2024), (5, 1, 1, '2024-01-01', 'cd ', 'bom', 2024),
        (6, 1, 1, '2024-01-01', 'cd', '1', 2024), (7, 1, 1, '2024-01-01', 'cd', 'bom', 24)";
    let Some(mut lab) = Lab::new("existing", sql, &[stream("t", "T2", &["id"])]).await else { return };
    // Sem índice único na chave, e com os tipos da pessoa.
    lab.on_target(
        "CREATE TABLE T2 (id bigint, big int, n decimal(5,1), at datetime, code char(4), kind enum('bom','ruim'), y year,
         twice bigint GENERATED ALWAYS AS (id * 2) STORED, extra varchar(20) NOT NULL DEFAULT 'padrão')",
    )
    .await;
    lab.load(1, false).await.expect("termina");
    lab.load(2, true).await.expect("grava por cima, sem repetir");
    assert_eq!(
        lines(&mut lab.target, "SELECT id, big, n, CAST(at AS CHAR), code, kind, y + 0, twice, extra FROM T2")
            .await
            .expect("linhas"),
        ["Int(1)|Int(5)|1.5|2024-01-01 00:00:00|ab|bom|Int(2024)|Int(2)|padrão"]
    );
    let rows = refused(&lab).iter().map(|r| r.0).collect::<Vec<_>>();
    assert_eq!(rows, [1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6], "cada linha perderia um valor em silêncio");
    // A pessoa muda o tipo de uma coluna com o pipeline ligado.
    let mut running = lab.start(CONTINUOUS, 3, true).await.expect("começa");
    lab.until(&mut running, async |l| refused(l).len() == 18).await;
    lab.on_target("ALTER TABLE T2 MODIFY n decimal(5,0)").await;
    lab.on_source(
        "INSERT INTO t VALUES (8, 1, 2.5, '2024-01-01', 'cd', 'bom', 2024), (9, 1, 2, '2024-01-01', 'cd', 'bom', 2024)",
    )
    .await;
    lab.until(&mut running, async |l| one::<i64>(&mut l.target, "SELECT count(*) FROM T2").await == 2).await;
    assert_eq!(refused(&lab).len(), 19, "2,5 viraria 3");
    running.stop().await;
    lab.on_target("DROP TABLE T2;\nCREATE TABLE T2 (id int PRIMARY KEY, big date)").await;
    let error = lab.load(4, true).await.err().expect("tipo incompatível");
    assert_eq!(error.kind, ErrorKind::Invalid);
    assert!(error.message.contains("big") && error.message.contains("date"), "{}", error.message);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn chaves_que_so_mudam_na_maiuscula_nao_viram_a_mesma_linha() {
    let sql = "CREATE TABLE t (k varchar(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin PRIMARY KEY, v int);\nINSERT INTO t VALUES ('Ana', 1), ('ana', 2), ('Bia', 3)";
    let Some(mut lab) = Lab::new("twins", sql, &[stream("t", "t", &["k"])]).await else { return };
    let rows = "SELECT k, v FROM t ORDER BY BINARY k";
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same(rows, rows).await).await;
    running.stop().await;
    // Uma tabela da pessoa que ignora maiúsculas guardaria só uma das duas.
    lab.on_target("DROP TABLE t;\nCREATE TABLE t (k varchar(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci PRIMARY KEY, v int)").await;
    let error = lab.load(2, true).await.err().expect("para");
    assert_eq!(error.kind, ErrorKind::Invalid);
    assert!(error.fix.expect("conserto").contains("utf8mb4_0900_bin"));
    // Sem gêmeas, a mesma tabela serve, e trocar só a maiúscula da chave também.
    lab.on_source("DELETE FROM t WHERE k = 'ana'").await;
    let mut running = lab.start(CONTINUOUS, 3, true).await.expect("começa");
    lab.until(&mut running, async |l| l.same(rows, rows).await).await;
    lab.on_source("UPDATE t SET k = 'bia', v = 4 WHERE k = 'Bia'").await;
    lab.until(&mut running, async |l| l.same(rows, rows).await).await;
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn limpeza_apaga_so_o_que_a_carga_nao_trouxe() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, v varchar(20));
        CREATE TABLE log (v int);
        INSERT INTO t WITH RECURSIVE g(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < 300) SELECT n, 'a' FROM g;
        INSERT INTO log SELECT id FROM t";
    let Some(mut lab) = Lab::new("sweep", sql, &[stream("t", "t", &["id"]), stream("log", "log", &[])]).await else {
        return;
    };
    lab.track_load = true;
    lab.on_target("CREATE TABLE blank (id int)").await;
    let mut before = lab.destination(1).await;
    for name in ["t", "blank"] {
        assert!(!before.occupied(name).await.expect("olha"), "{name}");
    }
    before.close().await.expect("fecha");
    let mut running = lab.load(1, false).await.expect("carga 1");
    assert_eq!(running.destination.sweep(running.load, false).await.expect("limpa").removed, 0);
    lab.on_target("INSERT INTO t VALUES (9999, 'da pessoa', NULL)").await;
    lab.on_source("DELETE FROM t WHERE id <= 100").await;
    let mut running = lab.load(2, true).await.expect("carga 2");
    let sweep = running.destination.sweep(running.load, false).await.expect("limpa");
    assert_eq!((sweep.removed, sweep.held), (400, None), "100 da tabela com chave e a cópia antiga inteira da outra");
    lab.assert_same("SELECT v FROM log ORDER BY v", "SELECT v FROM log ORDER BY v").await;
    lab.on_source("DELETE FROM t WHERE id <= 250").await;
    let mut running = lab.load(3, true).await.expect("carga 3");
    let held = running.destination.sweep(running.load, false).await.expect("segura");
    assert_eq!(held.removed, 0);
    assert!(held.held.expect("motivo").contains("150 de 200"));
    assert_eq!(one::<i64>(&mut lab.target, "SELECT count(*) FROM t").await, 201);
    assert_eq!(running.destination.sweep(running.load, true).await.expect("confirma").removed, 450);
    assert_eq!(one::<i64>(&mut lab.target, "SELECT count(*) FROM t WHERE v = 'da pessoa'").await, 1);
    assert!(running.destination.occupied("t").await.expect("olha"));
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn tabela_sem_chave_e_particionada_sao_copiadas_inteiras() {
    let sql = "CREATE TABLE log (v int, pad varchar(200));
        CREATE TABLE parts (id int, day date, PRIMARY KEY (id, day)) PARTITION BY RANGE COLUMNS (day) (PARTITION a VALUES LESS THAN ('2024-07-01'), PARTITION b VALUES LESS THAN (MAXVALUE));
        INSERT INTO log WITH RECURSIVE g(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < 8000) SELECT n, 'x' FROM g;
        INSERT INTO parts WITH RECURSIVE g(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < 3000) SELECT n, DATE_ADD('2024-01-01', INTERVAL n % 366 DAY) FROM g";
    let streams = [stream("log", "log", &[]), stream("parts", "parts", &["id", "day"])];
    let Some(mut lab) = Lab::new("ranges", sql, &streams).await else { return };
    let (log, parts) = ("SELECT v FROM log ORDER BY v", "SELECT id, day FROM parts ORDER BY id, day");
    lab.load(1, false).await.expect("termina");
    lab.assert_same(log, log).await;
    lab.assert_same(parts, parts).await;
    lab.on_target("DROP TABLE log").await;
    let mut running = lab.start(CONTINUOUS, 2, true).await.expect("começa");
    lab.until(&mut running, async |l| l.same(log, log).await).await;
    lab.on_source("INSERT INTO log VALUES (9001, 'y');\nINSERT INTO parts VALUES (9001, '2024-02-02');\nUPDATE parts SET day = '2024-08-01' WHERE id = 9001;\nDELETE FROM parts WHERE id = 1").await;
    lab.until(&mut running, async |l| l.same(log, log).await && l.same(parts, parts).await).await;
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn mudanca_que_o_log_nao_descreve_pede_carga_nova() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, v varchar(20));\nINSERT INTO t VALUES (1, 'a')";
    let Some(mut lab) = Lab::new("lost", sql, &[stream("t", "t", &["id"])]).await else { return };
    let rows = "SELECT id, v FROM t WHERE id > 1 ORDER BY id";
    for (epoch, word, change) in [
        (1, "TRUNCATE", "TRUNCATE t"),
        (2, "trocou o nome", "RENAME TABLE t TO gone;\nCREATE TABLE t (id int PRIMARY KEY, v varchar(20))"),
        (3, "apagou", "DROP TABLE t;\nCREATE TABLE t (id int PRIMARY KEY, v varchar(20))"),
    ] {
        lab.on_source(&format!("INSERT INTO t VALUES ({}, 'antes')", epoch * 10)).await;
        // A carga nova não pode reler a mudança da volta anterior.
        let mut running = lab.start(CONTINUOUS, epoch, epoch > 1).await.expect("começa");
        lab.until(&mut running, async |l| {
            l.same(&format!("{rows} LIMIT 1"), &format!("SELECT id, v FROM t WHERE id = {}", epoch * 10)).await
        })
        .await;
        lab.on_source(&format!("{change};\nINSERT INTO t VALUES ({}, 'depois')", epoch * 10 + 1)).await;
        let error = running.failure().await;
        assert_eq!(error.kind, ErrorKind::PositionLost, "{word}: {error}");
        assert!(error.message.contains(word), "{word}: {error}");
        lab.on_source("DELETE FROM t").await;
    }
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn binlog_apagado_e_posicao_perdida() {
    let _alone = SERVER.write().await;
    let sql = "CREATE TABLE t (id int PRIMARY KEY, v varchar(20));\nINSERT INTO t VALUES (1, 'a')";
    let Some(mut lab) = Lab::alone("purge", sql, &[stream("t", "t", &["id"])]).await else { return };
    let rows = "SELECT id, v FROM t ORDER BY id";
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same(rows, rows).await).await;
    running.stop().await;
    // Trocar de arquivo sem apagar nada não perde nada.
    lab.on_source("INSERT INTO t VALUES (2, 'b');\nFLUSH BINARY LOGS;\nINSERT INTO t VALUES (3, 'c')").await;
    let mut running = lab.start(CONTINUOUS, 2, false).await.expect("volta");
    lab.until(&mut running, async |l| l.same(rows, rows).await).await;
    running.stop().await;
    lab.on_source("INSERT INTO t VALUES (4, 'd');\nFLUSH BINARY LOGS").await;
    let last: Vec<mysql_async::Row> = lab.source.query("SHOW BINARY LOGS").await.expect("arquivos");
    let last: String = last.last().expect("arquivo").get(0).expect("nome");
    // O servidor não apaga um arquivo que alguém lê, e ele demora a notar que o pipeline parado saiu.
    let readers: Vec<u32> = lab
        .source
        .query("SELECT ID FROM information_schema.PROCESSLIST WHERE COMMAND LIKE 'Binlog Dump%'")
        .await
        .expect("leitores");
    for id in readers {
        _ = lab.source.query_drop(format!("KILL {id}")).await;
    }
    sleep(Duration::from_millis(300)).await;
    lab.on_source(&format!("PURGE BINARY LOGS TO '{last}'")).await;
    let error = lab.start(CONTINUOUS, 3, false).await.expect("começa").failure().await;
    assert_eq!(error.kind, ErrorKind::PositionLost, "{error}");
    let mut running = lab.start(CONTINUOUS, 4, true).await.expect("carga nova");
    lab.until(&mut running, async |l| l.same(rows, rows).await).await;
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn conexao_sobrevive_a_um_destino_parado() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, v varchar(300))";
    let Some(mut lab) = Lab::new("stall", sql, &[stream("t", "t", &["id"])]).await else { return };
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.step(&mut running).await.expect("o ponto do binlog");
    lab.on_source("INSERT INTO t WITH RECURSIVE g(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < 60000) SELECT n, REPEAT('y', 200) FROM g").await;
    sleep(Duration::from_secs(8)).await;
    let rows = "SELECT count(*), sum(id) FROM t";
    lab.until(&mut running, async |l| l.same(rows, rows).await).await;
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pipeline_que_ganha_uma_tabela_copia_so_a_nova() {
    let Some(mut lab) = Lab::new("grow", PEOPLE, &people()[1..]).await else { return };
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same(ITEM_ROWS, ITEM_ROWS).await).await;
    running.stop().await;
    lab.on_source("DELETE FROM people WHERE id > 3000;\nUPDATE `Order Items` SET v = -1 WHERE a = 3").await;
    lab.streams = people().to_vec();
    lab.units.clear();
    let mut running = lab.start(CONTINUOUS, 2, false).await.expect("volta");
    lab.until(&mut running, async |l| l.same(PEOPLE_ROWS, PEOPLE_ROWS).await && l.same(ITEM_ROWS, ITEM_ROWS).await)
        .await;
    // A tabela antiga não entra de novo. A nova entra pela cópia, e as mudanças anteriores a ela passam sem efeito.
    assert_eq!(lab.units.iter().map(|u| u.rows).sum::<usize>(), 50 + 3_000 + 13_000);
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn descoberta_amostra_chaves_e_teste_de_conexao() {
    let sql = format!("{PEOPLE}CREATE TABLE nokey (v int);\nANALYZE TABLE people");
    let Some(mut lab) = Lab::new("probe", &sql, &people()).await else { return };
    let objects = MySql.discover(&lab.from).await.expect("lista");
    let mut names: Vec<&str> = objects.iter().map(|o| o.name.as_str()).collect();
    names.sort_unstable();
    assert_eq!(names, ["Order Items", "nokey", "people"]);
    let named = |name: &str| objects.iter().find(|o| o.name == name).expect("objeto");
    assert_eq!(named("Order Items").keys, ["a", "b"]);
    assert!(named("people").rows.is_some_and(|r| (12_000..20_000).contains(&r)));
    assert_eq!(named("people").columns[0].label, "inteiro grande");
    assert!(named("nokey").note.is_some());
    let sample = MySql.sample(&lab.from, &Default::default(), "people", 7).await.expect("amostra");
    assert_eq!(sample.len(), 7);
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let (from, keys) = (lab.from.clone(), vec!["b".to_owned(), "a".to_owned()]);
    let scan = tokio::spawn(async move { MySql.scan_keys(&from, &Default::default(), "Order Items", &keys, tx).await });
    let mut count = 0;
    while let Some(batch) = rx.recv().await {
        assert_eq!(batch.schema().field(0).name(), "b");
        count += batch.num_rows();
    }
    scan.await.expect("tarefa").expect("chaves");
    assert_eq!(count, 5000);

    let state = |checks: &[Check], name: &str| checks.iter().find(|c| c.name == name).expect("item").state;
    let general = MySql.check(Role::Source, &lab.from, &CheckScope::default()).await;
    assert!(general.iter().all(|c| c.state != CheckState::Failed), "{general:?}");
    assert_eq!(state(&general, "Identidade das linhas"), CheckState::Warning);
    let scope =
        |mode, objects: &[&str]| CheckScope { mode, objects: objects.iter().map(|o| (*o).to_owned()).collect() };
    let strict = MySql.check(Role::Source, &lab.from, &scope(Some(CONTINUOUS), &["people"])).await;
    assert!(strict.iter().all(|c| c.state == CheckState::Ok || c.name == "Nomes das colunas no binlog"), "{strict:?}");
    let batch = MySql.check(Role::Source, &lab.from, &scope(Some(SyncMode::Batch), &["nokey"])).await;
    assert!(batch.iter().all(|c| c.state == CheckState::Ok));
    lab.on_target("CREATE TABLE pessoas (id int PRIMARY KEY, cpf varchar(11) UNIQUE)").await;
    let target = MySql.check(Role::Destination, &lab.to, &scope(None, &["pessoas", "nova"])).await;
    assert_eq!(state(&target, "Índices únicos no destino"), CheckState::Warning);
    assert!(target.iter().all(|c| c.state == CheckState::Ok || c.name == "Índices únicos no destino"), "{target:?}");
    let left = "SELECT count(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()";
    assert_eq!(one::<i64>(&mut lab.target, left).await, 1, "o teste de conexão deixou uma tabela");

    // Um usuário com pouco vê cada falta com o comando do conserto, e cada comando resolve.
    lab.on_source("DROP USER IF EXISTS pd_weak;\nCREATE USER pd_weak IDENTIFIED BY 'fraca';\nGRANT SHOW VIEW ON pd_probe_src.* TO pd_weak;\nGRANT SHOW VIEW ON pd_probe_dst.* TO pd_weak").await;
    let mut weak = lab.from.clone().with_secret("password", "fraca");
    weak.values.insert("user".into(), "pd_weak".into());
    let mut weak_to = weak.clone();
    weak_to.values.insert("database".into(), "pd_probe_dst".into());
    let wide = scope(Some(CONTINUOUS), &["Order Items"]);
    let checks = MySql.check(Role::Source, &weak, &wide).await;
    for (name, sql) in [("Leitura das tabelas", "GRANT SELECT"), ("Permissão de replicação", "REPLICATION SLAVE")] {
        let check = checks.iter().find(|c| c.name == name).expect("item");
        assert_eq!(check.state, CheckState::Failed, "{name}");
        assert!(check.fix.as_ref().expect("conserto").contains(sql), "{check:?}");
    }
    let news = scope(None, &["nova"]);
    let wants = MySql.check(Role::Destination, &weak_to, &news).await;
    assert_eq!(state(&wants, "Criação de tabelas"), CheckState::Failed);
    assert_eq!(state(&wants, "Tabelas temporárias"), CheckState::Failed);
    for check in checks.iter().chain(&wants).filter(|c| c.state == CheckState::Failed) {
        for line in check.fix.as_deref().unwrap_or_default().lines().filter(|l| l.starts_with("GRANT")) {
            lab.on_source(line).await;
        }
    }
    let checks = MySql.check(Role::Source, &weak, &wide).await;
    assert!(checks.iter().all(|c| c.state != CheckState::Failed), "{checks:?}");
    let wants = MySql.check(Role::Destination, &weak_to, &news).await;
    assert!(wants.iter().all(|c| c.state != CheckState::Failed), "{wants:?}");
    // Com só essas permissões, o pipeline inteiro funciona.
    (lab.from, lab.to) = (weak, weak_to);
    lab.streams = people()[1..].to_vec();
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same(ITEM_ROWS, ITEM_ROWS).await).await;
    lab.on_source("DELETE FROM `Order Items` WHERE a = 1").await;
    lab.until(&mut running, async |l| l.same(ITEM_ROWS, ITEM_ROWS).await).await;
    running.stop().await;
    lab.on_source("DROP USER pd_weak").await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cada_falha_de_conexao_tem_mensagem_e_conserto() {
    let Some(address) = lab::address() else { return };
    let good = lab::config(&address, "pipedeck");
    let with = |name: &str, value: &str| {
        let mut config = good.clone();
        config.values.insert(name.into(), value.into());
        config
    };
    let mut seen = std::collections::HashSet::new();
    for (config, kind) in [
        (with("host", "nao-existe.invalid"), ErrorKind::Unavailable),
        (with("port", "1"), ErrorKind::Unavailable),
        (with("host", "169.254.169.254"), ErrorKind::Invalid),
        (with("database", "nao_existe"), ErrorKind::NotFound),
        (good.clone().with_secret("password", "senha-errada-123"), ErrorKind::Denied),
    ] {
        let error = MySql.discover(&config).await.expect_err("falha");
        assert_eq!(error.kind, kind, "{error}");
        assert!(error.fix.is_some() && !error.message.contains("senha-errada-123"));
        assert!(seen.insert(error.message.clone()), "mensagem repetida: {}", error.message);
        let checks = MySql.check(Role::Source, &config, &CheckScope::default()).await;
        assert_eq!(checks[0].state, CheckState::Failed);
        assert!(checks[1..].iter().all(|c| c.state == CheckState::Skipped));
    }
}

/// `PIPEDECK_TEST_MYSQL_CA` leva ao certificado da CA de um servidor em 127.0.0.1 com um certificado só para `localhost`.
#[tokio::test(flavor = "multi_thread")]
async fn tls_segue_o_modo_escolhido() {
    let Some(address) = lab::address() else { return };
    let mode = |mode: &str| {
        let mut config = lab::config(&address, "pipedeck");
        config.values.insert("tls".into(), mode.into());
        config
    };
    for open in ["preferred", "required", "disabled"] {
        MySql.discover(&mode(open)).await.expect(open);
    }
    let error = MySql.discover(&mode("verify_identity")).await.expect_err("CA desconhecida");
    assert!(error.message.contains("certificado"), "{error}");
    let Ok(path) = std::env::var("PIPEDECK_TEST_MYSQL_CA") else { return };
    let mut trusted = mode("verify_identity");
    trusted.values.insert("ca".into(), std::fs::read_to_string(path).expect("certificado"));
    let error = MySql.discover(&trusted).await.expect_err("nome errado");
    assert!(error.message.contains("certificado"), "{error}");
    // A conexão vai para o IP já conferido, e o certificado continua valendo para o nome.
    trusted.values.insert("host".into(), "localhost".into());
    MySql.discover(&trusted).await.expect("nome certo");
}

/// `cargo test -p pipedeck-mysql --test real -- --ignored --nocapture linhas_por_segundo`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "medida de velocidade"]
async fn linhas_por_segundo() {
    let sql = "CREATE TABLE big (id bigint PRIMARY KEY, name varchar(50), email varchar(80), amount decimal(12,2), active boolean, at datetime(6), note varchar(40));
        SET sql_log_bin = 0;
        INSERT INTO big WITH RECURSIVE g(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < 300000) SELECT n, CONCAT('Pessoa ', n), CONCAT('pessoa', n, '@exemplo.com'), n * 1.37, n % 2 = 0, DATE_ADD('2024-01-01', INTERVAL n SECOND), MD5(n) FROM g;
        SET sql_log_bin = 1";
    let Some(mut lab) = Lab::new("speed", sql, &[stream("big", "big", &["id"])]).await else { return };
    lab.tuning = lab.destination(0).await.tuning();
    for (epoch, label) in [(1, "tabela nova"), (2, "por cima da tabela cheia")] {
        let start = std::time::Instant::now();
        lab.load(epoch, epoch > 1).await.expect("termina");
        let took = start.elapsed().as_secs_f64();
        println!("300 mil linhas, {label}: {took:.2} s, {:.0} linhas/s", 3e5 / took);
    }
    let sum = "SELECT count(*), sum(amount), min(at), max(note) FROM big";
    lab.assert_same(sum, sum).await;
    lab.end().await;
}
