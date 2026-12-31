//! O que passaria sem aviso: cada teste aqui nasceu de um defeito que existiu, ou guarda um caminho que ninguém provava.

use std::time::{Duration, Instant};

use mysql_async::prelude::Queryable;
use pipedeck_core::{
    Config, ErrorKind,
    driver::{CheckScope, Driver, Tuning},
    model::{CheckState, Role, StreamSpec, SyncMode},
};
use pipedeck_mysql::MySql;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::sleep,
};

use crate::lab::{Lab, Running, SERVER, lines, one, stream};

const CONTINUOUS: SyncMode = SyncMode::Continuous;
const T: &str = "SELECT * FROM t ORDER BY id";

fn t() -> [StreamSpec; 1] {
    [stream("t", "t", &["id"])]
}

/// A cópia de todas as tabelas terminou, e essa posição está gravada.
fn copied(lab: &Lab) -> bool {
    lab.units.last().is_some_and(|u| u.done)
}

/// Um pipeline contínuo de `t` para `t`, já em dia e com a cópia terminada.
async fn followed(name: &str, sql: &str) -> Option<(Lab, Running)> {
    let mut lab = Lab::new(name, sql, &t()).await?;
    let running = caught_up(&mut lab).await;
    Some((lab, running))
}

async fn caught_up(lab: &mut Lab) -> Running {
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| copied(l) && l.same(T, T).await).await;
    running
}

/// Anda alguns passos de uma cópia e cai, com a posição gravada.
async fn half(lab: &mut Lab, mode: SyncMode, steps: usize) {
    let mut running = lab.start(mode, 1, false).await.expect("começa");
    for _ in 0..steps {
        lab.step(&mut running).await.expect("passo");
    }
    running.crash();
}

const NUMBERS: &str = "CREATE TABLE t (id int PRIMARY KEY, code int NOT NULL);
    INSERT INTO t WITH RECURSIVE g(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < 5000) SELECT n, 5000 - n FROM g";

#[tokio::test(flavor = "multi_thread")]
async fn chave_primaria_trocada_no_meio_da_copia_nao_pula_linhas() {
    for (name, mode) in [("otherkey", SyncMode::Batch), ("otherkey_log", CONTINUOUS)] {
        let Some(mut lab) = Lab::new(name, NUMBERS, &t()).await else { return };
        half(&mut lab, mode, 5).await;
        lab.on_source("ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (code)").await;
        if mode == SyncMode::Batch {
            lab.load(2, false).await.expect("termina");
        } else {
            let mut running = lab.start(mode, 2, false).await.expect("volta");
            lab.until(&mut running, async |l| copied(l)).await;
            running.stop().await;
        }
        lab.assert_same(T, T).await;
        lab.end().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn linha_que_troca_de_chave_entre_duas_passadas_do_batch_nao_some() {
    let Some(mut lab) = Lab::new("moved", NUMBERS, &t()).await else { return };
    half(&mut lab, SyncMode::Batch, 4).await;
    // A linha sai da parte que falta e entra na parte que já passou.
    lab.on_source("UPDATE t SET id = -1 WHERE id = 4900").await;
    lab.load(2, false).await.expect("termina");
    lab.assert_same(T, T).await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lista_de_enum_trocada_no_meio_do_log_nao_troca_os_valores() {
    let sql =
        "CREATE TABLE t (id int PRIMARY KEY, e enum('a','b'), s set('x','y'));\nINSERT INTO t VALUES (1, 'a', 'x')";
    let Some((mut lab, running)) = followed("enum", sql).await else { return };
    let named: String = one(&mut lab.source, "SELECT @@GLOBAL.binlog_row_metadata").await;
    if named != "FULL" {
        // Sem os nomes no binlog, a leitura para e pede outra carga.
        running.stop().await;
        return lab.end().await;
    }
    running.stop().await;
    lab.on_source(
        "INSERT INTO t VALUES (2, 'a', 'x');
         ALTER TABLE t MODIFY e enum('b','a'), MODIFY s set('y','x');
         INSERT INTO t VALUES (3, 'a', 'x')",
    )
    .await;
    // As duas listas chegam no mesmo passo.
    lab.tuning.wait = Duration::from_secs(2);
    let mut running = lab.start(CONTINUOUS, 2, false).await.expect("volta");
    lab.until(&mut running, async |l| one::<i64>(&mut l.target, "SELECT count(*) FROM t").await == 3).await;
    lab.assert_same(T, T).await;
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn tabela_que_entra_depois_de_trocar_colunas_nao_mistura_os_valores() {
    let _alone = SERVER.write().await;
    let sql = "CREATE TABLE t (id int PRIMARY KEY);
        CREATE TABLE u (id int PRIMARY KEY, a int, b int);
        INSERT INTO t VALUES (1)";
    let Some(mut lab) = Lab::alone("late", sql, &t()).await else { return };
    let before: String = one(&mut lab.source, "SELECT @@GLOBAL.binlog_row_metadata").await;
    lab.on_source("SET GLOBAL binlog_row_metadata = 'MINIMAL'").await;
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| copied(l)).await;
    running.stop().await;
    lab.on_source("INSERT INTO u VALUES (1, 10, 20);\nALTER TABLE u MODIFY a int AFTER b").await;
    lab.streams.push(stream("u", "u", &["id"]));
    let mut running = lab.start(CONTINUOUS, 2, false).await.expect("volta");
    // O binlog sem nomes descreve a linha na ordem antiga, e a tabela já está na nova.
    let error = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Err(e) = lab.step(&mut running).await {
                panic!("{e}");
            }
            if running.task.is_finished() {
                break;
            }
        }
        (&mut running.task).await.expect("tarefa")
    })
    .await;
    lab.on_source(&format!("SET GLOBAL binlog_row_metadata = '{before}'")).await;
    let rows = lines(&mut lab.target, "SELECT id, a, b FROM u").await.unwrap_or_default();
    assert!(rows.is_empty() || rows == ["Int(1)|Int(10)|Int(20)"], "os valores trocaram de coluna: {rows:?}");
    assert_eq!(error.expect("parou").expect_err("pede carga nova").kind, ErrorKind::PositionLost);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn limite_de_linhas_do_servidor_nao_corta_a_copia() {
    let _alone = SERVER.write().await;
    let Some(mut lab) = Lab::alone("limit", NUMBERS, &t()).await else { return };
    lab.on_source("SET GLOBAL sql_select_limit = 100").await;
    let done = lab.load(1, false).await;
    lab.on_source("SET GLOBAL sql_select_limit = 18446744073709551615").await;
    done.expect("termina");
    lab.assert_same("SELECT count(*) FROM t", "SELECT count(*) FROM t").await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn casas_que_a_coluna_arredondaria_sao_recusadas() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, d double, f float);
        INSERT INTO t VALUES (1, 1.25, 0.5), (2, 1.239, 0.5), (3, 1, 0.123), (4, -7.1, 0.1)";
    let Some(mut lab) = Lab::new("places", sql, &t()).await else { return };
    // O MySQL arredonda para as casas do tipo sem dizer nada, até no modo estrito.
    lab.on_target("CREATE TABLE t (id int PRIMARY KEY, d double(10,2), f float(7,1))").await;
    lab.load(1, false).await.expect("termina");
    let rows = lines(&mut lab.target, "SELECT id, CAST(d AS CHAR), CAST(f AS CHAR) FROM t ORDER BY id").await;
    assert_eq!(rows.expect("linhas"), ["Int(1)|1.25|0.5", "Int(4)|-7.10|0.1"]);
    assert_eq!(lab.refused.lock().expect("trava").len(), 2);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn funcao_que_muda_a_tabela_com_o_binlog_em_texto_para_a_leitura() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY);
        INSERT INTO t VALUES (1);
        CREATE FUNCTION add_one(n int) RETURNS int DETERMINISTIC MODIFIES SQL DATA BEGIN INSERT INTO t VALUES (n); RETURN n; END";
    // O log não diz de quem é a função, e ela para também os pipelines dos outros testes.
    let _alone = SERVER.write().await;
    let Some(mut lab) = Lab::alone("function", sql, &t()).await else { return };
    let running = caught_up(&mut lab).await;
    lab.on_source("SET SESSION binlog_format = 'STATEMENT';\nSELECT add_one(2);\nSET SESSION binlog_format = 'ROW';\nINSERT INTO t VALUES (3)").await;
    let error = running.failure().await;
    assert_eq!(error.kind, ErrorKind::PositionLost, "{error}");
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_mesma_tabela_duas_vezes_no_pipeline_e_erro() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY);\nINSERT INTO t VALUES (1)";
    let twice = [stream("t", "a", &["id"]), stream("pd_twice_src.t", "b", &["id"])];
    let Some(lab) = Lab::new("twice", sql, &twice).await else { return };
    for (epoch, mode) in [(1, SyncMode::Batch), (2, CONTINUOUS)] {
        let error = lab.start(mode, epoch, true).await.expect("começa").failure().await;
        assert_eq!(error.kind, ErrorKind::Invalid, "{error}");
    }
    lab.end().await;
}

/// As conexões do conector em um banco, sem as do teste.
async fn connections(lab: &mut Lab, database: &str) -> Vec<String> {
    let ours = [lab.source.id(), lab.target.id()];
    let sql = format!(
        "SELECT ID, CONCAT_WS(' ', COMMAND, STATE, INFO) FROM information_schema.PROCESSLIST WHERE DB = '{database}'"
    );
    let rows: Vec<(u32, String)> = lab.source.query(sql).await.expect("lista");
    rows.into_iter().filter(|(id, _)| !ours.contains(id)).map(|(_, what)| what).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn consulta_presa_nao_fica_no_banco_depois_de_parar() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY);\nINSERT INTO t VALUES (1)";
    let Some(mut lab) = Lab::new("stuck", sql, &t()).await else { return };
    // Quem segura a tabela deixa a leitura esperando, sem prazo do lado do servidor.
    lab.on_source("LOCK TABLES t WRITE").await;
    let running = lab.start(SyncMode::Batch, 1, false).await.expect("começa");
    sleep(Duration::from_millis(700)).await;
    assert!(!connections(&mut lab, "pd_stuck_src").await.is_empty(), "a leitura não chegou a esperar");
    running.stop().await;
    sleep(Duration::from_secs(2)).await;
    assert_eq!(connections(&mut lab, "pd_stuck_src").await, Vec::<String>::new());
    lab.on_source("UNLOCK TABLES").await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn copia_abandonada_nao_le_o_resto_da_tabela() {
    let _alone = SERVER.write().await;
    let sql = "CREATE TABLE t (id int, pad varchar(2500) CHARACTER SET latin1);
        SET sql_log_bin = 0;
        INSERT INTO t WITH RECURSIVE g(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < 12000) SELECT n, REPEAT('x', 2400) FROM g;
        SET sql_log_bin = 1";
    let Some(mut lab) = Lab::alone("drain", sql, &[stream("t", "t", &[])]).await else { return };
    let sent = "SELECT CAST(VARIABLE_VALUE AS UNSIGNED) FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Bytes_sent'";
    let mut running = lab.start(SyncMode::Batch, 1, false).await.expect("começa");
    lab.step(&mut running).await.expect("passo");
    running.stop().await;
    let before: u64 = one(&mut lab.source, sent).await;
    sleep(Duration::from_secs(3)).await;
    let after: u64 = one(&mut lab.source, sent).await;
    assert!(after - before < 10_000_000, "o servidor mandou mais {} bytes para ninguém", after - before);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn transacao_comprimida_e_partida_chega_uma_vez() {
    let sql = "CREATE TABLE t (id int, v varchar(20))";
    let Some(mut lab) = Lab::new("packed", sql, &[stream("t", "t", &[])]).await else { return };
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.step(&mut running).await.expect("o ponto do binlog");
    lab.on_source(
        "SET SESSION binlog_transaction_compression = ON;
         INSERT INTO t WITH RECURSIVE g(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < 5000) SELECT n, 'junto' FROM g;
         INSERT INTO t VALUES (6000, 'depois');
         SET SESSION binlog_transaction_compression = OFF;
         INSERT INTO t VALUES (6001, 'solto')",
    )
    .await;
    for epoch in 2..=3 {
        while !lab.step(&mut running).await.expect("passo").expect("passo").position.0["partial"].is_object() {}
        running.crash();
        running = lab.start(CONTINUOUS, epoch, false).await.expect("volta");
    }
    lab.until(&mut running, async |l| one::<i64>(&mut l.target, "SELECT count(*) FROM t").await >= 5002).await;
    lab.assert_same(T, T).await;
    running.stop().await;
    lab.end().await;
}

/// Colunas que só o banco vê, uma transação desfeita em parte e um `XA` de outra tabela.
#[tokio::test(flavor = "multi_thread")]
async fn coluna_escondida_savepoint_e_xa_de_fora_nao_atrapalham() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, a varchar(20), hidden int INVISIBLE, KEY f ((UPPER(a))));
        CREATE TABLE other (x int);
        INSERT INTO t (id, a, hidden) VALUES (1, 'x', 7)";
    let rows = "SELECT id, a, hidden FROM t ORDER BY id";
    let Some(mut lab) = Lab::new("hidden", sql, &t()).await else { return };
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same(rows, rows).await).await;
    lab.on_source(
        "BEGIN;
         INSERT INTO t (id, a, hidden) VALUES (2, 'y', 8);
         SAVEPOINT s;
         INSERT INTO t (id, a) VALUES (3, 'desfeita');
         ROLLBACK TO s;
         INSERT INTO t (id, a, hidden) VALUES (4, 'z', 9);
         COMMIT;
         XA START 'a';
         INSERT INTO other VALUES (1);
         XA END 'a';
         XA PREPARE 'a';
         XA ROLLBACK 'a';
         UPDATE t SET hidden = 1 WHERE id = 1",
    )
    .await;
    lab.until(&mut running, async |l| l.same(rows, rows).await).await;
    running.stop().await;
    lab.end().await;
}

/// Uma chave de texto que ignora maiúsculas e acentos, com faixas e uma queda no meio.
#[tokio::test(flavor = "multi_thread")]
async fn chave_de_texto_que_ignora_acentos_e_cortada_sem_perder_linhas() {
    let sql = "CREATE TABLE t (id varchar(40) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci, n int, pad varchar(2500) CHARACTER SET latin1, PRIMARY KEY (id, n));
        SET sql_log_bin = 0;
        INSERT INTO t WITH RECURSIVE g(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < 16000)
          SELECT CONCAT(ELT(1 + n % 6, 'é', 'E', 'e', 'Ç', 'c', 'z '), n DIV 40), n, REPEAT('x', 2400) FROM g;
        SET sql_log_bin = 1";
    let rows = "SELECT HEX(id), n FROM t ORDER BY n";
    let Some(mut lab) = Lab::new("accent", sql, &[stream("t", "t", &["id", "n"])]).await else { return };
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    for _ in 0..12 {
        lab.step(&mut running).await.expect("passo");
    }
    running.crash();
    let mut running = lab.start(CONTINUOUS, 2, false).await.expect("volta");
    lab.until(&mut running, async |l| one::<i64>(&mut l.target, "SELECT count(*) FROM t").await == 16_000).await;
    lab.assert_same(rows, rows).await;
    running.stop().await;
    lab.end().await;
}

/// Números, textos e datas ao acaso, em tipos soltos e dentro de um JSON: a cópia e o binlog dão o mesmo valor.
#[tokio::test(flavor = "multi_thread")]
async fn valores_ao_acaso_saem_iguais_pela_copia_e_pelo_log() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, d double, f float, n decimal(65,30), h time(3), at datetime(2), ts timestamp(4) NULL, b varbinary(40), c varchar(40) CHARACTER SET cp1252x, j json);
        INSERT INTO t WITH RECURSIVE g(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < 3000)
          SELECT n, (RAND(n) - 0.5) * POW(10, FLOOR(RAND() * 600) - 300), (RAND() - 0.5) * POW(10, FLOOR(RAND() * 60) - 30),
            (RAND() - 0.5) * POW(10, FLOOR(RAND() * 60) - 28), SEC_TO_TIME(RAND() * 86399), FROM_UNIXTIME(RAND() * 2000000000), FROM_UNIXTIME(1 + RAND() * 2000000000),
            UNHEX(MD5(n)), CONVERT(UNHEX(CONCAT(HEX(32 + n % 95), HEX(160 + n % 90))) USING latin1), NULL FROM g;
        UPDATE t SET j = JSON_OBJECT('d', d, 'n', CAST(id * 1.37 AS DECIMAL(14,6)), 'i', FLOOR(d / POW(10, FLOOR(LOG10(ABS(d) + 1)))), 'p', POW(10, id % 40 - 20), 'q', id * 0.1e0, 'r', id * 1e13, 'h', h, 'at', at, 'ts', ts, 'b', b, 'c', c, CHAR(id % 128 USING utf8mb4), 'k')"
        .replace("cp1252x", "latin1");
    let Some(mut lab) = Lab::new("chance", &sql, &t()).await else { return };
    lab.tuning = Tuning { rows: 3_000, ..lab.tuning };
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    let count = "SELECT count(*) FROM t";
    let whole = async |l: &mut Lab| {
        assert!(l.source_rejects.is_empty(), "{:?}", l.source_rejects[0]);
        assert!(l.refused.lock().expect("trava").is_empty(), "{:?}", l.refused.lock().expect("trava")[0]);
        l.same(count, count).await
    };
    lab.until(&mut running, whole).await;
    lab.on_source("INSERT INTO t SELECT id + 10000, d, f, n, h, at, ts, b, c, j FROM t").await;
    lab.until(&mut running, whole).await;
    let half = |low: i32| {
        format!(
            "SELECT id % 10000, d, f, n, h, at, ts, HEX(b), HEX(c), j FROM t WHERE id BETWEEN {low} AND {} ORDER BY id",
            low + 9_999
        )
    };
    let copied = lines(&mut lab.target, &half(0)).await.expect("cópia");
    let logged = lines(&mut lab.target, &half(10_000)).await.expect("log");
    for (a, b) in copied.iter().zip(&logged) {
        assert_eq!(a, b);
    }
    assert_eq!((copied.len(), logged.len()), (3000, 3000));
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn byte_sem_letra_nao_vira_interrogacao() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, c varchar(20) CHARACTER SET cp1251);
        INSERT INTO t VALUES (1, 'дом'), (2, X'E498EC'), (3, '?')";
    let Some(mut lab) = Lab::new("letters", sql, &t()).await else { return };
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| lines(&mut l.target, T).await.is_ok_and(|r| r.len() >= 2)).await;
    lab.on_source("INSERT INTO t SELECT id + 10, c FROM t").await;
    lab.until(&mut running, async |l| one::<i64>(&mut l.target, "SELECT count(*) FROM t WHERE id > 10").await >= 2)
        .await;
    let rows = lines(&mut lab.target, "SELECT id, c FROM t ORDER BY id").await.expect("linhas");
    assert_eq!(rows, ["Int(1)|дом", "Int(3)|?", "Int(11)|дом", "Int(13)|?"]);
    assert_eq!(lab.source_rejects.len(), 2, "o mesmo valor sai igual pela cópia e pelo log");
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn tabela_apagada_do_destino_nao_volta_so_com_as_mudancas_novas() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY);\nINSERT INTO t VALUES (1)";
    let Some((mut lab, mut running)) = followed("dropped", sql).await else { return };
    lab.on_target("DROP TABLE t").await;
    lab.on_source("INSERT INTO t VALUES (2)").await;
    for _ in 0..2 {
        let end = Instant::now() + Duration::from_secs(30);
        let error = loop {
            assert!(Instant::now() < end, "a entrega seguiu sem a tabela");
            match lab.step(&mut running).await {
                Ok(Some(_)) => {}
                Ok(None) => panic!("a origem parou antes"),
                Err(e) => break e,
            }
        };
        assert_eq!(error.kind, ErrorKind::PositionLost, "{error}");
        running.crash();
        // Depois de uma queda, só o Pipedeck lembra que a tabela já tinha linhas.
        lab.written = vec!["t".into()];
        running = lab.start(CONTINUOUS, 2, false).await.expect("volta");
    }
    let count: i64 = one(
        &mut lab.source,
        "SELECT count(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'pd_dropped_dst' AND TABLE_NAME = 't'",
    )
    .await;
    assert_eq!(count, 0, "a tabela não pode voltar vazia");
    running.crash();
    lab.end().await;
}

/// O MySQL troca o vazio por um número novo nesta coluna, sem nenhum erro.
#[tokio::test(flavor = "multi_thread")]
async fn vazio_em_coluna_obrigatoria_e_recusado() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, n int);\nINSERT INTO t VALUES (1, 7), (2, NULL)";
    let Some(mut lab) = Lab::new("empty", sql, &t()).await else { return };
    lab.on_target("CREATE TABLE t (id int PRIMARY KEY, n int NOT NULL AUTO_INCREMENT, KEY (n))").await;
    lab.load(1, false).await.expect("termina");
    assert_eq!(lines(&mut lab.target, T).await.expect("linhas"), ["Int(1)|Int(7)"]);
    assert_eq!(lab.refused.lock().expect("trava").len(), 1);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn coluna_que_so_muda_nas_maiusculas_tem_um_erro_claro() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, Total int);\nINSERT INTO t VALUES (1, 7)";
    let Some(mut lab) = Lab::new("casing", sql, &t()).await else { return };
    lab.on_target("CREATE TABLE t (id int PRIMARY KEY, total int)").await;
    let error = lab.load(1, false).await.err().expect("recusa");
    assert_eq!(error.kind, ErrorKind::Invalid, "{error}");
    lab.end().await;
}

/// A tabela é refeita enquanto a leitura estável está aberta, antes de chegar a vez dela.
#[tokio::test(flavor = "multi_thread")]
async fn tabela_refeita_durante_a_copia_e_lida_de_novo() {
    let sql = format!("CREATE TABLE z (id int PRIMARY KEY, a int);\nINSERT INTO z VALUES (1, 2);\n{NUMBERS}");
    let both = [stream("t", "t", &["id"]), stream("z", "z", &["id"])];
    let Some(mut lab) = Lab::new("rebuilt", &sql, &both).await else { return };
    lab.options = Config::from_values([("readers", "1")]);
    let mut running = lab.start(SyncMode::Batch, 1, false).await.expect("começa");
    lab.step(&mut running).await.expect("passo");
    lab.on_source("ALTER TABLE z ADD COLUMN b int, ALGORITHM = COPY").await;
    while lab.step(&mut running).await.expect("passo").is_some() {}
    let error = (&mut running.task).await.expect("tarefa").expect_err("a leitura não vê mais a tabela");
    assert_eq!(error.kind, ErrorKind::Unavailable, "{error}");
    lab.load(2, false).await.expect("termina");
    lab.assert_same("SELECT * FROM z", "SELECT * FROM z").await;
    lab.end().await;
}

/// Os códigos dos avisos, na ordem e sem repetição.
fn notices(lab: &Lab) -> Vec<String> {
    let mut ids: Vec<String> = lab.notices.lock().expect("trava").iter().map(|n| n.id.clone()).collect();
    ids.dedup();
    ids
}

#[tokio::test(flavor = "multi_thread")]
async fn mudanca_de_estrutura_que_muda_linhas_antigas_vira_um_aviso() {
    let sql =
        "CREATE TABLE t (id int PRIMARY KEY, v varchar(10), n decimal(9,4));\nINSERT INTO t VALUES (1, 'a', 1.2345)";
    let Some((mut lab, mut running)) = followed("notice", sql).await else { return };
    let count = "SELECT count(*) FROM t";
    // Nada disto muda uma linha que já existe.
    lab.on_source("ALTER TABLE t MODIFY v varchar(200), ADD plain int;\nINSERT INTO t (id) VALUES (2)").await;
    lab.until(&mut running, async |l| l.same(count, count).await).await;
    assert_eq!(notices(&lab), Vec::<String>::new());
    running.stop().await;

    lab.on_source("ALTER TABLE t ADD filled int NOT NULL DEFAULT 5;\nALTER TABLE t MODIFY n decimal(9,2)").await;
    lab.on_source("INSERT INTO t (id) VALUES (3)").await;
    // A queda vem antes de a posição passar, e a descoberta se repete com o mesmo código.
    let mut seen = Vec::new();
    for epoch in 2..=3 {
        lab.notices.lock().expect("trava").clear();
        let mut running = lab.start(CONTINUOUS, epoch, false).await.expect("volta");
        let end = Instant::now() + Duration::from_secs(20);
        while notices(&lab).len() < 2 && !running.task.is_finished() {
            assert!(Instant::now() < end, "faltou um aviso: {:?}", notices(&lab));
            _ = tokio::time::timeout(Duration::from_millis(50), running.units.recv()).await;
        }
        seen.push(notices(&lab));
        running.crash();
    }
    assert_eq!(seen[0], seen[1]);
    assert_eq!(seen[0].len(), 2, "{seen:?}");
    let text = lab.notices.lock().expect("trava")[0].message.clone();
    assert!(text.contains("pd_notice_src.t"), "{text}");
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cascata_de_chave_estrangeira_vira_um_aviso() {
    let sql = "CREATE TABLE p (id int PRIMARY KEY);
        CREATE TABLE t (id int PRIMARY KEY, p int, FOREIGN KEY (p) REFERENCES p (id) ON DELETE CASCADE);
        INSERT INTO p VALUES (1);
        INSERT INTO t VALUES (1, 1)";
    let Some((lab, running)) = followed("cascade", sql).await else { return };
    assert_eq!(notices(&lab), ["cascade:pd_cascade_src.t"]);
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn copia_sem_chave_que_recomeca_avisa_das_linhas_repetidas() {
    let Some(mut lab) = Lab::new("repeat", NUMBERS, &[stream("t", "t", &[])]).await else { return };
    half(&mut lab, SyncMode::Batch, 4).await;
    assert!(notices(&lab).is_empty());
    lab.on_source("UPDATE t SET code = -1 WHERE id = 4900").await;
    lab.load(2, false).await.expect("termina");
    assert_eq!(notices(&lab), ["repeat:1:pd_repeat_src.t"]);
    assert!(one::<i64>(&mut lab.target, "SELECT count(DISTINCT id) FROM t").await == 5000);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn mudanca_depois_de_uma_pausa_sai_na_hora() {
    let Some((mut lab, running)) =
        followed("pause", "CREATE TABLE t (id int PRIMARY KEY);\nINSERT INTO t VALUES (0)").await
    else {
        return;
    };
    running.stop().await;
    lab.tuning.wait = Duration::from_millis(800);
    let mut running = lab.start(CONTINUOUS, 2, false).await.expect("volta");
    let mut best = Duration::MAX;
    for id in 1..=3 {
        sleep(Duration::from_millis(1_000)).await;
        lab.on_source(&format!("INSERT INTO t VALUES ({id})")).await;
        let start = Instant::now();
        while lab.step(&mut running).await.expect("passo").expect("passo").batches.is_empty() {}
        best = best.min(start.elapsed());
    }
    assert!(best < lab.tuning.wait / 2, "o menor atraso foi {best:?}");
    running.stop().await;
    lab.end().await;
}

/// Precisa de um servidor com `--binlog-ignore-db=pd_ignored_src`. Nos outros, só confere que nada é recusado.
#[tokio::test(flavor = "multi_thread")]
async fn banco_fora_do_binlog_nao_segue_em_silencio() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY);\nINSERT INTO t VALUES (1)";
    let Some(mut lab) = Lab::new("ignored", sql, &t()).await else { return };
    let show = if lab.source.server_version() >= (8, 2, 0) { "SHOW BINARY LOG STATUS" } else { "SHOW MASTER STATUS" };
    let status: mysql_async::Row = lab.source.query_first(show).await.expect("consulta").expect("binlog");
    let hidden = status.get::<String, _>(3).is_some_and(|d| d.contains("pd_ignored_src"));
    let scope = CheckScope { mode: Some(CONTINUOUS), ..CheckScope::default() };
    let checks = MySql.check(Role::Source, &lab.from, &scope).await;
    let covers = checks.iter().find(|c| c.name == "Mudanças deste banco no binlog").expect("item");
    assert_eq!(covers.state == CheckState::Failed, hidden, "{covers:?}");
    // As linhas do outro banco entram, e um `ALTER TABLE` dado a partir do banco filtrado some.
    let filtered = !status.get::<String, _>(2).unwrap_or_default().is_empty()
        || !status.get::<String, _>(3).unwrap_or_default().is_empty();
    let checks = MySql.check(Role::Source, &lab.to, &scope).await;
    let covers = checks.iter().find(|c| c.name == "Mudanças deste banco no binlog").expect("item");
    assert_eq!(covers.state, if filtered { CheckState::Warning } else { CheckState::Ok }, "{covers:?}");
    let running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    if hidden {
        assert_eq!(running.failure().await.kind, ErrorKind::Invalid);
    } else {
        running.stop().await;
    }
    lab.end().await;
}

/// Uma réplica com `log_replica_updates = OFF` tem binlog, e ele não traz o que veio do principal.
#[tokio::test(flavor = "multi_thread")]
async fn replica_que_nao_anota_o_que_recebe_e_recusada() {
    let _alone = SERVER.write().await;
    let sql = "CREATE TABLE t (id int PRIMARY KEY);\nINSERT INTO t VALUES (1)";
    let Some(mut lab) = Lab::alone("mute", sql, &t()).await else { return };
    if one::<bool>(&mut lab.source, "SELECT @@GLOBAL.log_replica_updates").await {
        return lab.end().await;
    }
    lab.on_source("CHANGE REPLICATION SOURCE TO SOURCE_HOST = '127.0.0.1', SOURCE_USER = 'ninguem'").await;
    let error = lab.start(CONTINUOUS, 1, false).await.expect("começa").failure().await;
    lab.on_source("RESET REPLICA ALL").await;
    assert_eq!(error.kind, ErrorKind::Invalid, "{error}");
    lab.end().await;
}

/// Um caminho até o servidor que só deixa passar `rate` bytes por segundo na volta.
async fn slow_road(to: String, rate: usize) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("porta");
    let port = listener.local_addr().expect("endereço").port();
    tokio::spawn(async move {
        while let Ok((near, _)) = listener.accept().await {
            let far = TcpStream::connect(&to).await.expect("servidor");
            tokio::spawn(async move {
                let ((mut near_in, mut near_out), (mut far_in, mut far_out)) = (near.into_split(), far.into_split());
                let up = tokio::io::copy(&mut near_in, &mut far_out);
                let down = async {
                    let mut buffer = vec![0; rate / 10];
                    while let Ok(count @ 1..) = far_in.read(&mut buffer).await {
                        if near_out.write_all(&buffer[..count]).await.is_err() {
                            break;
                        }
                        sleep(Duration::from_millis(100 * count as u64 / buffer.len() as u64)).await;
                    }
                };
                tokio::select! { _ = up => {}, () = down => {} }
            });
        }
    });
    port
}

/// `cargo test -p pipedeck-mysql --test real -- --ignored evento_que_demora`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "leva mais de um minuto"]
async fn evento_que_demora_mais_de_um_minuto_para_chegar_nao_para_a_leitura() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, b longblob);\nINSERT INTO t VALUES (0, NULL)";
    let Some((mut lab, running)) = followed("slow", sql).await else { return };
    running.stop().await;
    let place = format!("{}:{}", lab.from.get("host").expect("host"), lab.from.get("port").expect("porta"));
    lab.on_source("INSERT INTO t VALUES (1, REPEAT('x', 12000000))").await;
    lab.from.values.insert("port".into(), slow_road(place, 150_000).await.to_string());
    let mut running = lab.start(CONTINUOUS, 2, false).await.expect("volta");
    let start = Instant::now();
    let unit = tokio::time::timeout(Duration::from_secs(200), async {
        loop {
            match running.units.recv().await {
                Some(unit) if unit.batches.is_empty() => {}
                other => break other,
            }
        }
    })
    .await
    .expect("prazo");
    if unit.is_none() {
        panic!("{:?}", running.task.await);
    }
    assert!(start.elapsed() > Duration::from_secs(60), "o caminho não foi lento: {:?}", start.elapsed());
    running.crash();
    lab.end().await;
}

/// O byte gravado cai no fim exato de uma transação do binlog novo. Sem outra marca, a leitura seguiria dali.
#[tokio::test(flavor = "multi_thread")]
async fn binlog_recomecado_com_o_mesmo_nome_pede_outra_carga() {
    let _alone = SERVER.write().await;
    let sql = "CREATE TABLE t (id int PRIMARY KEY, v longtext);\nINSERT INTO t VALUES (1, 'a')";
    let Some(mut lab) = Lab::alone("reborn", sql, &t()).await else { return };
    let reset = if lab.source.server_version() >= (8, 2, 0) { "RESET BINARY LOGS AND GTIDS" } else { "RESET MASTER" };
    let show = if lab.source.server_version() >= (8, 2, 0) { "SHOW BINARY LOG STATUS" } else { "SHOW MASTER STATUS" };
    lab.on_source(reset).await;
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| copied(l) && l.same(T, T).await).await;
    // O começo pode ter trocado de arquivo. A marca do arquivo de antes precisa valer também em uma parada comum.
    running.stop().await;
    lab.on_source("INSERT INTO t VALUES (2, REPEAT('b', 60000))").await;
    let mut running = lab.start(CONTINUOUS, 2, false).await.expect("volta");
    lab.until(&mut running, async |l| l.same(T, T).await).await;
    let saved = running.acked.borrow().clone().expect("posição").0["log"].clone();
    running.stop().await;

    // A hora do arquivo tem um segundo de precisão.
    sleep(Duration::from_millis(1_100)).await;
    lab.on_source(reset).await;
    let end = async |lab: &mut Lab| {
        let status: mysql_async::Row = lab.source.query_first(show).await.expect("consulta").expect("binlog");
        (status.get::<String, _>(0).expect("arquivo"), status.get::<u64, _>(1).expect("byte"))
    };
    while end(&mut lab).await.0 != saved["file"].as_str().expect("arquivo") {
        lab.on_source("FLUSH BINARY LOGS").await;
    }
    let (goal, mut id, mut size) = (saved["at"].as_u64().expect("byte"), 100, 1_000);
    loop {
        let before = end(&mut lab).await.1;
        lab.on_source(&format!("INSERT INTO t VALUES ({id}, REPEAT('c', {size}))")).await;
        id += 1;
        let after = end(&mut lab).await.1;
        if after >= goal {
            assert_eq!(after, goal, "o teste não acertou o byte");
            break;
        }
        // O que uma transação ocupa além do texto.
        let extra = after - before - size;
        let left = goal - after - extra;
        size = if left > 30_000 { 20_000 } else { left };
    }
    lab.on_source("INSERT INTO t VALUES (900, 'depois')").await;
    let error = lab.start(CONTINUOUS, 3, false).await.expect("volta").failure().await;
    assert_eq!(error.kind, ErrorKind::PositionLost, "{error}");
    lab.end().await;
}

/// O servidor recusa um comando que cita um índice invisível, e o nome deste vem antes do que serve.
#[tokio::test(flavor = "multi_thread")]
async fn indice_unico_invisivel_nao_ordena_a_copia() {
    let sql = "CREATE TABLE t (id int NOT NULL, code int NOT NULL, UNIQUE KEY z (id), UNIQUE KEY a (code));
        INSERT INTO t VALUES (1, 9), (2, 8)";
    let Some(mut lab) = Lab::new("unseen", sql, &t()).await else { return };
    if lab.source.server_version() < (8, 0, 0) {
        return lab.end().await;
    }
    lab.on_source("ALTER TABLE t ALTER INDEX a INVISIBLE").await;
    lab.load(1, false).await.expect("copia");
    lab.assert_same(T, T).await;
    lab.end().await;
}
