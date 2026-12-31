//! Provas contra um Postgres de verdade, em `PIPEDECK_TEST_POSTGRES`, com `wal_level=logical`.

mod drift;
mod lab;
mod silence;
mod sweep;

use std::time::Duration;

use lab::{Lab, Running, lines, one, stream};
use pipedeck_core::{
    ErrorKind, Op,
    driver::{CheckScope, Driver},
    model::{CheckState, Role, SyncMode},
};
use pipedeck_postgres::Postgres;
use tokio::time::sleep;

const CONTINUOUS: SyncMode = SyncMode::Continuous;

const TYPES: &str = r#"
CREATE TYPE mood AS ENUM ('bom', 'ruim');
CREATE DOMAIN price AS numeric(12, 3);
CREATE DOMAIN tag AS text CHECK (VALUE <> '');
CREATE TYPE pair AS (a int, b text);
CREATE TABLE kinds (
  id bigint PRIMARY KEY, b boolean, i2 smallint, i4 integer, o oid, f4 real, f8 double precision,
  n numeric, n10 numeric(10, 2), n38 numeric(38, 10), n60 numeric(60, 5), nneg numeric, d price, t text, v varchar(20), c char(5), nm name,
  j json, jb jsonb, u uuid, x bytea, day date, hour time, local timestamp, zoned timestamptz,
  ai integer[], at text[], an numeric[], aj jsonb[], ax bytea[], ats timestamptz[], am mood[], ap price[], ainet inet[],
  m mood, tg tag, iv interval, net inet, cid cidr, mac macaddr, bits bit varying(8), rng int4range, pt point, ttz timetz, pr pair, xm xml,
  "Coluna Ç ""x""" text
);
INSERT INTO kinds VALUES
(1, true, -32768, 2147483647, 4294967295, 1.1, 0.1::float8 + 0.2, 123456789012345678901234567890.123456789, -12345678.90, 1234567890123456789012345678.0123456789,
 -1234567890123456789012345678901234567890123456789012345.12345, 'NaN', 1.500, E'çã "x" \n \t\\ 😀', 'curto', 'ab', 'nome',
 '{"a": 1.10,  "b": [1, 2]}', '{"z": 1, "a": {"n": 12345678901234567890.5}}', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '\x00ff10', '2024-02-29', '23:59:59.999999', '1999-12-31 23:59:59.999999', '2024-02-29 12:00:00.5-03',
 '{1,NULL,-3}', '{"a,b",NULL,"NULL","q\"\\",""}', '{1.10,99999999999999999999.5}', array['{"k": "v"}'::jsonb, '[1]'], array['\x00ff'::bytea, '\x'], '{"2024-01-01 00:00:00+00"}', '{bom,ruim}', '{1.5,2.25}', '{10.0.0.1,::1/64}',
 'bom', 'x', '1 year 2 mons -3 days 04:05:06.7', '10.0.0.1/8', '10.0.0.0/8', '08:00:2b:01:02:03', B'1010', '[1,5)', '(1.5,-2)', '04:05:06.789-03', '(1,"a b")', '<a>1</a>', 'aspas'),
(2, false, 32767, -2147483648, 0, 'Infinity', 'NaN', 0.000000000000000000000000000001, 0, -0.0000000001, 0, -0.00, -999999999.999, '', '', '', '',
 'null', 'null', '00000000-0000-0000-0000-000000000000', '\x', '0044-03-15 BC', '00:00:00', '0001-01-01 00:00:00', '1900-01-01 00:00:00+00',
 '{{1,2},{3,4}}', '{}', '{NaN}', '{}', '{}', '{}', '{}', '{}', '{}',
 'ruim', 'y', '0', '::1', '::/0', '00:00:00:00:00:00', B'', 'empty', '(0,0)', '00:00:00+00', '(,)', '<b/>', NULL),
(3, NULL, NULL, NULL, NULL, 3.4028235e38, 5e-324, 1e30, NULL, NULL, NULL, 'Infinity', NULL, NULL, NULL, NULL, NULL,
 NULL, NULL, NULL, NULL, '9999-12-31', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);
"#;

/// As listas viram JSON; o resto precisa ter o mesmo texto dos dois lados.
const KINDS_SOURCE: &str = r#"SELECT id, b, i2, i4, o::int8 o, f4, f8, n::text n, n10, n38, n60, nneg::text nneg, d::text d, t, v, c::text c, nm::text nm, j::text j, jb, u, x, day, hour, local, zoned,
  to_jsonb(ai) ai, to_jsonb(at) at, to_jsonb(an) an, to_jsonb(aj) aj, to_jsonb(am) am, to_jsonb(ap) ap, to_jsonb(ainet) ainet, array_length(ax, 1) ax,
  m::text m, tg::text tg, iv::text iv, CASE WHEN net IS NOT NULL THEN format('%s', net) END net, cid::text cid, mac::text mac, bits::text bits, rng::text rng, pt::text pt, ttz::text ttz, pr::text pr, xm::text xm, "Coluna Ç ""x""" FROM kinds ORDER BY id"#;
const KINDS_TARGET: &str = r#"SELECT id, b, i2, i4, o, f4, f8, n::text n, n10, n38, n60, nneg::text nneg, d::text d, t, v, rtrim(c) c, nm, j::text j, jb, u, x, day, hour, local, zoned,
  ai, at, an, aj, am, ap, ainet, NULLIF(jsonb_array_length(ax), 0) ax,
  m, tg, iv, net, cid, mac, bits, rng, pt, ttz, pr, xm, "Coluna Ç ""x""" FROM kinds ORDER BY id"#;

#[tokio::test(flavor = "multi_thread")]
async fn todos_os_tipos_chegam_iguais_pela_copia_e_pelo_log() {
    let streams = [stream("public.kinds", "kinds", &["id"])];
    let Some(mut lab) = Lab::new("types", TYPES, &streams).await else { return };
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same("SELECT count(*) FROM kinds", "SELECT count(*) FROM kinds").await).await;
    lab.assert_same(KINDS_SOURCE, KINDS_TARGET).await;
    // As mesmas linhas pelo log, ao lado das copiadas: as duas formas precisam ser idênticas.
    let columns: String = one(&lab.source, "SELECT string_agg(quote_ident(attname), ', ' ORDER BY attnum) FROM pg_attribute WHERE attrelid = 'kinds'::regclass AND attnum > 1").await;
    lab.source
        .batch_execute(&format!("INSERT INTO kinds (id, {columns}) SELECT id + 10, {columns} FROM kinds"))
        .await
        .expect("insere");
    lab.until(&mut running, async |l| one::<i64>(&l.target, "SELECT count(*) FROM kinds").await == 6).await;
    lab.assert_same(KINDS_SOURCE, KINDS_TARGET).await;
    let same: i64 = one(
        &lab.target,
        "SELECT count(*) FROM kinds one JOIN kinds two ON two.id = one.id + 10 WHERE (to_jsonb(one) - 'id') = (to_jsonb(two) - 'id')",
    )
    .await;
    assert_eq!(same, 3, "a cópia e o log deram formas diferentes");
    assert!(lab.source_rejects.is_empty() && lab.refused.lock().expect("trava").is_empty());
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn valor_que_nao_cabe_vai_para_a_fila_de_erros() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, at timestamptz, n numeric(5,2), h time);
               INSERT INTO t VALUES (1, 'infinity', 1, '1:00'), (2, now(), 'NaN', '1:00'), (3, now(), 1, '24:00'), (4, now(), 1, '1:00')";
    let Some(mut lab) = Lab::new("misfit", sql, &[stream("public.t", "t", &["id"])]).await else { return };
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.source_rejects.len() == 3).await;
    lab.source
        .batch_execute("INSERT INTO t VALUES (5, '-infinity', 1, '1:00'), (6, now(), 2, '2:00')")
        .await
        .expect("insere");
    lab.until(&mut running, async |l| {
        l.source_rejects.len() == 4 && one::<i64>(&l.target, "SELECT count(*) FROM t").await == 2
    })
    .await;
    assert_eq!(lab.source_rejects[0].record["at"], "infinity");
    assert_eq!(lab.source_rejects[3].op, Op::Insert);
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn entrega_repetida_e_conexao_que_cai_nao_duplicam_nem_perdem() {
    let sql = "CREATE TABLE log (v int); ALTER TABLE log REPLICA IDENTITY FULL; INSERT INTO log VALUES (1), (2)";
    // Sem chave, uma gravação repetida vira linha a mais.
    let Some(mut lab) = Lab::new("again", sql, &[stream("public.log", "log", &[])]).await else { return };
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| {
        one::<Option<String>>(&l.target, "SELECT to_regclass('log')::text").await.is_some()
    })
    .await;
    // A confirmação chegou ao banco e a resposta se perdeu: o motor manda a mesma entrega.
    lab.source.batch_execute("INSERT INTO log VALUES (3)").await.expect("insere");
    let mut unit = running.units.recv().await.expect("passo");
    while unit.batches.is_empty() {
        unit = running.units.recv().await.expect("passo");
    }
    lab.deliver(&mut running, &unit).await.expect("entrega");
    running.seq -= 1;
    lab.deliver(&mut running, &unit).await.expect("repete");
    running.acked.send_replace(Some(unit.position.clone()));
    let rows = "SELECT v FROM log ORDER BY v";
    lab.assert_same(rows, rows).await;
    // A conexão do destino cai entre duas entregas. O destino volta sozinho.
    let kill = "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()";
    assert!(one::<i64>(&lab.target, kill).await > 0);
    lab.source.batch_execute("INSERT INTO log VALUES (4)").await.expect("insere");
    lab.until(&mut running, async |l| l.same(rows, rows).await).await;
    // A da origem também cai. O motor vê uma falha passageira e liga de novo do mesmo ponto.
    assert!(one::<i64>(&lab.source, kill).await > 0);
    assert_eq!(running.failure().await.kind, ErrorKind::Unavailable);
    lab.source.batch_execute("INSERT INTO log VALUES (5)").await.expect("insere");
    let mut running = lab.start(CONTINUOUS, 2, false).await.expect("volta");
    lab.until(&mut running, async |l| l.same(rows, rows).await).await;
    running.stop().await;
    lab.end().await;
}

/// Páginas quase vazias: a tabela passa de uma faixa de leitura com poucas linhas.
const PEOPLE: &str = "CREATE TABLE people (id bigint PRIMARY KEY, name text, n int) WITH (fillfactor = 10);
    INSERT INTO people SELECT g, 'pessoa ' || g, 0 FROM generate_series(1, 80000) g;
    CREATE TABLE \"Order Items\" (a int, b text, v int, PRIMARY KEY (a, b));
    INSERT INTO \"Order Items\" SELECT g % 100, 'k' || g, g FROM generate_series(1, 5000) g;";
const PEOPLE_ROWS: &str = "SELECT id, name, n FROM people ORDER BY id";
const ITEM_ROWS: &str = "SELECT a, b, v FROM \"Order Items\" ORDER BY a, b COLLATE \"C\"";

fn people() -> [pipedeck_core::model::StreamSpec; 2] {
    [stream("public.people", "people", &["id"]), stream("public.Order Items", "loja.Order Items", &["a", "b"])]
}
const ITEM_TARGET: &str = "SELECT a, b, v FROM loja.\"Order Items\" ORDER BY a, b COLLATE \"C\"";

/// Mexe nas tabelas sem parar até alguém mandar parar.
fn disturb(lab: &Lab, stop: tokio_util::sync::CancellationToken) -> tokio::task::JoinHandle<u32> {
    let mut address = lab::address().expect("endereço");
    address.dbname(lab.from.get("database").expect("banco"));
    tokio::spawn(async move {
        let (client, connection) = address.connect(tokio_postgres::NoTls).await.expect("conecta");
        tokio::spawn(connection);
        let mut turn = 0;
        while !stop.is_cancelled() {
            turn += 1;
            client
                .batch_execute(&format!(
                    "BEGIN; INSERT INTO people SELECT 1000000 + {turn} * 100 + g, 'nova', {turn} FROM generate_series(1, 20) g; \
                     UPDATE people SET n = {turn} WHERE id % 1009 = {turn} % 1009; \
                     DELETE FROM people WHERE id % 1013 = {turn} % 1013; \
                     UPDATE people SET id = id + 5000000 WHERE id = {turn} * 7; \
                     UPDATE \"Order Items\" SET v = v + 1 WHERE a = {turn} % 100; COMMIT; \
                     BEGIN; DELETE FROM people WHERE id < 1000; ROLLBACK;"
                ))
                .await
                .expect("mexe");
        }
        turn
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn mudancas_durante_a_copia_e_quedas_no_meio_nao_perdem_nada() {
    let Some(mut lab) = Lab::new("crash", PEOPLE, &people()).await else { return };
    let stop = tokio_util::sync::CancellationToken::new();
    let writer = disturb(&lab, stop.clone());
    lab.tuning.rows = 1000;
    // Cai várias vezes na cópia, sempre com um passo entregue e não confirmado.
    let mut middle = 0;
    for epoch in 1..=4 {
        let mut running = lab.start(CONTINUOUS, epoch, false).await.expect("começa");
        for _ in 0..18 {
            lab.step(&mut running).await.expect("passo").expect("passo");
        }
        let unit = running.units.recv().await.expect("passo");
        lab.deliver(&mut running, &unit).await.expect("entrega");
        let people = &unit.position.0["tables"]["public.people"];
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
    lab.until(&mut running, async |l| l.same(PEOPLE_ROWS, PEOPLE_ROWS).await && l.same(ITEM_ROWS, ITEM_TARGET).await)
        .await;
    assert!(lab.refused.lock().expect("trava").is_empty());
    assert!(lab.units.iter().any(|u| u.lag_at));
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn batch_retoma_do_meio_e_termina() {
    let Some(mut lab) = Lab::new("batch", PEOPLE, &people()).await else { return };
    lab.tuning.rows = 1000;
    let mut running = lab.start(SyncMode::Batch, 1, false).await.expect("começa");
    for _ in 0..40 {
        lab.step(&mut running).await.expect("passo");
    }
    running.crash();
    let before = lab.units.iter().map(|u| u.rows).sum::<usize>();
    lab.load(2, false).await.expect("termina");
    let read = lab.units.iter().map(|u| u.rows).sum::<usize>();
    assert!(before < 80_000);
    assert_eq!(read, 85_000, "leu {before} antes da queda e repetiu ou perdeu linhas depois");
    lab.assert_same(PEOPLE_ROWS, PEOPLE_ROWS).await;
    lab.assert_same(ITEM_ROWS, ITEM_TARGET).await;
    // Uma carga que já terminou termina de novo, sem ler nada.
    lab.units.clear();
    lab.load(3, false).await.expect("já terminou");
    assert!(lab.units.is_empty());
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn transacao_grande_e_partida_e_retomada_no_ponto_exato() {
    let sql = "CREATE TABLE log (id int, v text); ALTER TABLE log REPLICA IDENTITY FULL";
    // Sem chave no destino, uma repetição apareceria como linha a mais.
    let Some(mut lab) = Lab::new("partial", sql, &[stream("public.log", "log", &[])]).await else { return };
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.units.len() >= 2).await;
    lab.source
        .batch_execute(
            "INSERT INTO log SELECT g, 'linha' FROM generate_series(1, 5000) g; INSERT INTO log VALUES (0, 'depois')",
        )
        .await
        .expect("insere");
    for epoch in 2..=4 {
        while !lab.step(&mut running).await.expect("passo").expect("passo").position.0.get("partial").is_some() {}
        running.crash();
        running = lab.start(CONTINUOUS, epoch, false).await.expect("volta");
    }
    lab.until(&mut running, async |l| one::<i64>(&l.target, "SELECT count(*) FROM log").await >= 5001).await;
    lab.assert_same("SELECT id FROM log ORDER BY id", "SELECT id FROM log ORDER BY id").await;
    assert!(lab.units.iter().any(|u| u.partial));
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn valor_grande_sem_mudanca_fica_e_chave_que_muda_leva_ele_junto() {
    let sql = "CREATE TABLE docs (id int PRIMARY KEY, title text, body text);
               ALTER TABLE docs ALTER COLUMN body SET STORAGE EXTERNAL;
               INSERT INTO docs SELECT g, 'a', repeat(md5(g::text), 500) FROM generate_series(1, 5) g";
    let Some(mut lab) = Lab::new("toast", sql, &[stream("public.docs", "docs", &["id"])]).await else { return };
    let rows = "SELECT id, title, md5(body) body FROM docs ORDER BY id";
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same(rows, rows).await).await;
    lab.source
        .batch_execute(
            "UPDATE docs SET title = 'b' WHERE id = 1; UPDATE docs SET body = repeat('z', 9000) WHERE id = 1; UPDATE docs SET title = 'c' WHERE id = 1; \
             UPDATE docs SET id = 20 WHERE id = 2; DELETE FROM docs WHERE id = 3; UPDATE docs SET title = 'd', id = 40 WHERE id = 4; UPDATE docs SET title = 'e' WHERE id = 40",
        )
        .await
        .expect("muda");
    lab.until(&mut running, async |l| l.same(rows, rows).await).await;
    assert!(lab.units.iter().any(|u| u.unset), "o teste não exercitou um valor ausente");
    assert!(lab.refused.lock().expect("trava").is_empty());
    // A linha não existe no destino: gravar só uma parte dela esconderia a falta do valor.
    lab.target.batch_execute("DELETE FROM docs WHERE id = 5").await.expect("apaga");
    lab.source.batch_execute("UPDATE docs SET title = 'f' WHERE id = 5").await.expect("muda");
    lab.until(&mut running, async |l| !l.refused.lock().expect("trava").is_empty()).await;
    assert!(lab.refused.lock().expect("trava")[0].reason.contains("body"));
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn coluna_nova_no_meio_do_caminho_chega_ao_destino() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, a text, calc int GENERATED ALWAYS AS (id * 2) STORED); INSERT INTO t VALUES (1, 'x')";
    let Some(mut lab) = Lab::new("column", sql, &[stream("public.t", "t", &["id"])]).await else { return };
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same("SELECT id, a FROM t", "SELECT id, a FROM t").await).await;
    // Tudo em uma entrega só, com três estruturas diferentes.
    lab.source
        .batch_execute(
            "BEGIN; INSERT INTO t VALUES (2, 'y'); ALTER TABLE t ADD COLUMN b numeric(6,2); INSERT INTO t (id, a, b) VALUES (3, 'z', 1.25); \
             ALTER TABLE t DROP COLUMN a; UPDATE t SET b = 9 WHERE id = 1; COMMIT",
        )
        .await
        .expect("muda");
    let rows = "SELECT id, b FROM t ORDER BY id";
    lab.until(&mut running, async |l| l.same(rows, rows).await).await;
    assert_eq!(lines(&lab.target, "SELECT a FROM t ORDER BY id").await.expect("a"), ["(x)", "(y)", "(z)"]);
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn worker_antigo_nao_grava_mais_nem_com_transacao_aberta() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, v text); INSERT INTO t SELECT g, 'a' FROM generate_series(1, 10) g";
    let Some(mut lab) = Lab::new("fence", sql, &[stream("public.t", "t", &["id"])]).await else { return };
    let mut old = lab.start(SyncMode::Batch, 1, false).await.expect("começa");
    let unit = old.units.recv().await.expect("passo");
    lab.deliver(&mut old, &unit).await.expect("a primeira entra");
    // O worker antigo fica preso no meio da transação dele.
    lab.target.batch_execute("BEGIN; LOCK TABLE t IN SHARE MODE").await.expect("trava");
    let refused = lab.refused.clone();
    let mut second = unit.clone();
    second.position.0["tables"]["public.t"]["after"] = serde_json::json!(["999"]);
    let mut stuck = old.destination;
    let commit = pipedeck_core::Commit {
        epoch: 1,
        seq: 2,
        position: second.position,
        totals: old.totals,
        load: 1,
        at: chrono::Utc::now(),
    };
    let changes =
        pipedeck_core::driver::TableChanges { target: "t".into(), keys: vec!["id".into()], batches: second.batches };
    let delivery = pipedeck_core::driver::Delivery { commit: commit.clone(), tables: vec![changes] };
    let late = delivery.clone();
    let write = tokio::spawn(async move {
        let sink = lab::Sink { commit, rows: refused };
        let first = stuck.write(delivery, &sink).await;
        (first, stuck)
    });
    sleep(Duration::from_millis(500)).await;
    let mut fresh = lab.destination(2).await;
    let last = tokio::time::timeout(Duration::from_secs(20), fresh.recover())
        .await
        .expect("não espera o antigo")
        .expect("assume");
    assert_eq!(last.expect("a primeira entrega").seq, 1);
    lab.target.batch_execute("ROLLBACK").await.expect("solta");
    let (first, mut stuck) = write.await.expect("tarefa");
    assert_eq!(first.expect_err("o antigo gravou").kind, ErrorKind::Fenced);
    let sink = lab::Sink { commit: late.commit.clone(), rows: lab.refused.clone() };
    assert_eq!(stuck.write(late, &sink).await.expect_err("o antigo gravou").kind, ErrorKind::Fenced);
    assert_eq!(stuck.recover().await.expect_err("o antigo voltou").kind, ErrorKind::Fenced);
    assert_eq!(one::<i64>(&lab.target, "SELECT seq FROM _pipedeck_commits").await, 1);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn linha_recusada_sai_sozinha_e_as_contas_fecham() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, v text, n int); INSERT INTO t SELECT g, 'v' || g, g FROM generate_series(1, 3000) g";
    let Some(mut lab) = Lab::new("reject", sql, &[stream("public.t", "t", &["id"])]).await else { return };
    lab.target
        .batch_execute("CREATE TABLE t (id int PRIMARY KEY, v varchar(5), n int CHECK (n <> 77))")
        .await
        .expect("cria");
    lab.source.batch_execute("UPDATE t SET v = 'comprido demais' WHERE id IN (5, 2500)").await.expect("muda");
    lab.tuning.rows = 3000;
    let mut running = lab.start(SyncMode::Batch, 1, false).await.expect("começa");
    lab.step(&mut running).await.expect("passo").expect("passo");
    // A posição entra com as contas que o motor corrigiu depois da recusa, e não com as que vieram na entrega.
    let totals = "SELECT totals->>'read', totals->>'delivered', totals->>'rejected' FROM _pipedeck_commits";
    assert_eq!(lines(&lab.target, totals).await.expect("contas"), ["(3000,2997,3)"]);
    while lab.step(&mut running).await.expect("passo").is_some() {}
    let mut refused: Vec<(usize, String)> =
        lab.refused.lock().expect("trava").iter().map(|r| (r.row, r.reason.clone())).collect();
    refused.sort();
    assert_eq!(refused.iter().map(|r| r.0).collect::<Vec<_>>(), [4, 76, 2499]);
    assert!(refused.iter().all(|r| !r.1.contains("comprido")));
    assert!(refused[1].1.contains("t_n_check"));
    assert_eq!(one::<i64>(&lab.target, "SELECT count(*) FROM t").await, 2997);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn tabela_que_ja_existe_mantem_os_tipos_dela() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, tags text[], nums numeric[], raw bytea[], ip inet, big bigint, n numeric, at timestamptz, code text);
        INSERT INTO t VALUES (1, '{\"a,b\",NULL}', '{1.10000000000000000001}', array['\\x00ff'::bytea], '10.0.0.1/8', 5, 1.5, '2024-01-01 00:00:00', 'ab'),
        (2, '{}', '{}', '{}', '::1', 3000000000, 1.55, '2024-01-01 00:00:00.5', 'cd')";
    let Some(mut lab) = Lab::new("existing", sql, &[stream("public.t", "public.T2", &["id"])]).await else { return };
    // Sem regra única na chave, e com os tipos da pessoa.
    lab.target
        .batch_execute(
            "CREATE TABLE \"T2\" (id bigint, tags text[], nums numeric[], raw bytea[], ip inet, big int, n numeric(5,1), at timestamptz(0), code char(4), \
             twice bigint GENERATED ALWAYS AS (id * 2) STORED, extra text DEFAULT 'padrão' NOT NULL)",
        )
        .await
        .expect("cria");
    lab.load(1, false).await.expect("termina");
    lab.load(2, true).await.expect("grava por cima, sem repetir");
    assert_eq!(
        lines(&lab.target, "SELECT id, tags, nums, raw, ip, big, n, code, twice, extra FROM \"T2\"")
            .await
            .expect("linhas"),
        [
            "(1,\"{\"\"a,b\"\",NULL}\",{1.10000000000000000001},\"{\"\"\\\\\\\\x00ff\"\"}\",10.0.0.1/8,5,1.5,\"ab  \",2,padrão)"
        ]
    );
    let refused = lab.refused.lock().expect("trava").iter().map(|r| r.row).collect::<Vec<_>>();
    assert_eq!(refused, [1, 1], "a segunda linha perderia valor em três colunas");
    drop(lab.target.batch_execute("DROP TABLE \"T2\"; CREATE TABLE \"T2\" (id int PRIMARY KEY, tags text[], nums numeric[], raw bytea[], ip inet, big date)").await);
    let error = lab.load(3, true).await.err().expect("tipo incompatível");
    assert_eq!(error.kind, ErrorKind::Invalid);
    assert!(error.message.contains("big") && error.message.contains("date"), "{}", error.message);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn limpeza_apaga_so_o_que_a_carga_nao_trouxe() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, v text); INSERT INTO t SELECT g, 'a' FROM generate_series(1, 300) g";
    let Some(mut lab) = Lab::new("sweep", sql, &[stream("public.t", "t", &["id"])]).await else { return };
    lab.track_load = true;
    lab.target.batch_execute("CREATE TABLE blank (id int)").await.expect("cria");
    let mut before = lab.destination(1).await;
    for name in ["t", "blank"] {
        assert!(!before.occupied(name).await.expect("olha"), "{name}");
    }
    before.close().await.expect("fecha");
    let mut running = lab.load(1, false).await.expect("carga 1");
    assert_eq!(running.destination.sweep(running.load, false).await.expect("limpa").removed, 0);
    lab.target.batch_execute("INSERT INTO t VALUES (9999, 'da pessoa', NULL)").await.expect("insere");
    lab.source.batch_execute("DELETE FROM t WHERE id <= 100").await.expect("apaga");
    let mut running = lab.load(2, true).await.expect("carga 2");
    let sweep = running.destination.sweep(running.load, false).await.expect("limpa");
    assert_eq!((sweep.removed, sweep.held), (100, None));
    lab.source.batch_execute("DELETE FROM t WHERE id <= 250").await.expect("apaga");
    let mut running = lab.load(3, true).await.expect("carga 3");
    let held = running.destination.sweep(running.load, false).await.expect("segura");
    assert_eq!(held.removed, 0);
    assert!(held.held.expect("motivo").contains("150 de 200"));
    assert_eq!(one::<i64>(&lab.target, "SELECT count(*) FROM t").await, 201);
    assert_eq!(running.destination.sweep(running.load, true).await.expect("confirma").removed, 150);
    assert_eq!(one::<i64>(&lab.target, "SELECT count(*) FROM t WHERE v = 'da pessoa'").await, 1);
    assert!(running.destination.occupied("t").await.expect("olha"));
    lab.end().await;
}

/// Criar a tabela outra vez esconderia a falta de tudo o que já tinha passado.
#[tokio::test(flavor = "multi_thread")]
async fn tabela_do_destino_que_some_para_o_pipeline() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY); INSERT INTO t SELECT generate_series(1, 50)";
    let Some(mut lab) = Lab::new("vanished", sql, &[stream("public.t", "t", &["id"])]).await else { return };
    lab.track_load = true;
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    let count = "SELECT id FROM t ORDER BY id";
    lab.until(&mut running, async |l| l.same(count, count).await).await;
    let vanished = |e: pipedeck_core::Error| {
        assert_eq!(e.kind, ErrorKind::PositionLost, "{e}");
        assert!(e.message.contains("O destino não tem mais public.t"), "{e}");
        assert!(e.fix.is_some_and(|f| f.contains("copiar tudo de novo")));
    };
    let refused = async |lab: &mut Lab, running: &mut Running| loop {
        match lab.step(running).await {
            Ok(unit) => assert!(unit.expect("a origem segue").batches.is_empty(), "a linha entrou em outra tabela"),
            Err(e) => break e,
        }
    };
    // Com o pipeline rodando, e depois de uma queda, quando só o motor lembra quem já recebeu linhas.
    lab.target.batch_execute("DROP TABLE t").await.expect("apaga");
    lab.source.batch_execute("INSERT INTO t VALUES (51)").await.expect("insere");
    vanished(refused(&mut lab, &mut running).await);
    running.crash();
    lab.written = vec!["t".into()];
    let mut running = lab.start(CONTINUOUS, 2, false).await.expect("volta");
    vanished(refused(&mut lab, &mut running).await);
    // A limpeza também não pode dizer que não havia nada para apagar.
    vanished(running.destination.sweep(1, false).await.expect_err("a tabela não existe"));
    running.crash();
    assert!(lines(&lab.target, "SELECT 1 FROM t").await.is_err(), "a tabela voltou");
    // Uma carga nova começa sem lista, cria a tabela e copia tudo.
    lab.written.clear();
    Postgres.teardown(&lab.from, &lab.key).await.expect("solta o slot");
    let mut running = lab.start(CONTINUOUS, 3, true).await.expect("carga nova");
    lab.until(&mut running, async |l| l.same(count, count).await).await;
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn tabela_sem_chave_e_particionada_sao_copiadas_inteiras() {
    let sql = "CREATE TABLE log (v int, pad text); INSERT INTO log SELECT g, repeat('x', 500) FROM generate_series(1, 80000) g;
        CREATE TABLE parts (id int, day date, PRIMARY KEY (id, day)) PARTITION BY RANGE (day);
        CREATE TABLE parts_a PARTITION OF parts FOR VALUES FROM ('2024-01-01') TO ('2024-07-01');
        CREATE TABLE parts_b PARTITION OF parts FOR VALUES FROM ('2024-07-01') TO ('2025-01-01');
        INSERT INTO parts SELECT g, '2024-01-01'::date + g % 366 FROM generate_series(1, 3000) g";
    let streams = [stream("public.log", "log", &[]), stream("public.parts", "parts", &["id", "day"])];
    let Some(mut lab) = Lab::new("ranges", sql, &streams).await else { return };
    lab.load(1, false).await.expect("termina");
    lab.assert_same("SELECT v FROM log ORDER BY v", "SELECT v FROM log ORDER BY v").await;
    lab.assert_same("SELECT id, day FROM parts ORDER BY id", "SELECT id, day FROM parts ORDER BY id").await;
    // No contínuo, a tabela sem identidade é recusada antes de quebrar o UPDATE da pessoa.
    let error = lab.start(CONTINUOUS, 2, true).await.expect("começa").failure().await;
    assert_eq!(error.kind, ErrorKind::Invalid);
    assert!(error.fix.expect("conserto").contains("REPLICA IDENTITY FULL"));
    lab.source.batch_execute("UPDATE log SET v = 0 WHERE v = 1").await.expect("a tabela da pessoa segue normal");
    lab.streams.remove(0);
    lab.units.clear();
    let mut running = lab.start(CONTINUOUS, 3, true).await.expect("começa");
    lab.until(&mut running, async |l| l.units.iter().map(|u| u.rows).sum::<usize>() == 3000).await;
    lab.source.batch_execute("INSERT INTO parts VALUES (9001, '2024-02-02'); UPDATE parts SET day = '2024-08-01' WHERE id = 9001; DELETE FROM parts WHERE id = 1").await.expect("muda");
    let rows = "SELECT id, day FROM parts ORDER BY id";
    lab.until(&mut running, async |l| l.same(rows, rows).await).await;
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn posicao_perdida_pede_carga_nova_e_a_carga_nova_resolve() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, v text); INSERT INTO t VALUES (1, 'a')";
    let Some(mut lab) = Lab::new("lost", sql, &[stream("public.t", "t", &["id"])]).await else { return };
    let rows = "SELECT id, v FROM t ORDER BY id";
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same(rows, rows).await).await;
    lab.source
        .batch_execute("INSERT INTO t VALUES (2, 'b'); TRUNCATE t; INSERT INTO t VALUES (3, 'c')")
        .await
        .expect("esvazia");
    let error = running.failure().await;
    assert_eq!(error.kind, ErrorKind::PositionLost);
    assert!(error.message.contains("TRUNCATE"));
    // A carga nova não pode reler o TRUNCATE antigo.
    let mut running = lab.start(CONTINUOUS, 2, true).await.expect("carga nova");
    lab.source.batch_execute("INSERT INTO t VALUES (4, 'd')").await.expect("insere");
    let fresh = "SELECT id, v FROM t WHERE id > 1 ORDER BY id";
    lab.until(&mut running, async |l| l.same(fresh, fresh).await).await;
    running.stop().await;
    Postgres.teardown(&lab.from, &lab.key).await.expect("apaga o slot");
    let error = lab.start(CONTINUOUS, 3, false).await.expect("começa").failure().await;
    assert_eq!(error.kind, ErrorKind::PositionLost);
    // Uma falha de rede não vira sucesso.
    let mut away = lab.from.clone();
    away.values.insert("port".into(), "1".into());
    assert_eq!(Postgres.teardown(&away, &lab.key).await.expect_err("rede").kind, ErrorKind::Unavailable);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn slot_so_anda_ate_o_confirmado_e_anda_sem_mudancas_nossas() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY); CREATE TABLE other (v text); INSERT INTO t VALUES (1)";
    let Some(mut lab) = Lab::new("idle", sql, &[stream("public.t", "t", &["id"])]).await else { return };
    // Com o prazo curto, a leitura responde ao servidor duas vezes por segundo.
    let database = lab.from.get("database").expect("banco").to_owned();
    lab.source
        .batch_execute(&format!("ALTER DATABASE {database} SET wal_sender_timeout = '2s'"))
        .await
        .expect("prazo curto");
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same("SELECT id FROM t", "SELECT id FROM t").await).await;
    let slot = lab.slot();
    let flushed =
        format!("SELECT (confirmed_flush_lsn - '0/0')::int8 FROM pg_replication_slots WHERE slot_name = '{slot}'");
    let before: i64 = one(&lab.source, &flushed).await;
    // Um passo lido e não confirmado segura o log.
    lab.source.batch_execute("INSERT INTO t VALUES (2)").await.expect("insere");
    let unit = running.units.recv().await.expect("passo");
    sleep(Duration::from_secs(2)).await;
    assert_eq!(one::<i64>(&lab.source, &flushed).await, before, "o log foi solto antes da confirmação");
    lab.deliver(&mut running, &unit).await.expect("entrega");
    running.acked.send_replace(Some(unit.position.clone()));
    lab.source
        .batch_execute("INSERT INTO other SELECT repeat('x', 1000) FROM generate_series(1, 2000)")
        .await
        .expect("outra tabela");
    let end: i64 = one(&lab.source, "SELECT (pg_current_wal_lsn() - '0/0')::int8").await;
    lab.until(&mut running, async |l| one::<i64>(&l.source, &flushed).await >= end).await;
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn mudanca_depois_de_uma_pausa_sai_na_hora() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY); INSERT INTO t VALUES (0)";
    let Some(mut lab) = Lab::new("quick", sql, &[stream("public.t", "t", &["id"])]).await else { return };
    lab.tuning.wait = Duration::from_millis(800);
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same("SELECT id FROM t", "SELECT id FROM t").await).await;
    // O menor de vários tempos: uma máquina ocupada atrasa alguns, e a espera fixa atrasaria todos.
    let mut least = Duration::MAX;
    for id in 1..=3 {
        sleep(lab.tuning.wait).await;
        lab.source.batch_execute(&format!("INSERT INTO t VALUES ({id})")).await.expect("insere");
        let changed = std::time::Instant::now();
        while lab.step(&mut running).await.expect("passo").expect("segue").batches.is_empty() {}
        least = least.min(changed.elapsed());
    }
    assert!(least < lab.tuning.wait / 2, "{least:?}");
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn conexao_sobrevive_a_um_destino_parado() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, v text)";
    let Some(mut lab) = Lab::new("stall", sql, &[stream("public.t", "t", &["id"])]).await else { return };
    let database = lab.from.get("database").expect("banco").to_owned();
    lab.source
        .batch_execute(&format!("ALTER DATABASE {database} SET wal_sender_timeout = '2s'"))
        .await
        .expect("prazo curto");
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.units.len() >= 2).await;
    lab.source
        .batch_execute("INSERT INTO t SELECT g, repeat('y', 200) FROM generate_series(1, 60000) g")
        .await
        .expect("insere");
    sleep(Duration::from_secs(7)).await;
    let rows = "SELECT count(*), sum(id) FROM t";
    lab.until(&mut running, async |l| l.same(rows, rows).await).await;
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pipeline_que_ganha_uma_tabela_copia_so_a_nova() {
    let Some(mut lab) = Lab::new("grow", PEOPLE, &people()[1..]).await else { return };
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same(ITEM_ROWS, ITEM_TARGET).await).await;
    running.stop().await;
    lab.source
        .batch_execute("DELETE FROM people WHERE id > 3000; UPDATE \"Order Items\" SET v = -1 WHERE a = 3")
        .await
        .expect("muda");
    lab.streams = people().to_vec();
    lab.units.clear();
    let mut running = lab.start(CONTINUOUS, 2, false).await.expect("volta");
    lab.until(&mut running, async |l| l.same(PEOPLE_ROWS, PEOPLE_ROWS).await && l.same(ITEM_ROWS, ITEM_TARGET).await)
        .await;
    assert_eq!(lab.units.iter().map(|u| u.rows).sum::<usize>(), 3050);
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn descoberta_amostra_chaves_e_teste_de_conexao() {
    let sql = format!("{PEOPLE} CREATE TABLE nokey (v int); ANALYZE;");
    let Some(lab) = Lab::new("probe", &sql, &people()).await else { return };
    let objects = Postgres.discover(&lab.from).await.expect("lista");
    let names: Vec<&str> = objects.iter().map(|o| o.name.as_str()).collect();
    assert_eq!(names, ["public.Order Items", "public.nokey", "public.people"]);
    assert_eq!(objects[0].keys, ["a", "b"]);
    assert_eq!(objects[2].rows, Some(80_000));
    assert_eq!(objects[2].columns[0].label, "inteiro grande");
    assert!(objects[1].note.is_some());
    let sample = Postgres.sample(&lab.from, &Default::default(), "public.people", 7).await.expect("amostra");
    assert_eq!(sample.len(), 7);
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let (from, keys) = (lab.from.clone(), vec!["b".to_owned(), "a".to_owned()]);
    let scan =
        tokio::spawn(
            async move { Postgres.scan_keys(&from, &Default::default(), "public.Order Items", &keys, tx).await },
        );
    let mut count = 0;
    while let Some(batch) = rx.recv().await {
        assert_eq!(batch.schema().field(0).name(), "b");
        count += batch.num_rows();
    }
    scan.await.expect("tarefa").expect("chaves");
    assert_eq!(count, 5000);

    let state = |checks: &[pipedeck_core::model::Check], name: &str| {
        checks.iter().find(|c| c.name == name).expect("item").state
    };
    let general = Postgres.check(Role::Source, &lab.from, &CheckScope::default()).await;
    assert!(general.iter().all(|c| c.state != CheckState::Failed), "{general:?}");
    assert_eq!(state(&general, "Identidade das linhas"), CheckState::Warning);
    let strict = CheckScope { mode: Some(CONTINUOUS), objects: vec!["public.nokey".into()] };
    let strict = Postgres.check(Role::Source, &lab.from, &strict).await;
    assert_eq!(state(&strict, "Identidade das linhas"), CheckState::Failed);
    let batch = CheckScope { mode: Some(SyncMode::Batch), objects: vec!["public.nokey".into()] };
    let batch = Postgres.check(Role::Source, &lab.from, &batch).await;
    assert_eq!(state(&batch, "Chave das tabelas"), CheckState::Warning);
    assert!(batch.iter().all(|c| c.state == CheckState::Ok || c.name == "Chave das tabelas"), "{batch:?}");
    let target = CheckScope { mode: None, objects: vec!["nova.pessoas".into()] };
    let target = Postgres.check(Role::Destination, &lab.to, &target).await;
    assert!(target.iter().all(|c| c.state == CheckState::Ok), "{target:?}");

    // Um usuário sem nada vê cada falta com o comando do conserto.
    lab.source
        .batch_execute("DROP ROLE IF EXISTS pd_weak; CREATE ROLE pd_weak LOGIN PASSWORD 'fraca'")
        .await
        .expect("cria");
    let mut weak = lab.from.clone().with_secret("password", "fraca");
    weak.values.insert("user".into(), "pd_weak".into());
    let scope = CheckScope { mode: Some(CONTINUOUS), objects: vec!["public.people".into()] };
    let checks = Postgres.check(Role::Source, &weak, &scope).await;
    for (name, sql) in [("Leitura das tabelas", "GRANT SELECT"), ("Permissão de replicação", "WITH REPLICATION")] {
        let check = checks.iter().find(|c| c.name == name).expect("item");
        assert_eq!(check.state, CheckState::Failed, "{name}");
        assert!(check.fix.as_ref().expect("conserto").contains(sql), "{check:?}");
    }
    let checks = Postgres.check(Role::Destination, &weak, &CheckScope::default()).await;
    let writes = checks.iter().find(|c| c.name == "Criação de tabelas").expect("item");
    let version: i32 = one(&lab.source, "SELECT current_setting('server_version_num')::int4").await;
    // Até a versão 14, todo usuário cria tabelas em `public`.
    assert_eq!(writes.state == CheckState::Failed, version >= 150_000);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cada_falha_de_conexao_tem_mensagem_e_conserto() {
    let Some(address) = lab::address() else { return };
    let good = lab::config(&address, "postgres");
    let with = |name: &str, value: &str| {
        let mut config = good.clone();
        config.values.insert(name.into(), value.into());
        config
    };
    let mut seen = std::collections::HashSet::new();
    for (config, kind) in [
        (with("host", "nao-existe.invalid"), ErrorKind::Unavailable),
        (with("port", "1"), ErrorKind::Unavailable),
        (with("database", "nao_existe"), ErrorKind::NotFound),
        (good.clone().with_secret("password", "senha-errada-123"), ErrorKind::Denied),
    ] {
        let error = Postgres.discover(&config).await.expect_err("falha");
        assert_eq!(error.kind, kind, "{error}");
        assert!(error.fix.is_some() && !error.message.contains("senha-errada-123"));
        assert!(seen.insert(error.message.clone()), "mensagem repetida: {}", error.message);
        let checks = Postgres.check(Role::Source, &config, &CheckScope::default()).await;
        assert_eq!(checks[0].state, CheckState::Failed);
        assert!(checks[1..].iter().all(|c| c.state == CheckState::Skipped));
    }
}

/// `PIPEDECK_TEST_POSTGRES_CA` leva ao certificado de um servidor com TLS. Sem ela, o servidor não tem TLS.
#[tokio::test(flavor = "multi_thread")]
async fn tls_segue_o_modo_escolhido() {
    let Some(address) = lab::address() else { return };
    let mode = |mode: &str| {
        let mut config = lab::config(&address, "postgres");
        config.values.insert("sslmode".into(), mode.into());
        config
    };
    assert!(Postgres.discover(&mode("disable")).await.is_ok());
    assert!(Postgres.discover(&mode("prefer")).await.is_ok());
    let Ok(path) = std::env::var("PIPEDECK_TEST_POSTGRES_CA") else {
        let error = Postgres.discover(&mode("require")).await.expect_err("sem TLS no servidor");
        assert_eq!(error.kind, ErrorKind::Invalid);
        return;
    };
    assert!(Postgres.discover(&mode("require")).await.is_ok());
    let error = Postgres.discover(&mode("verify-full")).await.expect_err("CA desconhecida");
    assert!(error.message.contains("CA desconhecida"), "{error}");
    let mut trusted = mode("verify-full");
    trusted.values.insert("ca".into(), std::fs::read_to_string(path).expect("certificado"));
    let error = Postgres.discover(&trusted).await.expect_err("nome errado");
    assert!(error.message.contains("outro endereço"), "{error}");
    trusted.values.insert("host".into(), "localhost".into());
    Postgres.discover(&trusted).await.expect("nome e CA certos");
}

/// `cargo test -p pipedeck-postgres --test real -- --ignored --nocapture um_milhao`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "medida de velocidade"]
async fn um_milhao_de_linhas() {
    let sql = "CREATE TABLE big (id bigint PRIMARY KEY, name text, email text, amount numeric(12,2), active boolean, at timestamptz, note text);
        INSERT INTO big SELECT g, 'Pessoa ' || g, 'pessoa' || g || '@exemplo.com', g * 1.37, g % 2 = 0, '2024-01-01'::timestamptz + g * interval '1 second', md5(g::text) FROM generate_series(1, 1000000) g;
        ANALYZE big";
    let Some(mut lab) = Lab::new("speed", sql, &[stream("public.big", "big", &["id"])]).await else { return };
    lab.tuning = lab.destination(0).await.tuning();
    for (epoch, label) in [(1, "tabela nova"), (2, "por cima da tabela cheia")] {
        let start = std::time::Instant::now();
        lab.load(epoch, epoch > 1).await.expect("termina");
        let took = start.elapsed().as_secs_f64();
        println!("1 milhão de linhas, {label}: {took:.2} s, {:.0} linhas/s", 1e6 / took);
    }
    let sum = "SELECT count(*), sum(amount), min(at), max(note) FROM big";
    lab.assert_same(sum, sum).await;
    lab.end().await;
}
