//! O que passaria sem aviso: cada teste aqui nasceu de um defeito que existiu.

use pipedeck_core::{
    ErrorKind,
    driver::{CheckScope, Driver},
    model::{CheckState, Role, SyncMode},
};
use pipedeck_postgres::Postgres;

use crate::lab::{Lab, lines, one, stream};

const CONTINUOUS: SyncMode = SyncMode::Continuous;
const T: &str = "SELECT * FROM t ORDER BY id";

/// Um pipeline contínuo de `public.t` para `t`, já em dia.
async fn followed(name: &str, sql: &str) -> Option<(Lab, crate::lab::Running)> {
    let mut lab = Lab::new(name, sql, &[stream("public.t", "t", &["id"])]).await?;
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| l.same(T, T).await).await;
    Some((lab, running))
}

#[tokio::test(flavor = "multi_thread")]
async fn tabela_vazia_sem_regra_unica_nao_ganha_linha_repetida() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, v text); INSERT INTO t VALUES (1, 'a'), (2, 'a')";
    let Some(mut lab) = Lab::new("nounique", sql, &[stream("public.t", "t", &["id"])]).await else { return };
    lab.target.batch_execute("CREATE TABLE t (id int, v text)").await.expect("cria");
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| one::<i64>(&l.target, "SELECT count(*) FROM t").await == 2).await;
    lab.source.batch_execute("UPDATE t SET v = 'b' WHERE id = 1").await.expect("muda");
    lab.until(&mut running, async |l| one::<bool>(&l.target, "SELECT EXISTS (SELECT 1 FROM t WHERE v = 'b')").await)
        .await;
    lab.assert_same(T, T).await;
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn publicacao_que_mudou_com_o_pipeline_parado_pede_carga_nova() {
    let publication = "pipedeck_unpublished";
    for (epoch, change) in [
        (2, format!("DROP PUBLICATION {publication}; INSERT INTO t VALUES (2)")),
        // Quem refaz a publicação deixa tudo com a cara de antes, e o buraco fica no log.
        (
            4,
            format!(
                "DROP PUBLICATION {publication}; INSERT INTO t VALUES (3); \
                 CREATE PUBLICATION {publication} FOR TABLE t WITH (publish_via_partition_root = true)"
            ),
        ),
        (6, format!("ALTER PUBLICATION {publication} SET (publish = 'insert'); DELETE FROM t WHERE id = 1")),
    ] {
        let sql = "CREATE TABLE t (id int PRIMARY KEY); CREATE TABLE u (id int); INSERT INTO t VALUES (1)";
        let Some((lab, running)) = followed("unpublished", sql).await else { return };
        running.stop().await;
        lab.source.batch_execute(&change).await.expect("muda");
        let error = lab.start(CONTINUOUS, epoch, false).await.expect("volta").failure().await;
        assert_eq!(error.kind, ErrorKind::PositionLost, "{change}: {error}");
        lab.end().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn tabela_apagada_e_criada_de_novo_para_o_pipeline() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY); INSERT INTO t VALUES (1), (2)";
    let again = "DROP TABLE t; CREATE TABLE t (id int PRIMARY KEY); INSERT INTO t VALUES (2), (3)";
    let Some((lab, running)) = followed("recreated", sql).await else { return };
    lab.source.batch_execute(again).await.expect("troca");
    let error = running.failure().await;
    assert_eq!(error.kind, ErrorKind::PositionLost, "{error}");
    lab.end().await;
    // A mesma troca com o pipeline parado: copiar por cima deixaria a linha 1 no destino para sempre.
    let Some((lab, running)) = followed("recreated", sql).await else { return };
    running.stop().await;
    lab.source.batch_execute(again).await.expect("troca");
    let error = lab.start(CONTINUOUS, 2, false).await.expect("volta").failure().await;
    assert_eq!(error.kind, ErrorKind::PositionLost, "{error}");
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn exclusao_so_precisa_da_chave() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, at timestamptz); ALTER TABLE t REPLICA IDENTITY FULL; INSERT INTO t VALUES (1, now()), (2, now())";
    let Some((mut lab, mut running)) = followed("fulldelete", sql).await else { return };
    lab.source
        .batch_execute(
            "UPDATE t SET at = 'infinity' WHERE id = 1; DELETE FROM t WHERE id = 1; INSERT INTO t VALUES (3, now())",
        )
        .await
        .expect("muda");
    lab.until(&mut running, async |l| one::<bool>(&l.target, "SELECT EXISTS (SELECT 1 FROM t WHERE id = 3)").await)
        .await;
    lab.assert_same(T, T).await;
    assert_eq!(lab.source_rejects.len(), 1, "só a alteração tem um valor que não cabe");
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn chave_primaria_trocada_no_meio_da_copia_nao_pula_linhas() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, code int NOT NULL); INSERT INTO t SELECT g, 5000 - g FROM generate_series(1, 5000) g";
    let Some(mut lab) = Lab::new("otherkey", sql, &[stream("public.t", "t", &["id"])]).await else { return };
    let mut running = lab.start(SyncMode::Batch, 1, false).await.expect("começa");
    for _ in 0..4 {
        lab.step(&mut running).await.expect("passo");
    }
    running.crash();
    lab.source.batch_execute("ALTER TABLE t DROP CONSTRAINT t_pkey, ADD PRIMARY KEY (code)").await.expect("troca");
    lab.load(2, false).await.expect("termina");
    lab.assert_same(T, T).await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn copia_com_lista_na_chave_retoma() {
    let sql = "CREATE TABLE t (id int[] PRIMARY KEY); INSERT INTO t SELECT array[g, 1] FROM generate_series(1, 3000) g";
    let Some(mut lab) = Lab::new("arraykey", sql, &[stream("public.t", "t", &["id"])]).await else { return };
    let mut running = lab.start(SyncMode::Batch, 1, false).await.expect("começa");
    for _ in 0..3 {
        lab.step(&mut running).await.expect("passo");
    }
    running.crash();
    lab.load(2, false).await.expect("retoma");
    assert_eq!(one::<i64>(&lab.target, "SELECT count(*) FROM t").await, 3000);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn valor_que_o_destino_mudaria_em_silencio_e_recusado() {
    let sql =
        "CREATE TABLE t (id int PRIMARY KEY, v text); INSERT INTO t VALUES (1, 'ab     '), (2, 'abc'), (3, 'çãé')";
    let Some(mut lab) = Lab::new("trimmed", sql, &[stream("public.t", "t", &["id"])]).await else { return };
    // O Postgres corta espaços no fim de um `varchar(n)` sem dizer nada.
    lab.target.batch_execute("CREATE TABLE t (id int PRIMARY KEY, v varchar(3))").await.expect("cria");
    lab.load(1, false).await.expect("termina");
    assert_eq!(lines(&lab.target, T).await.expect("linhas"), ["(2,abc)", "(3,çãé)"]);
    assert_eq!(lab.refused.lock().expect("trava").len(), 1);
    if one::<i32>(&lab.source, "SELECT current_setting('server_version_num')::int4").await >= 150_000 {
        lab.source
            .batch_execute("DROP TABLE t; CREATE TABLE t (id int PRIMARY KEY, v int); INSERT INTO t VALUES (1, 1234)")
            .await
            .expect("cria");
        lab.target
            .batch_execute("DROP TABLE t; CREATE TABLE t (id int PRIMARY KEY, v numeric(6, -2))")
            .await
            .expect("cria");
        // `numeric(6, -2)` arredonda para a centena.
        assert_eq!(lab.load(2, true).await.err().expect("perde dígitos").kind, ErrorKind::Invalid);
    }
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn nome_de_objeto_tem_a_mesma_forma_na_copia_e_no_log() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, r regclass); INSERT INTO t VALUES (1, 't')";
    let Some(mut lab) = Lab::new("regclass", sql, &[stream("public.t", "t", &["id"])]).await else { return };
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.source.batch_execute("INSERT INTO t VALUES (2, 't')").await.expect("insere");
    lab.until(&mut running, async |l| lines(&l.target, T).await.is_ok_and(|l| l.len() == 2)).await;
    assert_eq!(lines(&lab.target, T).await.expect("linhas"), ["(1,public.t)", "(2,public.t)"]);
    running.stop().await;
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn limpar_um_servidor_so_de_leitura_sem_nada_nosso_da_certo() {
    let Some(lab) = Lab::new("readonly", "CREATE TABLE t (id int)", &[]).await else { return };
    let database = lab.from.get("database").expect("banco").to_owned();
    let set = |value| format!("ALTER DATABASE {database} SET default_transaction_read_only = {value}");
    lab.source.batch_execute(&set("on")).await.expect("só leitura");
    Postgres.teardown(&lab.from, &lab.key).await.expect("não há o que apagar");
    lab.source.batch_execute(&set("off")).await.expect("volta");
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn publicar_nunca_quebra_a_gravacao_da_pessoa() {
    for (name, sql) in [
        // A identidade da raiz não vale para as partições.
        (
            "leafid",
            "CREATE TABLE t (id int, v int) PARTITION BY RANGE (id); CREATE TABLE t_a PARTITION OF t FOR VALUES FROM (0) TO (100); \
             ALTER TABLE t REPLICA IDENTITY FULL; INSERT INTO t VALUES (1, 1)",
        ),
        (
            "leafnone",
            "CREATE TABLE t (id int PRIMARY KEY, v int) PARTITION BY RANGE (id); CREATE TABLE t_a PARTITION OF t FOR VALUES FROM (0) TO (100); \
             ALTER TABLE t_a REPLICA IDENTITY NOTHING; INSERT INTO t VALUES (1, 1)",
        ),
        // O Postgres não usa uma chave adiável como identidade.
        ("deferred", "CREATE TABLE t (id int PRIMARY KEY DEFERRABLE, v int); INSERT INTO t VALUES (1, 1)"),
    ] {
        let Some(lab) = Lab::new(name, sql, &[stream("public.t", "t", &["id"])]).await else { return };
        let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
        _ = tokio::time::timeout(std::time::Duration::from_secs(5), running.units.recv()).await;
        let update = lab.source.batch_execute("UPDATE t SET v = 2 WHERE id = 1").await;
        assert!(update.is_ok(), "{name}: {update:?}");
        let error = running.failure().await;
        assert_eq!(error.kind, ErrorKind::Invalid, "{name}: {error}");
        let scope = CheckScope { mode: Some(CONTINUOUS), objects: vec!["public.t".into()] };
        let checks = Postgres.check(Role::Source, &lab.from, &scope).await;
        assert_eq!(checks.iter().find(|c| c.name == "Identidade das linhas").expect("item").state, CheckState::Failed);
        // O conserto que a mensagem dá precisa funcionar.
        let fix = error.fix.expect("conserto");
        if let Some((_, sql)) = fix.split_once('\n') {
            lab.source.batch_execute(sql).await.expect("conserto");
            let checks = Postgres.check(Role::Source, &lab.from, &scope).await;
            assert_eq!(checks.iter().find(|c| c.name == "Identidade das linhas").expect("item").state, CheckState::Ok);
        }
        lab.end().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn gatilho_com_codigo_proprio_recusa_so_a_linha_e_nao_mostra_o_valor() {
    let sql =
        "CREATE TABLE t (id int PRIMARY KEY, cpf text); INSERT INTO t VALUES (1, 'bom'), (2, '529.982'), (3, 'bom')";
    let Some(mut lab) = Lab::new("raise", sql, &[stream("public.t", "t", &["id"])]).await else { return };
    lab.target
        .batch_execute(
            "CREATE TABLE t (id int PRIMARY KEY, cpf text); \
             CREATE FUNCTION no() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
               IF NEW.id = 2 THEN RAISE EXCEPTION 'CPF % inválido', NEW.cpf USING ERRCODE = 'U0001'; END IF; RETURN NEW; END $$; \
             CREATE TRIGGER no BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION no()",
        )
        .await
        .expect("cria");
    if let Err(e) = lab.load(1, false).await {
        panic!("a entrega inteira parou: {e}");
    }
    assert_eq!(one::<i64>(&lab.target, "SELECT count(*) FROM t").await, 2);
    let refused = lab.refused.lock().expect("trava").clone();
    assert!(refused.len() == 1 && !refused[0].reason.contains("529"), "{refused:?}");
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn texto_que_a_codificacao_do_destino_nao_guarda_sai_sozinho() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY, v text); INSERT INTO t SELECT g, CASE WHEN g IN (7, 900) THEN 'a😀' ELSE 'ação' END FROM generate_series(1, 1000) g";
    let Some(mut lab) = Lab::new("latin", sql, &[stream("public.t", "t", &["id"])]).await else { return };
    lab.source.batch_execute("DROP DATABASE IF EXISTS pd_latin_one WITH (FORCE)").await.expect("apaga");
    lab.source
        .batch_execute("CREATE DATABASE pd_latin_one ENCODING 'LATIN1' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0")
        .await
        .expect("cria");
    lab.to.values.insert("database".into(), "pd_latin_one".into());
    let done = lab.load(1, false).await.map(|_| ());
    lab.source.batch_execute("DROP DATABASE pd_latin_one WITH (FORCE)").await.expect("apaga");
    lab.to.values.insert("database".into(), "pd_latin_dst".into());
    done.expect("as outras linhas entram");
    let mut rows: Vec<usize> = lab.refused.lock().expect("trava").iter().map(|r| r.row).collect();
    rows.sort_unstable();
    assert_eq!(rows, [6, 399]);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_mesma_tabela_com_dois_nomes_e_erro() {
    let sql = "CREATE TABLE t (id int PRIMARY KEY); INSERT INTO t VALUES (1)";
    let streams = [stream("t", "a", &["id"]), stream("public.t", "b", &["id"])];
    let Some(lab) = Lab::new("twice", sql, &streams).await else { return };
    let error = lab.start(SyncMode::Batch, 1, false).await.expect("começa").failure().await;
    assert_eq!(error.kind, ErrorKind::Invalid);
    lab.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn teste_de_conexao_diz_quando_nao_ha_tls() {
    let Some(address) = crate::lab::address() else { return };
    let checks = Postgres.check(Role::Source, &crate::lab::config(&address, "postgres"), &CheckScope::default()).await;
    if std::env::var("PIPEDECK_TEST_POSTGRES_CA").is_err() {
        assert!(checks[0].message.contains("sem TLS"), "{:?}", checks[0]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn nome_hostil_passa_pela_copia_e_pelo_log() {
    let table = r#""a'b""; DROP TABLE x; -- %s $1 \""#;
    let column = r#""c'""%s\ $2""#;
    let sql = format!(
        "CREATE TABLE x (id int); CREATE TABLE {table} ({column} int[] , id int PRIMARY KEY); INSERT INTO {table} VALUES ('{{1}}', 1)"
    );
    let Some(mut lab) = Lab::new("hostile", &sql, &[stream(&format!("public.{table}"), "t", &["id"])]).await else {
        return;
    };
    let mut running = lab.start(CONTINUOUS, 1, false).await.expect("começa");
    lab.until(&mut running, async |l| lines(&l.target, "SELECT id FROM t").await.is_ok_and(|l| l.len() == 1)).await;
    lab.source.batch_execute(&format!("INSERT INTO {table} VALUES ('{{2}}', 2)")).await.expect("insere");
    lab.until(&mut running, async |l| lines(&l.target, "SELECT id FROM t").await.is_ok_and(|l| l.len() == 2)).await;
    assert_eq!(
        lines(&lab.target, &format!("SELECT {column} c FROM t ORDER BY id")).await.expect("coluna"),
        ["([1])", "([2])"]
    );
    lab.source.batch_execute("SELECT 1 FROM x").await.expect("a outra tabela continua lá");
    running.stop().await;
    lab.end().await;
}
