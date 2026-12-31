//! O SQL do conector no emulador, que usa o analisador de SQL do Google.
//!
//! `PIPEDECK_TEST_BIGQUERY=http://127.0.0.1:9050`, com `--project=p --dataset=d`. O emulador ignora `@@row_count` em um
//! `IF`, não o conhece em um `SET` e não isola transações: a disputa entre workers e a conta das linhas apagadas ficam
//! no BigQuery de mentira.

use std::time::Duration;

use pipedeck_core::Config;
use serde_json::{Value, json};

use crate::{
    conn::{Client, Page, Param, unique_job},
    encode::{Slot, bind},
    names::TableRef,
    source::Cursor,
    sql::{self, Move},
    types::Column,
};

fn client() -> Option<Client> {
    let Ok(endpoint) = std::env::var("PIPEDECK_TEST_BIGQUERY") else {
        eprintln!("sem PIPEDECK_TEST_BIGQUERY: o teste do emulador não rodou");
        return None;
    };
    let config = Config::from_values([("project", "p"), ("dataset", "d"), ("endpoint", &endpoint)]);
    let mut client = Client::open(&config).expect("cliente");
    client.pace = Duration::from_millis(50);
    Some(client)
}

/// O emulador recusa um script em que um comando não usa todos os parâmetros. Por isso, em um script, eles entram no texto.
async fn run(client: &Client, sql: &str, params: &[Param<'_>]) -> Vec<Vec<Value>> {
    let (mut sql, mut params) = (sql.to_owned(), params);
    if sql.trim_end_matches(';').contains(';') {
        for param in params {
            let (name, value) = match param {
                Param::Int(name, v) => (name, v.to_string()),
                Param::Text(name, v) => (name, format!("'{v}'")),
            };
            sql = sql.replace(&format!("@{name}"), &value);
        }
        sql = sql.replace("removed + @@row_count", "removed");
        params = &[];
    }
    let done = client.run(&unique_job(), &sql, params, 1000, "testar").await;
    let (_, Page { rows, .. }) = done.map_err(|e| e.explain("testar")).unwrap_or_else(|e| panic!("{e:?}\n{sql}"));
    rows
}

fn slots(columns: &[(&str, &str, arrow::datatypes::Field)]) -> Vec<Slot> {
    let slot = |(name, kind, field): &(&str, &str, arrow::datatypes::Field)| {
        let column = Column { name: (*name).into(), kind: (*kind).into(), ..Column::default() };
        bind(field, &column, "t").expect("liga")
    };
    columns.iter().map(slot).collect()
}

#[tokio::test]
async fn sql_da_gravacao_roda_e_da_o_resultado_certo() {
    use arrow::datatypes::{DataType::*, Field, TimeUnit};
    let Some(client) = client() else { return };
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let table = |name: &str| TableRef::parse(&format!("{name}_{suffix}"), "p", "d").expect("nome");
    let (control, target, stage) = (table("c"), table("t"), table("s"));
    let own = [Param::Text("pipeline", "id-1"), Param::Int("epoch", 3)];
    let owner = run(&client, &sql::take_over(&control), &own).await;
    assert_eq!(
        owner,
        [[json!("id-1"), json!("3"), json!(null), json!(null), json!(null), json!(null), json!(null), json!(null)]]
    );

    let field = |t| Field::new("x", t, true);
    let slots = slots(&[
        ("id", "INT64", field(Int64)),
        ("b", "BOOL", field(Boolean)),
        ("f", "FLOAT64", field(Float64)),
        ("n", "NUMERIC", field(Decimal128(20, 2))),
        ("w", "BIGNUMERIC", field(Decimal256(76, 38))),
        ("t", "STRING", field(Utf8)),
        ("x", "BYTES", field(Binary)),
        ("d", "DATE", field(Date32)),
        ("h", "TIME", field(Time64(TimeUnit::Microsecond))),
        ("l", "DATETIME", field(Timestamp(TimeUnit::Microsecond, None))),
        ("z", "TIMESTAMP", field(Timestamp(TimeUnit::Microsecond, Some("UTC".into())))),
        ("j", "JSON", pipedeck_core::json::json_field("x", true)),
    ]);
    let columns = "id INT64, b BOOL, f FLOAT64, n NUMERIC, w BIGNUMERIC, t STRING, x BYTES, d DATE, h TIME, l DATETIME, \
                   z TIMESTAMP, j JSON, _pipedeck_load INT64";
    run(&client, &format!("CREATE TABLE {} ({columns})", target.sql()), &[]).await;
    run(
        &client,
        &format!(
            "INSERT INTO {} (id, t, _pipedeck_load) VALUES (2, 'fica', 1), (3, 'sai', 1), (4, 'antigo', 1)",
            target.sql()
        ),
        &[],
    )
    .await;
    let texts: Vec<String> = (0..slots.len()).map(|c| format!("c{c} STRING")).collect();
    run(
        &client,
        &format!("CREATE TABLE {} (n INT64, d BOOL, p BOOL, k ARRAY<INT64>, {})", stage.sql(), texts.join(", ")),
        &[],
    )
    .await;
    // 1 entra, 2 muda sem mandar `t`, 3 sai, e 9 está incompleta e não existe no destino.
    let full = "'1', 'true', '1e300', '-12.50', '0.00000000000000000000000000000000000001', 'ação', 'AP8K', '0001-01-01', \
                '23:59:59.999999', '1969-12-31T23:59:59.999999', '2026-12-31T00:39:02.448123Z', '{\"a\":1.5}'";
    let rest = "'-inf', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL";
    run(
        &client,
        &format!(
            "INSERT INTO {} VALUES (0, FALSE, FALSE, [], {full}), (1, FALSE, TRUE, [5], '2', 'false', {rest}), \
             (2, TRUE, FALSE, [], '3', NULL, {rest}), (3, FALSE, TRUE, [5], '9', NULL, {rest})",
            stage.sql()
        ),
        &[],
    )
    .await;
    let mut kept = vec![false; slots.len()];
    kept[5] = true;
    let step = || Move {
        target: target.clone(),
        stage: stage.clone(),
        slots: slots.clone(),
        keys: vec![0],
        kept: kept.clone(),
        deletes: true,
        partial: true,
        load: Some(2),
    };
    assert_eq!(run(&client, &step().orphans(), &[]).await, [[json!("3")]]);
    let params = [
        Param::Text("pipeline", "id-1"),
        Param::Int("epoch", 3),
        Param::Int("seq", 1),
        Param::Text("position", "{\"a\":1}"),
        Param::Text("totals", "{}"),
        Param::Int("load", 2),
        Param::Text("at", "2026-03-01T12:00:00+00:00"),
    ];
    run(&client, &sql::commit(&control, &[(step(), 1)]), &params).await;
    let owner = run(&client, &sql::read_control(&control), &[]).await;
    assert_eq!(owner[0][..5], [json!("id-1"), json!("3"), json!("3"), json!("1"), json!("{\"a\":1}")]);
    let all = "SELECT id, b, CAST(f AS STRING), n, CAST(w AS STRING), t, x, d, h, l, UNIX_MICROS(z), j, _pipedeck_load";
    let rows = run(&client, &format!("{all} FROM {} ORDER BY id", target.sql()), &[]).await;
    let text = |row: &[Value]| row.iter().map(|v| v.as_str().unwrap_or("-").to_owned()).collect::<Vec<_>>();
    assert_eq!(rows.iter().map(|r| r[0].as_str().unwrap_or("")).collect::<Vec<_>>(), ["1", "2", "4"]);
    let first = text(&rows[0]);
    assert_eq!(first[1..3], ["true", "1e+300"]);
    assert_eq!(first[3].trim_end_matches('0'), "-12.5");
    assert_eq!(
        first[5..],
        [
            "ação",
            "AP8K",
            "0001-01-01",
            "23:59:59.999999",
            "1969-12-31T23:59:59.999999",
            "1798677542448123",
            "{\"a\":1.5}",
            "2",
        ]
    );
    let second = text(&rows[1]);
    assert_eq!((second[1].as_str(), second[5].as_str(), second[12].as_str()), ("false", "fica", "2"));

    let load = [Param::Int("load", 2)];
    assert_eq!(run(&client, &sql::count_old(&target), &load).await, [[json!("3"), json!("1")]]);
    let params = [Param::Text("pipeline", "id-1"), Param::Int("epoch", 3), Param::Int("load", 2)];
    run(&client, &sql::sweep(&control, std::slice::from_ref(&target)), &params).await;
    let left = run(&client, &format!("SELECT id FROM {} ORDER BY id", target.sql()), &[]).await;
    assert_eq!(left, [[json!("1")], [json!("2")]]);
}

#[tokio::test]
async fn sql_da_leitura_roda_em_cada_tipo_de_cursor() {
    let Some(client) = client() else { return };
    let table = TableRef::parse(&format!("r_{}", uuid::Uuid::new_v4().simple()), "p", "d").expect("nome");
    run(&client, &format!("CREATE TABLE {} (id INT64, z TIMESTAMP, l DATETIME, d DATE, n INT64)", table.sql()), &[])
        .await;
    let row = |id: u32, day: u32| {
        format!("({id}, '2026-01-{day:02}T00:00:00Z', '2026-01-{day:02}T00:00:00', '2026-01-{day:02}', {day})")
    };
    let values = [
        row(1, 1),
        row(2, 5),
        row(3, 9),
        "(4, NULL, NULL, NULL, NULL)".into(),
        "(5, '2999-01-01T00:00:00Z', '2999-01-01T00:00:00', '2999-01-01', 99)".into(),
    ];
    run(&client, &format!("INSERT INTO {} VALUES {}", table.sql(), values.join(", ")), &[]).await;
    let day = 86_400_000_000_i64;
    for (name, kind, unit, base) in [
        ("z", "TIMESTAMP", day, 20_453),
        ("l", "DATETIME", day, 20_453),
        ("d", "DATE", 1, 20_453),
        ("n", "INT64", 1, 0),
    ] {
        let column = Column { name: name.into(), kind: kind.into(), ..Column::default() };
        let cursor = Cursor::find(&[column], name, &table).expect("cursor");
        let at = |d: i64| (base + d) * unit;
        let bounds = run(&client, &cursor.bounds_sql(&table, true, 4 * unit), &[Param::Int("since", at(2))]).await;
        // O número não tem a noção de futuro.
        let top = if kind == "INT64" { 99 } else { at(9) };
        assert_eq!(bounds[0][0], json!(top.to_string()), "{kind}");
        assert_eq!(bounds[0][1], json!(if kind == "INT64" { "1" } else { "2" }), "{kind}");
        assert_eq!(bounds[0][2].is_null(), kind == "INT64", "a linha de 2999 está no futuro: {kind}");
        let all = run(&client, &cursor.bounds_sql(&table, false, 0), &[]).await;
        assert_eq!(all[0][0], json!(top.to_string()), "{kind}");
        let ids = |rows: Vec<Vec<Value>>| {
            let mut ids: Vec<_> = rows.iter().map(|r| r[0].as_str().unwrap_or("").to_owned()).collect();
            ids.sort();
            ids
        };
        let first = run(&client, &cursor.rows_sql(&table, true, false, true, true), &[Param::Int("top", at(9))]).await;
        assert_eq!(first.iter().filter(|r| r[5] == json!(at(5).to_string())).count(), 1, "{kind}: {first:?}");
        assert_eq!(ids(first), ["1", "2", "3", "4"], "{kind}");
        let params = [Param::Int("since", at(5)), Param::Int("top", at(9))];
        assert_eq!(ids(run(&client, &cursor.rows_sql(&table, false, true, true, true), &params).await), ["2", "3"]);
        assert_eq!(ids(run(&client, &cursor.rows_sql(&table, true, false, false, false), &[]).await), ["4"]);
    }
}
