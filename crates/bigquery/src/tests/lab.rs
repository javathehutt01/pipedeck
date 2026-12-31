//! Um BigQuery de mentira, com estado, no lugar do serviço.
//!
//! Ele entende só o SQL que este conector escreve, e por isso prova o protocolo: jobs com nome, páginas, posse e
//! respostas perdidas. Quem prova o SQL é o teste do emulador, em `emulator.rs`.

use std::{
    collections::{BTreeMap, btree_map::Entry},
    io::Read,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use arrow::array::{ArrayRef, RecordBatch};
use async_trait::async_trait;
use pipedeck_core::{
    ChangeBatch, Commit, Config, Error, Position, Result,
    driver::{
        Delivery, Destination, DestinationPlan, PipelineKey, RejectSink, RowReject, Source, SourceContext, SourceEnd,
        SourcePlan, SourceUnit, TableChanges, Tuning,
    },
    json::encode_rows,
    model::{StreamSpec, SyncMode, Totals},
};
use serde_json::{Value, json};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate, matchers::any};

use crate::{conn::Client, dest::BigQueryDestination, source::BigQuerySource};

/// Uma linha com o texto de cada coluna, como a API devolve.
pub type Row = BTreeMap<String, Value>;

#[derive(Default, Clone)]
pub struct FakeTable {
    pub body: Value,
    pub rows: Vec<Row>,
    pub changes: u64,
}

impl FakeTable {
    fn fields(&self) -> Vec<Value> {
        self.body["schema"]["fields"].as_array().cloned().unwrap_or_default()
    }
}

#[derive(Default, Clone)]
struct FakeJob {
    error: Option<(String, String)>,
    fields: Vec<Value>,
    rows: Vec<Value>,
    loaded: Option<usize>,
    polls: usize,
}

/// Uma falha à espera de um pedido.
pub struct Fault {
    /// O começo de `MÉTODO /caminho`, ou um pedaço dele.
    pub path: &'static str,
    pub times: usize,
    pub kind: FaultKind,
}

pub enum FaultKind {
    /// O pedido não chega.
    Lost,
    /// O pedido chega, e a resposta não volta.
    Mute,
    /// O job termina com este motivo e este texto.
    Job(&'static str, &'static str),
    /// Uma resposta pronta.
    Say(u16, Value),
}

#[derive(Default)]
pub struct State {
    pub tables: BTreeMap<String, FakeTable>,
    jobs: BTreeMap<String, FakeJob>,
    sessions: Vec<Value>,
    pub faults: Vec<Fault>,
    /// Todo pedido, na ordem.
    pub calls: Vec<String>,
    /// O SQL de cada job que rodou.
    pub queries: Vec<String>,
    /// O serviço pode mandar páginas menores que as pedidas.
    pub page: usize,
    /// O tamanho do atraso de cada job, em consultas sem resposta.
    pub slow: usize,
    /// O token que o serviço aceita. Vazio: aceita qualquer um.
    pub token: Option<&'static str>,
    /// O conjunto de dados dá um prazo a toda tabela nova.
    pub expires: bool,
}

impl State {
    pub fn job_names(&self) -> Vec<String> {
        self.jobs.keys().cloned().collect()
    }
}

type Said = (u16, Value);

fn refusal(status: u16, reason: &str, message: &str) -> Said {
    (status, json!({"error": {"code": status, "message": message, "errors": [{"reason": reason, "message": message}]}}))
}

fn between<'a>(text: &'a str, start: &str, end: &str) -> &'a str {
    let from = text.find(start).map_or(text.len(), |i| i + start.len());
    text[from..].split(end).next().unwrap_or("")
}

/// `p.d.t` entre crases vira `d.t`.
fn table_name(sql: &str, before: &str) -> String {
    between(between(sql, before, "\n"), "`p.", "`").to_owned()
}

fn quoted(list: &str) -> Vec<String> {
    list.split('`').skip(1).step_by(2).map(str::to_owned).collect()
}

fn number(v: Option<&Value>) -> Option<i64> {
    v.and_then(Value::as_str).and_then(|t| t.parse().ok())
}

impl State {
    pub fn expire_results(&mut self) {
        self.jobs.clear();
    }

    pub fn rows(&self, table: &str) -> Vec<Row> {
        self.tables.get(table).map(|t| t.rows.clone()).unwrap_or_default()
    }

    /// Põe o resultado de `cells` como o de uma consulta.
    fn result(fields: Vec<Value>, rows: impl IntoIterator<Item = Vec<Value>>) -> FakeJob {
        let cells = |row: Vec<Value>| json!({"f": row.into_iter().map(|v| json!({"v": v})).collect::<Vec<_>>()});
        FakeJob { fields, rows: rows.into_iter().map(cells).collect(), ..FakeJob::default() }
    }

    fn select(table: &FakeTable, rows: &[&Row], names: Option<&[String]>, cursor: Option<&str>) -> FakeJob {
        let fields: Vec<Value> = match names {
            Some(names) => {
                names.iter().filter_map(|n| table.fields().into_iter().find(|f| f["name"] == n.as_str())).collect()
            }
            None => table.fields(),
        };
        let cells = rows.iter().map(|row| {
            let mut cells: Vec<Value> = fields
                .iter()
                .map(|f| row.get(f["name"].as_str().unwrap_or("")).cloned().unwrap_or(Value::Null))
                .collect();
            cells.extend(cursor.map(|c| row.get(c).cloned().unwrap_or(Value::Null)));
            cells
        });
        let cells: Vec<_> = cells.collect();
        let mut fields = fields;
        fields.extend(cursor.map(|_| json!({"name": "_pipedeck_cursor", "type": "INTEGER"})));
        Self::result(fields, cells)
    }

    fn query(&mut self, config: &Value) -> FakeJob {
        let sql = config["query"].as_str().unwrap_or("").to_owned();
        self.queries.push(sql.clone());
        let params: BTreeMap<String, Value> = config["queryParameters"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|p| (p["name"].as_str().unwrap_or("").to_owned(), p["parameterValue"]["value"].clone()))
            .collect();
        let before = self.tables.clone();
        match self.execute(&sql, &params) {
            Ok(job) => job,
            Err((reason, message)) => {
                // Uma falha desfaz a transação.
                self.tables = before;
                FakeJob { error: Some((reason.into(), message)), ..FakeJob::default() }
            }
        }
    }

    fn control_row(&self, name: &str) -> FakeJob {
        let names = ["pipeline", "epoch", "writer", "seq", "position", "totals", "load", "at"].map(str::to_owned);
        let table = &self.tables[name];
        let mut job = Self::select(table, &table.rows.iter().collect::<Vec<_>>(), Some(&names), None);
        job.fields = names.iter().map(|n| json!({"name": n, "type": "STRING"})).collect();
        job
    }

    fn execute(&mut self, sql: &str, params: &BTreeMap<String, Value>) -> Result<FakeJob, (&'static str, String)> {
        let get = |name: &str| params.get(name).cloned().unwrap_or(Value::Null);
        let missing = |name: &str| ("notFound", format!("Not found: Table p:{name}"));
        if sql.starts_with("CREATE TABLE IF NOT EXISTS") {
            let name = table_name(sql, "EXISTS ");
            let names = ["pipeline", "epoch", "writer", "seq", "position", "totals", "load", "at"];
            let expires = if self.expires { json!("1798677542448") } else { Value::Null };
            let row = self.tables.entry(name.clone()).or_insert_with(|| FakeTable {
                body: json!({
                    "schema": {"fields": names.map(|n| json!({"name": n, "type": "STRING"}))}, "expirationTime": expires,
                }),
                rows: vec![Row::from([("pipeline".into(), json!("")), ("epoch".into(), json!("0"))])],
                changes: 0,
            });
            let row = &mut row.rows[0];
            if row["pipeline"] != get("pipeline") {
                *row = Row::from([("pipeline".into(), get("pipeline")), ("epoch".into(), get("epoch"))]);
            } else if number(row.get("epoch")) <= number(Some(&get("epoch"))) {
                row.insert("epoch".into(), get("epoch"));
            }
            return Ok(self.control_row(&name));
        }
        if sql.starts_with("SELECT `pipeline`") {
            return Ok(self.control_row(&table_name(sql, "FROM ")));
        }
        if let Some(rest) = sql.split_once("BEGIN TRANSACTION;\nUPDATE ").map(|s| s.1) {
            if rest.contains("SET n = 2") {
                return Ok(FakeJob::default());
            }
            let row = &mut self.tables.get_mut(&table_name(rest, "")).ok_or_else(|| missing("control"))?.rows[0];
            let owner = row["pipeline"] == get("pipeline") && row["epoch"] == get("epoch");
            let commit = rest.contains("`writer` = @epoch");
            if !owner || (commit && number(row.get("seq")).unwrap_or(-1) >= number(Some(&get("seq"))).unwrap_or(0)) {
                return Err(("invalidQuery", "Query error: pipedeck:owner at [3:1]".into()));
            }
            if commit {
                for name in ["seq", "position", "totals", "load", "at"] {
                    row.insert(name.into(), get(name));
                }
                row.insert("writer".into(), get("epoch"));
            }
            let mut removed = 0;
            for line in rest.lines() {
                if line.starts_with("DELETE FROM") {
                    let table = self.tables.get_mut(&table_name(line, "FROM ")).ok_or_else(|| missing("t"))?;
                    let old = table.rows.len();
                    table.rows.retain(|r| {
                        r.get("_pipedeck_load").is_none_or(|l| number(Some(l)) >= number(Some(&get("load"))))
                    });
                    removed += old - table.rows.len();
                } else if line.starts_with("INSERT INTO") || line.starts_with("MERGE ") {
                    let whole = &rest[rest.find(line).unwrap_or(0)..];
                    self.apply(whole.split_once(";\n").map_or(whole, |s| s.0))?;
                }
            }
            return Ok(Self::result(
                vec![json!({"name": "removed", "type": "INTEGER"})],
                [vec![json!(removed.to_string())]],
            ));
        }
        if sql.starts_with("SELECT _pipedeck_s.n FROM") {
            let stage = self.tables.get(&table_name(sql, "SELECT _pipedeck_s.n FROM ")).ok_or_else(|| missing("s"))?;
            let target = self.tables.get(&table_name(sql, "SELECT 1 FROM ")).ok_or_else(|| missing("t"))?;
            let keys = keys(sql);
            let gone = stage.rows.iter().filter(|s| s["p"] == true).filter(|s| find(target, s, &keys).is_none());
            return Ok(Self::result(vec![], gone.map(|s| vec![json!(s["n"].to_string())]).collect::<Vec<_>>()));
        }
        if sql.starts_with("SELECT COUNT(*) FROM") {
            let table = self.tables.get(&table_name(sql, "FROM ")).ok_or_else(|| missing("t"))?;
            return Ok(Self::result(vec![], [vec![json!(table.rows.len().to_string())]]));
        }
        if sql.starts_with("SELECT COUNT(") {
            let table = self.tables.get(&table_name(sql, "FROM ")).ok_or_else(|| missing("t"))?;
            let loads = || table.rows.iter().filter_map(|r| number(r.get("_pipedeck_load")));
            let old = loads().filter(|l| Some(*l) < number(Some(&get("load")))).count();
            return Ok(Self::result(vec![], [vec![json!(loads().count().to_string()), json!(old.to_string())]]));
        }
        let name = table_name(sql, "FROM ");
        let table = self.tables.get(&name).ok_or_else(|| missing(&name))?;
        let all: Vec<&Row> = table.rows.iter().collect();
        let (since, top) = (number(params.get("since")), number(params.get("top")));
        if sql.starts_with("WITH x") {
            let column = between(sql, "_pipedeck_t.`", "`");
            let window: i64 = between(sql, "m.top - ", ")").parse().expect("janela");
            let now = if sql.contains("CURRENT_TIMESTAMP") { chrono::Utc::now().timestamp_micros() } else { i64::MAX };
            let values = || {
                all.iter().filter_map(|r| number(r.get(column))).filter(|v| *v <= now && since.is_none_or(|s| *v >= s))
            };
            let top = values().max();
            let near = values().filter(|v| Some(*v) >= top.map(|t| t - window)).count();
            let later = all.iter().filter_map(|r| number(r.get(column))).filter(|v| *v > now).min();
            let cells =
                vec![json!(top.map(|t| t.to_string())), json!(near.to_string()), json!(later.map(|t| t.to_string()))];
            return Ok(Self::result(vec![], [cells]));
        }
        if sql.contains("AS _pipedeck_cursor") {
            let column = between(sql, "_pipedeck_t.`", "`");
            let mut rows: Vec<&Row> = all
                .into_iter()
                .filter(|r| match number(r.get(column)) {
                    None => sql.contains("IS NULL OR"),
                    Some(v) => top.is_some_and(|t| v <= t) && since.is_none_or(|s| v >= s),
                })
                .collect();
            if sql.contains("ORDER BY") {
                rows.sort_by_key(|r| number(r.get(column)));
            }
            return Ok(Self::select(table, &rows, None, Some(column)));
        }
        if sql.starts_with("SELECT *") {
            return Ok(Self::select(table, &all, None, None));
        }
        Ok(Self::select(table, &all, Some(&quoted(between(sql, "SELECT ", " FROM"))), None))
    }

    /// Um `MERGE` ou um `INSERT` de uma tabela de apoio.
    fn apply(&mut self, sql: &str) -> Result<(), (&'static str, String)> {
        let merge = sql.starts_with("MERGE");
        let (target, stage) = if merge {
            (table_name(sql, "MERGE "), table_name(sql, "USING "))
        } else {
            (table_name(sql, "INTO "), table_name(sql, " FROM "))
        };
        let stage = self.tables.get(&stage).cloned().ok_or(("notFound", "Not found: stage".to_owned()))?;
        let table = self.tables.get_mut(&target).ok_or(("notFound", "Not found: target".to_owned()))?;
        let list = if merge { between(sql, "THEN INSERT (", ")") } else { between(sql, "(", ")") };
        let mut names = quoted(list);
        let load = (names.last().is_some_and(|n| n == "_pipedeck_load")).then(|| {
            names.pop();
            let end = sql.trim_end_matches([')', ';']);
            let text =
                if merge { end.rsplit(", ").next() } else { between(sql, "SELECT ", " FROM").rsplit(", ").next() };
            json!(text.unwrap_or(""))
        });
        let fields = table.fields();
        let kind =
            |name: &str| fields.iter().find(|f| f["name"] == name).map_or("", |f| f["type"].as_str().unwrap_or(""));
        let keys = if merge { keys(sql) } else { Vec::new() };
        for s in &stage.rows {
            let found = if merge { find(table, s, &keys) } else { None };
            let value = |c: usize| store(kind(&names[c]), s.get(&format!("c{c}")));
            let kept = |c: usize| s.get("k").and_then(Value::as_array).is_some_and(|k| k.contains(&json!(c)));
            let mut row: Row = (0..names.len()).map(|c| (names[c].clone(), value(c))).collect();
            row.extend(load.clone().map(|l| ("_pipedeck_load".to_owned(), l)));
            match (found, s["d"] == true) {
                (Some(i), true) => _ = table.rows.remove(i),
                (Some(i), false) => {
                    for c in (0..names.len()).filter(|c| kept(*c)) {
                        row.remove(&names[c]);
                    }
                    table.rows[i].extend(row);
                }
                (None, false) if s["p"] == false => {
                    let empty = |f: &&Value| {
                        let name = f["name"].as_str().unwrap_or("");
                        let filled = f.get("defaultValueExpression").is_some() && !row.contains_key(name);
                        f["mode"] == "REQUIRED" && !filled && row.get(name).is_none_or(Value::is_null)
                    };
                    if let Some(f) = fields.iter().find(empty) {
                        return Err(("invalidQuery", format!("Required field {} cannot be null", f["name"])));
                    }
                    table.rows.push(row);
                }
                (None, _) => {}
            }
        }
        table.changes += 1;
        Ok(())
    }

    fn insert(&mut self, body: &Value, result: impl FnOnce(&mut Self) -> FakeJob) -> Said {
        let id = body["jobReference"]["jobId"].as_str().unwrap_or("").to_owned();
        assert_eq!(body["jobReference"]["location"], "southamerica-east1", "todo job precisa da região");
        if self.jobs.contains_key(&id) {
            return refusal(409, "duplicate", "Already Exists: Job");
        }
        if body["configuration"]["dryRun"] == true {
            return (200, json!({}));
        }
        let fault = self.fault(&format!("JOB {id}"));
        let mut job = match fault {
            Some(FaultKind::Job(reason, text)) => {
                FakeJob { error: Some((reason.into(), text.into())), ..FakeJob::default() }
            }
            _ => result(self),
        };
        job.polls = self.slow;
        self.jobs.insert(id, job);
        (200, json!({}))
    }

    fn load(&mut self, body: &Value, file: &[u8]) -> FakeJob {
        let load = &body["configuration"]["load"];
        let to = &load["destinationTable"];
        let name = format!("{}.{}", to["datasetId"].as_str().unwrap_or(""), to["tableId"].as_str().unwrap_or(""));
        assert_eq!(
            (&load["writeDisposition"], &load["createDisposition"]),
            (&json!("WRITE_EMPTY"), &json!("CREATE_NEVER"))
        );
        let mut text = String::new();
        flate2::read::GzDecoder::new(file).read_to_string(&mut text).expect("gzip");
        let rows: Vec<Row> = text.lines().map(|l| serde_json::from_str(l).expect("linha JSON")).collect();
        let table = self.tables.get_mut(&name).expect("a tabela de apoio existe antes da carga");
        if !table.rows.is_empty() {
            return FakeJob { error: Some(("duplicate".into(), "Already Exists".into())), ..FakeJob::default() };
        }
        let loaded = Some(rows.len());
        table.rows = rows;
        FakeJob { loaded, ..FakeJob::default() }
    }

    /// Tira da fila a primeira falha que serve para este pedido.
    fn fault(&mut self, call: &str) -> Option<FaultKind> {
        let i = self.faults.iter().position(|f| call.contains(f.path) && f.times > 0)?;
        let fault = &mut self.faults[i];
        fault.times -= 1;
        Some(match &fault.kind {
            FaultKind::Lost => FaultKind::Lost,
            FaultKind::Mute => FaultKind::Mute,
            FaultKind::Job(a, b) => FaultKind::Job(a, b),
            FaultKind::Say(a, b) => FaultKind::Say(*a, b.clone()),
        })
    }

    fn page(rows: &[Value], fields: Value, query: &BTreeMap<String, String>, limit: usize) -> Value {
        let number = |name: &str| query.get(name).and_then(|t| t.parse::<usize>().ok());
        let start = number("pageToken").or(number("startIndex")).unwrap_or(0).min(rows.len());
        let mut size = number("maxResults").unwrap_or(usize::MAX);
        if limit > 0 {
            size = size.min(limit);
        }
        let end = start.saturating_add(size).min(rows.len());
        let mut page = json!({
            "jobComplete": true, "schema": {"fields": fields}, "totalRows": rows.len().to_string(), "rows": rows[start..end],
        });
        if end < rows.len() && size > 0 {
            page["pageToken"] = end.to_string().into();
        }
        page
    }

    fn answer(&mut self, request: &Request) -> (Said, Option<String>) {
        let query: BTreeMap<String, String> = request.url.query_pairs().into_owned().collect();
        let parts: Vec<String> =
            request.url.path_segments().into_iter().flatten().map(|p| p.replace("%20", " ")).collect();
        let parts: Vec<&str> = parts.iter().map(String::as_str).collect();
        let body: Value = serde_json::from_slice(&request.body).unwrap_or(Value::Null);
        let method = request.method.as_str();
        let said = match (method, &parts[..]) {
            ("PUT", ["session", at]) => {
                let config = self.sessions[at.parse::<usize>().expect("sessão")].clone();
                self.insert(&config, |s| s.load(&config, &request.body))
            }
            ("POST", ["upload", "bigquery", "v2", "projects", "p", "jobs"]) => {
                self.sessions.push(body);
                let base = format!("http://{}", request.headers["host"].to_str().expect("host"));
                return ((200, json!({})), Some(format!("{base}/session/{}", self.sessions.len() - 1)));
            }
            ("POST", [.., "jobs"]) => self.insert(&body, |s| s.query(&body["configuration"]["query"])),
            ("POST", [.., "jobs", _, "cancel"]) => (200, json!({})),
            ("GET", [.., "jobs", id]) => match self.jobs.get(*id) {
                None => refusal(404, "notFound", "Not found: Job"),
                Some(job) => {
                    let error = job.error.as_ref().map(|(r, m)| json!({"reason": r, "message": m}));
                    let mut said = json!({"status": {"state": "DONE", "errorResult": error}});
                    if let Some(rows) = job.loaded {
                        said["statistics"] = json!({"load": {"outputRows": rows.to_string()}});
                    }
                    (200, said)
                }
            },
            ("GET", [.., "queries", id]) => {
                let limit = self.page;
                match self.jobs.get_mut(*id) {
                    None => refusal(404, "notFound", "Not found: Job"),
                    Some(job) if job.polls > 0 => {
                        job.polls -= 1;
                        (200, json!({"jobComplete": false}))
                    }
                    Some(FakeJob { error: Some((reason, text)), .. }) => refusal(400, reason, text),
                    Some(job) => (200, Self::page(&job.rows, json!(job.fields), &query, limit)),
                }
            }
            (_, ["bigquery", "v2", "projects", _, "datasets", dataset, ..]) if *dataset != "d" => {
                refusal(404, "notFound", "Not found: Dataset")
            }
            ("GET", [.., "datasets", "d"]) => {
                let expires = if self.expires { json!("5184000000") } else { Value::Null };
                (200, json!({"location": "southamerica-east1", "defaultTableExpirationMs": expires}))
            }
            ("GET", [.., "tables"]) => {
                let list =
                    self.tables.keys().map(|n| json!({"tableReference": {"tableId": n.trim_start_matches("d.")}}));
                (200, json!({"tables": list.collect::<Vec<_>>()}))
            }
            ("POST", [.., "tables"]) => {
                let name = format!("d.{}", body["tableReference"]["tableId"].as_str().unwrap_or(""));
                match self.tables.entry(name) {
                    Entry::Occupied(_) => refusal(409, "duplicate", "Already Exists: Table"),
                    Entry::Vacant(free) => {
                        free.insert(FakeTable { body, ..FakeTable::default() });
                        (200, json!({}))
                    }
                }
            }
            ("GET", [.., "tables", name, "data"]) => {
                let table = &self.tables[&format!("d.{name}")];
                let job = Self::select(table, &table.rows.iter().collect::<Vec<_>>(), None, None);
                (200, Self::page(&job.rows, json!([]), &query, 0))
            }
            (_, [.., "tables", name]) => {
                let name = format!("d.{name}");
                match (method, self.tables.get_mut(&name)) {
                    (_, None) => refusal(404, "notFound", "Not found: Table"),
                    ("DELETE", _) => {
                        self.tables.remove(&name);
                        (200, Value::Null)
                    }
                    ("PATCH", Some(table)) => {
                        let etag = request.headers.get("if-match").and_then(|e| e.to_str().ok());
                        if etag.is_some_and(|e| e != format!("e{}", table.changes)) {
                            refusal(412, "conditionNotMet", "Precondition")
                        } else {
                            for (name, value) in body.as_object().into_iter().flatten() {
                                table.body[name] = value.clone();
                            }
                            table.changes += 1;
                            (200, json!({}))
                        }
                    }
                    (_, Some(table)) => {
                        let mut said = table.body.clone();
                        said["etag"] = format!("e{}", table.changes).into();
                        said["lastModifiedTime"] = table.changes.to_string().into();
                        said["numRows"] = table.rows.len().to_string().into();
                        said["numBytes"] = "10".into();
                        if said["type"].is_null() {
                            said["type"] = "TABLE".into();
                        }
                        (200, said)
                    }
                }
            }
            _ => panic!("pedido desconhecido: {method} {}", request.url),
        };
        (said, None)
    }
}

/// As chaves de um `ON`: o nome no destino e a coluna da tabela de apoio.
fn keys(sql: &str) -> Vec<(String, String)> {
    let on =
        if sql.starts_with("MERGE") { between(sql, " ON ", "\n") } else { between(sql, " _pipedeck_t WHERE ", "\n") };
    let pair = |p: &str| {
        let digits: String = between(p, "s.c", "\n").chars().take_while(char::is_ascii_digit).collect();
        (between(p, "_pipedeck_t.`", "`").to_owned(), format!("c{digits}"))
    };
    on.split(" AND ").map(pair).collect()
}

fn find(table: &FakeTable, staged: &Row, keys: &[(String, String)]) -> Option<usize> {
    table.rows.iter().position(|r| keys.iter().all(|(name, c)| r.get(name).is_some() && r.get(name) == staged.get(c)))
}

/// O valor como a API devolve depois do `CAST`.
fn store(kind: &str, text: Option<&Value>) -> Value {
    let Some(text) = text.and_then(Value::as_str) else { return Value::Null };
    if kind == "TIMESTAMP" {
        let at: chrono::DateTime<chrono::Utc> = text.parse().expect("data");
        return at.timestamp_micros().to_string().into();
    }
    text.into()
}

struct Answer(Arc<Mutex<State>>);

impl Respond for Answer {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let mut state = self.0.lock().expect("estado");
        let call = format!("{} {}", request.method, request.url.path());
        state.calls.push(call.clone());
        // Um proxy no caminho, que não fala a língua da API.
        let broken = || ResponseTemplate::new(502).set_body_string("<html>Bad Gateway</html>");
        if let Some(token) = state.token
            && !call.contains("/session/")
            && request.headers.get("authorization").and_then(|t| t.to_str().ok()) != Some(&format!("Bearer {token}"))
        {
            // A resposta que o Google documenta para um token que não vale.
            let (status, body) = refusal(401, "authError", "Request had invalid authentication credentials.");
            return ResponseTemplate::new(status).set_body_json(body);
        }
        let fault = state.fault(&call);
        match fault {
            Some(FaultKind::Lost) => return broken(),
            Some(FaultKind::Say(status, body)) => return ResponseTemplate::new(status).set_body_json(body),
            _ => {}
        }
        let ((status, body), session) = state.answer(request);
        if matches!(fault, Some(FaultKind::Mute)) {
            return broken();
        }
        let answer = ResponseTemplate::new(status).set_body_json(body);
        match session {
            Some(session) => answer.insert_header("Location", session.as_str()),
            None => answer,
        }
    }
}

pub struct Lab {
    pub state: Arc<Mutex<State>>,
    pub server: MockServer,
    pub key: PipelineKey,
    pub streams: Vec<StreamSpec>,
    pub options: Config,
    pub tuning: Tuning,
    pub track_load: bool,
    pub written: Vec<String>,
}

impl Lab {
    pub async fn new() -> Self {
        let state = Arc::new(Mutex::new(State::default()));
        let server = MockServer::start().await;
        Mock::given(any()).respond_with(Answer(Arc::clone(&state))).mount(&server).await;
        Self {
            state,
            server,
            key: PipelineKey { id: "id-1".into(), slug: "loja-1".into() },
            streams: vec![StreamSpec { source: "in".into(), target: "out".into(), keys: vec!["id".into()] }],
            options: Config::default(),
            tuning: Tuning { rows: 10, bytes: 1 << 20, wait: Duration::from_millis(20) },
            track_load: false,
            written: Vec::new(),
        }
    }

    pub fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("estado")
    }
    pub fn config(&self) -> Config {
        Config::from_values([("project", "p"), ("dataset", "d"), ("endpoint", &self.server.uri())])
    }
    pub fn client(&self) -> Client {
        let mut client = Client::open(&self.config()).expect("cliente");
        client.pace = Duration::from_millis(2);
        client
    }
    pub fn fail(&self, path: &'static str, times: usize, kind: FaultKind) {
        self.state().faults.push(Fault { path, times, kind });
    }

    /// Cria ou troca uma tabela. Cada linha tem as células na ordem das colunas.
    pub fn table(&self, name: &str, columns: &[(&str, &str)], rows: &[Vec<&str>]) {
        let fields: Vec<_> = columns.iter().map(|(n, t)| json!({"name": n, "type": t})).collect();
        let cell = |t: &str| if t == "NULL" { Value::Null } else { json!(t) };
        let row = |r: &Vec<&str>| columns.iter().zip(r).map(|(c, v)| (c.0.to_owned(), cell(v))).collect();
        let mut state = self.state();
        let table = state.tables.entry(format!("d.{name}")).or_default();
        table.body = json!({"schema": {"fields": fields}});
        table.rows = rows.iter().map(row).collect();
        table.changes += 1;
    }

    pub fn destination(&self, epoch: i64) -> BigQueryDestination {
        let plan = DestinationPlan {
            pipeline: self.key.clone(),
            epoch,
            streams: self.streams.clone(),
            options: self.options.clone(),
            track_load: self.track_load,
            written: self.written.clone(),
        };
        BigQueryDestination::new(self.client(), plan).expect("destino")
    }

    pub fn try_source(&self, mode: SyncMode) -> Result<BigQuerySource> {
        let plan = SourcePlan {
            pipeline: self.key.clone(),
            streams: self.streams.clone(),
            mode,
            options: self.options.clone(),
            load: 1,
            tuning: self.tuning,
        };
        BigQuerySource::new(self.client(), plan)
    }

    pub fn read(&self, mode: SyncMode, from: Option<Position>) -> Running {
        let source = Box::new(self.try_source(mode).expect("origem"));
        let (out, units) = mpsc::channel(1);
        let (acked, seen) = watch::channel(from.clone());
        let cancel = CancellationToken::new();
        let task = tokio::spawn(source.run(SourceContext { from, out, acked: seen, cancel: cancel.clone() }));
        Running { units, _acked: acked, cancel, task }
    }
}

pub struct Running {
    units: mpsc::Receiver<SourceUnit>,
    _acked: watch::Sender<Option<Position>>,
    cancel: CancellationToken,
    task: tokio::task::JoinHandle<Result<SourceEnd>>,
}

impl Running {
    pub async fn next(&mut self) -> Option<SourceUnit> {
        tokio::time::timeout(Duration::from_secs(20), self.units.recv()).await.expect("a leitura não andou")
    }
    /// `true`: nada chega em um tempo que daria para muitas voltas.
    pub async fn silent(&mut self) -> bool {
        tokio::time::timeout(Duration::from_millis(1500), self.units.recv()).await.is_err()
    }
    pub async fn all(mut self) -> (Vec<SourceUnit>, Result<SourceEnd>) {
        let mut units = Vec::new();
        while let Some(unit) = self.next().await {
            units.push(unit);
        }
        (units, self.task.await.expect("tarefa"))
    }
    pub async fn stop(self) {
        self.cancel.cancel();
        assert_eq!(self.task.await.expect("tarefa").expect("para"), SourceEnd::Cancelled);
    }
}

pub fn lines(units: &[SourceUnit]) -> Vec<Value> {
    let batches = units.iter().flat_map(|u| &u.batches);
    batches.flat_map(|b| encode_rows(&b.rows, 0..b.len()).expect("linhas")).collect()
}

/// Guarda as recusas e devolve o `Commit` com as contas certas, como o motor.
pub struct Sink {
    pub commit: Commit,
    pub rows: Mutex<Vec<RowReject>>,
    pub broken: bool,
}

#[async_trait]
impl RejectSink for Sink {
    async fn reject(&self, rows: Vec<RowReject>) -> Result<Commit> {
        if self.broken {
            return Err(Error::unavailable("caiu no meio"));
        }
        let mut commit = self.commit.clone();
        commit.totals.rejected += rows.len() as u64;
        commit.totals.delivered -= rows.len() as u64;
        self.rows.lock().expect("recusas").extend(rows);
        Ok(commit)
    }
}

pub fn delivery(seq: u64, epoch: i64, keys: &[&str], batches: Vec<ChangeBatch>) -> (Delivery, Sink) {
    let rows = batches.iter().map(ChangeBatch::len).sum::<usize>() as u64;
    let commit = Commit {
        epoch,
        seq,
        position: Position(json!({"até": seq})),
        totals: Totals { read: rows, delivered: rows, ..Totals::default() },
        load: 1,
        at: "2026-03-01T12:00:00Z".parse().expect("data"),
    };
    let keys = keys.iter().map(|k| (*k).to_owned()).collect();
    let tables = vec![TableChanges { target: "out".into(), keys, batches }];
    (Delivery { commit: commit.clone(), tables }, Sink { commit, rows: Mutex::default(), broken: false })
}

pub fn rows(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
    RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(n, a)| (n, a, true))).expect("lote")
}

pub async fn write(to: &mut BigQueryDestination, delivery: Delivery, sink: &Sink) -> Result<()> {
    to.write(delivery, sink).await.map(|_| ())
}
