//! A leitura: uma consulta por tabela em cada volta.
//!
//! O resultado de uma consulta é uma foto da tabela, e o BigQuery o guarda por 24 horas. Depois de uma queda, a leitura
//! abre o mesmo resultado e continua na linha em que parou.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use arrow::array::RecordBatch;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use pipedeck_core::{
    ChangeBatch, Config, Error, Position, Result,
    driver::{Reading, Source, SourceContext, SourceEnd, SourceLag, SourcePlan, SourceReject, SourceUnit},
    model::{Op, SyncMode},
};
use serde_json::Value;
use tokio::sync::mpsc;

use crate::{
    conn::{Client, Page, Param, Table, unique_job},
    names::{TableRef, ident},
    position::{Reached, Round, Sieve, Tables, read},
    problem::Failure,
    types::{self, Column, Kind, Refused},
};

/// Quantas linhas da janela cabem na posição. São 16 bytes por linha, gravados em cada entrega.
const REMEMBERED: usize = 100_000;
/// O nome do cursor em número, na última coluna do resultado.
const CURSOR: &str = "_pipedeck_cursor";

pub struct BigQuerySource {
    client: Arc<Client>,
    plan: SourcePlan,
    /// Só no modo contínuo.
    cursor: Option<String>,
    window: Duration,
    interval: Duration,
}

pub fn number(
    options: &Config,
    name: &str,
    label: &str,
    default: u32,
    range: std::ops::RangeInclusive<u32>,
) -> Result<u32> {
    let Some(text) = options.get(name) else { return Ok(default) };
    text.parse().ok().filter(|n| range.contains(n)).ok_or_else(|| {
        Error::invalid(format!("O campo {label} precisa ser um número de {} a {}.", range.start(), range.end()))
    })
}

impl BigQuerySource {
    pub fn new(client: Client, plan: SourcePlan) -> Result<Self> {
        let cursor = match plan.mode {
            SyncMode::Batch => None,
            SyncMode::Continuous => Some(plan.options.require("cursor", "Coluna que só cresce")?.to_owned()),
        };
        for stream in &plan.streams {
            client.table(&stream.source)?;
        }
        let window = number(&plan.options, "window", "Janela relida", 10, 0..=10_080)?;
        let interval = number(&plan.options, "interval", "Intervalo", 300, 1..=86_400)?;
        Ok(Self {
            client: Arc::new(client),
            plan,
            cursor,
            window: Duration::from_secs(u64::from(window) * 60),
            interval: Duration::from_secs(interval.into()),
        })
    }
}

/// Como o SQL trata a coluna de cursor. A posição é sempre um número inteiro.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cursor {
    pub name: String,
    kind: Kind,
}

impl Cursor {
    pub fn find(columns: &[Column], name: &str, table: &TableRef) -> Result<Self> {
        let column = columns.iter().find(|c| c.name.eq_ignore_ascii_case(name)).ok_or_else(|| {
            Error::invalid(format!("A tabela {table} não tem a coluna {name}."))
                .with_fix("Escolha uma coluna que existe em todas as tabelas do pipeline.")
        })?;
        let kind = column.kind();
        if column.repeated() || !matches!(kind, Kind::Timestamp | Kind::DateTime | Kind::Date | Kind::Int) {
            return Err(Error::invalid(format!("A coluna {name} de {table} é {}.", column.native()))
                .with_fix("Escolha uma coluna TIMESTAMP, DATETIME, DATE ou INT64."));
        }
        Ok(Self { name: column.name.clone(), kind })
    }

    fn column(&self) -> String {
        format!("_pipedeck_t.{}", ident(&self.name))
    }
    /// O cursor em número.
    fn number(&self) -> String {
        let column = self.column();
        match self.kind {
            Kind::Timestamp => format!("UNIX_MICROS({column})"),
            Kind::DateTime => format!("UNIX_MICROS(TIMESTAMP({column}))"),
            Kind::Date => format!("UNIX_DATE({column})"),
            _ => column,
        }
    }
    /// Um número de volta ao tipo da coluna. A comparação fica do lado do valor, para o BigQuery pular partições.
    fn value(&self, number: &str) -> String {
        match self.kind {
            Kind::Timestamp => format!("TIMESTAMP_MICROS({number})"),
            Kind::DateTime => format!("DATETIME(TIMESTAMP_MICROS({number}))"),
            Kind::Date => format!("DATE_FROM_UNIX_DATE({number})"),
            _ => number.to_owned(),
        }
    }
    /// Uma linha com data no futuro levaria a posição junto, e as linhas de hoje ficariam para trás.
    fn later(&self) -> String {
        let now = match self.kind {
            Kind::Timestamp => "CURRENT_TIMESTAMP()",
            Kind::DateTime => "CURRENT_DATETIME()",
            Kind::Date => "CURRENT_DATE()",
            _ => return "FALSE".into(),
        };
        format!("{} > {now}", self.column())
    }
    /// Toda linha com cursor. Uma data mínima serve de filtro para a tabela que exige um.
    fn any(&self) -> String {
        let least = match self.kind {
            Kind::Timestamp => "TIMESTAMP '0001-01-01 00:00:00+00'",
            Kind::DateTime => "DATETIME '0001-01-01 00:00:00'",
            Kind::Date => "DATE '0001-01-01'",
            _ => return format!("{} IS NOT NULL", self.column()),
        };
        format!("{} >= {least}", self.column())
    }
    /// A janela na unidade do cursor. Um número não tem noção de tempo.
    fn window(&self, window: Duration) -> i64 {
        match self.kind {
            Kind::Timestamp | Kind::DateTime => i64::try_from(window.as_micros()).unwrap_or(i64::MAX),
            Kind::Date => i64::try_from(window.as_secs().div_ceil(86_400)).unwrap_or(i64::MAX),
            _ => 0,
        }
    }
    fn time(&self, at: i64) -> Option<DateTime<Utc>> {
        match self.kind {
            Kind::Timestamp | Kind::DateTime => DateTime::from_timestamp_micros(at),
            Kind::Date => DateTime::from_timestamp(at.checked_mul(86_400)?, 0),
            _ => None,
        }
    }

    /// O maior valor, quantas linhas a próxima volta vai precisar lembrar, e a primeira data do futuro.
    pub fn bounds_sql(&self, table: &TableRef, since: bool, window: i64) -> String {
        let low = if since { format!("{} >= {}", self.column(), self.value("@since")) } else { self.any() };
        format!(
            "WITH x AS (SELECT {} AS v, {} AS later FROM {} _pipedeck_t WHERE {low}), \
             m AS (SELECT MAX(IF(later, NULL, v)) AS top, MIN(IF(later, v, NULL)) AS later FROM x) \
             SELECT m.top, (SELECT COUNT(*) FROM x, m WHERE NOT x.later AND x.v >= m.top - {window}), m.later FROM m",
            self.number(),
            self.later(),
            table.sql()
        )
    }

    /// As linhas de uma volta. `first`: a primeira cópia, que também leva as linhas sem cursor.
    pub fn rows_sql(&self, table: &TableRef, first: bool, since: bool, top: bool, ordered: bool) -> String {
        let column = self.column();
        let mut range = if top { format!("{column} <= {}", self.value("@top")) } else { "FALSE".into() };
        if since {
            range = format!("{column} >= {} AND {range}", self.value("@since"));
        }
        if first {
            range = format!("({column} IS NULL OR {range})");
        }
        let order = if ordered { format!(" ORDER BY {column}") } else { String::new() };
        format!(
            "SELECT _pipedeck_t.*, {} AS {CURSOR} FROM {} _pipedeck_t WHERE {range}{order}",
            self.number(),
            table.sql()
        )
    }
}

#[async_trait]
impl Source for BigQuerySource {
    async fn run(self: Box<Self>, context: SourceContext) -> Result<SourceEnd> {
        let SourceContext { from, out, cancel, .. } = context;
        let mut tables = from.as_ref().map(read).transpose()?.unwrap_or_default();
        tables.retain(|name, _| self.plan.streams.iter().any(|s| s.source == *name));
        let closed = out.clone();
        let reader = Reader { source: *self, tables, out, quiet: BTreeMap::new() };
        tokio::select! {
            biased;
            () = cancel.cancelled() => Ok(SourceEnd::Cancelled),
            () = closed.closed() => Ok(SourceEnd::Cancelled),
            end = reader.run() => end,
        }
    }
}

struct Reader {
    source: BigQuerySource,
    tables: Tables,
    out: mpsc::Sender<SourceUnit>,
    /// A última mudança de cada tabela que já foi lida inteira. Uma tabela parada não custa uma consulta, até chegar a
    /// data de uma linha do futuro: ela entra nessa hora, e a tabela não muda.
    quiet: BTreeMap<String, (String, Option<DateTime<Utc>>)>,
}

impl Reader {
    async fn run(mut self) -> Result<SourceEnd> {
        let streams: Vec<_> = self.source.plan.streams.iter().map(|s| (s.source.clone(), s.keys.clone())).collect();
        loop {
            for (name, keys) in &streams {
                self.table(name, keys).await?;
            }
            if self.source.cursor.is_none() {
                return Ok(SourceEnd::Finished);
            }
            tokio::time::sleep(self.source.interval).await;
        }
    }

    fn state(&mut self, name: &str) -> &mut Reached {
        self.tables.entry(name.to_owned()).or_default()
    }

    async fn table(&mut self, name: &str, keys: &[String]) -> Result<()> {
        let table = self.source.client.table(name)?;
        let state = self.state(name);
        let full = format!("{}.{}.{}", table.project, table.dataset, table.table);
        if state.table.is_empty() {
            state.table = full;
        } else if state.table != full {
            return Err(Error::position_lost(format!(
                "A posição da leitura é de outra tabela, e não vale em {table}."
            ))
            .with_fix("Refaça a carga, ou volte o projeto e o conjunto de dados de antes."));
        }
        if self.source.cursor.is_none() && self.state(name).copied {
            return Ok(());
        }
        let meta = self.source.client.demand(&table).await?;
        let columns = meta.columns()?;
        // Um tipo que não dá para ler para aqui, antes de uma consulta que custa dinheiro.
        types::schema(&columns)?;
        let cursor = self.source.cursor.as_ref().map(|c| Cursor::find(&columns, c, &table)).transpose()?;
        meta.filtered(&table, cursor.as_ref().map(|c| c.name.as_str()))?;
        if let Some(cursor) = &cursor {
            let own = (cursor.name.clone(), format!("{:?}", cursor.kind));
            let state = self.state(name);
            if state.cursor.get_or_insert_with(|| own.clone()) != &own {
                return Err(Error::position_lost(format!("A coluna que só cresce de {table} mudou."))
                    .with_fix("Refaça a carga, ou volte para a coluna de antes."));
            }
        }
        if self.state(name).round.is_none() {
            let changed = change_mark(&meta);
            if let (Some((old, wake)), Some(new)) = (self.quiet.get(name), &changed)
                && old == new
                && wake.is_none_or(|w| Utc::now() < w)
            {
                return Ok(());
            }
            let (found, wake) = self.plan_round(name, &table, cursor.as_ref(), !keys.is_empty()).await?;
            let changed = changed.map(|mark| (mark, wake));
            if !found {
                self.settle(name, changed);
                return Ok(());
            }
            self.read(name, &table, &columns, cursor.as_ref(), keys).await?;
            self.settle(name, changed);
            return Ok(());
        }
        self.read(name, &table, &columns, cursor.as_ref(), keys).await
    }

    fn settle(&mut self, name: &str, changed: Option<(String, Option<DateTime<Utc>>)>) {
        match changed {
            Some(mark) => _ = self.quiet.insert(name.to_owned(), mark),
            None => _ = self.quiet.remove(name),
        }
    }

    /// Começa a consulta de uma volta. Devolve se há o que ler, e a primeira data do futuro.
    async fn plan_round(
        &mut self,
        name: &str,
        table: &TableRef,
        cursor: Option<&Cursor>,
        keyed: bool,
    ) -> Result<(bool, Option<DateTime<Utc>>)> {
        let what = format!("ler a tabela {table}");
        let client = Arc::clone(&self.source.client);
        let Some(cursor) = cursor else {
            let job = client.begin(&format!("SELECT * FROM {} t", table.sql()), &[], &what).await?;
            self.state(name).round = Some(Round { job, offset: 0, top: None, ..Round::default() });
            return Ok((true, None));
        };
        let window = cursor.window(self.source.window);
        let state = self.state(name);
        let (first, at) = (!state.copied, state.at);
        // Com uma janela maior que a de antes, a memória não alcança o começo dela, e as linhas de lá sairiam de novo.
        let since = at.map(|at| at.saturating_sub(window)).max(at.and(state.low));
        let mut params: Vec<Param<'_>> = since.iter().map(|s| Param::Int("since", *s)).collect();
        let sql = cursor.bounds_sql(table, since.is_some(), window);
        let (_, page) = client.run(&unique_job(), &sql, &params, 1, &what).await.map_err(|e| e.explain(&what))?;
        let cell = |i: usize| page.rows.first()?.get(i)?.as_str()?.parse::<i64>().ok();
        let found = cell(0);
        // Uma data longe demais para o calendário não acorda ninguém.
        let later = cell(2).and_then(|at| cursor.time(at));
        if found.is_none() && !first {
            return Ok((false, later));
        }
        if cell(1).is_some_and(|n| n > REMEMBERED as i64) {
            return Err(crowded(cursor, table));
        }
        // A posição não volta quando a linha mais nova some: a janela releria linhas que a memória já esqueceu.
        let top = found.max(at);
        params.extend(top.map(|t| Param::Int("top", t)));
        // Sem chave, a ordem não importa na primeira cópia, e ordenar uma tabela enorme custa caro.
        let sql = cursor.rows_sql(table, first, since.is_some(), top.is_some(), keyed || !first);
        let job = client.begin(&sql, &params, &what).await?;
        let low = top.map(|t| t.saturating_sub(window)).max(since);
        self.state(name).round = Some(Round { job, top, low, ..Round::default() });
        Ok((true, later))
    }

    /// Lê o resultado da consulta em andamento, a partir da linha em que a leitura parou.
    async fn read(
        &mut self,
        name: &str,
        table: &TableRef,
        known: &[Column],
        cursor: Option<&Cursor>,
        keys: &[String],
    ) -> Result<()> {
        let what = format!("ler a tabela {table}");
        let before = self.state(name).clone();
        let Some(round) = before.round.clone() else { return Ok(()) };
        let low = round.low.unwrap_or(i64::MAX);
        let mut sieve = Sieve::new(before.seen.clone(), round.fresh.clone(), before.at, low);
        sieve.late = round.late.clone();
        let mut sieve = Some(sieve);
        let keys: Arc<[String]> = keys.into();
        let stream: Arc<str> = name.into();
        let max = self.source.plan.tuning.rows.max(1);
        let mut pages = self.source.client.pages(round.job.clone(), round.offset, max, what.clone());
        let mut offset = round.offset;
        let reading = if before.copied { Reading::Follow } else { Reading::Copy };
        loop {
            let page = pages.recv().await.ok_or_else(|| Error::internal("a leitura parou sem avisar"))?;
            let page = page.map_err(|e| match e {
                Failure::Refused(r) if r.missing() => {
                    Error::position_lost(format!("O resultado da leitura de {table} passou de 24 horas e sumiu."))
                        .with_fix("Refaça a carga.")
                }
                e => e.explain(&what),
            })?;
            let (total, bytes, count) = (page.total, page.bytes, page.rows.len() as u64);
            if count == 0 && offset < total {
                return Err(Error::unavailable("O BigQuery mandou uma página sem linhas antes do fim."));
            }
            let mut columns = page.columns.clone();
            types::refine(&mut columns, known);
            let work = {
                let taken = sieve.take().filter(|_| cursor.is_some());
                let (stream, keys) = (Arc::clone(&stream), Arc::clone(&keys));
                let work = move || build(&stream, page, &columns, taken, &keys, offset);
                pipedeck_core::blocking("a montagem de um lote", work)
            };
            let built = work.await?;
            offset += count;
            let done = offset >= total;
            let memory = built.sieve.as_ref().map(|s| (s.fresh.clone(), s.late.clone()));
            let (fresh, late) = memory.unwrap_or_default();
            if let Some(cursor) = cursor
                && fresh.len() > REMEMBERED * 2
            {
                return Err(crowded(cursor, table));
            }
            sieve = built.sieve;
            let state = self.state(name);
            let first = !state.copied;
            if done {
                state.at = round.top.or(state.at);
                state.seen = fresh;
                state.low = round.low;
                state.copied = true;
                state.round = None;
            } else {
                state.round = Some(Round { offset, fresh, late, ..round.clone() });
            }
            // Uma volta que não achou nada não acorda o destino.
            let same = |a: &Reached| a.at == before.at && a.seen == before.seen && !first;
            let empty = built.batch.is_none() && built.rejects.is_empty();
            if !(empty && (!done || same(state))) {
                let unit = SourceUnit {
                    batches: built.batch.into_iter().collect(),
                    rejects: built.rejects,
                    position: Position::encode(&self.tables)?,
                    bytes,
                    reading,
                    copied: if done && first { vec![Arc::clone(&stream)] } else { Vec::new() },
                    lag: SourceLag {
                        rows: Some(total.saturating_sub(offset)),
                        bytes: None,
                        at: cursor.zip(built.newest).and_then(|(c, at)| c.time(at)),
                    },
                };
                if self.out.send(unit).await.is_err() {
                    return Ok(());
                }
            }
            if done {
                return Ok(());
            }
        }
    }
}

fn crowded(cursor: &Cursor, table: &TableRef) -> Error {
    Error::invalid(format!(
        "Mais de {REMEMBERED} linhas de {table} têm {} dentro da janela relida, e o Pipedeck não consegue lembrar de todas.",
        cursor.name
    ))
    .with_fix("Diminua a janela, ou escolha uma coluna com valores mais espalhados.")
}

/// O que muda quando a tabela muda. `None`: não dá para saber. Linhas em fluxo entram sem mudar a data, e uma visão não
/// conta quando as tabelas dela mudam.
fn change_mark(table: &Table) -> Option<String> {
    let known = table.is_plain() && table.streaming_buffer.is_none() && !table.last_modified_time.is_empty();
    known.then(|| format!("{}/{}", table.last_modified_time, table.num_rows))
}

struct Built {
    batch: Option<ChangeBatch>,
    rejects: Vec<SourceReject>,
    sieve: Option<Sieve>,
    newest: Option<i64>,
}

/// Monta o lote de uma página, sem as linhas que já saíram.
fn build(
    stream: &Arc<str>,
    page: Page,
    columns: &[Column],
    mut sieve: Option<Sieve>,
    keys: &[String],
    offset: u64,
) -> Result<Built> {
    let mut newest = None;
    // Uma etapa pode criar ou trocar o nome da chave, e então a origem não sabe qual é.
    let keys: Option<Vec<usize>> = keys.iter().map(|k| columns.iter().position(|c| c.name == *k)).collect();
    let keys = keys.filter(|k| !k.is_empty());
    let (mut text, mut key) = (Vec::new(), Vec::new());
    let mut lines: Vec<u64> = Vec::with_capacity(page.rows.len());
    let mut rows = Vec::with_capacity(page.rows.len());
    for (line, row) in (offset + 1..).zip(page.rows) {
        if let Some(sieve) = &mut sieve {
            let at = row.last().and_then(Value::as_str).and_then(|t| t.parse::<i64>().ok());
            newest = newest.max(at);
            text.clear();
            for (column, cell) in columns.iter().zip(&row).filter(|(_, cell)| !blank(cell)) {
                content(&Value::from(column.name.as_str()), &mut text);
                content(cell, &mut text);
            }
            key.clear();
            keys.iter().flatten().for_each(|k| content(&row[*k], &mut key));
            if !sieve.takes(&text, at, keys.as_ref().map(|_| key.as_slice())) {
                continue;
            }
        }
        lines.push(line);
        rows.push(row);
    }
    let (batch, refused): (RecordBatch, Vec<Refused>) = types::decode(columns, rows)?;
    let rejects = refused.into_iter().map(|r| SourceReject {
        stream: Arc::clone(stream),
        op: Op::Insert,
        record: r.record,
        reason: r.reason,
        origin: format!("{stream}, linha {} da leitura", lines[r.row]),
    });
    let rejects = rejects.collect();
    let batch = (batch.num_rows() > 0).then(|| ChangeBatch::inserts(Arc::clone(stream), batch, Arc::clone(stream)));
    Ok(Built { batch, rejects, sieve, newest })
}

fn blank(cell: &Value) -> bool {
    cell.is_null() || cell.as_array().is_some_and(Vec::is_empty)
}

/// Escreve o conteúdo de uma célula, para saber se a linha já saiu. O que está vazio no fim de um `STRUCT` não conta: uma
/// coluna nova começa vazia em toda linha, e nenhuma delas mudou.
fn content(cell: &Value, out: &mut Vec<u8>) {
    if let Some(cells) = cell.get("f").and_then(Value::as_array) {
        let end = cells.iter().rposition(|c| !blank(&c["v"])).map_or(0, |i| i + 1);
        out.push(b'{');
        cells[..end].iter().for_each(|c| content(&c["v"], out));
        out.push(b'}');
    } else if let Some(items) = cell.as_array() {
        out.push(b'[');
        items.iter().for_each(|c| content(&c["v"], out));
        out.push(b']');
    } else {
        // Gravar em um `Vec` não falha. As aspas de cada texto separam uma célula da outra.
        _ = serde_json::to_writer(&mut *out, cell);
        out.push(b',');
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cursor(kind: &str) -> Cursor {
        let column = Column { name: "Em".into(), kind: kind.into(), ..Column::default() };
        Cursor::find(&[column], "em", &table()).expect("cursor")
    }
    fn table() -> TableRef {
        TableRef::parse("t", "p", "d").expect("nome")
    }

    #[test]
    fn consulta_compara_no_tipo_da_coluna() {
        assert_eq!(
            cursor("TIMESTAMP").rows_sql(&table(), false, true, true, true),
            "SELECT _pipedeck_t.*, UNIX_MICROS(_pipedeck_t.`Em`) AS _pipedeck_cursor FROM `p.d.t` _pipedeck_t WHERE \
             _pipedeck_t.`Em` >= TIMESTAMP_MICROS(@since) AND _pipedeck_t.`Em` <= TIMESTAMP_MICROS(@top) ORDER BY _pipedeck_t.`Em`"
        );
        assert_eq!(
            cursor("INT64").rows_sql(&table(), true, false, true, false),
            "SELECT _pipedeck_t.*, _pipedeck_t.`Em` AS _pipedeck_cursor FROM `p.d.t` _pipedeck_t WHERE (_pipedeck_t.`Em` IS NULL OR _pipedeck_t.`Em` <= @top)"
        );
        assert!(
            cursor("DATE").rows_sql(&table(), true, false, false, true).contains("(_pipedeck_t.`Em` IS NULL OR FALSE)")
        );
        let bounds = cursor("DATE").bounds_sql(&table(), false, 1);
        assert!(bounds.contains("_pipedeck_t.`Em` > CURRENT_DATE() AS later"), "{bounds}");
        assert!(bounds.contains("WHERE _pipedeck_t.`Em` >= DATE '0001-01-01'"), "{bounds}");
    }

    #[test]
    fn campo_novo_e_vazio_nao_muda_o_conteudo_de_uma_linha() {
        let text = |cell: Value| {
            let mut out = Vec::new();
            content(&cell, &mut out);
            String::from_utf8(out).expect("texto")
        };
        let cell = |cells: &[&str]| {
            let cells =
                cells.iter().map(|c| serde_json::json!({"v": if *c == "-" { Value::Null } else { (*c).into() }}));
            serde_json::json!({"f": cells.collect::<Vec<_>>()})
        };
        assert_eq!(text(cell(&["a", "b"])), text(cell(&["a", "b", "-"])));
        for other in [&["a"][..], &["ab"], &["a", "-", "b"], &["a", "b", "c"], &["-", "a", "b"]] {
            assert_ne!(text(cell(&["a", "b"])), text(cell(other)), "{other:?}");
        }
        assert_ne!(text(serde_json::json!([{"v": "a"}, {"v": "b"}])), text(serde_json::json!([{"v": "a,b"}])));
    }

    #[test]
    fn janela_segue_a_unidade_do_cursor() {
        let ten = Duration::from_secs(600);
        let all = ["TIMESTAMP", "DATE", "INT64"].map(|k| cursor(k).window(ten));
        assert_eq!(all, [600_000_000, 1, 0]);
    }

    #[test]
    fn cursor_de_outro_tipo_e_recusado() {
        let column = Column { name: "c".into(), kind: "STRING".into(), ..Column::default() };
        assert!(Cursor::find(std::slice::from_ref(&column), "c", &table()).is_err());
        assert!(Cursor::find(&[column], "outra", &table()).is_err());
    }

    #[test]
    fn tabela_que_recebe_em_fluxo_nunca_conta_como_parada() {
        let still = Table { last_modified_time: "5".into(), num_rows: "2".into(), ..Table::default() };
        assert_eq!(change_mark(&still).as_deref(), Some("5/2"));
        assert_eq!(change_mark(&Table { streaming_buffer: Some(Value::Null), ..still.clone() }), None);
        assert_eq!(change_mark(&Table { kind: "VIEW".into(), ..still }), None);
    }
}
