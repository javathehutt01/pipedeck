//! A cópia do que já existe: várias conexões leem faixas da tabela, e as faixas saem em ordem.

use std::{sync::Arc, time::Duration};

use mysql_async::{Row, Value, prelude::Queryable};
use pipedeck_core::{
    ChangeBatch, Error, Op, Result,
    driver::{SourceReject, Tuning},
};
use tokio::{sync::mpsc, task::JoinSet, time::timeout};
use tokio_util::sync::CancellationToken;

use crate::{
    charset,
    conn::Session,
    names::ident,
    problem::{explain, slow, within},
    tables::Table,
    types::{Column, Kind, Reading},
    values::{Cell, Misfit, RowSet, key_sql, key_text},
};

/// O maior silêncio de uma leitura. O servidor pode ordenar uma faixa grande antes da primeira linha.
const SILENCE: Duration = Duration::from_secs(15 * 60);
/// O tamanho de uma faixa. Uma tabela enorme tem faixas maiores, para a lista não crescer sem fim.
const RANGE_BYTES: u64 = 16 << 20;
const MAX_RANGES: u64 = 2_048;
/// Lotes prontos que cada faixa guarda enquanto espera a vez.
const READY: usize = 2;

/// Uma tabela para copiar.
#[derive(Clone)]
pub struct Work {
    pub stream: Arc<str>,
    pub table: Arc<Table>,
    /// As colunas que toda linha tem.
    pub keys: Arc<[String]>,
    /// Continua depois desta chave.
    pub after: Option<Vec<String>>,
}

pub struct Piece {
    pub batch: ChangeBatch,
    pub rejects: Vec<SourceReject>,
    pub bytes: u64,
    /// A última chave deste pedaço. Vazio quando a cópia não pode continuar do meio.
    pub after: Option<Vec<String>>,
}

/// Uma faixa, na ordem em que ela precisa sair.
pub struct Stretch {
    pub stream: Arc<str>,
    /// `None` marca o fim da faixa. Um canal que fecha sem ele é uma leitura que parou no meio.
    pub pieces: mpsc::Receiver<Result<Option<Piece>>>,
    /// A última faixa da tabela.
    pub last: bool,
}

struct Job {
    work: Work,
    /// A condição do `WHERE`. Vazio: a tabela inteira.
    filter: String,
    out: mpsc::Sender<Result<Option<Piece>>>,
}

pub struct Copy {
    pub stretches: mpsc::Receiver<Result<Stretch>>,
    // Ao sair de uso, para todas as leituras.
    _tasks: JoinSet<()>,
}

/// Quantas faixas uma tabela rende.
pub fn ranges(table: &Table) -> u64 {
    if table.seekable() { (table.bytes / RANGE_BYTES).clamp(1, MAX_RANGES) } else { 1 }
}

/// Começa a copiar com sessões que já estão dentro de uma transação de leitura. A primeira planeja as faixas.
pub fn start(
    planner: Session,
    readers: Vec<Session>,
    work: Vec<Work>,
    reading: Reading,
    tuning: Tuning,
    cancel: CancellationToken,
) -> Copy {
    let (out, stretches) = mpsc::channel(readers.len() * 2);
    let mut tasks = JoinSet::new();
    tasks.spawn(async move {
        let run = lead(planner, readers, work, reading, tuning, &out);
        let done = tokio::select! {
            done = run => done,
            () = cancel.cancelled() => Ok(()),
        };
        if let Err(e) = done {
            _ = out.send(Err(e)).await;
        }
    });
    Copy { stretches, _tasks: tasks }
}

/// Divide as tabelas em faixas e entrega cada uma a uma conexão livre.
async fn lead(
    mut planner: Session,
    readers: Vec<Session>,
    work: Vec<Work>,
    reading: Reading,
    tuning: Tuning,
    out: &mpsc::Sender<Result<Stretch>>,
) -> Result<()> {
    let (idle_tx, mut idle) = mpsc::channel::<mpsc::Sender<Job>>(readers.len());
    let mut tasks = JoinSet::new();
    for mut session in readers {
        let idle = idle_tx.clone();
        tasks.spawn(async move {
            loop {
                let (hand, mut jobs) = mpsc::channel::<Job>(1);
                if idle.send(hand).await.is_err() {
                    break;
                }
                let Some(job) = jobs.recv().await else { break };
                if let Err(e) = read(&mut session, &job, reading, tuning).await {
                    _ = job.out.send(Err(e)).await;
                    return;
                }
            }
            session.close().await;
        });
    }
    drop(idle_tx);
    for work in work {
        // Os cortes saem um por vez: em uma tabela grande, achar todos demora, e as leituras já podem começar.
        let mut cuts = Cuts::new(&mut planner, &work).await?;
        loop {
            let (filter, last) = cuts.next(&mut planner, &work, reading).await?;
            let (pieces_tx, pieces) = mpsc::channel(READY);
            if out.send(Ok(Stretch { stream: work.stream.clone(), pieces, last })).await.is_err() {
                return Ok(());
            }
            // Sem conexão livre, todas falharam, e o erro delas já está a caminho por uma das faixas.
            let Some(hand) = idle.recv().await else { return Ok(()) };
            _ = hand.send(Job { work: work.clone(), filter, out: pieces_tx }).await;
            if last {
                break;
            }
        }
    }
    drop(idle);
    while tasks.join_next().await.is_some() {}
    planner.close().await;
    Ok(())
}

/// Onde cortar uma tabela.
enum Cuts {
    /// Uma chave de um inteiro: a conta entre o menor e o maior valor basta.
    Even {
        low: i128,
        high: i128,
        left: i128,
        start: String,
    },
    /// Qualquer outra chave: anda um número de linhas no índice e corta ali.
    Walk {
        step: u64,
        start: String,
    },
    Whole {
        start: String,
    },
}

impl Cuts {
    async fn new(planner: &mut Session, work: &Work) -> Result<Self> {
        let table = &work.table;
        let start = match &work.after {
            Some(after) if table.seekable() => beyond(table, after, ">")?,
            _ => String::new(),
        };
        let count = ranges(table);
        if count == 1 {
            return Ok(Self::Whole { start });
        }
        if let [key] = table.key()
            && let Some(Kind::TinyInt(_) | Kind::SmallInt(_) | Kind::MediumInt(_) | Kind::Int(_) | Kind::BigInt(_)) =
                table.column(key).map(|c| &c.kind)
        {
            let key = ident(key);
            let filter = if start.is_empty() { String::new() } else { format!(" WHERE {start}") };
            let sql = format!(
                "SELECT CAST(MIN(t.{key}) AS CHAR), CAST(MAX(t.{key}) AS CHAR) FROM {} t{filter}",
                table.name.sql()
            );
            let what = format!("dividir {} em faixas", table.name);
            let ends: Option<(Option<String>, Option<String>)> =
                within(SILENCE, &what, planner.conn.exec_first(&sql, ())).await?;
            let end = |text: Option<String>| text.and_then(|t| t.parse::<i128>().ok());
            return Ok(match ends.map(|(low, high)| (end(low), end(high))) {
                Some((Some(low), Some(high))) => Self::Even { low, high, left: count.into(), start },
                _ => Self::Whole { start },
            });
        }
        let step = (table.rows.unwrap_or(0) / count).max(1_000);
        Ok(Self::Walk { step, start })
    }

    /// A próxima faixa e se ela é a última.
    async fn next(&mut self, planner: &mut Session, work: &Work, reading: Reading) -> Result<(String, bool)> {
        let table = &work.table;
        match self {
            Self::Whole { start } => Ok((std::mem::take(start), true)),
            Self::Even { low, high, left, start } => {
                if *left <= 1 || low >= high {
                    return Ok((std::mem::take(start), true));
                }
                let cut = *low + (*high - *low) / *left;
                let filter = both(start, &beyond(table, &[cut.to_string()], "<=")?);
                (*start, *low, *left) = (beyond(table, &[cut.to_string()], ">")?, cut + 1, *left - 1);
                Ok((filter, false))
            }
            Self::Walk { step, start } => {
                let what = format!("dividir {} em faixas", table.name);
                let columns: Vec<&Column> = table.key().iter().filter_map(|k| table.column(k)).collect();
                let sql = select(table, &columns, start, true, Some(&format!("1 OFFSET {step}")));
                let row: Option<Row> = within(SILENCE, &what, planner.conn.exec_first(&sql, ())).await?;
                let cut = match row {
                    Some(row) => {
                        let mut rows = RowSet::new(work.stream.clone(), columns, &[], reading);
                        rows.push(Op::Insert, cells(&row));
                        let batch = rows.finish("", None)?.batch;
                        // Uma chave que o Pipedeck não lê, como uma data zero, não serve de corte.
                        if batch.is_empty() { None } else { last_key(table, &batch) }
                    }
                    None => None,
                };
                let Some(cut) = cut else { return Ok((std::mem::take(start), true)) };
                let filter = both(start, &beyond(table, &cut, "<=")?);
                *start = beyond(table, &cut, ">")?;
                Ok((filter, false))
            }
        }
    }
}

fn both(a: &str, b: &str) -> String {
    if a.is_empty() { b.to_owned() } else { format!("({a}) AND ({b})") }
}

/// `a > 1 OR (a = 1 AND b > 2)`. O MySQL só usa o índice com a comparação aberta assim, e não com `(a, b) > (1, 2)`.
fn beyond(table: &Table, values: &[String], operator: &str) -> Result<String> {
    let strict = &operator[..1];
    let mut equal = String::new();
    let mut parts = Vec::new();
    for (i, (key, value)) in table.key().iter().zip(values).enumerate() {
        let kind = &table.column(key).ok_or_else(|| Error::internal("a chave saiu da tabela"))?.kind;
        let (name, value) = (format!("t.{}", ident(key)), key_sql(kind, value)?);
        let last = i + 1 == values.len();
        let one = format!("{name} {} {value}", if last { operator } else { strict });
        parts.push(if equal.is_empty() { one } else { format!("({equal} AND {one})") });
        equal = both_plain(&equal, &format!("{name} = {value}"));
    }
    Ok(parts.join(" OR "))
}

fn both_plain(a: &str, b: &str) -> String {
    if a.is_empty() { b.to_owned() } else { format!("{a} AND {b}") }
}

/// O comando que lê uma parte de uma tabela. `ordered`: na ordem da chave, pelo índice dela.
pub fn select(table: &Table, columns: &[&Column], filter: &str, ordered: bool, limit: Option<&str>) -> String {
    select_with(table, columns, "", filter, ordered, limit)
}

/// `more`: outras expressões, depois das colunas.
fn select_with(
    table: &Table,
    columns: &[&Column],
    more: &str,
    filter: &str,
    ordered: bool,
    limit: Option<&str>,
) -> String {
    let columns: Vec<String> = columns.iter().map(|c| format!("t.{}", ident(&c.name))).collect();
    let mut sql = format!("SELECT {}{more} FROM {} t", columns.join(", "), table.name.sql());
    let index = table.key_index().filter(|_| ordered);
    if let Some(index) = index {
        // Sem isto, o servidor pode escolher ler a tabela inteira e ordenar no disco.
        sql.push_str(&format!(" FORCE INDEX ({})", ident(&index.name)));
    }
    if !filter.is_empty() {
        sql.push_str(&format!(" WHERE {filter}"));
    }
    if let Some(index) = index {
        let order: Vec<String> = index.columns.iter().map(|k| format!("t.{}", ident(k))).collect();
        sql.push_str(&format!(" ORDER BY {}", order.join(", ")));
    }
    if let Some(limit) = limit {
        sql.push_str(&format!(" LIMIT {limit}"));
    }
    sql
}

fn cells(row: &Row) -> impl Iterator<Item = Result<Cell<'_>, Misfit>> {
    (0..row.len()).map(|at| Ok(Cell::from(row.as_ref(at).unwrap_or(&Value::NULL))))
}

/// As colunas que podem perder uma letra a caminho do UTF-8, com uma pergunta para cada uma. O servidor troca por `?` um
/// byte que não é uma letra no conjunto da coluna, e não avisa. Se as interrogações de antes e de depois são tantas
/// quantas, nada mudou.
fn doubts(columns: &[&Column]) -> (Vec<usize>, String) {
    let doubtful = columns.iter().enumerate().filter(|(_, c)| c.kind == Kind::Text && charset::lossy(&c.charset));
    let mut asked = String::new();
    let mut places = Vec::new();
    for (at, column) in doubtful {
        let name = format!("t.{}", ident(&column.name));
        asked.push_str(&format!(
            ", CHAR_LENGTH(REPLACE({name}, '?', '')) = CHAR_LENGTH(REPLACE(CONVERT({name} USING utf8mb4), '?', ''))"
        ));
        places.push(at);
    }
    (places, asked)
}

/// Os valores de uma linha que traz no fim as respostas de [`doubts`].
fn sure<'a>(row: &'a Row, doubts: &'a [usize]) -> impl Iterator<Item = Result<Cell<'a>, Misfit>> {
    let count = row.len() - doubts.len();
    cells(row).take(count).enumerate().map(move |(at, cell)| {
        let answer = doubts.iter().position(|d| *d == at).and_then(|d| row.as_ref(count + d));
        match (answer, &cell) {
            (Some(Value::Int(0)), Ok(Cell::Bytes(text))) => {
                Err(Misfit::new(String::from_utf8_lossy(text), charset::NOT_LETTERS))
            }
            _ => cell,
        }
    })
}

async fn read(session: &mut Session, job: &Job, reading: Reading, tuning: Tuning) -> Result<()> {
    let Job { work, filter, out } = job;
    let what = format!("copiar {}", work.table.name);
    let columns: Vec<&Column> = work.table.columns.iter().collect();
    let (doubts, asked) = doubts(&columns);
    let sql = select_with(&work.table, &columns, &asked, filter, work.table.seekable(), None);
    let mut rows = RowSet::new(work.stream.clone(), work.table.columns.iter(), &work.keys, reading);
    let origin = format!("cópia de {}", work.table.name);
    let mut stream = Rows::open(session, &sql, &what).await?;
    while let Some(row) = stream.next().await? {
        rows.push(Op::Insert, sure(&row, &doubts));
        if (rows.len() >= tuning.rows || rows.bytes() >= tuning.bytes) && !send(&mut rows, work, &origin, out).await? {
            // Ninguém espera mais por esta faixa: a cópia inteira parou.
            return Ok(());
        }
    }
    if !rows.is_empty() {
        send(&mut rows, work, &origin, out).await?;
    }
    _ = out.send(Ok(None)).await;
    Ok(())
}

async fn send(rows: &mut RowSet, work: &Work, origin: &str, out: &mpsc::Sender<Result<Option<Piece>>>) -> Result<bool> {
    let bytes = rows.bytes() as u64;
    let rows = rows.finish(origin, None)?;
    // Se a última linha foi recusada, a chave anterior ainda vale: retomar dela só repete.
    let after = if work.table.seekable() { last_key(&work.table, &rows.batch) } else { None };
    Ok(out.send(Ok(Some(Piece { batch: rows.batch, rejects: rows.rejects, bytes, after }))).await.is_ok())
}

fn last_key(table: &Table, batch: &ChangeBatch) -> Option<Vec<String>> {
    let last = batch.len().checked_sub(1)?;
    table.key().iter().map(|k| key_text(batch.column(k)?, last)).collect()
}

/// As linhas de um comando, uma por vez e na forma binária, que não arredonda nada.
pub struct Rows<'a> {
    result: mysql_async::QueryResult<'a, 'static, mysql_async::BinaryProtocol>,
    what: &'a str,
}

impl<'a> Rows<'a> {
    pub async fn open(session: &'a mut Session, sql: &str, what: &'a str) -> Result<Self> {
        Ok(Self { result: within(SILENCE, what, session.conn.exec_iter(sql.to_owned(), ())).await?, what })
    }

    pub async fn next(&mut self) -> Result<Option<Row>> {
        let next = timeout(SILENCE, self.result.next()).await.map_err(|_| slow(SILENCE, self.what))?;
        next.map_err(|e| explain(&e, self.what))
    }

    /// Acrescenta a próxima linha a `rows`. `false` no fim.
    pub async fn fill(&mut self, rows: &mut RowSet) -> Result<bool> {
        let Some(row) = self.next().await? else { return Ok(false) };
        rows.push(Op::Insert, cells(&row));
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tables::tests::table;

    #[test]
    fn retomada_compara_a_chave_inteira_com_o_indice() {
        let t = table("Order `x`", &[("id", "bigint"), ("tag", "varchar(9)"), ("n", "int")], &["id", "tag"]);
        assert_eq!(
            beyond(&t, &["7".into(), "d'".into()], ">").expect("sql"),
            "t.`id` > 7 OR (t.`id` = 7 AND t.`tag` > _utf8mb4 X'6427')"
        );
        assert_eq!(
            beyond(&t, &["7".into(), "d".into()], "<=").expect("sql"),
            "t.`id` < 7 OR (t.`id` = 7 AND t.`tag` <= _utf8mb4 X'64')"
        );
        let columns: Vec<&Column> = t.columns[..1].iter().collect();
        assert_eq!(
            select(&t, &columns, "x", true, Some("3")),
            "SELECT t.`id` FROM `loja`.`Order ``x``` t FORCE INDEX (`PRIMARY`) WHERE x ORDER BY t.`id`, t.`tag` LIMIT 3"
        );
    }

    #[test]
    fn tabela_sem_chave_ou_com_chave_sem_ordem_e_uma_faixa_so() {
        let mut t = table("t", &[("id", "int")], &["id"]);
        t.bytes = 1 << 40;
        assert_eq!(ranges(&t), MAX_RANGES);
        t.bytes = 100;
        assert_eq!(ranges(&t), 1);
        let mut keyless = table("t", &[("id", "int")], &[]);
        keyless.bytes = 1 << 40;
        assert_eq!(ranges(&keyless), 1);
    }
}
