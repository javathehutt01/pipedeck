//! A cópia do que já existe: várias conexões leem faixas da tabela no mesmo snapshot, e as faixas saem em ordem.

use std::{sync::Arc, time::Duration};

use bytes::{Buf, Bytes};
use futures::StreamExt;
use pipedeck_core::{ChangeBatch, Error, Result, driver::SourceReject, driver::Tuning};
use tokio::{sync::mpsc, task::JoinSet, time::timeout};
use tokio_util::sync::CancellationToken;

use crate::{
    conn::{QUICK, Session, Settings, Side},
    names::{ident, literal},
    problem::{explain, slow, within},
    tables::{Table, files},
    types::{Kind, written},
    values::{RowSet, key_text},
};

/// O maior silêncio de uma leitura. O servidor pode ordenar uma faixa grande antes da primeira linha.
const SILENCE: Duration = Duration::from_secs(15 * 60);
/// O tamanho de uma faixa. Uma tabela enorme tem faixas maiores, para a lista não crescer sem fim.
const RANGE_BYTES: u64 = 16 << 20;
const MAX_RANGES: u64 = 2_048;
/// Lotes prontos que cada faixa guarda enquanto espera a vez.
const READY: usize = 2;
/// O começo de todo arquivo de `COPY` binário.
pub const SIGNATURE: &[u8; 11] = b"PGCOPY\n\xff\r\n\0";

/// Uma tabela para copiar.
#[derive(Clone)]
pub struct Work {
    pub stream: Arc<str>,
    pub table: Arc<Table>,
    /// As colunas que entram, na ordem.
    pub columns: Arc<[crate::types::Column]>,
    /// As colunas que toda linha tem.
    pub keys: Arc<[String]>,
    /// Continua depois desta chave.
    pub after: Option<Vec<String>>,
    /// Até `after`, relê as linhas que atendem a esta condição: elas mudaram depois da primeira passada.
    pub again: Option<String>,
    /// Os arquivos da tabela antes do snapshot.
    pub files: String,
}

pub struct Piece {
    pub batch: ChangeBatch,
    pub rejects: Vec<SourceReject>,
    pub bytes: u64,
    /// A última chave deste pedaço. Vazio quando a tabela não tem chave.
    pub after: Option<Vec<String>>,
}

/// Uma faixa, na ordem em que ela precisa sair.
pub struct Stretch {
    pub stream: Arc<str>,
    /// `None` marca o fim da faixa. Um canal que fecha sem ele é uma leitura que parou no meio.
    pub pieces: mpsc::Receiver<Result<Option<Piece>>>,
    /// Relê o que já passou. A chave destas linhas não diz até onde a cópia chegou.
    pub again: bool,
    /// A última faixa da tabela.
    pub last: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct Range {
    /// A condição do `WHERE`. Vazio: a tabela inteira.
    filter: String,
    again: bool,
}

struct Job {
    work: Work,
    range: Range,
    out: mpsc::Sender<Result<Option<Piece>>>,
}

pub struct Copy {
    pub stretches: mpsc::Receiver<Result<Stretch>>,
    /// Termina quando todas as conexões já entraram no snapshot, e quem o criou pode soltar.
    pub joined: tokio::sync::oneshot::Receiver<()>,
    // Ao sair de uso, para todas as leituras.
    _tasks: JoinSet<()>,
}

/// Começa a copiar. `snapshot` precisa ficar aberto até `joined` responder.
pub fn start(
    settings: Settings,
    snapshot: String,
    work: Vec<Work>,
    tuning: Tuning,
    readers: usize,
    cancel: CancellationToken,
) -> Copy {
    let (out, stretches) = mpsc::channel(readers * 2);
    let (joined_tx, joined) = tokio::sync::oneshot::channel();
    let mut tasks = JoinSet::new();
    tasks.spawn(async move {
        let run = lead(settings, snapshot, work, tuning, readers, joined_tx, &out);
        let done = tokio::select! {
            done = run => done,
            () = cancel.cancelled() => Ok(()),
        };
        if let Err(e) = done {
            _ = out.send(Err(e)).await;
        }
    });
    Copy { stretches, joined, _tasks: tasks }
}

/// Divide as tabelas em faixas e entrega cada uma a uma conexão livre.
async fn lead(
    settings: Settings,
    snapshot: String,
    work: Vec<Work>,
    tuning: Tuning,
    readers: usize,
    joined: tokio::sync::oneshot::Sender<()>,
    out: &mpsc::Sender<Result<Stretch>>,
) -> Result<()> {
    let (idle_tx, mut idle) = mpsc::channel::<mpsc::Sender<Job>>(readers);
    let planner = open(&settings, &snapshot).await?;
    let sessions = (0..readers).map(|_| open(&settings, &snapshot));
    let sessions = futures::future::try_join_all(sessions).await?;
    // Quem criou o snapshot pode ter saído antes. Isso não importa mais para quem já entrou nele.
    _ = joined.send(());
    let mut tasks = JoinSet::new();
    for session in sessions {
        let idle = idle_tx.clone();
        tasks.spawn(async move {
            loop {
                let (hand, mut jobs) = mpsc::channel::<Job>(1);
                if idle.send(hand).await.is_err() {
                    break;
                }
                let Some(job) = jobs.recv().await else { break };
                if let Err(e) = read(&session, &job, tuning).await {
                    _ = job.out.send(Err(e)).await;
                    return;
                }
            }
            session.close().await;
        });
    }
    drop(idle_tx);
    for work in work {
        let ranges = split(&planner, &work).await?;
        let count = ranges.len();
        for (at, range) in ranges.into_iter().enumerate() {
            let (pieces_tx, pieces) = mpsc::channel(READY);
            let stretch = Stretch { stream: work.stream.clone(), pieces, again: range.again, last: at + 1 == count };
            if out.send(Ok(stretch)).await.is_err() {
                return Ok(());
            }
            let job = Job { work: work.clone(), range, out: pieces_tx };
            // Sem conexão livre, todas falharam, e o erro delas já está a caminho por uma das faixas.
            let Some(hand) = idle.recv().await else { return Ok(()) };
            _ = hand.send(job).await;
        }
    }
    drop(idle);
    while tasks.join_next().await.is_some() {}
    planner.close().await;
    Ok(())
}

pub async fn open(settings: &Settings, snapshot: &str) -> Result<Session> {
    let session = settings.connect(Side::Source).await?;
    let sql =
        format!("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET TRANSACTION SNAPSHOT {}", literal(snapshot));
    session.run("entrar no snapshot da cópia", &sql).await?;
    Ok(session)
}

/// Os cortes de uma tabela. Com chave, eles saem de uma amostra das páginas; sem chave, da posição no disco.
async fn split(session: &Session, work: &Work) -> Result<Vec<Range>> {
    let table = &work.table;
    let count = (table.bytes / RANGE_BYTES).clamp(1, MAX_RANGES);
    if table.key().is_empty() {
        return Ok(blocks(table.pages, table.pages.div_ceil(count).max(1)));
    }
    let Some(after) = &work.after else { return cut(session, work, count, "", "").await };
    let mut ranges = Vec::new();
    if let Some(changed) = &work.again {
        let passed = cut(session, work, count, "", &beyond(work, after, "<=")).await?;
        ranges.extend(passed.into_iter().map(|r| Range { filter: both(&r.filter, changed), again: true }));
    }
    ranges.extend(cut(session, work, count, &beyond(work, after, ">"), "").await?);
    Ok(ranges)
}

/// Corta em faixas parecidas as linhas entre duas condições.
async fn cut(session: &Session, work: &Work, count: u64, low: &str, high: &str) -> Result<Vec<Range>> {
    const WHAT: &str = "dividir a tabela em faixas";
    let table = &work.table;
    let key = table.key();
    let whole = both(low, high);
    if count == 1 || table.pages == 0 {
        return Ok(vec![Range { filter: whole, again: false }]);
    }
    // Três páginas por faixa bastam para cortes parecidos, e a leitura continua curta em uma tabela enorme.
    let percent = (count as f64 * 300.0 / table.pages as f64).min(100.0);
    let names: Vec<String> = key.iter().map(|k| ident(k)).collect();
    let texts: Vec<String> = names.iter().map(|k| written(&format!("s.{k}"))).collect();
    let order: Vec<String> = names.iter().map(|k| format!("s.{k}")).collect();
    let filter = if whole.is_empty() { String::new() } else { format!("WHERE {whole}") };
    let sql = format!(
        "SELECT {} FROM (SELECT t.* FROM {} t TABLESAMPLE SYSTEM ({percent}) {filter}) s ORDER BY {}",
        texts.join(", "),
        table.name.sql(),
        order.join(", ")
    );
    session.run(WHAT, "SAVEPOINT split").await?;
    let sample = within(SILENCE, WHAT, session.client.query(&sql, &[])).await?;
    session.run(WHAT, "ROLLBACK TO SAVEPOINT split").await?;
    let step = (sample.len() / usize::try_from(count).unwrap_or(usize::MAX)).max(1);
    let mut cuts: Vec<Vec<String>> = Vec::new();
    for row in sample.iter().skip(step).step_by(step) {
        let cut: Vec<String> =
            (0..key.len()).map(|at| row.try_get(at)).collect::<Result<_, _>>().map_err(|e| explain(&e, WHAT))?;
        if cuts.last() != Some(&cut) {
            cuts.push(cut);
        }
    }
    let mut ranges = Vec::with_capacity(cuts.len() + 1);
    let mut low = low.to_owned();
    for cut in &cuts {
        ranges.push(Range { filter: both(&low, &beyond(work, cut, "<=")), again: false });
        low = beyond(work, cut, ">");
    }
    ranges.push(Range { filter: both(&low, high), again: false });
    Ok(ranges)
}

fn both(a: &str, b: &str) -> String {
    match (a, b) {
        ("", one) | (one, "") => one.to_owned(),
        _ => format!("{a} AND {b}"),
    }
}

/// `(t.a, t.b) > ('1'::integer, 'x'::text)`. A comparação usa o índice da chave.
fn beyond(work: &Work, values: &[String], operator: &str) -> String {
    let key = work.table.key();
    let names: Vec<String> = key.iter().map(|k| format!("t.{}", ident(k))).collect();
    let values: Vec<String> = key
        .iter()
        .zip(values)
        .map(|(k, v)| match work.table.column(k) {
            Some(column) => format!("{}::{}", literal(v), column.native),
            None => literal(v),
        })
        .collect();
    format!("({}) {operator} ({})", names.join(", "), values.join(", "))
}

fn blocks(pages: u64, step: u64) -> Vec<Range> {
    let mut starts = (0..pages.max(1)).step_by(usize::try_from(step).unwrap_or(usize::MAX)).peekable();
    let mut ranges = Vec::new();
    while let Some(low) = starts.next() {
        // A última faixa não tem fim: o arquivo pode ter crescido depois da conta.
        let filter = match (low, starts.peek()) {
            (0, None) => String::new(),
            (_, None) => format!("t.ctid >= '({low},0)'::tid"),
            (_, Some(high)) => format!("t.ctid >= '({low},0)'::tid AND t.ctid < '({high},0)'::tid"),
        };
        ranges.push(Range { filter, again: false });
    }
    ranges
}

/// O comando que lê uma parte de uma tabela.
pub fn select(
    table: &Table,
    columns: &[crate::types::Column],
    filter: &str,
    order: &[String],
    limit: Option<usize>,
) -> String {
    let columns: Vec<String> = columns.iter().map(|c| c.select("t")).collect();
    let mut sql = format!("SELECT {} FROM ", columns.join(", "));
    // Uma tabela com herança antiga lista as filhas à parte. As partições só aparecem pela raiz.
    if !table.partitioned {
        sql.push_str("ONLY ");
    }
    sql.push_str(&table.name.sql());
    sql.push_str(" t");
    if !filter.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(filter);
    }
    if !order.is_empty() {
        // Com o prefixo, a ordem é a da coluna, e não a do texto que sai com o mesmo nome.
        let order: Vec<String> = order.iter().map(|k| format!("t.{}", ident(k))).collect();
        sql.push_str(" ORDER BY ");
        sql.push_str(&order.join(", "));
    }
    if let Some(limit) = limit {
        sql.push_str(&format!(" LIMIT {limit}"));
    }
    sql
}

async fn read(session: &Session, job: &Job, tuning: Tuning) -> Result<()> {
    let Job { work, range, out } = job;
    let what = format!("copiar {}", work.table.name);
    // Com muitas faixas, uma leitura da tabela inteira por faixa seria um desastre. O índice da chave evita isso.
    let scan = if range.filter.is_empty() || work.table.key().is_empty() { "on" } else { "off" };
    // A trava só dura uma faixa: segurá-la até o fim da cópia pararia as migrações da pessoa.
    let begin = format!(
        "SAVEPOINT stretch; SET LOCAL enable_seqscan = {scan}; LOCK TABLE {}{} IN ACCESS SHARE MODE",
        if work.table.partitioned { "" } else { "ONLY " },
        work.table.name.sql()
    );
    within(Duration::from_secs(90), &what, session.client.batch_execute(&begin)).await?;
    if files(session, &[&work.table]).await? != [work.files.as_str()] {
        return Err(Error::unavailable(format!("A tabela {} foi reescrita durante a cópia.", work.table.name))
            .with_fix("O Pipedeck copia de novo o que falta. Evite TRUNCATE e ALTER TABLE durante a cópia."));
    }
    let sql = select(&work.table, &work.columns, &range.filter, work.table.key(), None);
    let mut rows = RowSet::new(work.stream.clone(), work.columns.iter(), &work.keys);
    let origin = format!("cópia de {}", work.table.name);
    let mut stream = Rows::open(session, &sql, &what).await?;
    while let Some(tuple) = stream.next().await? {
        rows.push_tuple(&tuple)?;
        if (rows.len() >= tuning.rows || rows.bytes() >= tuning.bytes) && !send(&mut rows, work, &origin, out).await? {
            // Ninguém espera mais por esta faixa: a cópia inteira parou.
            return Ok(());
        }
    }
    if !rows.is_empty() {
        send(&mut rows, work, &origin, out).await?;
    }
    within(QUICK, &what, session.client.batch_execute("ROLLBACK TO SAVEPOINT stretch; RELEASE SAVEPOINT stretch"))
        .await?;
    _ = out.send(Ok(None)).await;
    Ok(())
}

async fn send(rows: &mut RowSet, work: &Work, origin: &str, out: &mpsc::Sender<Result<Option<Piece>>>) -> Result<bool> {
    let bytes = rows.bytes() as u64;
    let rows = rows.finish(origin, None, Arc::from([]))?;
    // Se a última linha foi recusada, a chave anterior ainda vale: retomar dela só repete.
    let after = rows.batch.len().checked_sub(1).and_then(|last| {
        let key = work.table.key();
        // Uma lista está em JSON, que o Postgres não lê de volta. Sem a chave, a tabela recomeça.
        if key.iter().any(|k| work.table.column(k).is_some_and(|c| matches!(c.kind, Kind::Array { .. }))) {
            return None;
        }
        let key: Option<Vec<String>> = key.iter().map(|k| key_text(rows.batch.column(k)?, last)).collect();
        key.filter(|k| !k.is_empty())
    });
    Ok(out.send(Ok(Some(Piece { batch: rows.batch, rejects: rows.rejects, bytes, after }))).await.is_ok())
}

/// As linhas de um comando, em binário e uma por vez.
pub struct Rows<'a> {
    stream: std::pin::Pin<Box<tokio_postgres::CopyOutStream>>,
    what: &'a str,
    started: bool,
}

impl<'a> Rows<'a> {
    pub async fn open(session: &Session, sql: &str, what: &'a str) -> Result<Self> {
        let sql = format!("COPY ({sql}) TO STDOUT (FORMAT binary)");
        let stream = within(SILENCE, what, session.client.copy_out(&sql)).await?;
        Ok(Self { stream: Box::pin(stream), what, started: false })
    }

    /// A próxima linha, sem o cabeçalho do arquivo. `None` no fim.
    pub async fn next(&mut self) -> Result<Option<Bytes>> {
        loop {
            let next = timeout(SILENCE, self.stream.next()).await.map_err(|_| slow(SILENCE, self.what))?;
            let Some(mut chunk) = next.transpose().map_err(|e| explain(&e, self.what))? else { return Ok(None) };
            if !std::mem::replace(&mut self.started, true) {
                let odd = || Error::internal("o começo da cópia não está na forma esperada");
                if !chunk.starts_with(SIGNATURE) || chunk.len() < 19 {
                    return Err(odd());
                }
                chunk.advance(15);
                let extra = usize::try_from(chunk.get_u32()).map_err(|_| odd())?;
                if chunk.len() < extra {
                    return Err(odd());
                }
                chunk.advance(extra);
            }
            // O servidor manda uma linha por mensagem, e `-1` no fim.
            if !chunk.is_empty() && chunk.as_ref() != [0xff, 0xff] {
                return Ok(Some(chunk));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{names::TableName, tables::Identity, types::Column};

    #[test]
    fn faixas_por_pagina_cobrem_a_tabela_toda() {
        assert_eq!(blocks(0, 1), vec![Range::default()]);
        assert_eq!(blocks(10, 10), vec![Range::default()]);
        let filters: Vec<String> = blocks(5, 2).into_iter().map(|r| r.filter).collect();
        assert_eq!(
            filters,
            [
                "t.ctid >= '(0,0)'::tid AND t.ctid < '(2,0)'::tid",
                "t.ctid >= '(2,0)'::tid AND t.ctid < '(4,0)'::tid",
                "t.ctid >= '(4,0)'::tid"
            ]
        );
    }

    fn orders() -> Arc<Table> {
        let column = |name: &str, kind: Kind, native: &str| Column {
            name: name.into(),
            kind,
            native: native.into(),
            nullable: false,
            generated: false,
        };
        Arc::new(Table {
            name: TableName { schema: "loja".into(), name: "Order \"Items\"".into() },
            oid: 1,
            partitioned: false,
            columns: vec![
                column("id", Kind::Int8, "bigint"),
                column("tag", Kind::Text, "text"),
                column("ip", Kind::Other, "inet"),
            ],
            primary_key: vec!["id".into(), "tag".into()],
            identity: Identity::Default,
            index_key: vec![],
            snag: None,
            rows: None,
            bytes: 0,
            pages: 0,
            readable: true,
            owned: true,
            filtered: false,
        })
    }

    #[test]
    fn leitura_segue_a_ordem_da_chave_e_usa_a_forma_da_replicacao() {
        let table = orders();
        assert_eq!(
            select(&table, &table.columns, "", table.key(), Some(3)),
            "SELECT t.\"id\", t.\"tag\", CASE WHEN num_nulls(t.\"ip\") = 0 THEN format('%s', t.\"ip\") END \
             FROM ONLY \"loja\".\"Order \"\"Items\"\"\" t ORDER BY t.\"id\", t.\"tag\" LIMIT 3"
        );
    }

    #[test]
    fn retomada_compara_a_chave_inteira_com_aspas_seguras() {
        let work = Work {
            stream: "s".into(),
            table: orders(),
            columns: [].into(),
            keys: [].into(),
            after: None,
            again: None,
            files: String::new(),
        };
        assert_eq!(
            beyond(&work, &["7".into(), "d'água".into()], ">"),
            "(t.\"id\", t.\"tag\") > ('7'::bigint, 'd''água'::text)"
        );
    }
}
