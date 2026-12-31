//! As partições que entram e saem de uma tabela. O log não conta nada disso: ele traz as linhas gravadas em uma partição
//! enquanto ela faz parte da tabela, e só.

use std::{
    collections::{BTreeMap, HashSet},
    sync::Arc,
};

use pipedeck_core::{Error, Result};

use crate::{
    ages::{Horizon, distance, distance_from, span},
    conn::Session,
    names::ident,
    notice::{self, Sink},
    position::{Part, Parts},
    problem::explain,
    tables::Table,
};

const WHAT: &str = "conferir as partições";

/// Uma partição que guarda linhas.
#[derive(Debug, Clone)]
struct Leaf {
    part: Part,
    /// A tabela para ler as linhas dela, com a condição. Quem lê a raiz nem sempre pode ler a partição direto.
    rows: String,
    /// Quando ela entrou, se foi depois do ponto conferido: as transações desde ele, e o comando dentro da transação.
    joined: Option<(u64, i64)>,
}

/// As partições de agora, com o snapshot em que elas foram vistas.
async fn leaves(session: &Session, table: &Table, since: Option<u64>) -> Result<(Horizon, BTreeMap<u32, Leaf>)> {
    // Uma tabela pode entrar já com partições dentro. Vale a entrada mais nova no caminho até a raiz. Uma partição com
    // `DETACH CONCURRENTLY` pela metade já saiu.
    let sql = format!(
        "WITH RECURSIVE s AS MATERIALIZED ( \
           SELECT low, high, COALESCE($2::int8, high) AS since FROM (SELECT txid_snapshot_xmin(n) AS low, \
             txid_snapshot_xmax(n) AS high FROM txid_current_snapshot() n) n), \
         m(oid, joined, link) AS ( \
           SELECT $1::oid, ARRAY[-1, 0]::int8[], '' \
           UNION ALL \
           SELECT i.inhrelid, GREATEST(m.joined, CASE WHEN d.at < s.high - s.since THEN ARRAY[d.at, i.cmin::text::int8] END), \
             concat_ws('/', NULLIF(m.link, ''), i.xmin::text) \
           FROM m JOIN pg_inherits i ON i.inhparent = m.oid CROSS JOIN s \
           CROSS JOIN LATERAL (SELECT {} AS at) d \
           WHERE to_jsonb(i)->>'inhdetachpending' IS DISTINCT FROM 'true') \
         SELECT s.low, s.high, l.oid, n.nspname::text, l.relname::text, pg_relation_filenode(l.oid), \
           COALESCE(pg_relation_size(l.oid), 0) = 0, m.joined[1], m.joined[2], \
           has_schema_privilege(n.oid, 'USAGE') AND has_table_privilege(l.oid, 'SELECT'), \
           pg_get_partition_constraintdef(l.oid), m.link \
         FROM s LEFT JOIN (m JOIN pg_class l ON l.oid = m.oid AND l.relkind = 'r' \
           JOIN pg_namespace n ON n.oid = l.relnamespace) ON true",
        distance_from("i.xmin", "s.since % 4294967296")
    );
    let since = since.map(|s| i64::try_from(s).unwrap_or(i64::MAX));
    let rows = session.rows(WHAT, &sql, &[&table.oid, &since]).await?;
    let root = table.name.sql();
    let mut now = Horizon { low: 0, high: 0 };
    let mut found = BTreeMap::new();
    let mut read = || -> Result<(), tokio_postgres::Error> {
        for row in &rows {
            now = Horizon {
                low: row.try_get::<_, i64>(0)?.unsigned_abs(),
                high: row.try_get::<_, i64>(1)?.unsigned_abs(),
            };
            let Some(oid) = row.try_get::<_, Option<u32>>(2)? else { continue };
            let (schema, name): (String, String) = (row.try_get(3)?, row.try_get(4)?);
            let rows = if row.try_get(9)? {
                format!("ONLY {}.{} t WHERE true", ident(&schema), ident(&name))
            } else {
                let bound: Option<String> = row.try_get(10)?;
                format!("{root} t WHERE t.tableoid = {oid} AND ({})", bound.as_deref().unwrap_or("true"))
            };
            let leaf = Leaf {
                part: Part {
                    name: format!("{schema}.{name}"),
                    node: row.try_get::<_, Option<u32>>(5)?.unwrap_or(0),
                    empty: row.try_get(6)?,
                    link: row.try_get(11)?,
                },
                rows,
                joined: u64::try_from(row.try_get::<_, i64>(7)?).ok().zip(row.try_get(8)?),
            };
            found.insert(oid, leaf);
        }
        Ok(())
    };
    read().map_err(|e| explain(&e, WHAT))?;
    Ok((now, found))
}

/// As partições de agora, para a próxima conferência ter com o que comparar.
pub async fn parts(session: &Session, table: &Table) -> Result<Parts> {
    Parts::pack(&leaves(session, table, None).await?.1.into_iter().map(|(oid, leaf)| (oid, leaf.part)).collect())
}

/// Informa se alguma partição entrou depois de `since`.
pub async fn joined(session: &Session, table: &Table, since: u64) -> Result<bool> {
    let (_, leaves) = leaves(session, table, Some(since)).await?;
    Ok(leaves.values().any(|l| l.joined.is_some()))
}

/// Uma tabela particionada que o contínuo vigia.
pub struct Watched {
    pub stream: Arc<str>,
    pub table: Arc<Table>,
    /// Toda entrada de partição antes desta transação já foi conferida.
    pub since: Option<u64>,
    /// A pessoa quis o que já existe, então uma partição que chega cheia também conta.
    pub copies: bool,
    pub known: Option<BTreeMap<u32, Part>>,
    /// As partições conferidas, com a transação da entrada, enquanto uma transação antiga não deixa `since` andar.
    cleared: HashSet<(u32, u64)>,
}

impl Watched {
    pub fn new(
        stream: Arc<str>,
        table: Arc<Table>,
        since: Option<u64>,
        known: Option<BTreeMap<u32, Part>>,
        copies: bool,
    ) -> Self {
        Self { stream, table, since, copies, known, cleared: HashSet::new() }
    }

    /// Confere o que mudou desde a última vez. Devolve por que a leitura não pode seguir. Um aviso que não ficou gravado é
    /// um erro, e a próxima volta o descobre de novo.
    pub async fn look(&mut self, session: &Session, sink: &Sink) -> Result<Option<Error>> {
        let (now, mut leaves) = leaves(session, &self.table, self.since).await?;
        let table = &self.table.name;
        // Uma conta que não vale mais recomeça daqui. Só um servidor que voltou no tempo chega a isto.
        let since = self.since.filter(|s| span(*s, now).is_some());
        let mut sure = true;
        for (oid, leaf) in &leaves {
            let (Some(since), Some((at, command))) = (since, leaf.joined) else { continue };
            if self.cleared.contains(&(*oid, since + at)) {
                continue;
            }
            // Uma linha gravada depois da entrada veio pelo log. Uma linha de antes também veio, se mudou depois.
            let age = distance("t.xmin", since);
            let older = format!(
                "NOT ({age} < txid_snapshot_xmax(txid_current_snapshot()) - {since} \
                 AND ARRAY[{age}, t.cmin::text::int8] >= ARRAY[{at}, {command}]::int8[])"
            );
            match any(session, leaf, &older).await? {
                Some(true) if self.copies => {
                    return Ok(Some(
                        Error::position_lost(format!(
                            "A partição {} entrou em {table} com linhas (ATTACH PARTITION), e o log não traz essas linhas.",
                            leaf.part.name
                        ))
                        .with_fix("Refaça a carga para copiar tudo de novo. Para não repetir, junte a partição vazia e grave as linhas depois."),
                    ));
                }
                Some(_) => _ = self.cleared.insert((*oid, since + at)),
                None => sure = false,
            }
        }
        if let Some(known) = &self.known {
            let (mut left, mut emptied) = (notice::Parts::new(), notice::Parts::new());
            let mut unsure = Vec::new();
            for (oid, old) in known {
                // Quem saiu e voltou no meio tempo também conta: o log não trouxe o que mudou nela fora da tabela.
                let Some(new) = leaves.get(oid).filter(|l| l.part.link == old.link) else {
                    left.push((old.name.clone(), format!("{oid}/{}", old.link)));
                    tracing::warn!(
                        table = %table, partition = %old.name,
                        "uma partição saiu da tabela (DETACH ou DROP), e as linhas dela continuam no destino"
                    );
                    continue;
                };
                if new.part.node == old.node || old.empty {
                    continue;
                }
                let Some(truncated) = truncated(session, &self.table, *oid, new).await? else {
                    unsure.push((*oid, old.clone()));
                    continue;
                };
                if truncated {
                    emptied.push((new.part.name.clone(), format!("{oid}/{}", new.part.node)));
                    tracing::warn!(
                        table = %table, partition = %new.part.name,
                        "alguém esvaziou uma partição com TRUNCATE, e as linhas antigas dela continuam no destino"
                    );
                }
            }
            if !left.is_empty() {
                notice::tell(sink, notice::left(table, self.table.oid, &left, self.copies)).await?;
            }
            if !emptied.is_empty() {
                notice::tell(sink, notice::emptied(table, self.table.oid, &emptied, self.copies)).await?;
            }
            // O que não deu para conferir fica como era, e a próxima volta compara de novo.
            for (oid, old) in unsure {
                leaves.entry(oid).and_modify(|l| l.part = old);
            }
        }
        self.known = Some(leaves.into_iter().map(|(oid, leaf)| (oid, leaf.part)).collect());
        if sure {
            // Uma transação antiga puxa o ponto para trás, e o que já foi conferido continua conferido.
            let checked = since.map_or(now.low, |s| s.max(now.low));
            self.since = Some(checked);
            self.cleared.retain(|(_, at)| *at >= checked);
        }
        Ok(None)
    }
}

/// Um `VACUUM FULL` ou um `CLUSTER` também troca os arquivos, e guarda a idade das linhas. Um `ALTER TABLE` que reescreve
/// tudo não guarda, mas mexe nas colunas da raiz na mesma transação. `None`: a resposta fica para a próxima vez.
async fn truncated(session: &Session, table: &Table, oid: u32, leaf: &Leaf) -> Result<Option<bool>> {
    let sql = "SELECT xmin::text::int8, EXISTS (SELECT 1 FROM pg_attribute a WHERE a.attrelid = $2 AND a.xmin = c.xmin) \
               FROM pg_class c WHERE c.oid = $1";
    let rows = session.rows(WHAT, sql, &[&oid, &table.oid]).await?;
    let Some(row) = rows.first() else { return Ok(None) };
    let read = || -> Result<(i64, bool), tokio_postgres::Error> { Ok((row.try_get(0)?, row.try_get(1)?)) };
    let (changed, altered) = read().map_err(|e| explain(&e, WHAT))?;
    if altered {
        return Ok(Some(false));
    }
    let age = distance("t.xmin", changed.unsigned_abs());
    // Metade da volta para trás é o passado, como o Postgres conta.
    Ok(any(session, leaf, &format!("{age} >= 2147483648")).await?.map(|found| !found))
}

/// Informa se a partição tem uma linha assim. `None`: ela está travada, e a resposta fica para a próxima vez.
async fn any(session: &Session, leaf: &Leaf, filter: &str) -> Result<Option<bool>> {
    // As linhas mais velhas ficam no começo do arquivo, e a leitura em ordem as acha logo. Meio minuto sem achar nenhuma
    // quer dizer que não há: uma tabela que entra cheia tem linhas velhas desde a primeira página.
    session
        .run(
            WHAT,
            "BEGIN READ ONLY; SET LOCAL lock_timeout = '5s'; SET LOCAL statement_timeout = '30s'; \
             SET LOCAL synchronize_seqscans = off; SET LOCAL max_parallel_workers_per_gather = 0; \
             SET LOCAL enable_seqscan = on; SET LOCAL enable_indexscan = off; SET LOCAL enable_indexonlyscan = off; \
             SET LOCAL enable_bitmapscan = off",
        )
        .await?;
    let sql = format!("SELECT EXISTS (SELECT 1 FROM {} AND {filter})", leaf.rows);
    let found = session.client.query_one(&sql, &[]).await;
    session.run(WHAT, "ROLLBACK").await?;
    match found {
        Ok(row) => row.try_get(0).map(Some).map_err(|e| explain(&e, WHAT)),
        Err(e) => match e.code().map(tokio_postgres::error::SqlState::code) {
            Some("57014") => {
                tracing::warn!(partition = %leaf.part.name, "a conferência desta partição passou de 30 s sem achar linhas antigas; conte as linhas dos dois lados com Verificar");
                Ok(Some(false))
            }
            // Travada, ou apagada entre as duas consultas.
            Some("55P03" | "42P01") => Ok(None),
            _ => Err(explain(&e, WHAT)),
        },
    }
}
