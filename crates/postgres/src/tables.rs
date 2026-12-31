//! O que o catálogo do Postgres diz das tabelas.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

use pipedeck_core::{
    Error, Result,
    change::RESERVED_PREFIX,
    json::columns as column_info,
    model::{ColumnInfo, ObjectInfo},
};
use tokio_postgres::Row;

use crate::{
    conn::Session,
    names::TableName,
    problem::explain,
    types::{Column, TypeCache},
};

const WHAT: &str = "ler o catálogo";
/// O limite do contrato de `discover`.
const MAX_OBJECTS: i64 = 5_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Identity {
    /// A replicação manda a chave primária.
    Default,
    /// Ela manda a linha inteira.
    Full,
    /// Ela manda as colunas de um índice.
    Index,
    /// Ela não manda nada.
    Nothing,
}

/// Por que o Postgres não usa a identidade que a tabela parece ter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Snag {
    /// Uma chave primária adiável não identifica uma linha.
    Deferrable,
    /// Cada partição tem a própria identidade, e a da raiz não passa para elas. Só a chave primária passa.
    Partitions,
    /// Esta partição usa outra identidade.
    Partition(String),
}

#[derive(Debug, Clone)]
pub struct Table {
    pub name: TableName,
    pub oid: u32,
    pub partitioned: bool,
    pub columns: Vec<Column>,
    pub primary_key: Vec<String>,
    pub identity: Identity,
    pub index_key: Vec<String>,
    pub snag: Option<Snag>,
    pub rows: Option<u64>,
    pub bytes: u64,
    /// Páginas da maior partição, ou da tabela.
    pub pages: u64,
    pub readable: bool,
    pub owned: bool,
    /// Uma política esconde linhas deste usuário.
    pub filtered: bool,
}

impl Table {
    /// As colunas que identificam uma linha, na ordem. Vazio: a tabela não tem chave.
    pub fn key(&self) -> &[String] {
        if self.primary_key.is_empty() { &self.index_key } else { &self.primary_key }
    }

    /// Informa se uma exclusão chega com estas colunas.
    pub fn identifies(&self, keys: &[String]) -> bool {
        let sent = match self.identity {
            Identity::Full => return true,
            Identity::Default => &self.primary_key,
            Identity::Index => &self.index_key,
            Identity::Nothing => return false,
        };
        !sent.is_empty() && keys.iter().all(|k| sent.contains(k))
    }

    /// Por que a tabela não serve para o contínuo, e como resolver. Publicar uma tabela sem identidade faria o
    /// Postgres recusar todo `UPDATE` e `DELETE` nela, e isso derrubaria o sistema da pessoa.
    pub fn continuous_problem(&self) -> Option<(String, String)> {
        if self.identifies(self.key()) {
            return None;
        }
        let table = self.name.sql();
        match &self.snag {
            Some(Snag::Deferrable) if self.partitioned => {
                let fix = "Crie a chave primária de novo, sem DEFERRABLE.".to_owned();
                return Some((
                    format!("A chave primária de {} é adiável, e a replicação não usa ela.", self.name),
                    fix,
                ));
            }
            Some(Snag::Deferrable) => {
                let fix = format!("Execute:\nALTER TABLE {table} REPLICA IDENTITY FULL;");
                return Some((
                    format!("A chave primária de {} é adiável, e a replicação não usa ela.", self.name),
                    fix,
                ));
            }
            Some(Snag::Partitions) => {
                let fix = "Crie uma chave primária na tabela raiz. REPLICA IDENTITY FULL não passa para as partições, e \
                           o Postgres recusaria todo UPDATE nelas.";
                return Some((format!("{} é particionada e não tem chave primária.", self.name), fix.to_owned()));
            }
            Some(Snag::Partition(leaf)) => {
                let fix = format!("Execute:\nALTER TABLE {leaf} REPLICA IDENTITY DEFAULT;");
                return Some((format!("A partição {leaf} de {} não usa a chave primária.", self.name), fix));
            }
            None => {}
        }
        let fix = if self.primary_key.is_empty() {
            format!("Crie uma chave primária, ou execute:\nALTER TABLE {table} REPLICA IDENTITY FULL;")
        } else {
            format!("Execute:\nALTER TABLE {table} REPLICA IDENTITY DEFAULT;")
        };
        Some((format!("{} não tem como identificar uma linha alterada ou excluída.", self.name), fix))
    }

    pub fn column(&self, name: &str) -> Option<&Column> {
        self.columns.iter().find(|c| c.name == name)
    }

    pub fn info(&self) -> ObjectInfo {
        let columns = self
            .columns
            .iter()
            .map(|c| ColumnInfo { nullable: c.nullable, native: c.native.clone(), ..label(c) })
            .collect();
        let note = if !self.readable {
            Some("O usuário do conector não pode ler esta tabela.".to_owned())
        } else if self.filtered {
            Some("Uma política de segurança esconde linhas deste usuário.".to_owned())
        } else if self.key().is_empty() {
            Some("Sem chave primária. O destino só acrescenta linhas, a menos que você escolha uma chave.".to_owned())
        } else if self.columns.iter().any(|c| c.generated) {
            Some("O contínuo não copia as colunas calculadas pelo banco.".to_owned())
        } else {
            None
        };
        ObjectInfo {
            name: self.name.to_string(),
            columns,
            keys: self.key().to_vec(),
            rows: self.rows,
            bytes: Some(self.bytes),
            note,
        }
    }
}

fn label(column: &Column) -> ColumnInfo {
    let schema = Arc::new(arrow::datatypes::Schema::new(vec![column.field(false)]));
    column_info(&schema).remove(0)
}

/// As colunas da chave de um índice, na ordem. Um índice com expressão dá uma lista vazia.
fn index_columns(filter: &str) -> String {
    format!(
        "COALESCE((SELECT array_agg(a.attname::text ORDER BY k.at) FROM pg_index i \
         CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY k(number, at) \
         JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.number \
         WHERE i.indrelid = c.oid AND {filter} AND k.at <= i.indnkeyatts), '{{}}')"
    )
}

fn query(filter: &str) -> String {
    let (primary, identity) = (index_columns("i.indisprimary"), index_columns("i.indisreplident"));
    format!(
        "SELECT c.oid, n.nspname::text, c.relname::text, c.relkind = 'p', c.relreplident::text, {primary}, {identity}, \
         s.rows::float8, COALESCE(s.bytes, 0)::int8, COALESCE(s.pages, 0)::int8, \
         has_schema_privilege(n.oid, 'USAGE') AND has_table_privilege(c.oid, 'SELECT'), \
         pg_has_role(c.relowner, 'USAGE'), row_security_active(c.oid), \
         COALESCE((SELECT NOT i.indimmediate FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary), false), \
         (SELECT format('%I.%I', ln.nspname, l.relname) \
            FROM pg_partition_tree(CASE WHEN c.relkind = 'p' THEN c.oid END) t JOIN pg_class l ON l.oid = t.relid \
            JOIN pg_namespace ln ON ln.oid = l.relnamespace \
            WHERE t.isleaf AND l.relkind = 'r' AND l.relreplident::text NOT IN ('d', 'f') ORDER BY 1 LIMIT 1) \
         FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
         CROSS JOIN LATERAL ( \
           SELECT CASE WHEN bool_or(p.reltuples < 0) THEN NULL ELSE sum(p.reltuples) END AS rows, \
             sum(pg_table_size(p.oid)) AS bytes, max(pg_relation_size(p.oid)) / current_setting('block_size')::int8 AS pages \
           FROM pg_class p WHERE p.relkind = 'r' AND p.oid IN ( \
             SELECT c.oid UNION ALL SELECT t.relid FROM pg_partition_tree(CASE WHEN c.relkind = 'p' THEN c.oid END) t) \
         ) s \
         WHERE c.relkind IN ('r', 'p') AND {filter} ORDER BY n.nspname, c.relname"
    )
}

/// Todas as tabelas que a pessoa criou. Uma tabela particionada aparece uma vez, pela raiz.
pub async fn discover(session: &Session, types: &TypeCache) -> Result<Vec<Table>> {
    let filter = format!(
        "NOT c.relispartition AND c.relpersistence <> 't' AND n.nspname NOT IN ('pg_catalog', 'information_schema') \
         AND n.nspname NOT LIKE 'pg\\_%' AND c.relname NOT LIKE '{}%'",
        RESERVED_PREFIX.replace('_', "\\_")
    );
    let rows = session.rows(WHAT, &format!("{} LIMIT {MAX_OBJECTS}", query(&filter)), &[]).await?;
    build(session, types, rows).await
}

/// As tabelas pedidas, na ordem do pedido. Uma que não existe é erro.
pub async fn find(session: &Session, types: &TypeCache, names: &[TableName]) -> Result<Vec<Table>> {
    let (found, missing) = search(session, types, names).await?;
    match missing.first() {
        None => Ok(found),
        Some(name) => Err(Error::not_found(format!("A tabela {name} não existe na origem."))
            .with_fix("Confira o nome, ou tire a tabela do pipeline.")),
    }
}

/// As tabelas que existem e os nomes que não existem.
pub async fn search(session: &Session, types: &TypeCache, names: &[TableName]) -> Result<(Vec<Table>, Vec<TableName>)> {
    let schemas: Vec<&str> = names.iter().map(|n| n.schema.as_str()).collect();
    let tables: Vec<&str> = names.iter().map(|n| n.name.as_str()).collect();
    let filter = "(n.nspname, c.relname) IN (SELECT * FROM unnest($1::text[], $2::text[]))";
    let rows = session.rows(WHAT, &query(filter), &[&schemas, &tables]).await?;
    let mut found: HashMap<TableName, Table> =
        build(session, types, rows).await?.into_iter().map(|t| (t.name.clone(), t)).collect();
    let mut missing = Vec::new();
    let tables = names
        .iter()
        .filter_map(|name| {
            let table = found.remove(name);
            if table.is_none() {
                missing.push(name.clone());
            }
            table
        })
        .collect();
    Ok((tables, missing))
}

async fn build(session: &Session, types: &TypeCache, rows: Vec<Row>) -> Result<Vec<Table>> {
    let mut tables = rows.iter().map(read_table).collect::<Result<Vec<_>, _>>().map_err(|e| explain(&e, WHAT))?;
    let oids: Vec<u32> = tables.iter().map(|t| t.oid).collect();
    let mut columns = columns(session, types, &oids).await?;
    for table in &mut tables {
        table.columns = columns.remove(&table.oid).unwrap_or_default();
    }
    Ok(tables)
}

fn read_table(row: &Row) -> Result<Table, tokio_postgres::Error> {
    let identity = match row.try_get::<_, String>(4)?.as_str() {
        "f" => Identity::Full,
        "i" => Identity::Index,
        "n" => Identity::Nothing,
        _ => Identity::Default,
    };
    let (partitioned, primary_key): (bool, Vec<String>) = (row.try_get(3)?, row.try_get(5)?);
    let usual = matches!(identity, Identity::Default | Identity::Full);
    let leaf: Option<String> = row.try_get(14)?;
    let snag = match leaf {
        _ if row.try_get::<_, bool>(13)? && (partitioned || identity == Identity::Default) => Some(Snag::Deferrable),
        _ if partitioned && primary_key.is_empty() => Some(Snag::Partitions),
        Some(leaf) if usual => Some(Snag::Partition(leaf)),
        _ => None,
    };
    let identity = match identity {
        _ if snag.is_some() => Identity::Nothing,
        // Uma partição pode mandar só a chave, mesmo com `FULL` na raiz.
        Identity::Full if partitioned => Identity::Default,
        Identity::Index if partitioned => Identity::Nothing,
        other => other,
    };
    let count = |at| row.try_get::<_, i64>(at).map(|v| u64::try_from(v).unwrap_or(0));
    Ok(Table {
        oid: row.try_get(0)?,
        name: TableName::new(row.try_get::<_, String>(1)?, row.try_get::<_, String>(2)?),
        partitioned,
        columns: Vec::new(),
        primary_key,
        identity,
        index_key: row.try_get(6)?,
        snag,
        rows: row.try_get::<_, Option<f64>>(7)?.map(|v| v as u64),
        bytes: count(8)?,
        pages: count(9)?,
        readable: row.try_get(10)?,
        owned: row.try_get(11)?,
        filtered: row.try_get(12)?,
    })
}

/// As colunas de cada tabela, na ordem em que a pessoa criou.
pub async fn columns(session: &Session, types: &TypeCache, oids: &[u32]) -> Result<HashMap<u32, Vec<Column>>> {
    let rows = session
        .rows(
            WHAT,
            "SELECT attrelid, attname::text, atttypid, atttypmod, NOT attnotnull, attgenerated::text <> '', \
             format_type(atttypid, atttypmod) FROM pg_attribute \
             WHERE attrelid = ANY($1) AND attnum > 0 AND NOT attisdropped ORDER BY attrelid, attnum",
            &[&oids],
        )
        .await?;
    let read = |row: &Row| -> Result<_, tokio_postgres::Error> {
        let kind = (row.try_get::<_, u32>(2)?, row.try_get::<_, i32>(3)?);
        let column = (row.try_get::<_, String>(1)?, row.try_get(4)?, row.try_get(5)?, row.try_get::<_, String>(6)?);
        Ok((row.try_get::<_, u32>(0)?, kind, column))
    };
    let rows = rows.iter().map(read).collect::<Result<Vec<_>, _>>().map_err(|e| explain(&e, WHAT))?;
    types.load(session, rows.iter().map(|(_, (oid, _), _)| *oid)).await?;
    let mut out: HashMap<u32, Vec<Column>> = HashMap::new();
    for (table, (oid, modifier), (name, nullable, generated, native)) in rows {
        let kind = types.kind(oid, modifier);
        out.entry(table).or_default().push(Column { name, kind, native, nullable, generated });
    }
    Ok(out)
}

/// Uma coluna do catálogo: o número, o nome e se alguém já a apagou.
type Numbered = (i16, String, bool);

/// Todas as colunas que a tabela já teve, na ordem do número. As calculadas ficam de fora, porque o log não as traz.
async fn attributes(session: &Session, oid: u32) -> Result<Vec<Numbered>> {
    let sql = "SELECT attnum, attname::text, attisdropped FROM pg_attribute \
               WHERE attrelid = $1 AND attnum > 0 AND attgenerated::text = '' ORDER BY attnum";
    let rows = session.rows(WHAT, sql, &[&oid]).await?;
    let read = |r: &Row| Ok((r.try_get(0)?, r.try_get(1)?, r.try_get(2)?));
    rows.iter().map(read).collect::<Result<_, tokio_postgres::Error>>().map_err(|e| explain(&e, WHAT))
}

/// O número de cada coluna de `names`, que vem na ordem da tabela. `past` são os números já conhecidos.
pub async fn numbers(
    session: &Session,
    oid: u32,
    names: &[&str],
    past: &BTreeMap<String, i16>,
) -> Result<BTreeMap<String, i16>> {
    Ok(number(names, &attributes(session, oid).await?, past))
}

/// O catálogo pode estar à frente do log. Uma coluna que já tem outro nome nele fica com o número conhecido, ou com o
/// primeiro livre depois da coluna anterior.
fn number(names: &[&str], catalog: &[Numbered], past: &BTreeMap<String, i16>) -> BTreeMap<String, i16> {
    let known = |name: &str| {
        let live = catalog.iter().find(|(_, n, dropped)| !dropped && n == name).map(|c| c.0);
        live.or_else(|| past.get(name).copied())
    };
    let taken: HashSet<i16> = names.iter().filter_map(|n| known(n)).collect();
    let (mut last, mut out) = (0, BTreeMap::new());
    for name in names {
        let free = || catalog.iter().map(|c| c.0).find(|n| *n > last && !taken.contains(n));
        let sure = known(name);
        let Some(found) = sure.or_else(free) else { continue };
        last = found;
        // Uma coluna apagada não diz que nome tinha, e pode ser outra.
        if sure.is_some() || !catalog.iter().any(|(n, _, dropped)| *n == found && *dropped) {
            out.insert((*name).to_owned(), found);
        }
    }
    out
}

/// O número dos arquivos da tabela. Ele muda com `TRUNCATE` e com um `ALTER TABLE` que reescreve as linhas, e nesses
/// casos um snapshot antigo vê a tabela vazia, sem erro. O número é um resumo: uma tabela pode ter mil partições.
pub async fn files(session: &Session, tables: &[&Table]) -> Result<Vec<String>> {
    const WHAT: &str = "conferir a tabela";
    let oids: Vec<u32> = tables.iter().map(|t| t.oid).collect();
    let sql = "SELECT hashtextextended(COALESCE((SELECT string_agg(relid::oid::text || ':' || COALESCE(pg_relation_filenode(relid), 0)::text, \
                 ',' ORDER BY relid::oid) FROM pg_partition_tree(w.oid)), pg_relation_filenode(w.oid)::text, ''), 0)::text \
               FROM unnest($1::oid[]) WITH ORDINALITY w(oid, at) ORDER BY w.at";
    let rows = session.rows(WHAT, sql, &[&oids]).await?;
    rows.iter().map(|r| r.try_get(0)).collect::<Result<_, _>>().map_err(|e| explain(&e, WHAT))
}
