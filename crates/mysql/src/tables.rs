//! O que o catálogo do MySQL diz das tabelas.

use std::{collections::HashMap, sync::Arc};

use arrow::datatypes::Schema;
use mysql_async::Value;
use pipedeck_core::{
    Error, Result,
    change::RESERVED_PREFIX,
    json::columns as column_info,
    model::{ColumnInfo, ObjectInfo},
};

use crate::{
    conn::Session,
    names::TableName,
    position::digest,
    types::{Column, Reading},
};

const WHAT: &str = "ler o catálogo";
/// O limite do contrato de `discover`.
const MAX_OBJECTS: usize = 5_000;
/// Nomes por consulta.
const PAGE: usize = 200;

/// Um índice único.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unique {
    pub name: String,
    pub columns: Vec<String>,
    /// Usa as colunas inteiras, e não um pedaço ou uma expressão.
    pub whole: bool,
    /// Aceita nulo, e dois nulos não são iguais.
    pub nullable: bool,
    /// O servidor aceita usar o índice em uma leitura. Um invisível ainda recusa valores repetidos.
    pub visible: bool,
}

#[derive(Debug, Clone)]
pub struct Table {
    pub name: TableName,
    pub columns: Vec<Column>,
    /// Colunas que o banco calcula.
    pub generated: Vec<String>,
    /// Colunas que precisam de um valor em toda linha nova.
    pub required: Vec<String>,
    /// A chave primária vem primeiro.
    pub unique: Vec<Unique>,
    /// As tabelas têm transação e uma visão estável para a leitura.
    pub transactional: bool,
    pub engine: String,
    /// Apagar ou mudar outra tabela muda esta, e o binlog não conta isso.
    pub cascades: bool,
    pub rows: Option<u64>,
    pub bytes: u64,
    /// A ordem de cada coluna de texto.
    pub collations: HashMap<String, String>,
    /// A hora da última mudança, quando ela prova que ninguém mudou a tabela desde então.
    pub quiet: Option<String>,
}

impl Table {
    /// O índice que identifica uma linha: a chave primária, ou um índice único sem nulos.
    pub fn key_index(&self) -> Option<&Unique> {
        self.unique.iter().find(|u| u.whole && !u.nullable && u.visible)
    }
    /// As colunas que identificam uma linha, na ordem. Vazio: a tabela não tem chave.
    pub fn key(&self) -> &[String] {
        self.key_index().map_or(&[], |u| u.columns.as_slice())
    }
    pub fn column(&self, name: &str) -> Option<&Column> {
        self.columns.iter().find(|c| c.name == name)
    }
    /// Informa se dá para dividir e retomar a cópia pela chave.
    pub fn seekable(&self) -> bool {
        !self.key().is_empty() && self.key().iter().all(|k| self.column(k).is_some_and(|c| c.kind.sorts()))
    }
    /// Muda quando uma coluna entra, sai, troca de lugar, de nome ou de tipo.
    pub fn shape(&self) -> String {
        format!(
            "{:x}",
            digest(self.columns.iter().flat_map(|c| [c.name.as_str(), c.native.as_str(), c.charset.as_str()]))
        )
    }

    /// Muda quando a cópia passaria a seguir outra ordem.
    pub fn order(&self) -> String {
        let parts = self.key().iter().flat_map(|k| {
            let native = self.column(k).map_or("", |c| c.native.as_str());
            [k.as_str(), native, self.collations.get(k).map_or("", String::as_str)]
        });
        format!("{:x}", digest(parts))
    }

    /// Por que a tabela não serve para o contínuo, e como resolver.
    pub fn continuous_problem(&self) -> Option<(String, String)> {
        let table = self.name.sql();
        if !self.transactional {
            return Some((
                format!("{} usa {}, que não tem transação, e a cópia não seria estável.", self.name, self.engine),
                format!("Execute:\nALTER TABLE {table} ENGINE = InnoDB;"),
            ));
        }
        let odd = self.columns.iter().find(|c| !crate::charset::supported(&c.charset))?;
        Some((
            format!("A coluna {} de {} usa {}, que o contínuo não lê.", odd.name, self.name, odd.charset),
            format!("Use o modo batch, ou execute:\nALTER TABLE {table} CONVERT TO CHARACTER SET utf8mb4;"),
        ))
    }

    pub fn info(&self, database: &str) -> ObjectInfo {
        let columns = self
            .columns
            .iter()
            .map(|c| ColumnInfo { nullable: c.nullable, native: c.native.clone(), ..label(c) })
            .collect();
        let note = if self.key().is_empty() {
            Some("Sem chave primária. O destino só acrescenta linhas, a menos que você escolha uma chave.".to_owned())
        } else if !self.transactional {
            Some(format!("Usa {}, que não tem transação. O contínuo não aceita esta tabela.", self.engine))
        } else if self.cascades {
            Some("Uma chave estrangeira apaga ou altera linhas em cascata, e o binlog do MySQL não mostra essas mudanças.".to_owned())
        } else {
            None
        };
        ObjectInfo {
            name: self.name.short(database),
            columns,
            keys: self.key().to_vec(),
            rows: self.rows,
            bytes: Some(self.bytes),
            note,
        }
    }
}

fn label(column: &Column) -> ColumnInfo {
    let schema = Arc::new(Schema::new(vec![column.field(false)]));
    column_info(&schema).pop().unwrap_or_else(|| ColumnInfo {
        name: column.name.clone(),
        label: column.native.clone(),
        native: String::new(),
        nullable: true,
    })
}

/// As tabelas de um banco, menos as do Pipedeck.
pub async fn discover(session: &mut Session, database: &str) -> Result<Vec<Table>> {
    let sql = format!(
        "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_TYPE = 'BASE TABLE' \
         ORDER BY TABLE_NAME LIMIT {}",
        MAX_OBJECTS + 1
    );
    let names: Vec<String> = session.rows(WHAT, &sql, (database,)).await?;
    if names.len() > MAX_OBJECTS {
        tracing::warn!(database, limit = MAX_OBJECTS, "o banco tem mais tabelas do que a lista mostra");
    }
    let names: Vec<TableName> = names
        .into_iter()
        .take(MAX_OBJECTS)
        .filter(|n| !n.starts_with(RESERVED_PREFIX))
        .map(|n| TableName::new(database, n))
        .collect();
    Ok(search(session, &names, Reading::default()).await?.0)
}

/// Lê estas tabelas, na ordem pedida. Falta de uma é erro.
pub async fn find(session: &mut Session, names: &[TableName], reading: Reading) -> Result<Vec<Table>> {
    let (found, missing) = search(session, names, reading).await?;
    match missing.first() {
        Some(name) => Err(Error::not_found(format!("A tabela {name} não existe, ou o usuário não pode ver ela."))
            .with_fix(format!("Confira o nome. Se ele está certo, execute:\n{}", grant_read(name, &session.user)))),
        None => Ok(found),
    }
}

/// As tabelas que existem e os nomes que faltam.
pub async fn search(
    session: &mut Session,
    names: &[TableName],
    reading: Reading,
) -> Result<(Vec<Table>, Vec<TableName>)> {
    let folds: Option<u8> = session.value(WHAT, "SELECT CAST(@@lower_case_table_names AS UNSIGNED)", ()).await?;
    let fold = |name: &TableName| {
        if folds.unwrap_or(0) == 0 {
            name.clone()
        } else {
            TableName::new(name.database.to_lowercase(), name.name.to_lowercase())
        }
    };
    let mut found: HashMap<TableName, Table> = HashMap::new();
    for page in names.chunks(PAGE) {
        for table in read(session, page, reading).await? {
            found.insert(fold(&table.name), table);
        }
    }
    let (mut tables, mut missing) = (Vec::new(), Vec::new());
    for name in names {
        match found.get(&fold(name)) {
            Some(table) => tables.push(table.clone()),
            None => missing.push(name.clone()),
        }
    }
    Ok((tables, missing))
}

type IndexRow = (String, String, String, Option<String>, Option<u64>, String, bool);
type ColumnRow = (String, String, String, String, String, Option<String>, String, Option<String>, Option<String>);

/// A hora da última mudança, quando dá para confiar nela. O InnoDB só a guarda na memória, com um segundo de precisão, e
/// não a soma entre partições. `NULL`: não dá para saber.
const QUIET: &str = "IF(t.UPDATE_TIME < NOW() - INTERVAL 3 SECOND AND IFNULL(t.CREATE_OPTIONS, '') NOT LIKE '%partitioned%', \
     DATE_FORMAT(t.UPDATE_TIME, '%Y-%m-%d %T'), NULL)";

/// A hora de agora da última mudança de uma tabela, como em [`Table::quiet`].
pub async fn quiet(session: &mut Session, table: &Table) -> Result<Option<String>> {
    if table.cascades {
        return Ok(None);
    }
    let sql = format!("SELECT {QUIET} FROM information_schema.TABLES t WHERE t.TABLE_SCHEMA = ? AND t.TABLE_NAME = ?");
    session.value(WHAT, &sql, (table.name.database.as_str(), table.name.name.as_str())).await
}

async fn read(session: &mut Session, names: &[TableName], reading: Reading) -> Result<Vec<Table>> {
    if names.is_empty() {
        return Ok(Vec::new());
    }
    let marks = vec!["(?, ?)"; names.len()].join(", ");
    let params: Vec<Value> =
        names.iter().flat_map(|n| [Value::from(n.database.as_str()), Value::from(n.name.as_str())]).collect();
    // O catálogo do MySQL 8 devolve alguns textos como bytes, e a conversão deixa todos iguais.
    let sql = format!(
        "SELECT CONVERT(t.TABLE_SCHEMA USING utf8mb4), CONVERT(t.TABLE_NAME USING utf8mb4), IFNULL(t.ENGINE, ''), \
         t.TABLE_ROWS, IFNULL(t.DATA_LENGTH, 0), IFNULL(e.TRANSACTIONS, ''), {QUIET} \
         FROM information_schema.TABLES t LEFT JOIN information_schema.ENGINES e ON e.ENGINE = t.ENGINE \
         WHERE t.TABLE_TYPE = 'BASE TABLE' AND (t.TABLE_SCHEMA, t.TABLE_NAME) IN ({marks})"
    );
    type Row = (String, String, String, Option<u64>, u64, String, Option<String>);
    let rows = session.rows::<Row>(WHAT, &sql, params.clone()).await?;
    let mut tables: HashMap<(String, String), Table> = HashMap::new();
    let mut order = Vec::new();
    for (database, name, engine, rows, bytes, transactions, quiet) in rows {
        let key = (database.clone(), name.clone());
        order.push(key.clone());
        let table = Table {
            name: TableName { database, name },
            columns: Vec::new(),
            generated: Vec::new(),
            required: Vec::new(),
            unique: Vec::new(),
            transactional: transactions == "YES",
            engine,
            cascades: false,
            rows,
            bytes,
            collations: HashMap::new(),
            quiet,
        };
        tables.insert(key, table);
    }
    let sql = format!(
        "SELECT CONVERT(TABLE_SCHEMA USING utf8mb4), CONVERT(TABLE_NAME USING utf8mb4), CONVERT(COLUMN_NAME USING utf8mb4), \
         CONVERT(COLUMN_TYPE USING utf8mb4), IS_NULLABLE, CHARACTER_SET_NAME, EXTRA, CONVERT(COLUMN_DEFAULT USING utf8mb4), \
         COLLATION_NAME \
         FROM information_schema.COLUMNS WHERE (TABLE_SCHEMA, TABLE_NAME) IN ({marks}) \
         ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION"
    );
    let rows: Vec<ColumnRow> = session.rows(WHAT, &sql, params.clone()).await?;
    for (database, name, column, native, nullable, charset, extra, default, collation) in rows {
        let Some(table) = tables.get_mut(&(database, name)) else { continue };
        let extra = extra.to_ascii_uppercase();
        let nullable = nullable == "YES";
        if extra.contains("VIRTUAL GENERATED") || extra.contains("STORED GENERATED") {
            table.generated.push(column.clone());
        } else if !nullable
            && default.is_none()
            && !extra.contains("AUTO_INCREMENT")
            && !extra.contains("DEFAULT_GENERATED")
        {
            table.required.push(column.clone());
        }
        table.collations.extend(collation.map(|c| (column.clone(), c)));
        table.columns.push(Column::new(&column, &native, nullable, charset.as_deref().unwrap_or(""), reading)?);
    }
    // O MySQL chama de `IS_VISIBLE`, e o MariaDB de `IGNORED`. As versões antigas não têm nenhum dos dois.
    let sql = "SELECT CONVERT(COLUMN_NAME USING utf8mb4) FROM information_schema.COLUMNS \
               WHERE TABLE_SCHEMA = 'information_schema' AND TABLE_NAME = 'STATISTICS' AND COLUMN_NAME IN ('IS_VISIBLE', 'IGNORED')";
    let visible = match session.value::<String>(WHAT, sql, ()).await?.as_deref() {
        Some("IS_VISIBLE") => "IS_VISIBLE = 'YES'",
        Some(_) => "IGNORED = 'NO'",
        None => "TRUE",
    };
    let sql = format!(
        "SELECT CONVERT(TABLE_SCHEMA USING utf8mb4), CONVERT(TABLE_NAME USING utf8mb4), CONVERT(INDEX_NAME USING utf8mb4), \
         CONVERT(COLUMN_NAME USING utf8mb4), SUB_PART, IFNULL(NULLABLE, ''), {visible} \
         FROM information_schema.STATISTICS WHERE NON_UNIQUE = 0 AND (TABLE_SCHEMA, TABLE_NAME) IN ({marks}) \
         ORDER BY INDEX_NAME <> 'PRIMARY', INDEX_NAME, SEQ_IN_INDEX"
    );
    let rows: Vec<IndexRow> = session.rows(WHAT, &sql, params.clone()).await?;
    for (database, name, index, column, part, nullable, visible) in rows {
        let Some(table) = tables.get_mut(&(database, name)) else { continue };
        if table.unique.last().is_none_or(|u| u.name != index) {
            table.unique.push(Unique { name: index, columns: Vec::new(), whole: true, nullable: false, visible });
        }
        if let Some(unique) = table.unique.last_mut() {
            unique.whole &= column.is_some() && part.is_none();
            unique.nullable |= nullable == "YES";
            unique.columns.extend(column);
        }
    }
    let sql = format!(
        "SELECT DISTINCT CONVERT(CONSTRAINT_SCHEMA USING utf8mb4), CONVERT(TABLE_NAME USING utf8mb4) \
         FROM information_schema.REFERENTIAL_CONSTRAINTS WHERE (CONSTRAINT_SCHEMA, TABLE_NAME) IN ({marks}) \
         AND (DELETE_RULE NOT IN ('RESTRICT', 'NO ACTION') OR UPDATE_RULE NOT IN ('RESTRICT', 'NO ACTION'))"
    );
    for key in session.rows::<(String, String)>(WHAT, &sql, params).await? {
        if let Some(table) = tables.get_mut(&key) {
            table.cascades = true;
            // Ninguém garante que uma mudança em cascata conte como mudança desta tabela.
            table.quiet = None;
        }
    }
    Ok(order.iter().filter_map(|key| tables.remove(key)).filter(|t| !t.columns.is_empty()).collect())
}

/// Confere que o usuário pode ler a tabela, sem ler nenhuma linha.
pub async fn readable(session: &mut Session, table: &Table) -> Result<()> {
    let columns: Vec<String> = table.columns.iter().map(|c| crate::names::ident(&c.name)).collect();
    let sql = format!("SELECT {} FROM {} LIMIT 0", columns.join(", "), table.name.sql());
    let fix = grant_read(&table.name, &session.user);
    session.run(&format!("ler {}", table.name), &sql).await.map_err(|e| {
        if e.kind != pipedeck_core::ErrorKind::Denied {
            return e;
        }
        Error::denied(format!("O usuário do conector não pode ler {}.", table.name))
            .with_fix(format!("Execute:\n{fix}"))
    })
}

pub fn grant_read(table: &TableName, user: &str) -> String {
    format!("GRANT SELECT ON {} TO '{user}'@'%';", table.sql())
}

#[cfg(test)]
pub mod tests {
    use super::*;

    pub fn table(name: &str, columns: &[(&str, &str)], key: &[&str]) -> Table {
        let columns = columns
            .iter()
            .map(|(n, t)| {
                Column::new(n, t, !key.contains(n), if t.contains("char") { "utf8mb4" } else { "" }, Reading::default())
                    .expect("tipo")
            })
            .collect();
        let columns_of = |k: &[&str]| k.iter().map(|k| (*k).to_owned()).collect::<Vec<_>>();
        let primary =
            Unique { name: "PRIMARY".into(), columns: columns_of(key), whole: true, nullable: false, visible: true };
        Table {
            name: TableName::new("loja", name),
            columns,
            generated: vec![],
            required: vec![],
            unique: if key.is_empty() { vec![] } else { vec![primary] },
            transactional: true,
            engine: "InnoDB".into(),
            cascades: false,
            rows: None,
            bytes: 0,
            collations: HashMap::new(),
            quiet: None,
        }
    }

    #[test]
    fn ordem_da_copia_muda_com_a_chave_o_tipo_e_a_ordem_dos_textos() {
        let mut t = table("t", &[("a", "varchar(9)"), ("b", "int")], &["a"]);
        let one = t.order();
        t.collations.insert("a".into(), "utf8mb4_bin".into());
        assert_ne!(one, t.order());
        assert_ne!(one, table("t", &[("a", "varchar(9)"), ("b", "int")], &["b"]).order());
        assert_ne!(one, table("t", &[("a", "varbinary(9)"), ("b", "int")], &["a"]).order());
        assert_eq!(one, table("t", &[("a", "varchar(9)"), ("b", "bigint")], &["a"]).order(), "outra coluna não conta");
    }

    #[test]
    fn chave_so_vale_inteira_e_sem_nulos() {
        let mut t = table("t", &[("a", "int"), ("b", "varchar(9)")], &[]);
        let unique =
            |whole, nullable| Unique { name: "u".into(), columns: vec!["b".into()], whole, nullable, visible: true };
        t.unique = vec![unique(false, false), unique(true, true)];
        assert!(t.key().is_empty());
        t.unique.push(unique(true, false));
        assert_eq!(t.key(), ["b"]);
        assert!(t.seekable());
        assert!(!table("t", &[("a", "enum('x')")], &["a"]).seekable());
    }

    #[test]
    fn resumo_muda_quando_duas_colunas_trocam_de_lugar() {
        let one = table("t", &[("a", "int"), ("b", "int")], &["a"]).shape();
        assert_ne!(one, table("t", &[("b", "int"), ("a", "int")], &["a"]).shape());
        assert_eq!(one, table("outra", &[("a", "int"), ("b", "int")], &[]).shape());
    }

    #[test]
    fn tabela_que_o_continuo_nao_le_tem_conserto() {
        let mut t = table("t", &[("a", "int"), ("b", "varchar(9)")], &["a"]);
        assert!(t.continuous_problem().is_none());
        t.columns[1].charset = "gbk".into();
        assert!(t.continuous_problem().expect("problema").0.contains("gbk"));
        t.transactional = false;
        assert!(t.continuous_problem().expect("problema").1.contains("InnoDB"));
    }
}
