//! O destino: dados e posição na mesma transação.
//!
//! Uma entrega que só acrescenta ou troca linhas inteiras vai direto. O resto passa antes por uma tabela temporária, fora
//! da transação, para a transação durar pouco. Se o banco recusa uma linha, a faixa é dividida ao meio até a linha
//! ficar sozinha, e o resto entra. No InnoDB, um comando recusado desfaz só ele mesmo.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    ops::Range,
    sync::Arc,
    time::Duration,
};

use arrow::{
    array::{ArrayRef, AsArray, Int64Array, RecordBatch},
    datatypes::{DataType, Field, FieldRef, Int64Type, Schema},
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use mysql_async::prelude::Queryable;
use pipedeck_core::{
    ChangeBatch, Commit, Error, Op, Position, Result,
    change::{LOAD_COLUMN, RESERVED_PREFIX},
    compact::last_per_key,
    driver::{
        Delivery, Destination, DestinationPlan, Receipt, RejectSink, RowReject, Sweep, TableChanges, Tuning, vanished,
    },
};
use tokio::time::{sleep, timeout};

use crate::{
    conn::{QUICK, Session, Settings, Side},
    encode::{Bound, Dialect, Encoded, bind, create_columns, encode, normalize},
    names::{TableName, check_name, ident, idents, literal},
    position::digest,
    problem::{code, data_reason, explain, is_conflict, is_data, lost_connection, slow},
    server::Server,
    tables::{Table, search},
    types::{Kind, Reading},
};

/// Guarda quem é o dono de cada pipeline e a última entrega.
pub const COMMITS: &str = "_pipedeck_commits";
/// De onde uma linha veio: o lote e a posição nele, antes da compactação.
const ROW: &str = "_pipedeck_row";
/// O maior tempo de um comando de gravação.
const COMMAND: Duration = Duration::from_secs(16 * 60);
const SWEEP: Duration = Duration::from_secs(2 * 60 * 60);
const ATTEMPTS: u32 = 7;
/// Tabelas temporárias abertas na sessão.
const MAX_STAGES: usize = 48;
/// Um comando maior que isto não grava mais rápido.
const STATEMENT: usize = 4 << 20;
/// Linhas por transação da limpeza. Uma transação enorme atrasaria as réplicas do destino.
const SWEEP_STEP: u64 = 20_000;

pub struct MyDestination {
    settings: Settings,
    plan: DestinationPlan,
    session: Option<Session>,
    /// O maior comando que o servidor aceita.
    packet: usize,
    dialect: Dialect,
    /// `recover` já passou.
    owns: bool,
    /// Um comando ou uma transação ficou no meio porque alguém desistiu de esperar.
    dirty: bool,
    /// As colunas de cada tabela temporária e o nome dela.
    stages: HashMap<String, String>,
    made: usize,
    targets: HashMap<TableName, Arc<Target>>,
    /// As tabelas em que esta execução já gravou.
    wrote: HashSet<TableName>,
    /// A última resposta do motor sobre linhas recusadas, para uma repetição não perguntar de novo.
    refused: Option<(Vec<Place>, Commit)>,
}

/// Tabela, lote e linha na entrega.
type Place = (usize, usize, usize);

/// Uma tabela do destino como ela está agora.
struct Target {
    table: Table,
    /// As colunas de texto que não comparam byte a byte, como as que ignoram maiúsculas ou espaços no fim.
    loose: HashSet<String>,
    /// O conjunto de caracteres e a ordem de cada coluna de texto.
    collations: HashMap<String, (String, String)>,
    /// O resumo das colunas, para notar uma mudança feita por outra pessoa.
    outline: u64,
}

/// Linhas com o mesmo caminho até a tabela.
struct Group {
    columns: Arc<Vec<Bound>>,
    items: Vec<Item>,
}

struct Item {
    rows: RecordBatch,
    deletes: Arc<[bool]>,
    unset: Arc<[String]>,
}

struct Prepared {
    /// Posição na entrega.
    at: usize,
    target: Arc<Target>,
    keys: Vec<String>,
    /// Em ordem. Cada grupo entra depois do anterior.
    groups: Vec<Group>,
}

/// Um grupo pronto para a transação.
enum Ready {
    /// Um comando por parte, que já leva os valores.
    Direct { head: String, tail: String, items: Vec<(Encoded, Vec<Range<usize>>)> },
    /// As linhas já estão na tabela temporária, e o primeiro lote tem este número.
    Staged { stage: String, first: usize },
}

/// Um comando partido onde entra a faixa de linhas.
struct Step {
    head: String,
    tail: String,
}

/// O que fazer depois de uma falha.
#[derive(Debug)]
enum Stop {
    /// Repetir a transação inteira.
    Again(Error),
    /// A tabela não é mais a que foi lida. Ler de novo e repetir.
    Changed(Error),
    Fail(Error),
}

impl From<Error> for Stop {
    fn from(e: Error) -> Self {
        Self::Fail(e)
    }
}

fn classify(e: &mysql_async::Error, what: &str) -> Stop {
    let error = explain(e, what);
    match code(e) {
        _ if lost_connection(e) => Stop::Again(error),
        Some(c) if is_conflict(c) => Stop::Again(error),
        // Tabela, coluna ou índice que sumiu ou apareceu depois da leitura.
        Some(1051 | 1054 | 1060 | 1091 | 1136 | 1146 | 1412) => Stop::Changed(error),
        _ => Stop::Fail(error),
    }
}

impl MyDestination {
    pub fn new(settings: Settings, plan: DestinationPlan) -> Self {
        Self {
            settings,
            plan,
            session: None,
            packet: 0,
            dialect: Dialect { exact_text: false },
            owns: false,
            dirty: false,
            stages: HashMap::new(),
            made: 0,
            targets: HashMap::new(),
            wrote: HashSet::new(),
            refused: None,
        }
    }

    fn commits(&self) -> String {
        TableName::new(&self.settings.database, COMMITS).sql()
    }

    /// O nome da trava que mostra qual conexão é a do dono. Ela vale para o servidor inteiro.
    fn lock(&self) -> String {
        format!("pipedeck:{:x}", digest([self.settings.database.as_str(), self.plan.pipeline.id.as_str()]))
    }

    fn forget_session(&mut self) {
        self.session = None;
        self.dirty = false;
        self.stages.clear();
        self.targets.clear();
    }

    fn session(&mut self) -> Result<&mut Session> {
        self.session.as_mut().ok_or_else(|| Error::internal("o destino não está conectado"))
    }

    /// A tabela já recebeu linhas desta carga. Se ela sumir, criar outra esconderia a falta delas.
    fn has_rows(&self, name: &TableName) -> bool {
        let parse = |t: &String| TableName::parse(t, &self.settings.database);
        self.wrote.contains(name) || self.plan.written.iter().any(|t| parse(t).is_ok_and(|t| t == *name))
    }

    async fn connect(&mut self) -> Result<()> {
        if self.dirty {
            self.forget_session();
        }
        if self.session.is_some() {
            return Ok(());
        }
        let mut session = self.settings.connect(Side::Destination).await?;
        let server = Server::read(&mut session).await?;
        // As travas entre linhas do nível padrão fariam duas gravações sem nada em comum esperarem uma pela outra. Com o
        // binlog em comandos, o InnoDB não aceita o nível mais leve.
        if !server.get("binlog_format").eq_ignore_ascii_case("STATEMENT") {
            session.run("preparar a sessão", "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED").await?;
        }
        self.packet = server.get("max_allowed_packet").parse().unwrap_or(1 << 20);
        self.dialect = Dialect { exact_text: !server.maria() && session.version >= (8, 0, 17) };
        self.session = Some(session);
        if self.owns {
            self.dirty = true;
            // Depois de uma queda, um comando nosso pode continuar no servidor e segurar as linhas.
            if self.owner().await?.0 != self.plan.epoch {
                return Err(fenced());
            }
            self.evict().await?;
            self.dirty = false;
        }
        Ok(())
    }

    /// A época gravada e a última entrega.
    async fn owner(&mut self) -> Result<(i64, Option<Commit>)> {
        const WHAT: &str = "conferir o dono do destino";
        type Last = (i64, Option<i64>, Option<i64>, Option<String>, Option<String>, Option<i64>, Option<String>);
        let sql = format!(
            "SELECT epoch, writer, seq, position, totals, `load`, DATE_FORMAT(at, '%Y-%m-%dT%H:%i:%s.%fZ') \
             FROM {} WHERE pipeline = ?",
            self.commits()
        );
        let id = self.plan.pipeline.id.clone();
        let mut rows: Vec<Last> = self.session()?.rows(WHAT, &sql, (id,)).await?;
        let Some((epoch, writer, seq, position, totals, load, at)) = rows.pop() else {
            return Err(gone(&self.commits()));
        };
        let (Some(seq), Some(position), Some(totals)) = (seq, position, totals) else { return Ok((epoch, None)) };
        let broken = || Error::internal(format!("a última entrega gravada em {} não pôde ser lida", self.commits()));
        let commit = Commit {
            epoch: writer.unwrap_or(0),
            seq: u64::try_from(seq).map_err(|_| broken())?,
            position: Position(serde_json::from_str(&position).map_err(|_| broken())?),
            totals: serde_json::from_str(&totals).map_err(|_| broken())?,
            load: load.unwrap_or(0),
            at: at.and_then(|t| t.parse::<DateTime<Utc>>().ok()).ok_or_else(broken)?,
        };
        Ok((epoch, Some(commit)))
    }

    /// Cria a tabela de controle, se ela não existe.
    async fn ensure_commits(&mut self) -> Result<()> {
        const WHAT: &str = "criar a tabela de controle";
        let name = TableName::new(&self.settings.database, COMMITS);
        let session = self.session()?;
        // Quem só pode gravar nas tabelas que já existem não passaria por um `CREATE TABLE IF NOT EXISTS`.
        if !search(session, std::slice::from_ref(&name), Reading::default()).await?.0.is_empty() {
            return Ok(());
        }
        let sql = format!(
            "CREATE TABLE IF NOT EXISTS {} (pipeline VARCHAR(190) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY, \
             name VARCHAR(255) NOT NULL, epoch BIGINT NOT NULL, writer BIGINT, seq BIGINT, position LONGTEXT, \
             totals LONGTEXT, `load` BIGINT, at DATETIME(6)) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4",
            name.sql()
        );
        let fix = grant_write(&name.database, &session.user);
        session
            .run(WHAT, &sql)
            .await
            .map_err(|e| if e.kind == pipedeck_core::ErrorKind::Denied { e.with_fix(fix) } else { e })
    }

    /// Encerra a conexão que ainda tem a trava deste pipeline e fica com ela. O dono antigo perde a transação e, ao
    /// voltar, vê que não é mais o dono.
    async fn evict(&mut self) -> Result<()> {
        const WHAT: &str = "encerrar uma conexão antiga";
        let lock = self.lock();
        let slug = self.plan.pipeline.slug.clone();
        let session = self.session()?;
        for _ in 0..5 {
            let old: Option<u64> =
                session.value(WHAT, "SELECT NULLIF(IS_USED_LOCK(?), CONNECTION_ID())", (lock.as_str(),)).await?;
            if let Some(old) = old {
                match timeout(QUICK, session.conn.query_drop(format!("KILL {old}")))
                    .await
                    .map_err(|_| slow(QUICK, WHAT))?
                {
                    Ok(()) => tracing::info!(pipeline = %slug, "encerrou a conexão de um worker antigo no destino"),
                    // Ela saiu sozinha.
                    Err(e) if code(&e) == Some(1094) => {}
                    Err(e) => return Err(explain(&e, WHAT)),
                }
            }
            let got: Option<i64> = session.value(WHAT, "SELECT GET_LOCK(?, 5)", (lock.as_str(),)).await?;
            if got == Some(1) {
                return Ok(());
            }
        }
        Err(Error::unavailable("Uma conexão antiga deste pipeline continua aberta no destino.")
            .with_fix("Procure a conexão com SHOW PROCESSLIST e encerre com KILL."))
    }

    async fn take_over(&mut self) -> Result<Option<Commit>> {
        const WHAT: &str = "assumir o destino";
        // A ordem importa: a época muda primeiro, e só depois a conexão antiga cai. Assim ela não volta como dona.
        let sql = format!(
            "INSERT INTO {} (pipeline, name, epoch) VALUES (?, ?, ?) ON DUPLICATE KEY UPDATE \
             name = IF(epoch <= VALUES(epoch), VALUES(name), name), epoch = GREATEST(epoch, VALUES(epoch))",
            self.commits()
        );
        let params = (self.plan.pipeline.id.clone(), self.plan.pipeline.slug.clone(), self.plan.epoch);
        // Uma transação antiga que está confirmando segura a linha. A espera curta dá chance de ela terminar.
        self.session()?.run(WHAT, "SET innodb_lock_wait_timeout = 5").await?;
        let mut evicted = false;
        loop {
            let done = timeout(QUICK, self.session()?.conn.exec_drop(&sql, params.clone()))
                .await
                .map_err(|_| slow(QUICK, WHAT))?;
            match done {
                Ok(()) => break,
                Err(e) if !evicted && code(&e).is_some_and(is_conflict) => {
                    if self.owner().await?.0 > self.plan.epoch {
                        return Err(fenced());
                    }
                    self.evict().await?;
                    evicted = true;
                }
                Err(e) => return Err(explain(&e, WHAT)),
            }
        }
        self.session()?.run(WHAT, "SET innodb_lock_wait_timeout = 30").await?;
        if self.owner().await?.0 != self.plan.epoch {
            return Err(fenced());
        }
        self.evict().await?;
        // Só agora ninguém mais grava com a época antiga.
        let (epoch, last) = self.owner().await?;
        if epoch == self.plan.epoch { Ok(last) } else { Err(fenced()) }
    }

    /// Lê a tabela e cria o que falta: a tabela, ou as colunas novas. Nunca apaga nem estreita uma coluna.
    async fn prepare_target(&mut self, changes: &TableChanges, fields: &[FieldRef]) -> Result<Arc<Target>, Stop> {
        let name = TableName::parse(&changes.target, &self.settings.database)?;
        let track = self.plan.track_load;
        let ready = |t: &&Arc<Target>| {
            fields.iter().all(|f| t.table.column(f.name()).is_some())
                && (!track || t.table.column(LOAD_COLUMN).is_some())
        };
        if let Some(target) = self.targets.get(&name).filter(ready) {
            return Ok(target.clone());
        }
        for field in fields {
            check_name(field.name())?;
            if field.name().starts_with(RESERVED_PREFIX) {
                return Err(Stop::Fail(
                    Error::invalid(format!("A coluna {} usa um nome que o Pipedeck reserva.", field.name()))
                        .with_fix("Mude o nome da coluna em uma etapa."),
                ));
            }
        }
        // O MySQL não separa maiúscula de minúscula em nome de coluna.
        let mut seen = HashSet::new();
        if let Some(twin) = fields.iter().find(|f| !seen.insert(f.name().to_lowercase())) {
            return Err(Stop::Fail(
                Error::invalid(format!(
                    "Duas colunas de {name} têm o nome {}, que só muda nas maiúsculas.",
                    twin.name()
                ))
                .with_fix("Mude o nome de uma delas em uma etapa. O MySQL trata os dois nomes como um só."),
            ));
        }
        if let Some(key) = changes.keys.iter().find(|k| !fields.iter().any(|f| f.name() == *k)) {
            return Err(Stop::Fail(
                Error::invalid(format!("A chave {key} não existe no que chega a {name}."))
                    .with_fix("Escolha outra chave ou mantenha esta coluna nas etapas."),
            ));
        }
        let fields: Vec<&Field> = fields.iter().map(AsRef::as_ref).collect();
        let mut wanted = create_columns(&fields, &changes.keys, self.dialect)?;
        if track {
            wanted.push((LOAD_COLUMN.to_owned(), "BIGINT".to_owned()));
        }
        let epoch = self.plan.epoch;
        let mut target = read_target(self.session()?, &name).await?;
        let sql = match &target {
            None if self.has_rows(&name) => return Err(Stop::Fail(vanished(&name.to_string()))),
            None => {
                let key = |n: &String| if changes.keys.contains(n) { "NOT NULL" } else { "NULL" };
                let mut parts: Vec<String> =
                    wanted.iter().map(|(n, t)| format!("{} {t} {}", ident(n), key(n))).collect();
                if !changes.keys.is_empty() {
                    parts.push(format!("PRIMARY KEY ({})", idents(&changes.keys)));
                }
                Some(format!(
                    "CREATE TABLE IF NOT EXISTS {} ({}) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4",
                    name.sql(),
                    parts.join(", ")
                ))
            }
            Some(target) => {
                let twin = |n: &String| {
                    target.table.columns.iter().find(|c| c.name != *n && c.name.to_lowercase() == n.to_lowercase())
                };
                if let Some((new, old)) = wanted.iter().find_map(|(n, _)| Some((n, twin(n)?))) {
                    return Err(Stop::Fail(
                        Error::invalid(format!(
                            "{name} já tem a coluna {}, que só muda nas maiúsculas de {new}.",
                            old.name
                        ))
                        .with_fix("Use o mesmo nome em uma etapa. O MySQL trata os dois nomes como um só."),
                    ));
                }
                let missing: Vec<String> = wanted
                    .iter()
                    .filter(|(n, _)| target.table.column(n).is_none())
                    .map(|(n, t)| format!("ADD COLUMN {} {t} NULL", ident(n)))
                    .collect();
                (!missing.is_empty()).then(|| format!("ALTER TABLE {} {}", name.sql(), missing.join(", ")))
            }
        };
        if let Some(sql) = sql {
            let what = format!("preparar a tabela {name}");
            // No MySQL, mudar a estrutura não entra em uma transação. Um dono novo só começa depois de derrubar esta
            // conexão, então conferir antes basta.
            if self.owner().await?.0 != epoch {
                return Err(Stop::Fail(fenced()));
            }
            let session = self.session()?;
            let done = timeout(COMMAND, session.conn.query_drop(&sql)).await.map_err(|_| slow(COMMAND, &what))?;
            done.map_err(|e| {
                let mut stop = classify(&e, &what);
                if let Stop::Fail(error) = &mut stop {
                    error.fix = Some(format!("Dê a permissão ao usuário, ou execute:\n{sql};"));
                }
                stop
            })?;
            target = read_target(session, &name).await?;
        }
        let target = target.ok_or_else(|| {
            Error::invalid(format!("{name} existe no destino e não é uma tabela.")).with_fix("Use outro nome.")
        })?;
        let table = &target.table;
        if !table.transactional {
            return Err(Stop::Fail(
                Error::invalid(format!("{name} usa {}, que não tem transação.", table.engine))
                    .with_fix(format!("Execute:\nALTER TABLE {} ENGINE = InnoDB;", name.sql())),
            ));
        }
        let arriving: HashSet<&str> = wanted.iter().map(|(n, _)| n.as_str()).collect();
        let unset: HashSet<&str> = changes.batches.iter().flat_map(|b| b.unset.iter()).map(String::as_str).collect();
        let absent = |c: &&String| !arriving.contains(c.as_str()) && !unset.contains(c.as_str());
        if let Some(column) = table.required.iter().find(absent).and_then(|c| table.column(c)) {
            return Err(Stop::Fail(
                Error::invalid(format!("A coluna {} de {name} é obrigatória, e nada chega para ela.", column.name))
                    .with_fix(format!(
                        "Mande a coluna, ou execute:\nALTER TABLE {} MODIFY {} {} NULL;",
                        name.sql(),
                        ident(&column.name),
                        column.native
                    )),
            ));
        }
        if !changes.keys.is_empty() && !target.indexed(&changes.keys) {
            tracing::warn!(table = %name, "a tabela não tem índice único na chave, e a gravação fica mais lenta");
        }
        let target = Arc::new(target);
        self.targets.insert(name, target.clone());
        Ok(target)
    }

    async fn prepare(&mut self, at: usize, changes: &TableChanges) -> Result<Option<Prepared>, Stop> {
        let mut batches = Vec::with_capacity(changes.batches.len());
        for (b, batch) in changes.batches.iter().enumerate() {
            if !batch.is_empty() {
                batches.push(numbered(b, batch)?);
            }
        }
        if batches.is_empty() {
            return Ok(None);
        }
        let mut fields: Vec<FieldRef> = Vec::new();
        for batch in &batches {
            for field in batch.rows.schema_ref().fields().iter().filter(|f| f.name() != ROW) {
                match fields.iter_mut().find(|f| f.name() == field.name()) {
                    Some(old) => *old = field.clone(),
                    None => fields.push(field.clone()),
                }
            }
        }
        let target = self.prepare_target(changes, &fields).await?;
        let keys = changes.keys.clone();
        let compact = {
            let keys = keys.clone();
            tokio::task::spawn_blocking(move || last_per_key(&batches, &keys))
        };
        let batches = compact.await.map_err(|_| Error::internal("a compactação de um lote falhou"))??;
        let mut groups: Vec<Group> = Vec::new();
        for batch in batches {
            let mut columns = Vec::new();
            for field in batch.rows.schema_ref().fields().iter().filter(|f| f.name() != ROW) {
                let Some(existing) = target.table.column(field.name()) else {
                    return Err(Stop::Changed(Error::unavailable(format!(
                        "As colunas de {} mudaram.",
                        target.table.name
                    ))));
                };
                // O banco calcula esta coluna, e não aceita outro valor.
                if !target.table.generated.contains(&existing.name) {
                    columns.push(bind(field, existing)?);
                }
            }
            let deletes = batch.ops.values().iter().map(|op| *op == Op::Delete as u8).collect();
            let item = Item { rows: batch.rows, deletes, unset: batch.unset };
            match groups.last_mut().filter(|g| *g.columns == columns) {
                Some(group) => group.items.push(item),
                None => groups.push(Group { columns: Arc::new(columns), items: vec![item] }),
            }
        }
        Ok(Some(Prepared { at, target, keys, groups }))
    }

    /// Uma tabela temporária com estas colunas, nos tipos exatos do destino. Ela dura a sessão.
    async fn stage(&mut self, target: &Target, columns: &[Bound]) -> Result<String, Stop> {
        const WHAT: &str = "criar uma tabela temporária";
        let list: Vec<String> = columns.iter().map(|c| target.definition(&c.name)).collect::<Result<_>>()?;
        let list = list.join(", ");
        // O nome da tabela entra na chave: duas tabelas da mesma entrega ficam na passagem ao mesmo tempo.
        let known = format!("{}\n{list}", target.table.name);
        if let Some(name) = self.stages.get(&known) {
            return Ok(name.clone());
        }
        let name = TableName::new(&self.settings.database, format!("_pipedeck_stage_{}", self.made)).sql();
        let sql = format!(
            "CREATE TEMPORARY TABLE {name} (_b INT UNSIGNED NOT NULL, _r INT UNSIGNED NOT NULL, _d TINYINT NOT NULL{}{list}, \
             PRIMARY KEY (_b, _r)) ENGINE = InnoDB",
            if columns.is_empty() { "" } else { ", " }
        );
        let fix = format!(
            "Execute:\nGRANT CREATE TEMPORARY TABLES ON {}.* TO '{}'@'%';",
            ident(&self.settings.database),
            self.settings.user
        );
        let done = timeout(QUICK, self.session()?.conn.query_drop(sql)).await.map_err(|_| slow(QUICK, WHAT))?;
        done.map_err(|e| match classify(&e, WHAT) {
            Stop::Fail(e) if e.kind == pipedeck_core::ErrorKind::Denied => Stop::Fail(e.with_fix(fix)),
            stop => stop,
        })?;
        self.made += 1;
        self.stages.insert(known, name.clone());
        Ok(name)
    }

    /// Tira as tabelas temporárias quando elas são muitas. Só entre duas entregas: durante uma, elas têm linhas.
    async fn trim_stages(&mut self) -> Result<(), Stop> {
        if self.stages.len() < MAX_STAGES {
            return Ok(());
        }
        let names: Vec<String> = self.stages.drain().map(|(_, name)| name).collect();
        self.run("tirar as tabelas temporárias", &format!("DROP TEMPORARY TABLE IF EXISTS {}", names.join(", "))).await
    }

    async fn run(&mut self, what: &str, sql: impl AsRef<[u8]>) -> Result<(), Stop> {
        let done = self.session()?.conn.query_drop(sql.as_ref());
        timeout(COMMAND, done).await.map_err(|_| slow(COMMAND, what))?.map_err(|e| classify(&e, what))
    }

    /// Escreve as linhas de cada grupo e leva para a passagem o que não pode ir direto.
    async fn load(&mut self, table: &Prepared, load: i64, refused: &mut Vec<RowReject>) -> Result<Vec<Ready>, Stop> {
        let load = self.plan.track_load.then_some(load);
        let straight = table.straight();
        let mut ready = Vec::with_capacity(table.groups.len());
        let mut cleared = HashSet::new();
        let mut number = 0;
        for group in &table.groups {
            let stage = if straight { None } else { Some(self.stage(&table.target, &group.columns).await?) };
            let head = match &stage {
                Some(stage) => {
                    let names: String = group.columns.iter().map(|c| format!(", {}", ident(&c.name))).collect();
                    format!("INSERT INTO {stage} (_b, _r, _d{names}) VALUES ")
                }
                None => {
                    let mut names: Vec<String> = group.columns.iter().map(|c| ident(&c.name)).collect();
                    names.extend(load.map(|_| ident(LOAD_COLUMN)));
                    format!("INSERT INTO {} ({}) VALUES ", table.target.table.name.sql(), names.join(", "))
                }
            };
            let tail = if straight { table.overwrite(group, load) } else { String::new() };
            let what = format!("mandar os dados de {}", table.target.table.name);
            if let Some(stage) = stage.as_ref().filter(|s| cleared.insert((*s).clone())) {
                self.run(&what, format!("TRUNCATE TABLE {stage}")).await?;
            }
            let first = number;
            let mut items = Vec::new();
            for item in &group.items {
                let place = stage.as_ref().map(|_| number);
                number += 1;
                let work = {
                    let (rows, columns, keys, deletes) =
                        (item.rows.clone(), group.columns.clone(), table.keys.clone(), item.deletes.clone());
                    let room = self.packet.saturating_sub(head.len() + tail.len() + 64);
                    let load = load.filter(|_| straight);
                    tokio::task::spawn_blocking(move || -> Result<_> {
                        let mut encoded = encode(&rows, &columns, &keys, &deletes, place, load)?;
                        let chunks = encoded.chunks(room, STATEMENT);
                        Ok((encoded, chunks))
                    })
                };
                let (mut encoded, chunks) =
                    work.await.map_err(|_| Error::internal("a escrita de um lote falhou"))??;
                for (row, reason) in std::mem::take(&mut encoded.refused) {
                    refused.push(origin(table.at, item, row, reason)?);
                }
                if stage.is_some() {
                    self.send(&what, (&head, &tail), &encoded, chunks, (table.at, item), refused).await?;
                } else {
                    items.push((encoded, chunks));
                }
            }
            ready.push(match stage {
                Some(stage) => Ready::Staged { stage, first },
                None => Ready::Direct { head, tail, items },
            });
        }
        Ok(ready)
    }

    /// Manda linhas com os valores no comando, e separa as que o banco recusa.
    async fn send(
        &mut self,
        what: &str,
        (head, tail): (&str, &str),
        encoded: &Encoded,
        chunks: Vec<Range<usize>>,
        (table, item): (usize, &Item),
        refused: &mut Vec<RowReject>,
    ) -> Result<(), Stop> {
        // De trás para a frente na pilha: as faixas entram na ordem das linhas.
        let mut ranges: Vec<Range<usize>> = chunks.into_iter().rev().collect();
        while let Some(range) = ranges.pop() {
            let sql = encoded.statement(head, &encoded.rows[range.clone()], tail);
            let sent = timeout(COMMAND, self.session()?.conn.query_drop(sql)).await.map_err(|_| slow(COMMAND, what))?;
            let Err(error) = sent else { continue };
            let Some(reason) = refusal(&error) else { return Err(classify(&error, what)) };
            if range.len() == 1 {
                refused.push(origin(table, item, encoded.rows[range.start].0, reason)?);
            } else {
                let middle = range.start + range.len() / 2;
                ranges.push(middle..range.end);
                ranges.push(range.start..middle);
            }
        }
        Ok(())
    }

    /// Uma tentativa da entrega, em uma transação.
    async fn attempt(&mut self, delivery: &Delivery, rejects: &dyn RejectSink) -> Result<Receipt, Stop> {
        const BEGIN: &str = "começar a gravação";
        self.connect().await?;
        self.dirty = true;
        self.trim_stages().await?;
        // A estrutura e a passagem vêm antes: a transação segura as linhas do destino por menos tempo.
        let mut refused: Vec<RowReject> = Vec::new();
        let mut tables = Vec::with_capacity(delivery.tables.len());
        for (at, changes) in delivery.tables.iter().enumerate() {
            if let Some(table) = self.prepare(at, changes).await? {
                let ready = self.load(&table, delivery.commit.load, &mut refused).await?;
                tables.push((table, ready));
            }
        }
        self.run(BEGIN, "START TRANSACTION").await?;
        let guard = format!("SELECT epoch, seq FROM {} WHERE pipeline = ? FOR UPDATE", self.commits());
        let id = self.plan.pipeline.id.clone();
        let row = timeout(QUICK, self.session()?.conn.exec_first::<(i64, Option<i64>), _, _>(&guard, (id,))).await;
        let row = row.map_err(|_| slow(QUICK, BEGIN))?.map_err(|e| classify(&e, BEGIN))?;
        let (owner, seq) = row.ok_or_else(|| gone(&self.commits()))?;
        if owner != self.plan.epoch {
            return Err(Stop::Fail(fenced()));
        }
        let own =
            i64::try_from(delivery.commit.seq).map_err(|_| Error::internal("o número da entrega é grande demais"))?;
        if seq.is_some_and(|s| s >= own) {
            // A confirmação anterior chegou ao banco e a resposta se perdeu.
            self.run(BEGIN, "ROLLBACK").await?;
            self.dirty = false;
            return Ok(Receipt::default());
        }
        let mut bytes = 0;
        for (table, ready) in &mut tables {
            // Ler as colunas dentro da transação também impede que outra pessoa mude a tabela até o fim dela.
            let name = &table.target.table.name;
            if outline(self.session()?, name).await? != table.target.outline {
                return Err(Stop::Changed(Error::unavailable(format!("As colunas de {name} mudaram."))));
            }
            let what = format!("gravar em {name}");
            for (group, ready) in table.groups.iter().zip(ready) {
                bytes += group.items.iter().map(|i| i.rows.get_array_memory_size() as u64).sum::<u64>();
                match ready {
                    Ready::Direct { head, tail, items } => {
                        for (item, (encoded, chunks)) in group.items.iter().zip(items) {
                            let chunks = std::mem::take(chunks);
                            self.send(&what, (head, tail), encoded, chunks, (table.at, item), &mut refused).await?;
                        }
                    }
                    Ready::Staged { stage, first } => {
                        for (i, item) in group.items.iter().enumerate() {
                            self.apply(table, group, item, *first + i, stage, delivery.commit.load, &mut refused)
                                .await?;
                        }
                    }
                }
            }
        }
        let commit = self.settle(delivery, refused, rejects).await?;
        self.confirm(&commit, own).await?;
        self.wrote.extend(tables.iter().map(|(table, _)| table.target.table.name.clone()));
        self.dirty = false;
        Ok(Receipt { bytes })
    }

    /// Passa as linhas de um lote para a tabela, e separa as que o banco recusa.
    #[allow(clippy::too_many_arguments)]
    async fn apply(
        &mut self,
        table: &Prepared,
        group: &Group,
        item: &Item,
        number: usize,
        stage: &str,
        load: i64,
        refused: &mut Vec<RowReject>,
    ) -> Result<(), Stop> {
        let what = format!("gravar em {}", table.target.table.name);
        let commands = Commands::new(table, group, item, stage, number, self.plan.track_load.then_some(load));
        if let Some(sql) = &commands.delete {
            // Uma chave estrangeira pode recusar uma exclusão, então ela também passa pela divisão.
            self.split(&what, std::slice::from_ref(sql), table.at, item, refused).await?;
        }
        for sql in &commands.twins {
            let twin = timeout(COMMAND, self.session()?.conn.query_first::<mysql_async::Row, _>(sql)).await;
            if twin.map_err(|_| slow(COMMAND, &what))?.map_err(|e| classify(&e, &what))?.is_some() {
                return Err(Stop::Fail(table.twin()));
            }
        }
        if let Some(orphans) = &commands.orphans {
            let rows = timeout(COMMAND, self.session()?.conn.query::<u32, _>(orphans)).await;
            for row in rows.map_err(|_| slow(COMMAND, &what))?.map_err(|e| classify(&e, &what))? {
                let reason = format!(
                    "A origem não mandou {}, que não mudou, e a linha não existe no destino. Refaça a carga da tabela.",
                    item.unset.join(", ")
                );
                refused.push(origin(table.at, item, row as usize, reason)?);
            }
        }
        self.split(&what, &commands.steps, table.at, item, refused).await
    }

    /// Roda os comandos nas linhas do lote. Uma faixa com uma linha recusada é dividida e repetida: cada comando dá o
    /// mesmo resultado na segunda vez.
    async fn split(
        &mut self,
        what: &str,
        steps: &[Step],
        table: usize,
        item: &Item,
        refused: &mut Vec<RowReject>,
    ) -> Result<(), Stop> {
        let mut ranges = vec![(0, item.rows.num_rows() - 1)];
        while let Some((low, high)) = ranges.pop() {
            let mut failed = None;
            for Step { head, tail } in steps {
                let sql = format!("{head} AND s._r BETWEEN {low} AND {high}{tail}");
                let done =
                    timeout(COMMAND, self.session()?.conn.query_drop(sql)).await.map_err(|_| slow(COMMAND, what))?;
                if let Err(e) = done {
                    failed = Some(e);
                    break;
                }
            }
            let Some(error) = failed else { continue };
            let Some(reason) = refusal(&error) else { return Err(classify(&error, what)) };
            if low == high {
                refused.push(origin(table, item, low, reason)?);
            } else {
                let middle = low + (high - low) / 2;
                ranges.push((middle + 1, high));
                ranges.push((low, middle));
            }
        }
        Ok(())
    }
}

/// Os comandos que levam um lote da tabela temporária para a de verdade.
struct Commands {
    delete: Option<Step>,
    /// Acham duas chaves diferentes que a coluna do destino trata como a mesma.
    twins: Vec<String>,
    /// Acha as linhas incompletas que não têm par no destino.
    orphans: Option<String>,
    steps: Vec<Step>,
}

impl Commands {
    fn new(table: &Prepared, group: &Group, item: &Item, stage: &str, number: usize, load: Option<i64>) -> Self {
        let Prepared { target, keys, .. } = table;
        let name = target.table.name.sql();
        let batch = format!("s._b = {number}");
        let is_key = |c: &&Bound| keys.contains(&c.name);
        let pairs: Vec<String> = keys.iter().map(|k| format!("t.{0} = s.{0}", ident(k))).collect();
        let pairs = pairs.join(" AND ");
        let loose: Vec<&String> = keys.iter().filter(|k| target.loose.contains(*k)).collect();
        // A comparação do banco acha a linha pelo índice, e esta separa os textos que só se parecem.
        let exact: String =
            loose.iter().map(|k| format!(" AND CAST(t.{0} AS BINARY) = CAST(s.{0} AS BINARY)", ident(k))).collect();
        let mut made = Self { delete: None, twins: Vec::new(), orphans: None, steps: Vec::new() };
        if item.deletes.contains(&true) && !keys.is_empty() {
            let head = format!("DELETE t FROM {stage} s JOIN {name} t ON {pairs}{exact} WHERE {batch} AND s._d = 1");
            made.delete = Some(Step { head, tail: String::new() });
        }
        if !item.deletes.contains(&false) {
            return made;
        }
        if !loose.is_empty() {
            let same: Vec<String> =
                loose.iter().map(|k| format!("CAST(t.{0} AS BINARY) = CAST(s.{0} AS BINARY)", ident(k))).collect();
            made.twins.push(format!(
                "SELECT 1 FROM {stage} s JOIN {name} t ON {pairs} WHERE {batch} AND s._d = 0 AND NOT ({}) LIMIT 1",
                same.join(" AND ")
            ));
            let list: Vec<String> = keys.iter().map(|k| format!("s.{}", ident(k))).collect();
            made.twins.push(format!(
                "SELECT 1 FROM {stage} s WHERE {batch} AND s._d = 0 GROUP BY {} HAVING COUNT(*) > 1 LIMIT 1",
                list.join(", ")
            ));
        }
        let mut names: Vec<String> = group.columns.iter().map(|c| ident(&c.name)).collect();
        let mut values: Vec<String> = names.iter().map(|n| format!("s.{n}")).collect();
        let mut set: Vec<String> =
            group.columns.iter().filter(|c| !is_key(c)).map(|c| format!("t.{0} = s.{0}", ident(&c.name))).collect();
        if let Some(load) = load {
            let column = ident(LOAD_COLUMN);
            set.push(format!("t.{column} = {load}"));
            names.push(column);
            values.push(load.to_string());
        }
        let update = (!set.is_empty() && !keys.is_empty()).then(|| Step {
            head: format!(
                "UPDATE {stage} s JOIN {name} t ON {pairs} SET {} WHERE {batch} AND s._d = 0",
                set.join(", ")
            ),
            tail: String::new(),
        });
        let missing = format!("NOT EXISTS (SELECT 1 FROM {name} t WHERE {pairs})");
        if !item.unset.is_empty() {
            // Sem chave não há como achar a linha que tem o resto do valor.
            let absent = if keys.is_empty() { "TRUE" } else { &missing };
            made.orphans = Some(format!("SELECT s._r FROM {stage} s WHERE {batch} AND s._d = 0 AND {absent}"));
            made.steps.extend(update);
            return made;
        }
        let mut head = format!(
            "INSERT INTO {name} ({}) SELECT {} FROM {stage} s WHERE {batch} AND s._d = 0",
            names.join(", "),
            values.join(", ")
        );
        if !keys.is_empty() {
            // Com outro índice único na tabela, `ON DUPLICATE KEY` trocaria uma linha que não é a da chave.
            made.steps.extend(update);
            head.push_str(&format!(" AND {missing}"));
        }
        made.steps.push(Step { head, tail: " ORDER BY s._r".into() });
        made
    }
}

/// O motivo, quando o banco recusou o dado e não o pedido.
fn refusal(e: &mysql_async::Error) -> Option<String> {
    match e {
        // `45000` é o que um gatilho usa para recusar uma linha, com o número que ele quiser.
        mysql_async::Error::Server(said) if is_data(said.code) || said.state == "45000" => Some(data_reason(said)),
        _ => None,
    }
}

fn fenced() -> Error {
    Error::fenced("Outro worker assumiu este pipeline. Nada mais foi gravado por este.")
}

fn gone(commits: &str) -> Error {
    Error::invalid(format!("A linha deste pipeline sumiu de {commits}.")).with_fix("Pare e inicie o pipeline de novo.")
}

pub fn grant_write(database: &str, user: &str) -> String {
    format!(
        "Execute:\nGRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, CREATE TEMPORARY TABLES ON {}.* TO '{user}'@'%';",
        ident(database)
    )
}

impl Target {
    /// A tabela tem um índice único com exatamente estas colunas.
    fn indexed(&self, keys: &[String]) -> bool {
        self.table.unique.iter().any(|u| covers(u, keys))
    }

    /// A chave é o único motivo para o banco ver uma linha como repetida.
    fn only_key(&self, keys: &[String]) -> bool {
        matches!(self.table.unique.as_slice(), [one] if covers(one, keys))
    }

    /// Uma coluna com o tipo exato do destino, sem as regras dela.
    fn definition(&self, name: &str) -> Result<String> {
        let column =
            self.table.column(name).ok_or_else(|| Error::internal(format!("a coluna {name} saiu do destino")))?;
        let text = match self.collations.get(&column.name) {
            // Um tipo com conjunto próprio, como JSON, não aceita o complemento.
            Some((charset, collation)) if matches!(column.kind, Kind::Text | Kind::Enum(_) | Kind::Set(_)) => {
                format!(" CHARACTER SET {charset} COLLATE {collation}")
            }
            _ => String::new(),
        };
        Ok(format!("{} {}{text} NULL", ident(name), column.native))
    }
}

fn covers(unique: &crate::tables::Unique, keys: &[String]) -> bool {
    unique.whole && unique.columns.len() == keys.len() && keys.iter().all(|k| unique.columns.contains(k))
}

impl Prepared {
    /// Informa se as linhas podem ir direto: inteiras, sem exclusão e com uma chave que o banco compara como nós.
    fn straight(&self) -> bool {
        let whole = self.groups.iter().flat_map(|g| &g.items).all(|i| i.unset.is_empty() && !i.deletes.contains(&true));
        whole
            && (self.keys.is_empty()
                || (self.target.only_key(&self.keys) && !self.keys.iter().any(|k| self.target.loose.contains(k))))
    }

    /// O fim do comando direto: troca a linha que já existe.
    fn overwrite(&self, group: &Group, load: Option<i64>) -> String {
        let Some(first) = self.keys.first() else { return String::new() };
        let mut set: Vec<String> = group
            .columns
            .iter()
            .filter(|c| !self.keys.contains(&c.name))
            .map(|c| format!("{0} = VALUES({0})", ident(&c.name)))
            .collect();
        set.extend(load.map(|load| format!("{} = {load}", ident(LOAD_COLUMN))));
        if set.is_empty() {
            set.push(format!("{0} = {0}", ident(first)));
        }
        format!(" ON DUPLICATE KEY UPDATE {}", set.join(", "))
    }

    fn twin(&self) -> Error {
        let keys = self.keys.iter().filter(|k| self.target.loose.contains(*k));
        let names: Vec<&str> = keys.map(String::as_str).collect();
        let table = &self.target.table;
        let change = names.first().and_then(|k| table.column(k)).map_or_else(String::new, |c| {
            format!(
                "\nALTER TABLE {} MODIFY {} {} CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL;",
                table.name.sql(),
                ident(&c.name),
                c.native
            )
        });
        Error::invalid(format!(
            "Duas chaves diferentes seriam a mesma linha em {}: a coluna {} ignora maiúsculas, acentos ou espaços no fim.",
            table.name,
            names.join(", ")
        ))
        .with_fix(format!("Deixe a coluna comparar o texto exato e inicie o pipeline de novo:{change}"))
    }
}

/// Acrescenta a cada linha o lugar dela na entrega. A compactação tira linhas, e uma recusa precisa citar a original.
fn numbered(batch: usize, changes: &ChangeBatch) -> Result<ChangeBatch> {
    let rows = normalize(&changes.rows)?;
    let base = (batch as i64) << 32;
    let numbers: ArrayRef = Arc::new(Int64Array::from_iter_values((0..rows.num_rows() as i64).map(|r| base | r)));
    let mut fields = rows.schema_ref().fields().to_vec();
    fields.push(Arc::new(Field::new(ROW, DataType::Int64, false)));
    let mut columns = rows.columns().to_vec();
    columns.push(numbers);
    Ok(ChangeBatch { rows: RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?, ..changes.clone() })
}

fn origin(table: usize, item: &Item, row: usize, reason: String) -> Result<RowReject> {
    let numbers = item.rows.column_by_name(ROW).ok_or_else(|| Error::internal("um lote perdeu o número das linhas"))?;
    let number = numbers.as_primitive::<Int64Type>().value(row);
    Ok(RowReject { table, batch: (number >> 32) as usize, row: (number & 0xFFFF_FFFF) as usize, reason })
}

/// Lê uma tabela do destino. `None`: o servidor respondeu que ela não existe.
async fn read_target(session: &mut Session, name: &TableName) -> Result<Option<Target>, Stop> {
    // `TINYINT(1)` como número: a coluna guarda qualquer número de um byte.
    let reading = Reading { tinyint1_as_number: true, ..Reading::default() };
    let Some(table) = search(session, std::slice::from_ref(name), reading).await?.0.pop() else { return Ok(None) };
    let what = format!("ler a tabela {name}");
    let sql = "SELECT CONVERT(COLUMN_NAME USING utf8mb4), CHARACTER_SET_NAME, COLLATION_NAME FROM information_schema.COLUMNS \
               WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLLATION_NAME IS NOT NULL";
    let params = (table.name.database.clone(), table.name.name.clone());
    let rows: Vec<(String, String, String)> = session.rows(&what, sql, params).await?;
    let collations: HashMap<String, (String, String)> = rows.into_iter().map(|(n, s, c)| (n, (s, c))).collect();
    let strict = |name: &String, collation: &String| {
        let kind = table.column(name).map(|c| (&c.kind, c.native.to_ascii_lowercase().starts_with("char")));
        match kind {
            // Só um dos nomes da lista chega aqui.
            Some((Kind::Enum(_) | Kind::Set(_), _)) => true,
            // `CHAR` já recusa um espaço no fim, e é só ele que estas ordens ignoram.
            Some((_, true)) => collation.ends_with("_bin"),
            _ => collation == "utf8mb4_0900_bin",
        }
    };
    let loose =
        collations.iter().filter(|(name, (_, collation))| !strict(name, collation)).map(|(n, _)| n.clone()).collect();
    let outline = outline(session, &table.name).await?;
    Ok(Some(Target { table, loose, collations, outline }))
}

/// Um resumo das colunas de agora: nome, tipo, tamanho e casas.
async fn outline(session: &mut Session, name: &TableName) -> Result<u64, Stop> {
    let what = format!("ler as colunas de {name}");
    let read = async {
        let found = session.conn.query_iter(format!("SELECT * FROM {} LIMIT 0", name.sql())).await?;
        let columns = found.columns();
        found.drop_result().await?;
        Ok(columns)
    };
    let columns = timeout(QUICK, read).await.map_err(|_| slow(QUICK, &what))?.map_err(|e| classify(&e, &what))?;
    let parts: Vec<String> = columns
        .iter()
        .flat_map(|all| all.iter())
        .map(|c| {
            format!("{} {:?} {} {} {:?}", c.name_str(), c.column_type(), c.column_length(), c.decimals(), c.flags())
        })
        .collect();
    Ok(digest(parts.iter().map(String::as_str)))
}

impl MyDestination {
    /// Desfaz e troca a conexão. As tabelas temporárias somem com ela.
    async fn abandon(&mut self) {
        if let Some(mut session) = self.session.take() {
            // Sem resposta, há um comando no meio, e quem encerra a conexão é o servidor.
            if let Ok(Ok(())) = timeout(Duration::from_secs(5), session.conn.query_drop("ROLLBACK")).await {
                session.close().await;
            }
        }
        self.forget_session();
    }

    /// Avisa o motor das recusas e devolve as contas certas.
    async fn settle(
        &mut self,
        delivery: &Delivery,
        mut refused: Vec<RowReject>,
        sink: &dyn RejectSink,
    ) -> Result<Commit> {
        if refused.is_empty() {
            return Ok(delivery.commit.clone());
        }
        refused.sort_by_key(|r| (r.table, r.batch, r.row));
        let rows: Vec<Place> = refused.iter().map(|r| (r.table, r.batch, r.row)).collect();
        if let Some((_, commit)) = self.refused.as_ref().filter(|(old, c)| *old == rows && c.seq == delivery.commit.seq)
        {
            return Ok(commit.clone());
        }
        let commit = sink.reject(refused).await?;
        self.refused = Some((rows, commit.clone()));
        Ok(commit)
    }

    /// Grava a posição e confirma. A linha está travada desde o começo da transação, então a época ainda é a nossa.
    async fn confirm(&mut self, commit: &Commit, seq: i64) -> Result<(), Stop> {
        const WHAT: &str = "confirmar a entrega";
        let json = |v: serde_json::Result<String>| v.map_err(|_| Error::internal("as contas não viraram JSON"));
        let (position, totals) =
            (json(serde_json::to_string(&commit.position))?, json(serde_json::to_string(&commit.totals))?);
        let sql = format!(
            "UPDATE {} SET writer = {}, seq = {seq}, position = {}, totals = {}, `load` = {}, at = '{}' WHERE pipeline = {}",
            self.commits(),
            self.plan.epoch,
            literal(&position),
            literal(&totals),
            commit.load,
            commit.at.format("%Y-%m-%d %H:%M:%S%.6f"),
            literal(self.plan.pipeline.id.as_str()),
        );
        self.run(WHAT, sql).await?;
        self.run(WHAT, "COMMIT").await
    }

    /// Apaga as linhas de cargas antigas de uma tabela, em transações pequenas.
    async fn sweep_table(&mut self, name: &TableName, keys: &[String], load: i64) -> Result<u64, Stop> {
        const WHAT: &str = "apagar as linhas antigas";
        let table = name.sql();
        let old = format!("{} < {load}", ident(LOAD_COLUMN));
        // Sem chave, as linhas antigas são as primeiras da tabela, e cada comando já começa nelas.
        let mut delete = format!("DELETE FROM {table} WHERE {old} LIMIT {SWEEP_STEP}");
        let mut last = u64::MAX;
        let list = TableName::new(&self.settings.database, "_pipedeck_old").sql();
        if !keys.is_empty() {
            // Uma lista das chaves evita ler a tabela inteira de novo a cada parte.
            let Some(target) = read_target(self.session()?, name).await? else { return Ok(0) };
            let columns: Vec<String> = keys.iter().map(|k| target.definition(k)).collect::<Result<_>>()?;
            self.run(WHAT, format!("DROP TEMPORARY TABLE IF EXISTS {list}")).await?;
            let columns = columns.join(", ");
            self.run(WHAT, format!("CREATE TEMPORARY TABLE {list} (_n BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY, {columns}) ENGINE = InnoDB")).await?;
            let names = idents(keys);
            let fill = format!("INSERT INTO {list} ({names}) SELECT {names} FROM {table} WHERE {old}");
            let filled = timeout(SWEEP, self.session()?.conn.query_drop(fill)).await;
            filled.map_err(|_| slow(SWEEP, WHAT))?.map_err(|e| classify(&e, WHAT))?;
            let pairs: Vec<String> = keys.iter().map(|k| format!("t.{0} = o.{0}", ident(k))).collect();
            delete = format!("DELETE t FROM {list} o JOIN {table} t ON {} WHERE t.{old}", pairs.join(" AND "));
            let end = self.session()?.value(WHAT, &format!("SELECT MAX(_n) FROM {list}"), ()).await?;
            last = end.unwrap_or(0);
        }
        let guard = format!(
            "SELECT epoch FROM {} WHERE pipeline = {} FOR UPDATE",
            self.commits(),
            literal(self.plan.pipeline.id.as_str())
        );
        let (mut removed, mut from) = (0, 0);
        while from < last {
            self.run(WHAT, "START TRANSACTION").await?;
            let owner = timeout(QUICK, self.session()?.conn.query_first::<i64, _>(&guard)).await;
            let owner = owner.map_err(|_| slow(QUICK, WHAT))?.map_err(|e| classify(&e, WHAT))?;
            if owner != Some(self.plan.epoch) {
                return Err(Stop::Fail(fenced()));
            }
            let sql = if keys.is_empty() {
                delete.clone()
            } else {
                format!("{delete} AND o._n > {from} AND o._n <= {}", from + SWEEP_STEP)
            };
            self.run(WHAT, sql).await?;
            let count = self.session()?.conn.affected_rows();
            self.run(WHAT, "COMMIT").await?;
            removed += count;
            if keys.is_empty() && count == 0 {
                break;
            }
            from += if keys.is_empty() { 0 } else { SWEEP_STEP };
        }
        if !keys.is_empty() {
            self.run(WHAT, format!("DROP TEMPORARY TABLE IF EXISTS {list}")).await?;
        }
        Ok(removed)
    }

    async fn sweep_all(&mut self, load: i64, confirmed: bool) -> Result<Sweep, Stop> {
        const WHAT: &str = "contar as linhas antigas";
        self.connect().await?;
        self.dirty = true;
        if self.owner().await?.0 != self.plan.epoch {
            return Err(Stop::Fail(fenced()));
        }
        let mut tables: BTreeMap<TableName, Vec<String>> = BTreeMap::new();
        for stream in &self.plan.streams {
            tables.insert(TableName::parse(&stream.target, &self.settings.database)?, stream.keys.clone());
        }
        let mut stale = Vec::new();
        for (name, keys) in tables {
            // Uma carga sem linhas não cria a tabela nem a coluna, e aí não há o que limpar.
            let Some(target) = read_target(self.session()?, &name).await? else {
                if self.has_rows(&name) {
                    return Err(Stop::Fail(vanished(&name.to_string())));
                }
                continue;
            };
            if target.table.column(LOAD_COLUMN).is_none() {
                continue;
            }
            let column = ident(LOAD_COLUMN);
            let sql = format!("SELECT COUNT({column}), COUNT(IF({column} < {load}, 1, NULL)) FROM {}", name.sql());
            let counted = timeout(SWEEP, self.session()?.conn.query_first::<(i64, i64), _>(sql)).await;
            let counted = counted.map_err(|_| slow(SWEEP, WHAT))?.map_err(|e| classify(&e, WHAT))?;
            let (total, old) = counted.unwrap_or_default();
            if !confirmed && Sweep::too_many(total.unsigned_abs(), old.unsigned_abs(), keys.is_empty()) {
                self.dirty = false;
                return Ok(Sweep {
                    removed: 0,
                    held: Some(Sweep::loss(old.unsigned_abs(), total.unsigned_abs(), "linhas", &name)),
                });
            }
            if old > 0 {
                stale.push((name, keys));
            }
        }
        let mut removed = 0;
        for (name, keys) in stale {
            removed += self.sweep_table(&name, &keys, load).await?;
        }
        self.dirty = false;
        Ok(Sweep { removed, held: None })
    }
}

#[async_trait]
impl Destination for MyDestination {
    fn tuning(&self) -> Tuning {
        Tuning { rows: 65_536, bytes: 32 << 20, wait: Duration::from_millis(200) }
    }

    async fn recover(&mut self) -> Result<Option<Commit>> {
        self.owns = false;
        self.connect().await?;
        self.dirty = true;
        self.ensure_commits().await?;
        let last = self.take_over().await?;
        self.dirty = false;
        self.owns = true;
        Ok(last)
    }

    async fn write(&mut self, delivery: Delivery, rejects: &dyn RejectSink) -> Result<Receipt> {
        let mut pause = Duration::from_millis(200);
        let mut attempt = 1;
        loop {
            let (error, reread) = match self.attempt(&delivery, rejects).await {
                Ok(receipt) => {
                    self.refused = None;
                    return Ok(receipt);
                }
                Err(Stop::Again(e)) => (e, false),
                Err(Stop::Changed(e)) => (e, true),
                Err(Stop::Fail(e)) => {
                    self.abandon().await;
                    return Err(e);
                }
            };
            self.abandon().await;
            // Uma estrutura que muda uma vez se resolve lendo de novo. Mais que isso é um erro de verdade.
            if attempt >= if reread { 3 } else { ATTEMPTS } {
                return Err(error);
            }
            tracing::warn!(pipeline = %self.plan.pipeline.slug, attempt, error = %error, "repete uma entrega no MySQL");
            sleep(pause).await;
            pause = (pause * 2).min(Duration::from_secs(10));
            attempt += 1;
        }
    }

    async fn occupied(&mut self, target: &str) -> Result<bool> {
        self.connect().await?;
        let name = TableName::parse(target, &self.settings.database)?;
        let found = match read_target(self.session()?, &name).await {
            Ok(found) => found,
            Err(Stop::Again(e) | Stop::Changed(e) | Stop::Fail(e)) => return Err(e),
        };
        if found.is_none() {
            return Ok(false);
        }
        let sql = format!("SELECT 1 FROM {} LIMIT 1", name.sql());
        let row: Option<i64> = self.session()?.value("ver se a tabela tem linhas", &sql, ()).await?;
        Ok(row.is_some())
    }

    async fn sweep(&mut self, load: i64, confirmed: bool) -> Result<Sweep> {
        match self.sweep_all(load, confirmed).await {
            Ok(sweep) => Ok(sweep),
            Err(Stop::Again(e) | Stop::Changed(e) | Stop::Fail(e)) => {
                self.abandon().await;
                Err(e)
            }
        }
    }

    async fn close(&mut self) -> Result<()> {
        if let Some(session) = self.session.take().filter(|_| !self.dirty) {
            session.close().await;
        }
        self.forget_session();
        self.settings.settled().await;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tables::{Unique, tests::table};

    /// Uma tabela `id, v` com um lote de uma exclusão e uma gravação.
    fn prepared(keys: &[&str], loose: bool, extra: bool, unset: &[&str], deletes: &[bool]) -> Prepared {
        let mut found = table("t", &[("id", "varchar(9)"), ("v", "varchar(9)")], &["id"]);
        if extra {
            found.unique.push(Unique {
                name: "v".into(),
                columns: vec!["v".into()],
                whole: true,
                nullable: true,
                visible: true,
            });
        }
        let schema =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false), Field::new("v", DataType::Utf8, true)]));
        let columns = schema.fields().iter().zip(&found.columns).map(|(f, c)| bind(f, c).expect("liga")).collect();
        let item = Item {
            rows: RecordBatch::new_empty(schema),
            deletes: deletes.into(),
            unset: unset.iter().map(|u| (*u).to_owned()).collect(),
        };
        Prepared {
            at: 0,
            target: Arc::new(Target {
                table: found,
                loose: if loose { HashSet::from(["id".to_owned()]) } else { HashSet::new() },
                collations: HashMap::new(),
                outline: 0,
            }),
            keys: keys.iter().map(|k| (*k).to_owned()).collect(),
            groups: vec![Group { columns: Arc::new(columns), items: vec![item] }],
        }
    }

    fn commands(p: &Prepared, load: Option<i64>) -> Commands {
        Commands::new(p, &p.groups[0], &p.groups[0].items[0], "s0", 3, load)
    }

    #[test]
    fn linhas_inteiras_vao_direto_e_trocam_pela_chave() {
        let p = prepared(&["id"], false, false, &[], &[false]);
        assert!(p.straight());
        assert_eq!(
            p.overwrite(&p.groups[0], Some(4)),
            " ON DUPLICATE KEY UPDATE `v` = VALUES(`v`), `_pipedeck_load` = 4"
        );
        assert!(prepared(&[], true, true, &[], &[false]).straight(), "sem chave, só acrescenta");
    }

    #[test]
    fn caminho_direto_so_vale_quando_so_a_chave_repete() {
        assert!(!prepared(&["id"], false, true, &[], &[false]).straight(), "outro índice único");
        assert!(!prepared(&["id"], true, false, &[], &[false]).straight(), "chave que ignora maiúsculas");
        assert!(!prepared(&["id"], false, false, &["v"], &[false]).straight(), "linha incompleta");
        assert!(!prepared(&["id"], false, false, &[], &[false, true]).straight(), "exclusão");
        assert!(!prepared(&["v"], false, false, &[], &[false]).straight(), "chave sem índice");
    }

    #[test]
    fn passagem_apaga_atualiza_e_insere_o_que_falta() {
        let made = commands(&prepared(&["id"], false, true, &[], &[true, false]), Some(4));
        assert_eq!(
            made.delete.expect("exclusão").head,
            "DELETE t FROM s0 s JOIN `loja`.`t` t ON t.`id` = s.`id` WHERE s._b = 3 AND s._d = 1"
        );
        assert!(made.twins.is_empty() && made.orphans.is_none());
        assert_eq!(made.steps.len(), 2);
        assert!(made.steps[0].head.contains("SET t.`v` = s.`v`, t.`_pipedeck_load` = 4 WHERE"));
        assert!(made.steps[1].head.contains("NOT EXISTS (SELECT 1 FROM `loja`.`t` t WHERE t.`id` = s.`id`)"));
    }

    #[test]
    fn chave_que_ignora_maiusculas_so_apaga_o_texto_exato_e_procura_gemeas() {
        let made = commands(&prepared(&["id"], true, false, &[], &[true, false]), None);
        assert!(made.delete.expect("exclusão").head.contains("CAST(t.`id` AS BINARY) = CAST(s.`id` AS BINARY)"));
        assert_eq!(made.twins.len(), 2);
    }

    #[test]
    fn valor_ausente_so_atualiza_e_procura_a_linha_que_falta() {
        let made = commands(&prepared(&["id"], false, false, &["body"], &[false]), None);
        assert!(made.orphans.expect("procura").contains("NOT EXISTS"));
        assert!(made.steps.iter().all(|s| !s.head.starts_with("INSERT")));
    }
}
