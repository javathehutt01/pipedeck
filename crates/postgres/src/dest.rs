//! O destino: dados e posição na mesma transação.
//!
//! Uma entrega vai inteira para uma tabela de passagem por `COPY` e de lá para as tabelas. Se o banco recusa uma
//! linha, a faixa é dividida ao meio até a linha ficar sozinha, e o resto entra.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    ops::Range,
    pin::pin,
    sync::Arc,
    time::Duration,
};

use arrow::{
    array::{ArrayRef, AsArray, Int64Array, RecordBatch},
    datatypes::{DataType, Field, FieldRef, Int64Type, Schema},
};
use async_trait::async_trait;
use futures::{
    SinkExt,
    future::{join, join_all},
};
use pipedeck_core::{
    ChangeBatch, Commit, Error, Op, Position, Result,
    change::{LOAD_COLUMN, RESERVED_PREFIX},
    compact::last_per_key,
    driver::{
        Delivery, Destination, DestinationPlan, Receipt, RejectSink, RowReject, Sweep, TableChanges, Tuning, vanished,
    },
};
use tokio::time::{sleep, timeout};
use tokio_postgres::types::{ToSql, Type};

use crate::{
    conn::{QUICK, Session, Settings, Side},
    encode::{Bound, Encoded, Existing, Part, Shape, bind, create_type, encode, normalize},
    names::{TableName, check_name, ident},
    problem::{Said, data_reason, explain, is_conflict, is_data, lost_connection, slow, within},
};

/// Guarda quem é o dono de cada pipeline e a última entrega.
pub const COMMITS: &str = "_pipedeck_commits";
/// De onde uma linha veio: o lote e a posição nele, antes da compactação.
const ROW: &str = "_pipedeck_row";
/// O maior tempo de um comando. O servidor cancela antes, em 15 minutos.
const COMMAND: Duration = Duration::from_secs(16 * 60);
const SWEEP: Duration = Duration::from_secs(2 * 60 * 60);
const ATTEMPTS: u32 = 7;
/// Tabelas de passagem abertas na sessão. Cada uma custa um pouco em toda confirmação.
const MAX_STAGES: usize = 48;

pub struct PgDestination {
    settings: Settings,
    plan: DestinationPlan,
    schema: String,
    session: Option<Session>,
    version: i32,
    /// `recover` já passou.
    owns: bool,
    /// Uma transação ficou aberta porque alguém desistiu de esperar no meio.
    dirty: bool,
    stages: HashMap<String, String>,
    made: usize,
    targets: HashMap<TableName, Arc<Target>>,
    /// As tabelas que já receberam linhas nesta carga. Se uma delas sumir, criar outra esconderia a falta das linhas.
    filled: HashSet<TableName>,
    /// O banco recusou um dado antes de ele chegar às tabelas. A entrega vai em pedaços, para achar a linha.
    sift: bool,
    /// A última resposta do motor sobre linhas recusadas, para uma repetição não perguntar de novo.
    refused: Option<(Vec<Place>, Commit)>,
}

/// Onde uma linha está na entrega: a tabela, o lote e a posição.
type Place = (usize, usize, usize);

/// Uma tabela do destino como ela está agora.
struct Target {
    name: TableName,
    columns: BTreeMap<String, Existing>,
    /// Os conjuntos de colunas com regra única que o `ON CONFLICT` aceita.
    unique: Vec<Vec<String>>,
    /// Vazia. Enquanto só entram linhas novas, elas vão direto, sem a tabela de passagem.
    empty: bool,
}

/// Linhas com o mesmo caminho até a tabela.
struct Group {
    columns: Vec<Bound>,
    items: Vec<Item>,
}

struct Item {
    rows: RecordBatch,
    deletes: Vec<bool>,
    unset: Arc<[String]>,
}

struct Prepared {
    /// Posição na entrega.
    at: usize,
    target: Arc<Target>,
    keys: Vec<String>,
    /// Em ordem. Cada grupo entra depois do anterior.
    groups: Arc<Vec<Group>>,
}

/// O que fazer depois de uma falha no meio de uma transação.
enum Stop {
    /// Repetir a transação inteira.
    Again(Error),
    /// A tabela não é mais a que foi lida. Ler de novo e repetir.
    Changed(Error),
    /// Um dado não entrou nem na tabela de passagem. Repetir, separando as linhas.
    Sift(Error),
    Fail(Error),
}

impl From<Error> for Stop {
    fn from(e: Error) -> Self {
        Self::Fail(e)
    }
}

fn classify(e: &tokio_postgres::Error, what: &str) -> Stop {
    let error = explain(e, what);
    if lost_connection(e) {
        return Stop::Again(error);
    }
    match e.as_db_error().map(|d| d.code().code().to_owned()) {
        Some(code) if is_conflict(&code) => Stop::Again(error),
        // Tabela, coluna ou regra única que sumiu, ou um tipo que mudou.
        Some(code) if matches!(code.as_str(), "42P01" | "42703" | "42P10" | "42804" | "0A000") => Stop::Changed(error),
        _ => Stop::Fail(error),
    }
}

impl PgDestination {
    pub fn new(settings: Settings, schema: String, plan: DestinationPlan) -> Self {
        // Um nome ruim já deu erro, ou vai dar, na gravação.
        let filled = plan.written.iter().filter_map(|t| TableName::parse(t, &schema).ok()).collect();
        let application: String = format!("pipedeck:{}", plan.pipeline.id).chars().take(60).collect();
        Self {
            settings: settings.named(application),
            plan,
            schema,
            session: None,
            version: 0,
            owns: false,
            dirty: false,
            stages: HashMap::new(),
            made: 0,
            targets: HashMap::new(),
            filled,
            sift: false,
            refused: None,
        }
    }

    fn commits(&self) -> String {
        format!("{}.{}", ident(&self.schema), ident(COMMITS))
    }

    fn forget_session(&mut self) {
        self.session = None;
        self.dirty = false;
        self.stages.clear();
        self.targets.clear();
    }

    async fn connect(&mut self) -> Result<()> {
        if self.dirty || self.session.as_ref().is_some_and(|s| s.client.is_closed()) {
            self.forget_session();
        }
        if self.session.is_none() {
            // Quem lê isto antes de `recover` ainda não tem a tabela de controle, e `recover` faz a mesma limpeza.
            let session = self.settings.connect(Side::Destination).await?;
            let version = "SELECT current_setting('server_version_num')::int4";
            self.version = session.value("ler a versão do servidor", version, &[]).await?;
            self.session = Some(session);
            if self.owns {
                self.reclaim().await?;
            }
        }
        Ok(())
    }

    /// Depois de uma queda, um comando nosso pode continuar no servidor e segurar as linhas. Só o dono pode encerrar:
    /// as conexões do dono novo têm o mesmo nome.
    async fn reclaim(&self) -> Result<()> {
        let sql = format!("SELECT epoch FROM {} WHERE pipeline = $1", self.commits());
        let rows = self.session()?.rows("conferir o dono do destino", &sql, &[&self.plan.pipeline.id]).await?;
        let owner = rows.first().map(|r| r.try_get::<_, i64>(0)).transpose();
        if owner.map_err(|e| explain(&e, "conferir o dono do destino"))? != Some(self.plan.epoch) {
            return Err(fenced());
        }
        self.evict().await
    }

    fn session(&self) -> Result<&Session> {
        self.session.as_ref().ok_or_else(|| Error::internal("o destino não está conectado"))
    }

    /// Cria o esquema e a tabela de controle, se eles não existem.
    async fn ensure_commits(&self) -> Result<()> {
        const WHAT: &str = "criar a tabela de controle";
        let session = self.session()?;
        let exists: bool = session.value(WHAT, "SELECT to_regclass($1) IS NOT NULL", &[&self.commits()]).await?;
        if exists {
            return Ok(());
        }
        ensure_schema(session, &self.schema).await?;
        let sql = format!(
            "CREATE TABLE IF NOT EXISTS {} (pipeline text PRIMARY KEY, name text NOT NULL, epoch bigint NOT NULL, \
             writer bigint, seq bigint, position json, totals json, load bigint, at timestamptz)",
            self.commits()
        );
        let mut made = session.client.batch_execute(&sql).await;
        // Dois pipelines que começam juntos podem se esbarrar no catálogo.
        if made.as_ref().is_err_and(|e| e.code().is_some_and(|c| c.code().starts_with("23"))) {
            made = session.client.batch_execute(&sql).await;
        }
        made.map_err(|e| {
            explain(&e, WHAT).with_fix(format!(
                "Dê a permissão:\nGRANT USAGE, CREATE ON SCHEMA {} TO <usuário>;",
                ident(&self.schema)
            ))
        })
    }

    /// Derruba o que um worker antigo deixou aberto. Ele perde a transação e, ao voltar, vê que não é mais o dono.
    async fn evict(&self) -> Result<()> {
        let sql = "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity \
                   WHERE application_name = $1 AND pid <> pg_backend_pid() AND usename = current_user";
        let count: i64 =
            self.session()?.value("encerrar uma conexão antiga", sql, &[&self.settings.application]).await?;
        if count > 0 {
            tracing::info!(pipeline = %self.plan.pipeline.slug, count, "encerrou conexões de um worker antigo no destino");
        }
        Ok(())
    }

    async fn take_over(&self) -> Result<Option<Commit>> {
        const WHAT: &str = "assumir o destino";
        let session = self.session()?;
        let sql = format!(
            "INSERT INTO {} AS c (pipeline, name, epoch) VALUES ($1, $2, $3) ON CONFLICT (pipeline) DO UPDATE \
             SET epoch = EXCLUDED.epoch, name = EXCLUDED.name WHERE c.epoch <= EXCLUDED.epoch \
             RETURNING writer, seq, position::text, totals::text, load, at",
            self.commits()
        );
        let params: [&(dyn ToSql + Sync); 3] = [&self.plan.pipeline.id, &self.plan.pipeline.slug, &self.plan.epoch];
        // Uma transação antiga que está confirmando segura a linha. A espera curta dá chance de ela terminar.
        session.run(WHAT, "SET lock_timeout = '5s'").await?;
        let mut done = timeout(QUICK, session.client.query_opt(&sql, &params)).await.map_err(|_| slow(QUICK, WHAT))?;
        if done.as_ref().is_err_and(|e| e.code().is_some_and(|c| c.code() == "55P03")) {
            self.evict().await?;
            done = timeout(QUICK, session.client.query_opt(&sql, &params)).await.map_err(|_| slow(QUICK, WHAT))?;
        }
        let row = done.map_err(|e| explain(&e, WHAT))?.ok_or_else(fenced)?;
        session.run(WHAT, "SET lock_timeout = '30s'").await?;
        self.evict().await?;
        let read = || -> Result<_, tokio_postgres::Error> {
            let (Some(seq), Some(position), Some(totals)) = (
                row.try_get::<_, Option<i64>>(1)?,
                row.try_get::<_, Option<String>>(2)?,
                row.try_get::<_, Option<String>>(3)?,
            ) else {
                return Ok(None);
            };
            let (writer, load, at): (Option<i64>, Option<i64>, _) = (row.try_get(0)?, row.try_get(4)?, row.try_get(5)?);
            Ok(Some((writer.unwrap_or(0), seq, position, totals, load.unwrap_or(0), at)))
        };
        let Some((epoch, seq, position, totals, load, at)) = read().map_err(|e| explain(&e, WHAT))? else {
            return Ok(None);
        };
        let broken = |_| Error::internal(format!("a última entrega gravada em {} não pôde ser lida", self.commits()));
        Ok(Some(Commit {
            epoch,
            seq: u64::try_from(seq).unwrap_or(0),
            position: Position(serde_json::from_str(&position).map_err(broken)?),
            totals: serde_json::from_str(&totals).map_err(broken)?,
            load,
            at,
        }))
    }

    /// Lê a tabela e cria o que falta: a tabela, ou as colunas novas. Nunca apaga nem estreita uma coluna.
    async fn prepare_target(&mut self, changes: &TableChanges, fields: &[FieldRef]) -> Result<Arc<Target>, Stop> {
        let name = TableName::parse(&changes.target, &self.schema)?;
        let mut wanted: Vec<(String, String)> = Vec::new();
        let known = self.targets.get(&name).cloned();
        let ready = |t: &Target| {
            fields.iter().all(|f| t.columns.contains_key(f.name()))
                && (!self.plan.track_load || t.columns.contains_key(LOAD_COLUMN))
        };
        if let Some(target) = known.filter(|t| ready(t)) {
            return Ok(target);
        }
        for field in fields {
            check_name(field.name())?;
            if field.name().starts_with(RESERVED_PREFIX) {
                return Err(Stop::Fail(
                    Error::invalid(format!("A coluna {} usa um nome que o Pipedeck reserva.", field.name()))
                        .with_fix("Mude o nome da coluna em uma etapa."),
                ));
            }
            wanted.push((field.name().clone(), create_type(field)?));
        }
        if let Some(key) = changes.keys.iter().find(|k| !wanted.iter().any(|(n, _)| n == *k)) {
            return Err(Stop::Fail(
                Error::invalid(format!("A chave {key} não existe no que chega a {name}."))
                    .with_fix("Escolha outra chave ou mantenha esta coluna nas etapas."),
            ));
        }
        if self.plan.track_load {
            wanted.push((LOAD_COLUMN.to_owned(), "bigint".to_owned()));
        }
        let session = self.session()?;
        let mut target = read_target(session, &name).await?;
        if target.is_none() {
            if self.filled.contains(&name) {
                return Err(Stop::Fail(vanished(&name.to_string())));
            }
            ensure_schema(session, &name.schema).await?;
        }
        let sql = match &target {
            None => {
                let mut parts: Vec<String> = wanted
                    .iter()
                    .map(|(n, t)| {
                        format!("{} {t}{}", ident(n), if changes.keys.contains(n) { " NOT NULL" } else { "" })
                    })
                    .collect();
                if !changes.keys.is_empty() {
                    parts.push(format!("PRIMARY KEY ({})", idents(&changes.keys)));
                }
                Some(format!("CREATE TABLE IF NOT EXISTS {} ({})", name.sql(), parts.join(", ")))
            }
            Some(target) => {
                let missing: Vec<String> = wanted
                    .iter()
                    .filter(|(n, _)| !target.columns.contains_key(n))
                    .map(|(n, t)| format!("ADD COLUMN IF NOT EXISTS {} {t}", ident(n)))
                    .collect();
                (!missing.is_empty()).then(|| format!("ALTER TABLE {} {}", name.sql(), missing.join(", ")))
            }
        };
        if let Some(sql) = sql {
            let what = format!("preparar a tabela {name}");
            // A posse é conferida na mesma transação: um worker antigo não muda a estrutura.
            let guard = format!("SELECT epoch FROM {} WHERE pipeline = $1 FOR SHARE", self.commits());
            let run = async {
                session.client.batch_execute("BEGIN").await?;
                let row = session.client.query_opt(&guard, &[&self.plan.pipeline.id]).await?;
                let owner = row.map(|r| r.try_get::<_, i64>(0)).transpose()?;
                if owner == Some(self.plan.epoch) {
                    session.client.batch_execute(&sql).await?;
                    session.client.batch_execute("COMMIT").await?;
                }
                Ok::<_, tokio_postgres::Error>(owner)
            };
            match timeout(COMMAND, run).await.map_err(|_| slow(COMMAND, &what))? {
                Ok(owner) if owner == Some(self.plan.epoch) => {}
                Ok(_) => return Err(Stop::Fail(fenced())),
                Err(e) => {
                    let mut stop = classify(&e, &what);
                    if let Stop::Fail(error) = &mut stop {
                        error.fix = Some(format!("Dê a permissão ao usuário, ou execute:\n{sql};"));
                    }
                    return Err(stop);
                }
            }
            target = read_target(session, &name).await?;
        }
        let target = target.ok_or_else(|| Error::unavailable(format!("A tabela {name} sumiu do destino.")))?;
        let arriving: HashSet<&str> = wanted.iter().map(|(n, _)| n.as_str()).collect();
        let unset: HashSet<&str> = changes.batches.iter().flat_map(|b| b.unset.iter()).map(String::as_str).collect();
        let absent =
            |c: &&Existing| c.required && !arriving.contains(c.name.as_str()) && !unset.contains(c.name.as_str());
        if let Some(column) = target.columns.values().find(absent) {
            return Err(Stop::Fail(
                Error::invalid(format!("A coluna {} de {name} é obrigatória, e nada chega para ela.", column.name))
                    .with_fix(format!(
                        "Mande a coluna, ou execute:\nALTER TABLE {} ALTER COLUMN {} DROP NOT NULL;",
                        name.sql(),
                        ident(&column.name)
                    )),
            ));
        }
        if !changes.keys.is_empty() && !target.accepts_conflict(&changes.keys) {
            tracing::warn!(table = %name, "a tabela não tem regra única na chave, e a gravação fica mais lenta");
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
                let Some(existing) = target.columns.get(field.name()) else {
                    return Err(Stop::Changed(Error::unavailable(format!("As colunas de {} mudaram.", target.name))));
                };
                // O banco calcula esta coluna, e não aceita outro valor.
                if existing.generated {
                    continue;
                }
                if existing.always_identity && !keys.contains(field.name()) {
                    return Err(Stop::Fail(
                        Error::invalid(format!(
                            "A coluna {} de {} só aceita valores do banco.",
                            existing.name, target.name
                        ))
                        .with_fix(format!(
                            "Execute:\nALTER TABLE {} ALTER COLUMN {} SET GENERATED BY DEFAULT;",
                            target.name.sql(),
                            ident(&existing.name)
                        )),
                    ));
                }
                columns.push(bind(field, existing)?);
            }
            let deletes = batch.ops.values().iter().map(|op| *op == Op::Delete as u8).collect();
            let item = Item { rows: batch.rows, deletes, unset: batch.unset };
            match groups.last_mut().filter(|g| g.columns == columns) {
                Some(group) => group.items.push(item),
                None => groups.push(Group { columns, items: vec![item] }),
            }
        }
        Ok(Some(Prepared { at, target, keys, groups: Arc::new(groups) }))
    }

    /// Uma tabela de passagem com estas colunas. Ela dura a sessão e esvazia em cada confirmação.
    async fn stage(&mut self, columns: &[Bound]) -> Result<String, Stop> {
        const WHAT: &str = "criar a tabela de passagem";
        let list: Vec<String> = columns.iter().map(|c| format!("{} {}", ident(&c.name), c.stage)).collect();
        let list = list.join(", ");
        if let Some(name) = self.stages.get(&list) {
            return Ok(name.clone());
        }
        let session = self.session()?;
        if self.stages.len() >= MAX_STAGES {
            let names: Vec<&str> = self.stages.values().map(String::as_str).collect();
            let sql = format!("DROP TABLE {}", names.join(", "));
            session.client.batch_execute(&sql).await.map_err(|e| classify(&e, WHAT))?;
        }
        let name = format!("pg_temp._pipedeck_stage_{}", self.made);
        let sql = format!(
            "CREATE TEMP TABLE _pipedeck_stage_{} (_b int4, _r int4, _d bool{}{list}) ON COMMIT DELETE ROWS",
            self.made,
            if columns.is_empty() { "" } else { ", " }
        );
        session.client.batch_execute(&sql).await.map_err(|e| classify(&e, WHAT))?;
        if self.stages.len() >= MAX_STAGES {
            self.stages.clear();
        }
        self.made += 1;
        self.stages.insert(list, name.clone());
        Ok(name)
    }

    /// Uma tentativa da entrega, em uma transação.
    async fn attempt(&mut self, delivery: &Delivery, rejects: &dyn RejectSink) -> Result<Receipt, Stop> {
        const BEGIN: &str = "começar a gravação";
        self.connect().await?;
        // A estrutura muda antes, em outra transação, para a trava dela durar pouco.
        let mut prepared = Vec::with_capacity(delivery.tables.len());
        for (at, changes) in delivery.tables.iter().enumerate() {
            prepared.extend(self.prepare(at, changes).await?);
        }
        self.dirty = true;
        let guard = format!("SELECT epoch, seq FROM {} WHERE pipeline = $1", self.commits());
        let session = self.session()?;
        // Os dois comandos vão na mesma ida: em um banco distante, cada ida e volta custa mais que a gravação.
        let id: [(&(dyn ToSql + Sync), Type); 1] = [(&self.plan.pipeline.id, Type::TEXT)];
        let (begun, row) = timeout(
            QUICK,
            join(
                session.client.batch_execute("BEGIN; SET CONSTRAINTS ALL IMMEDIATE; SET LOCAL enable_seqscan = off"),
                session.client.query_typed_opt(&guard, &id),
            ),
        )
        .await
        .map_err(|_| slow(QUICK, BEGIN))?;
        begun.map_err(|e| classify(&e, BEGIN))?;
        let row = row.map_err(|e| classify(&e, BEGIN))?;
        let row = row.ok_or_else(|| {
            Error::invalid(format!("A linha deste pipeline sumiu de {}.", self.commits()))
                .with_fix("Pare e inicie o pipeline de novo.")
        })?;
        let owner: i64 = row.try_get(0).map_err(|e| explain(&e, BEGIN))?;
        let seq: Option<i64> = row.try_get(1).map_err(|e| explain(&e, BEGIN))?;
        if owner != self.plan.epoch {
            return Err(Stop::Fail(fenced()));
        }
        let own =
            i64::try_from(delivery.commit.seq).map_err(|_| Error::internal("o número da entrega é grande demais"))?;
        if seq.is_some_and(|s| s >= own) {
            // A confirmação anterior chegou ao banco e a resposta se perdeu.
            session.client.batch_execute("ROLLBACK").await.map_err(|e| classify(&e, BEGIN))?;
            self.dirty = false;
            return Ok(Receipt::default());
        }
        let mut refused: Vec<RowReject> = Vec::new();
        let mut bytes = 0;
        for table in &prepared {
            bytes += self.write_table(table, delivery.commit.load, &mut refused).await?;
        }
        let commit = self.settle(delivery, refused, rejects).await?;
        self.confirm(&commit, own).await?;
        self.dirty = false;
        self.filled.extend(prepared.iter().map(|t| t.target.name.clone()));
        Ok(Receipt { bytes })
    }

    /// Desfaz e troca a conexão. As tabelas de passagem criadas na transação somem com ela.
    async fn abandon(&mut self) {
        if let Some(session) = &self.session {
            _ = timeout(Duration::from_secs(5), session.client.batch_execute("ROLLBACK")).await;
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
        let rows: Vec<_> = refused.iter().map(|r| (r.table, r.batch, r.row)).collect();
        if let Some((_, commit)) = self.refused.as_ref().filter(|(old, c)| *old == rows && c.seq == delivery.commit.seq)
        {
            return Ok(commit.clone());
        }
        let commit = sink.reject(refused).await?;
        self.refused = Some((rows, commit.clone()));
        Ok(commit)
    }

    async fn confirm(&self, commit: &Commit, seq: i64) -> Result<(), Stop> {
        const WHAT: &str = "confirmar a entrega";
        let json = |v: serde_json::Result<String>| v.map_err(|_| Error::internal("as contas não viraram JSON"));
        let (position, totals) =
            (json(serde_json::to_string(&commit.position))?, json(serde_json::to_string(&commit.totals))?);
        let sql = format!(
            "UPDATE {} SET writer = $2, seq = $3, position = $4::text::json, totals = $5::text::json, load = $6, at = $7 \
             WHERE pipeline = $1 AND epoch = $2",
            self.commits()
        );
        let session = self.session()?;
        let params: [(&(dyn ToSql + Sync), Type); 7] = [
            (&self.plan.pipeline.id, Type::TEXT),
            (&self.plan.epoch, Type::INT8),
            (&seq, Type::INT8),
            (&position, Type::TEXT),
            (&totals, Type::TEXT),
            (&commit.load, Type::INT8),
            (&commit.at, Type::TIMESTAMPTZ),
        ];
        // Um worker novo pode ter assumido depois do começo desta transação. Nesse caso, nenhuma linha muda aqui.
        let changed = self.timed(WHAT, session.client.execute_typed(&sql, &params)).await?;
        if changed != 1 {
            return Err(Stop::Fail(fenced()));
        }
        self.timed(WHAT, session.client.batch_execute("COMMIT")).await
    }

    async fn timed<T>(
        &self,
        what: &str,
        work: impl Future<Output = Result<T, tokio_postgres::Error>>,
    ) -> Result<T, Stop> {
        timeout(COMMAND, work).await.map_err(|_| slow(COMMAND, what))?.map_err(|e| classify(&e, what))
    }

    async fn write_table(&mut self, table: &Prepared, load: i64, refused: &mut Vec<RowReject>) -> Result<u64, Stop> {
        let load = self.plan.track_load.then_some(load);
        let mut bytes = 0;
        if table.straight() {
            if let Some(sent) = self.write_direct(table, load).await? {
                return Ok(sent);
            }
            // Outra pessoa grava na tabela, ou uma linha não serve. O outro caminho separa as linhas.
            if let Some(target) = self.targets.get_mut(&table.target.name) {
                *target = Arc::new(Target { empty: false, ..Target::copy(target) });
            }
        }
        let shape = Shape { direct: false, load: None, infinite: self.version >= 140_000 };
        for g in 0..table.groups.len() {
            let group = &table.groups[g];
            let stage = self.stage(&group.columns).await?;
            let what = format!("mandar os dados de {}", table.target.name);
            let session = self.session()?;
            // O nome é igual em grupos com as mesmas colunas, e as linhas do anterior ainda estariam lá.
            let names: Vec<String> = group.columns.iter().map(|c| ident(&c.name)).collect();
            let columns = std::iter::once("_b, _r, _d".to_owned()).chain(names).collect::<Vec<_>>().join(", ");
            let (clear, place) = (format!("DELETE FROM {stage}"), format!("{stage} ({columns})"));
            let all = 0..group.items.iter().map(|i| i.deletes.len()).sum();
            if self.sift {
                self.timed(&what, session.client.batch_execute(&clear)).await?;
                bytes += self.sift(table, g, shape, &place, all, refused).await?;
                self.apply_group(table, group, &stage, load, refused).await?;
                continue;
            }
            let encoded = encoded(table, g, shape, all).await?;
            bytes += encoded.bytes;
            for (item, row, reason) in encoded.refused {
                refused.push(origin(table.at, &group.items[item], row, reason)?);
            }
            let both = async {
                let (cleared, sent) =
                    join(session.client.batch_execute(&clear), send(session, &place, encoded.chunks)).await;
                cleared.and(sent)
            };
            match timeout(COMMAND, both).await.map_err(|_| slow(COMMAND, &what))? {
                Err(e) if e.code().is_some_and(|c| is_data(c.code())) => return Err(Stop::Sift(explain(&e, &what))),
                done => done.map_err(|e| classify(&e, &what))?,
            }
            self.apply_group(table, group, &stage, load, refused).await?;
        }
        Ok(bytes)
    }

    /// Manda as linhas para a tabela de passagem e deixa de fora as que nem ela guarda, como uma letra que não existe
    /// na codificação do banco. O caminho comum não paga por isto.
    async fn sift(
        &self,
        table: &Prepared,
        g: usize,
        shape: Shape,
        place: &str,
        all: Range<usize>,
        refused: &mut Vec<RowReject>,
    ) -> Result<u64, Stop> {
        let what = format!("mandar os dados de {}", table.target.name);
        let session = self.session()?;
        let items = &table.groups[g].items;
        let mut bytes = 0;
        let mut ranges = vec![all];
        while let Some(rows) = ranges.pop() {
            let encoded = encoded(table, g, shape, rows.clone()).await?;
            self.timed(&what, session.client.batch_execute("SAVEPOINT sift")).await?;
            let sent = timeout(COMMAND, send(session, place, encoded.chunks)).await;
            let reason = match sent.map_err(|_| slow(COMMAND, &what))? {
                Ok(()) => {
                    self.timed(&what, session.client.batch_execute("RELEASE SAVEPOINT sift")).await?;
                    bytes += encoded.bytes;
                    for (item, row, reason) in encoded.refused {
                        refused.push(origin(table.at, &items[item], row, reason)?);
                    }
                    continue;
                }
                Err(e) => match e.as_db_error().map(Said::from).filter(|s| is_data(&s.code)) {
                    Some(said) => data_reason(&said),
                    None => return Err(classify(&e, &what)),
                },
            };
            let undo = "ROLLBACK TO SAVEPOINT sift; RELEASE SAVEPOINT sift";
            self.timed(&what, session.client.batch_execute(undo)).await?;
            if rows.len() > 1 {
                let middle = rows.start + rows.len() / 2;
                ranges.extend([middle..rows.end, rows.start..middle]);
                continue;
            }
            let mut before = 0;
            for item in items {
                if rows.start < before + item.deletes.len() {
                    refused.push(origin(table.at, item, rows.start - before, reason)?);
                    break;
                }
                before += item.deletes.len();
            }
        }
        Ok(bytes)
    }

    async fn apply_group(
        &self,
        table: &Prepared,
        group: &Group,
        stage: &str,
        load: Option<i64>,
        refused: &mut Vec<RowReject>,
    ) -> Result<(), Stop> {
        for (i, item) in group.items.iter().enumerate() {
            self.apply(table, group, item, i as i32, stage, load, refused).await?;
        }
        Ok(())
    }

    /// Manda linhas novas direto para uma tabela vazia. `None`: não deu, e nada ficou.
    async fn write_direct(&self, table: &Prepared, load: Option<i64>) -> Result<Option<u64>, Stop> {
        let shape = Shape { direct: true, load, infinite: self.version >= 140_000 };
        let all = 0..table.groups[0].items.iter().map(|i| i.deletes.len()).sum();
        let encoded = encoded(table, 0, shape, all).await?;
        if !encoded.refused.is_empty() {
            return Ok(None);
        }
        let what = format!("gravar em {}", table.target.name);
        let session = self.session()?;
        let mut names: Vec<String> = table.groups[0].columns.iter().map(|c| ident(&c.name)).collect();
        names.extend(load.map(|_| ident(LOAD_COLUMN)));
        let place = format!("{} ({})", table.target.name.sql(), names.join(", "));
        let both = join(session.client.batch_execute("SAVEPOINT direct"), send(session, &place, encoded.chunks));
        let (saved, sent) = timeout(COMMAND, both).await.map_err(|_| slow(COMMAND, &what))?;
        saved.map_err(|e| classify(&e, &what))?;
        match sent {
            // O COMMIT solta o ponto de volta.
            Ok(()) => Ok(Some(encoded.bytes)),
            Err(e) if e.as_db_error().is_some_and(|d| Said::from(d).refuses()) => {
                let undo = "ROLLBACK TO SAVEPOINT direct; RELEASE SAVEPOINT direct";
                self.timed(&what, session.client.batch_execute(undo)).await?;
                Ok(None)
            }
            Err(e) => Err(classify(&e, &what)),
        }
    }

    /// Passa as linhas de um lote para a tabela, e separa as que o banco recusa.
    #[allow(clippy::too_many_arguments)]
    async fn apply(
        &self,
        table: &Prepared,
        group: &Group,
        item: &Item,
        number: i32,
        stage: &str,
        load: Option<i64>,
        refused: &mut Vec<RowReject>,
    ) -> Result<(), Stop> {
        let what = format!("gravar em {}", table.target.name);
        let session = self.session()?;
        let commands = Commands::new(table, group, item, stage, load);
        let last = item.rows.num_rows() as i32 - 1;
        if let Some(orphans) = &commands.orphans {
            let rows = self.timed(&what, session.client.query_typed(orphans, &[(&number, Type::INT4)])).await?;
            for row in rows {
                let at: i32 = row.try_get(0).map_err(|e| explain(&e, &what))?;
                let reason = format!(
                    "A origem não mandou {}, que não mudou, e a linha não existe no destino. \
                     Use REPLICA IDENTITY FULL na tabela de origem.",
                    item.unset.join(", ")
                );
                refused.push(origin(table.at, item, at as usize, reason)?);
            }
        }
        // De trás para a frente na pilha: as faixas entram na ordem das linhas.
        let mut ranges = vec![(0, last)];
        while let Some((low, high)) = ranges.pop() {
            let params: [(&(dyn ToSql + Sync), Type); 3] =
                [(&number, Type::INT4), (&low, Type::INT4), (&high, Type::INT4)];
            // Tudo vai em fila, na ordem. Depois de uma falha o banco recusa o resto, e o primeiro erro é o que vale.
            let steps = join_all(commands.steps.iter().map(|sql| session.client.execute_typed(sql, &params)));
            let run = async {
                let (saved, (done, released)) = join(
                    session.client.batch_execute("SAVEPOINT part"),
                    join(steps, session.client.batch_execute("RELEASE SAVEPOINT part")),
                )
                .await;
                saved?;
                done.into_iter().collect::<Result<Vec<_>, _>>()?;
                released
            };
            let error = match timeout(COMMAND, run).await.map_err(|_| slow(COMMAND, &what))? {
                Ok(()) => continue,
                Err(e) => e,
            };
            let said = error.as_db_error().map(Said::from);
            let Some(said) = said.filter(Said::refuses) else { return Err(classify(&error, &what)) };
            let undo = "ROLLBACK TO SAVEPOINT part; RELEASE SAVEPOINT part";
            self.timed(&what, session.client.batch_execute(undo)).await?;
            if low == high {
                refused.push(origin(table.at, item, low as usize, data_reason(&said))?);
            } else {
                let middle = low + (high - low) / 2;
                ranges.push((middle + 1, high));
                ranges.push((low, middle));
            }
        }
        Ok(())
    }
}

/// Os comandos que levam um lote da tabela de passagem para a de verdade.
struct Commands {
    /// Acha as linhas incompletas que não têm par no destino.
    orphans: Option<String>,
    steps: Vec<String>,
}

impl Commands {
    fn new(table: &Prepared, group: &Group, item: &Item, stage: &str, load: Option<i64>) -> Self {
        let Prepared { target, keys, .. } = table;
        let name = target.name.sql();
        let range = "s._b = $1 AND s._r BETWEEN $2 AND $3";
        let is_key = |c: &Bound| keys.contains(&c.name);
        let pairs: Vec<String> = group
            .columns
            .iter()
            .filter(|c| is_key(c))
            .map(|c| format!("t.{} = {}", ident(&c.name), typed(c, target)))
            .collect();
        let pairs = pairs.join(" AND ");
        let mut set: Vec<(String, String)> =
            group.columns.iter().filter(|c| !is_key(c)).map(|c| (ident(&c.name), c.expression("s"))).collect();
        let mut names: Vec<String> = group.columns.iter().map(|c| ident(&c.name)).collect();
        let mut values: Vec<String> = group.columns.iter().map(|c| c.expression("s")).collect();
        if let Some(load) = load {
            let (column, value) = (ident(LOAD_COLUMN), format!("{load}::int8"));
            set.push((column.clone(), value.clone()));
            names.push(column);
            values.push(value);
        }
        let mut steps = Vec::new();
        if item.deletes.contains(&true) && !keys.is_empty() {
            steps.push(format!("DELETE FROM {name} t USING {stage} s WHERE {range} AND s._d AND {pairs}"));
        }
        if !item.deletes.contains(&false) {
            return Self { orphans: None, steps };
        }
        let assign: Vec<String> = set.iter().map(|(c, v)| format!("{c} = {v}")).collect();
        let update =
            format!("UPDATE {name} t SET {} FROM {stage} s WHERE {range} AND NOT s._d AND {pairs}", assign.join(", "));
        if !item.unset.is_empty() {
            // Sem chave não há como achar a linha que tem o resto do valor.
            let absent = if keys.is_empty() {
                "true".to_owned()
            } else {
                format!("NOT EXISTS (SELECT 1 FROM {name} t WHERE {pairs})")
            };
            let orphans = format!("SELECT s._r FROM {stage} s WHERE s._b = $1 AND NOT s._d AND {absent}");
            if !set.is_empty() && !keys.is_empty() {
                steps.push(update);
            }
            return Self { orphans: Some(orphans), steps };
        }
        let mut insert = format!(
            "INSERT INTO {name} AS t ({}) OVERRIDING SYSTEM VALUE SELECT {} FROM {stage} s WHERE {range} AND NOT s._d",
            names.join(", "),
            values.join(", ")
        );
        if keys.is_empty() {
            insert.push_str(" ORDER BY s._r");
        } else if target.accepts_conflict(keys) {
            let assign: Vec<String> = set.iter().map(|(c, _)| format!("{c} = EXCLUDED.{c}")).collect();
            let action = if assign.is_empty() { "NOTHING".into() } else { format!("UPDATE SET {}", assign.join(", ")) };
            insert.push_str(&format!(" ORDER BY s._r ON CONFLICT ({}) DO {action}", idents(keys)));
        } else {
            if !set.is_empty() {
                steps.push(update);
            }
            insert.push_str(&format!(" AND NOT EXISTS (SELECT 1 FROM {name} t WHERE {pairs}) ORDER BY s._r"));
        }
        steps.push(insert);
        Self { orphans: None, steps }
    }
}

/// O valor no tipo da coluna, para a comparação usar o índice dela.
fn typed(column: &Bound, target: &Target) -> String {
    let value = column.expression("s");
    match target.columns.get(&column.name) {
        // Um texto comparado com `char(n)` vira uma comparação de texto, fora do índice.
        Some(c) if c.oid == 1042 => format!("{value}::bpchar"),
        Some(c) if !column.direct() && column.cast.is_empty() => format!("{value}::{}", c.cast),
        _ => value,
    }
}

fn idents(names: &[String]) -> String {
    names.iter().map(|n| ident(n)).collect::<Vec<_>>().join(", ")
}

fn fenced() -> Error {
    Error::fenced("Outro worker assumiu este pipeline. Nada mais foi gravado por este.")
}

impl Target {
    fn accepts_conflict(&self, keys: &[String]) -> bool {
        self.unique.iter().any(|u| u.len() == keys.len() && keys.iter().all(|k| u.contains(k)))
    }
    fn copy(other: &Self) -> Self {
        Self {
            name: other.name.clone(),
            columns: other.columns.clone(),
            unique: other.unique.clone(),
            empty: other.empty,
        }
    }
}

impl Prepared {
    /// Informa se tudo pode ir direto: tabela vazia, só linhas novas e valores que entram sem conversão. A tabela só
    /// estava vazia quando foi lida: é a regra única que acusa uma chave que já entrou.
    fn straight(&self) -> bool {
        let [group] = self.groups.as_slice() else { return false };
        self.target.empty
            && (self.keys.is_empty() || self.target.accepts_conflict(&self.keys))
            && group.columns.iter().all(Bound::direct)
            && group.items.iter().all(|i| i.unset.is_empty() && !i.deletes.contains(&true))
    }
}

/// Escreve as linhas de `rows`, contadas do primeiro ao último lote do grupo.
async fn encoded(table: &Prepared, group: usize, shape: Shape, rows: Range<usize>) -> Result<Encoded> {
    let (groups, keys) = (table.groups.clone(), table.keys.clone());
    let work = tokio::task::spawn_blocking(move || {
        let group = &groups[group];
        let mut before = 0;
        let parts: Vec<Part<'_>> = group
            .items
            .iter()
            .map(|item| {
                let size = item.deletes.len();
                let first = rows.start.saturating_sub(before).min(size);
                let end = rows.end.saturating_sub(before).min(size);
                before += size;
                Part { rows: item.rows.slice(first, end - first), first, deletes: &item.deletes[first..end] }
            })
            .collect();
        encode(&parts, &group.columns, &keys, shape)
    });
    work.await.map_err(|_| Error::internal("a escrita de um lote falhou"))?
}

async fn send(session: &Session, place: &str, chunks: Vec<bytes::Bytes>) -> Result<(), tokio_postgres::Error> {
    let sink = session.client.copy_in::<_, bytes::Bytes>(&format!("COPY {place} FROM STDIN (FORMAT binary)")).await?;
    let mut sink = pin!(sink);
    for chunk in chunks {
        if sink.send(chunk).await.is_err() {
            // O canal fechou porque o servidor respondeu antes do fim. O motivo está na resposta.
            break;
        }
    }
    sink.finish().await.map(|_| ())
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

async fn ensure_schema(session: &Session, schema: &str) -> Result<()> {
    let what = format!("criar o esquema {schema}");
    let exists: bool = session.value(&what, "SELECT to_regnamespace($1) IS NOT NULL", &[&ident(schema)]).await?;
    if exists {
        return Ok(());
    }
    let sql = format!("CREATE SCHEMA IF NOT EXISTS {}", ident(schema));
    session.run(&what, &sql).await.map_err(|e| e.with_fix(format!("Crie o esquema:\n{sql};")))
}

/// Lê uma tabela do destino. `None`: o servidor respondeu que ela não existe.
async fn read_target(session: &Session, name: &TableName) -> Result<Option<Target>> {
    let what = format!("ler a tabela {name}");
    let found = session
        .rows(&what, "SELECT oid, relkind::text FROM pg_catalog.pg_class WHERE oid = to_regclass($1)", &[&name.sql()])
        .await?;
    let Some(row) = found.first() else { return Ok(None) };
    let read = |e: tokio_postgres::Error| explain(&e, &what);
    let oid: u32 = row.try_get(0).map_err(read)?;
    if !matches!(row.try_get::<_, String>(1).map_err(read)?.as_str(), "r" | "p") {
        return Err(Error::invalid(format!("{name} existe no destino e não é uma tabela.")).with_fix("Use outro nome."));
    }
    let sql = "WITH RECURSIVE base AS ( \
         SELECT a.attnum, a.atttypid AS oid, a.atttypmod AS modifier FROM pg_attribute a \
         WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped \
         UNION ALL SELECT b.attnum, t.typbasetype, t.typtypmod FROM base b JOIN pg_type t ON t.oid = b.oid AND t.typtype = 'd' \
       ) SELECT a.attname::text, t.oid, b.modifier, format_type(t.oid, -1), format_type(a.atttypid, a.atttypmod), \
         t.typcategory::text, CASE WHEN t.typcategory = 'A' AND t.typelem <> 0 THEN t.typelem END, \
         a.attnotnull AND NOT a.atthasdef AND a.attidentity::text = '' AND a.attgenerated::text = '', \
         a.attgenerated::text <> '', a.attidentity::text = 'a' \
       FROM base b JOIN pg_type t ON t.oid = b.oid AND t.typtype <> 'd' \
       JOIN pg_attribute a ON a.attrelid = $1 AND a.attnum = b.attnum";
    let columns = session
        .rows(&what, sql, &[&oid])
        .await?
        .iter()
        .map(|r| {
            let column = Existing {
                name: r.try_get(0)?,
                oid: r.try_get(1)?,
                modifier: r.try_get(2)?,
                cast: r.try_get(3)?,
                native: r.try_get(4)?,
                category: r.try_get(5)?,
                element: r.try_get(6)?,
                required: r.try_get(7)?,
                generated: r.try_get(8)?,
                always_identity: r.try_get(9)?,
            };
            Ok((column.name.clone(), column))
        })
        .collect::<Result<BTreeMap<_, _>, _>>()
        .map_err(read)?;
    let sql = "SELECT array_agg(a.attname::text) FROM pg_index i \
         CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY k(number, at) \
         JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.number \
         WHERE i.indrelid = $1 AND i.indisunique AND i.indisvalid AND i.indimmediate AND i.indpred IS NULL \
         AND i.indexprs IS NULL AND k.at <= i.indnkeyatts GROUP BY i.indexrelid";
    let unique = session.rows(&what, sql, &[&oid]).await?;
    let unique = unique.iter().map(|r| r.try_get(0)).collect::<Result<_, _>>().map_err(read)?;
    // Sem permissão de leitura, a gravação comum também falharia, com uma mensagem melhor.
    let empty = format!("SELECT NOT EXISTS (SELECT 1 FROM {})", name.sql());
    let empty = within(QUICK, &what, session.client.query_one(&empty, &[])).await?.try_get(0).map_err(read)?;
    Ok(Some(Target { name: name.clone(), columns, unique, empty }))
}

#[async_trait]
impl Destination for PgDestination {
    fn tuning(&self) -> Tuning {
        Tuning { rows: 65_536, bytes: 32 << 20, wait: Duration::from_millis(200) }
    }

    async fn recover(&mut self) -> Result<Option<Commit>> {
        self.connect().await?;
        self.ensure_commits().await?;
        let last = self.take_over().await?;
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
                    self.sift = false;
                    return Ok(receipt);
                }
                Err(Stop::Again(e)) => (e, false),
                Err(Stop::Changed(e)) => (e, true),
                Err(Stop::Sift(e)) if !self.sift => {
                    self.abandon().await;
                    self.sift = true;
                    tracing::debug!(error = %e, "separa as linhas de uma entrega que o Postgres não leu");
                    continue;
                }
                Err(Stop::Sift(e)) => {
                    self.abandon().await;
                    return Err(e);
                }
                // Quem perdeu a conexão porque outro assumiu descobre isso na próxima tentativa, em `reclaim`.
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
            tracing::warn!(pipeline = %self.plan.pipeline.slug, attempt, error = %error, "repete uma entrega no Postgres");
            sleep(pause).await;
            pause = (pause * 2).min(Duration::from_secs(10));
            attempt += 1;
        }
    }

    async fn occupied(&mut self, target: &str) -> Result<bool> {
        self.connect().await?;
        let table = TableName::parse(target, &self.schema)?;
        let session = self.session()?;
        if read_target(session, &table).await?.is_none() {
            return Ok(false);
        }
        let sql = format!("SELECT EXISTS (SELECT 1 FROM {})", table.sql());
        session.value("ver se a tabela tem linhas", &sql, &[]).await
    }

    async fn sweep(&mut self, load: i64, confirmed: bool) -> Result<Sweep> {
        const WHAT: &str = "apagar as linhas antigas";
        self.connect().await?;
        let column = ident(LOAD_COLUMN);
        let mut tables: BTreeMap<TableName, bool> = BTreeMap::new();
        for stream in &self.plan.streams {
            tables.insert(TableName::parse(&stream.target, &self.schema)?, stream.keys.is_empty());
        }
        let guard = format!("SELECT epoch FROM {} WHERE pipeline = $1 FOR SHARE", self.commits());
        self.dirty = true;
        let run = async {
            let session = self.session()?;
            session.run(WHAT, "BEGIN; SET LOCAL statement_timeout = 0").await?;
            let row = within(QUICK, WHAT, session.client.query_opt(&guard, &[&self.plan.pipeline.id])).await?;
            let owner: Option<i64> = row.map(|r| r.try_get(0)).transpose().map_err(|e| explain(&e, WHAT))?;
            if owner != Some(self.plan.epoch) {
                return Err(fenced());
            }
            let mut stale = Vec::new();
            for (table, append) in tables {
                // Uma carga sem linhas não cria a tabela nem a coluna, e aí não há o que limpar.
                match read_target(session, &table).await? {
                    Some(target) if target.columns.contains_key(LOAD_COLUMN) => {}
                    None if self.filled.contains(&table) => return Err(vanished(&table.to_string())),
                    _ => continue,
                }
                let sql = format!("SELECT count({column}), count(*) FILTER (WHERE {column} < $1) FROM {}", table.sql());
                let row = within(SWEEP, WHAT, session.client.query_one(&sql, &[&load])).await?;
                let (total, old): (i64, i64) =
                    (row.try_get(0).map_err(|e| explain(&e, WHAT))?, row.try_get(1).map_err(|e| explain(&e, WHAT))?);
                if !confirmed && Sweep::too_many(total.unsigned_abs(), old.unsigned_abs(), append) {
                    return Ok(Sweep {
                        removed: 0,
                        held: Some(Sweep::loss(old.unsigned_abs(), total.unsigned_abs(), "linhas", &table)),
                    });
                }
                if old > 0 {
                    stale.push(table);
                }
            }
            let mut removed = 0;
            for table in stale {
                let sql = format!("DELETE FROM {} WHERE {column} < $1", table.sql());
                removed += within(SWEEP, WHAT, session.client.execute(&sql, &[&load])).await?;
            }
            session.run(WHAT, "COMMIT").await?;
            Ok(Sweep { removed, held: None })
        };
        let done = run.await;
        if matches!(&done, Ok(sweep) if sweep.held.is_none()) {
            self.dirty = false;
        } else {
            self.abandon().await;
        }
        done
    }

    async fn close(&mut self) -> Result<()> {
        if let Some(session) = self.session.take() {
            session.close().await;
        }
        self.forget_session();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Os comandos de um lote de `id, v` com uma exclusão e uma gravação.
    fn commands(keys: &[&str], unique: bool, unset: &[&str], load: Option<i64>) -> Commands {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("v", DataType::Utf8, true),
        ]));
        let existing = |name: &str, oid: u32, cast: &str| Existing {
            name: name.into(),
            oid,
            modifier: -1,
            cast: cast.into(),
            native: cast.into(),
            category: if oid == 25 { "S" } else { "N" }.into(),
            ..Existing::default()
        };
        let found = [existing("id", 20, "bigint"), existing("v", 25, "text")];
        let columns = schema.fields().iter().zip(&found).map(|(f, e)| bind(f, e).expect("liga")).collect();
        let item = Item {
            rows: RecordBatch::new_empty(schema),
            deletes: vec![true, false],
            unset: unset.iter().map(|u| (*u).to_owned()).collect(),
        };
        let keys: Vec<String> = keys.iter().map(|k| (*k).to_owned()).collect();
        let target = Target {
            name: TableName { schema: "public".into(), name: "t".into() },
            columns: found.into_iter().map(|e| (e.name.clone(), e)).collect(),
            unique: if unique { vec![keys.clone()] } else { vec![] },
            empty: false,
        };
        let group = Group { columns, items: vec![] };
        let table = Prepared { at: 0, target: Arc::new(target), keys, groups: Arc::new(vec![]) };
        Commands::new(&table, &group, &item, "pg_temp.s0", load)
    }

    const RANGE: &str = "s._b = $1 AND s._r BETWEEN $2 AND $3";

    #[test]
    fn chave_com_regra_unica_apaga_e_grava_por_cima() {
        let made = commands(&["id"], true, &[], Some(4));
        assert!(made.orphans.is_none());
        assert_eq!(
            made.steps,
            [
                format!(
                    "DELETE FROM \"public\".\"t\" t USING pg_temp.s0 s WHERE {RANGE} AND s._d AND t.\"id\" = s.\"id\""
                ),
                format!(
                    "INSERT INTO \"public\".\"t\" AS t (\"id\", \"v\", \"_pipedeck_load\") OVERRIDING SYSTEM VALUE \
                     SELECT s.\"id\", s.\"v\", 4::int8 FROM pg_temp.s0 s WHERE {RANGE} AND NOT s._d ORDER BY s._r \
                     ON CONFLICT (\"id\") DO UPDATE SET \"v\" = EXCLUDED.\"v\", \"_pipedeck_load\" = EXCLUDED.\"_pipedeck_load\""
                ),
            ]
        );
    }

    #[test]
    fn sem_regra_unica_atualiza_antes_e_insere_o_que_falta() {
        let steps = commands(&["id"], false, &[], None).steps;
        assert_eq!(steps.len(), 3);
        assert!(steps[1].starts_with("UPDATE \"public\".\"t\" t SET \"v\" = s.\"v\""));
        assert!(steps[2].contains("NOT EXISTS (SELECT 1 FROM \"public\".\"t\" t WHERE t.\"id\" = s.\"id\")"));
    }

    #[test]
    fn valor_ausente_so_atualiza_e_procura_a_linha_que_falta() {
        let made = commands(&["id"], true, &["body"], None);
        assert!(made.orphans.expect("procura").contains("NOT EXISTS"));
        assert!(made.steps.iter().all(|s| !s.starts_with("INSERT")));
    }

    #[test]
    fn sem_chave_so_insere() {
        let steps = commands(&[], false, &[], None).steps;
        assert_eq!(steps.len(), 1);
        assert!(steps[0].starts_with("INSERT") && !steps[0].contains("CONFLICT"));
    }
}
