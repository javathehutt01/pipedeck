//! A origem: a carga completa do batch, e a cópia seguida do binlog no contínuo.
//!
//! O ponto do binlog é gravado antes da cópia. Uma mudança feita durante a cópia chega duas vezes, uma na cópia e outra
//! no binlog, e a segunda corrige a primeira pela chave.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use async_trait::async_trait;
use futures::future::try_join_all;
use mysql_async::prelude::Queryable;
use pipedeck_core::{
    Error, ErrorKind, Position, Result,
    change::ChangeBatch,
    driver::{
        Notice, NoticeSink, Reading as Phase, Source, SourceContext, SourceEnd, SourceLag, SourcePlan, SourceUnit,
    },
    model::SyncMode,
};
use tokio::time::{sleep, timeout};

use crate::{
    conn::{QUICK, Session, Settings, Side},
    copy::{self, Work},
    follow,
    gtid::GtidSet,
    names::TableName,
    position::{Copied, Log, Reached},
    problem::{self, is_conflict, within},
    server::{Covers, Server, covers, log_end, log_files},
    tables::{self, Table},
    types::Reading,
};

/// Quanto esperar para o Pipedeck gravar que a carga começou.
const FIRST_COMMIT: Duration = Duration::from_secs(60);

/// A opção do pipeline que decide o que fazer com o que já existe.
pub const INITIAL: &str = "initial_copy";
pub const READERS: &str = "readers";
pub const DEFAULT_READERS: usize = 4;
/// O primeiro byte depois da assinatura de um arquivo de binlog.
pub const FILE_START: u64 = 4;

/// O catálogo da origem, por uma sessão que se refaz quando cai.
pub struct Catalog {
    settings: Settings,
    session: Option<Session>,
}

impl Catalog {
    pub fn new(settings: Settings) -> Self {
        Self { settings, session: None }
    }
    pub async fn session(&mut self) -> Result<&mut Session> {
        let alive = match &mut self.session {
            Some(session) => within(QUICK, "conferir a conexão", session.conn.ping()).await.is_ok(),
            None => false,
        };
        if !alive {
            self.session = None;
            self.session = Some(self.settings.connect(Side::Source).await?);
        }
        self.session.as_mut().ok_or_else(|| Error::internal("a sessão do catálogo sumiu"))
    }
    async fn close(self) {
        if let Some(session) = self.session {
            session.close().await;
        }
    }
}

/// Um objeto do pipeline, com o que a leitura precisa saber dele.
#[derive(Clone)]
pub struct Stream {
    pub name: Arc<str>,
    pub table: Arc<Table>,
    /// As colunas que identificam a linha no destino. Vazio: o destino só acrescenta.
    pub key: Arc<[String]>,
}

impl Stream {
    /// As colunas que toda linha traz. A cópia e o seguimento precisam do mesmo esquema.
    pub fn required(&self) -> Arc<[String]> {
        if self.key.is_empty() { self.table.key().into() } else { self.key.clone() }
    }
}

pub struct MySource {
    settings: Settings,
    plan: SourcePlan,
    reading: Reading,
    herald: Herald,
}

/// Leva um aviso até a pessoa.
#[derive(Clone, Default)]
pub struct Herald(Option<Arc<dyn NoticeSink>>);

impl Herald {
    pub async fn tell(&self, id: String, message: String, fix: &str) -> Result<()> {
        tracing::warn!(id, "{message}");
        match &self.0 {
            Some(sink) => sink.notice(Notice { id, message, fix: fix.into() }).await,
            None => Ok(()),
        }
    }

    pub async fn cascade(&self, table: &TableName) -> Result<()> {
        let message =
            format!("Uma chave estrangeira muda ou apaga linhas de {table} em cascata, e o binlog não mostra isso.");
        let fix = "Troque a cascata por um comando do seu sistema, ou refaça a carga de tempos em tempos.";
        self.tell(format!("cascade:{table}"), message, fix).await
    }
}

/// Quanto a trava curta do começo importa.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lock {
    Never,
    /// Ajuda, e a leitura tem outro caminho sem ela.
    Wanted,
    /// Uma transação que ainda confirma pode estar no binlog e não na cópia. Trocar de arquivo de binlog resolve sem
    /// travar nada, e a trava é o outro caminho.
    Order,
    /// O mesmo, e a cópia precisa começar no ponto exato.
    Needed,
}

/// Sessões dentro de uma transação de leitura.
struct Opened {
    sessions: Vec<Session>,
    /// Todas veem o mesmo instante.
    shared: bool,
    log: Option<Log>,
    /// O ponto do binlog pode vir antes de linhas que a cópia já traz.
    overlap: bool,
}

impl MySource {
    pub fn new(settings: Settings, plan: SourcePlan) -> Self {
        let reading = Reading::new(&plan.options);
        Self { settings, plan, reading, herald: Herald::default() }
    }

    async fn streams(&self, session: &mut Session) -> Result<Vec<Stream>> {
        let parse = |s| TableName::parse(s, &self.settings.database);
        let names = self.plan.streams.iter().map(|s| parse(&s.source)).collect::<Result<Vec<TableName>>>()?;
        let mut specs: Vec<_> = names.into_iter().zip(&self.plan.streams).collect();
        specs.sort_by(|(a, _), (b, _)| a.cmp(b));
        let (names, specs): (Vec<TableName>, Vec<_>) = specs.into_iter().unzip();
        let found = tables::find(session, &names, self.reading).await?;
        let mut seen = BTreeMap::new();
        for (table, spec) in found.iter().zip(&specs) {
            // O catálogo dá o nome de verdade: um servidor pode não separar maiúscula de minúscula.
            if let Some(twin) = seen.insert(&table.name, &spec.source) {
                return Err(Error::invalid(format!("{twin} e {} são a mesma tabela.", spec.source))
                    .with_fix("Deixe só uma delas no pipeline. Para dois destinos, crie outro pipeline."));
            }
        }
        let mut streams = Vec::with_capacity(found.len());
        for (table, spec) in found.into_iter().zip(specs) {
            tables::readable(session, &table).await?;
            // A chave do pipeline vem depois das etapas. Se uma etapa mudou o nome dela, vale a chave da tabela.
            let chosen = !spec.keys.is_empty() && spec.keys.iter().all(|k| table.column(k).is_some());
            let key = if chosen {
                spec.keys.clone()
            } else if spec.keys.is_empty() {
                Vec::new()
            } else {
                table.key().to_vec()
            };
            if self.plan.mode == SyncMode::Continuous {
                if let Some((message, fix)) = table.continuous_problem() {
                    return Err(Error::invalid(message).with_fix(fix));
                }
                if table.cascades {
                    self.herald.cascade(&table.name).await?;
                }
            }
            streams.push(Stream { name: spec.source.as_str().into(), key: key.into(), table: Arc::new(table) });
        }
        Ok(streams)
    }

    /// Avisa que uma tabela sem chave no destino pode ter linhas a mais. Uma vez por carga.
    async fn repeats(&self, stream: &Stream) -> Result<()> {
        if !stream.key.is_empty() {
            return Ok(());
        }
        let table = &stream.table.name;
        self.herald
            .tell(
                format!("repeat:{}:{table}", self.plan.load),
                format!("O destino pode ter linhas repetidas de {table}: parte dela foi lida duas vezes, e sem uma chave a linha relida entra de novo."),
                "Escolha no pipeline as colunas que identificam a linha e refaça a carga.",
            )
            .await
    }

    fn readers(&self) -> usize {
        self.plan.options.get(READERS).and_then(|v| v.parse().ok()).unwrap_or(DEFAULT_READERS).clamp(1, 16)
    }

    /// As tabelas que ainda precisam de cópia.
    fn work(&self, streams: &[Stream], reached: &Reached) -> Vec<Work> {
        let pending = |s: &&Stream| !reached.tables.get(&*s.name).is_some_and(|c| c.done);
        streams
            .iter()
            .filter(pending)
            .map(|stream| Work {
                stream: stream.name.clone(),
                table: stream.table.clone(),
                keys: stream.required(),
                // Sem chave não há como continuar do meio: a tabela inteira entra de novo, e nenhuma linha se perde.
                after: reached
                    .tables
                    .get(&*stream.name)
                    .and_then(|c| c.after.clone())
                    .filter(|a| stream.table.seekable() && a.len() == stream.table.key().len()),
            })
            .collect()
    }

    async fn batch(self, mut context: SourceContext, catalog: &mut Catalog) -> Result<SourceEnd> {
        let streams = self.streams(catalog.session().await?).await?;
        let mut reached = context.from.as_ref().map(Reached::read).transpose()?.unwrap_or_default();
        for stream in keep_known(&mut reached, &streams).again {
            self.repeats(stream).await?;
        }
        for stream in &streams {
            if let Some(copied) = reached.tables.get_mut(&*stream.name).filter(|c| c.after.is_none()) {
                copied.quiet.clone_from(&stream.table.quiet);
            }
        }
        let mut work = self.work(&streams, &reached);
        // Uma linha que troca de chave poderia passar de uma faixa para outra entre dois instantes, e ficar de fora.
        let split = work.iter().any(|w| copy::ranges(&w.table) > 1);
        let lock = if split && self.readers() > 1 { Lock::Wanted } else { Lock::Never };
        if work.is_empty() {
            return Ok(SourceEnd::Finished);
        }
        let tables: Vec<&Table> = work.iter().map(|w| &*w.table).collect();
        let split_tables: Vec<&Table> = tables.iter().copied().filter(|t| copy::ranges(t) > 1).collect();
        let mut opened = self.open(&tables, &split_tables, lock, None).await?;
        for work in work.iter_mut().filter(|w| w.after.is_some()) {
            let Some(copied) = reached.tables.get_mut(&*work.stream) else { continue };
            // A pergunta vem depois de a leitura nova começar: uma mudança que ela já mostra também já mudou a hora.
            let now = tables::quiet(catalog.session().await?, &work.table).await?;
            if now.is_none() || now != copied.quiet {
                // Uma linha que trocou de chave no intervalo pode estar na parte que já passou, e ninguém a leria.
                tracing::warn!(table = %work.table.name, "a tabela pode ter mudado depois da queda, e a cópia dela recomeça do início");
                (work.after, copied.after) = (None, None);
                copied.quiet.clone_from(&work.table.quiet);
                if let Some(stream) = streams.iter().find(|s| s.name == work.stream) {
                    self.repeats(stream).await?;
                }
            }
        }
        if split && !opened.shared {
            tracing::info!("a cópia usa uma leitura só, porque a trava curta do começo não foi possível");
            opened.sessions.truncate(2);
            // A que planeja as faixas também precisa ver o mesmo instante, mas ela só escolhe onde cortar.
        }
        self.copy(&mut context, work, &mut reached, opened.sessions).await
    }

    async fn continuous(self, mut context: SourceContext, catalog: &mut Catalog) -> Result<SourceEnd> {
        let session = catalog.session().await?;
        let server = Server::read(session).await?;
        server.ready_to_follow(self.settings.flavor)?;
        let mut streams = self.streams(session).await?;
        let databases: Vec<&str> = streams.iter().map(|s| s.table.name.database.as_str()).collect();
        if let Covers::Missing(message, fix) = covers(session, &server, &databases).await? {
            return Err(Error::invalid(message).with_fix(fix));
        }
        let mut reached;
        let end = if let Some(from) = &context.from {
            reached = Reached::read(from)?;
            resume(session, &server, &mut reached).await?;
            if let Some((log, born)) =
                reached.log.as_ref().filter(|l| l.gtid.is_none()).and_then(|l| Some((l, l.born?)))
                && follow::born(&self.settings, &self.plan.pipeline.id, &log.file).await? != born
            {
                return Err(follow::reborn());
            }
            let known = keep_known(&mut reached, &streams);
            self.place(&server, &mut reached, &known.late).await?;
            for stream in known.again.iter().chain(&known.late) {
                self.repeats(stream).await?;
            }
            tracing::info!(log = ?reached.log, "retoma a leitura do binlog");
            let work = self.work(&streams, &reached);
            if work.is_empty() {
                SourceEnd::Finished
            } else {
                let tables: Vec<&Table> = work.iter().map(|w| &*w.table).collect();
                // O binlog corrige a diferença entre os instantes de cada leitura.
                let opened = self.open(&tables, &[], Lock::Never, None).await?;
                self.copy(&mut context, work, &mut reached, opened.sessions).await?
            }
        } else {
            let mut tries = 0;
            let opened = loop {
                let tables: Vec<&Table> = streams.iter().map(|s| &*s.table).collect();
                // Sem chave, uma linha que chega duas vezes fica duas vezes.
                let lock = match (server.gtid(), streams.iter().any(|s| s.key.is_empty())) {
                    (true, false) => Lock::Never,
                    (true, true) => Lock::Wanted,
                    (false, false) => Lock::Order,
                    (false, true) => Lock::Needed,
                };
                let opened = self.open(&tables, &tables, lock, Some(&server)).await?;
                // A estrutura precisa ser a mesma no ponto do binlog e agora.
                let now = self.streams(catalog.session().await?).await?;
                let same = now.iter().zip(&streams).all(|(a, b)| a.table.shape() == b.table.shape());
                streams = now;
                if same {
                    break opened;
                }
                tries += 1;
                if tries == 3 {
                    return Err(Error::unavailable("As tabelas estão mudando, e a cópia não conseguiu começar.")
                        .with_fix("Espere as migrações terminarem."));
                }
            };
            if opened.overlap {
                for stream in &streams {
                    self.repeats(stream).await?;
                }
            }
            let mut log = opened.log;
            // A cópia pode levar horas, e o arquivo pode ser outro no fim dela.
            if let Some(log) = log.as_mut().filter(|l| l.gtid.is_none()) {
                log.born = Some(follow::born(&self.settings, &self.plan.pipeline.id, &log.file).await?);
            }
            reached = Reached { log, ..Reached::default() };
            keep_known(&mut reached, &streams);
            for stream in &streams {
                if let Some(copied) = reached.tables.get_mut(&*stream.name) {
                    copied.shape = stream.table.shape();
                    copied.done = self.plan.options.get(INITIAL) == Some("skip");
                }
            }
            tracing::info!(log = ?reached.log, "guardou o ponto do binlog antes da cópia");
            // Só depois desta confirmação uma linha pode sair. Uma queda antes dela recomeça em outro ponto, e uma
            // exclusão entre os dois pontos não chegaria a um destino que já tivesse a linha.
            let first = unit(&reached, Vec::new(), Phase::Copy)?;
            let start = first.position.clone();
            if !emit(&mut context, first).await? || !confirmed(&mut context, &start).await? {
                return Ok(SourceEnd::Cancelled);
            }
            let work = self.work(&streams, &reached);
            if work.is_empty() {
                SourceEnd::Finished
            } else {
                self.copy(&mut context, work, &mut reached, opened.sessions).await?
            }
        };
        if end == SourceEnd::Cancelled {
            return Ok(end);
        }
        follow::run(follow::Setup {
            settings: &self.settings,
            catalog,
            folds: server.folds(),
            streams,
            reached,
            context,
            tuning: self.plan.tuning,
            reading: self.reading,
            pipeline: &self.plan.pipeline.id,
            herald: self.herald.clone(),
        })
        .await
    }

    /// Uma tabela que entrou depois lê o binlog desde um ponto antigo, em que as colunas dela podiam ser outras. Com os
    /// nomes no binlog, isso não importa. Sem eles, só vale a estrutura de agora se nada a mudou desde aquele ponto.
    async fn place(&self, server: &Server, reached: &mut Reached, late: &[&Stream]) -> Result<()> {
        let Some(log) = reached.log.as_ref().filter(|_| !late.is_empty()) else { return Ok(()) };
        let names: Vec<&TableName> = late.iter().map(|s| &s.table.name).collect();
        let changed = if server.full_metadata() {
            vec![true; names.len()]
        } else {
            follow::changed_ahead(&self.settings, &self.plan.pipeline.id, log, server.folds(), &names).await?
        };
        for (stream, _) in late.iter().zip(changed).filter(|(_, changed)| *changed) {
            if let Some(copied) = reached.tables.get_mut(&*stream.name) {
                follow::CHANGED.clone_into(&mut copied.shape);
            }
        }
        Ok(())
    }

    /// Abre as sessões da cópia. Com `server`, também lê o ponto do binlog que vem antes delas. A trava só segura
    /// `held`: quanto menos tabelas, menor a chance de o banco desfazer uma transação de quem grava nelas.
    async fn open(&self, tables: &[&Table], held: &[&Table], lock: Lock, server: Option<&Server>) -> Result<Opened> {
        const WHAT: &str = "abrir a leitura da cópia";
        // As conexões vêm antes da trava, para ela durar só o tempo de alguns comandos.
        let work: u64 = tables.iter().map(|t| copy::ranges(t)).sum();
        let readers = self.readers().min(usize::try_from(work).unwrap_or(usize::MAX)).max(1);
        let mut sessions = try_join_all((0..=readers).map(|_| self.settings.connect(Side::Source))).await?;
        let (mut fresh, mut overlap) = (false, false);
        let holder = match lock {
            Lock::Never => None,
            Lock::Order if rotate(&mut sessions[0]).await? => {
                fresh = true;
                None
            }
            _ => match self.hold(held, lock).await {
                Ok(holder) => Some(holder),
                Err(e) if lock == Lock::Order => return Err(e),
                Err(e) => {
                    if lock == Lock::Needed && !rotate(&mut sessions[0]).await? {
                        return Err(e);
                    }
                    (fresh, overlap) = (lock == Lock::Needed, true);
                    tracing::info!(reason = %e, "a cópia começa sem a trava curta");
                    None
                }
            },
        };
        let log = match server {
            Some(server) => {
                let log = point(&mut sessions[0], server).await?;
                // Tudo o que está nos arquivos anteriores já confirmou. O resto deste arquivo é lido de novo.
                Some(if fresh { Log { at: FILE_START, ..log } } else { log })
            }
            None => None,
        };
        let begin = sessions.iter_mut().map(|s| s.run(WHAT, "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY"));
        try_join_all(begin).await?;
        let shared = holder.is_some();
        if let Some(mut holder) = holder {
            holder.run(WHAT, "UNLOCK TABLES").await?;
            holder.close().await;
        }
        Ok(Opened { sessions, shared, log, overlap })
    }

    /// Segura as tabelas para leitura. Quem está gravando nelas termina antes, e quem chega espera.
    async fn hold(&self, tables: &[&Table], lock: Lock) -> Result<Session> {
        const WHAT: &str = "segurar as tabelas por um instante";
        let mut session = self.settings.connect(Side::Source).await?;
        // Enquanto esta trava espera uma transação longa, as gravações novas também esperam. Por isso a espera é curta.
        session.run(WHAT, "SET SESSION lock_wait_timeout = 5").await?;
        let list: Vec<String> = tables.iter().map(|t| format!("{} READ", t.name.sql())).collect();
        let sql = format!("LOCK TABLES {}", list.join(", "));
        let mut tries = if lock == Lock::Wanted { 2 } else { 6 };
        loop {
            let done = timeout(QUICK, session.conn.query_drop(&sql)).await.map_err(|_| problem::slow(QUICK, WHAT))?;
            let Err(e) = done else { return Ok(session) };
            match problem::code(&e) {
                Some(code) if is_conflict(code) && tries > 1 => {
                    tries -= 1;
                    sleep(Duration::from_secs(2)).await;
                }
                Some(1044 | 1142) => {
                    return Err(Error::denied("O usuário não pode marcar o começo da cópia no binlog.")
                        .with_fix(reload_grant(&self.settings.user)));
                }
                Some(code) if is_conflict(code) => {
                    return Err(Error::unavailable("Uma transação longa segura as tabelas, e a cópia não pôde começar.")
                        .with_fix("Procure transações abertas há muito tempo:\nSELECT * FROM information_schema.INNODB_TRX ORDER BY trx_started;"));
                }
                _ => return Err(problem::explain(&e, WHAT)),
            }
        }
    }

    /// Copia o que falta. A primeira sessão planeja, e as outras leem.
    async fn copy(
        &self,
        context: &mut SourceContext,
        work: Vec<Work>,
        reached: &mut Reached,
        mut sessions: Vec<Session>,
    ) -> Result<SourceEnd> {
        let mut missing = work.len();
        let planner = sessions.remove(0);
        let mut copy = copy::start(planner, sessions, work, self.reading, self.plan.tuning, context.cancel.clone());
        let cut =
            || Error::unavailable("Uma leitura da cópia parou no meio.").with_fix("O Pipedeck tenta de novo sozinho.");
        while missing > 0 {
            let next = tokio::select! {
                () = context.cancel.cancelled() => return Ok(SourceEnd::Cancelled),
                next = copy.stretches.recv() => next,
            };
            let mut stretch = next.ok_or_else(cut)??;
            loop {
                let next = tokio::select! {
                    () = context.cancel.cancelled() => return Ok(SourceEnd::Cancelled),
                    next = stretch.pieces.recv() => next,
                };
                let Some(piece) = next.ok_or_else(cut)?? else { break };
                if let Some(table) = reached.tables.get_mut(&*stretch.stream) {
                    table.begun |= piece.after.is_none() && table.after.is_none();
                    table.after = piece.after.or(table.after.take());
                }
                let mut unit = unit(reached, vec![piece.batch], Phase::Copy)?;
                unit.rejects = piece.rejects;
                unit.bytes = piece.bytes;
                if !emit(context, unit).await? {
                    return Ok(SourceEnd::Cancelled);
                }
            }
            if stretch.last {
                missing -= 1;
                if let Some(table) = reached.tables.get_mut(&*stretch.stream) {
                    (table.done, table.begun, table.after) = (true, false, None);
                }
                let mut unit = unit(reached, Vec::new(), Phase::Copy)?;
                unit.copied = vec![stretch.stream];
                if !emit(context, unit).await? {
                    return Ok(SourceEnd::Cancelled);
                }
            }
        }
        Ok(SourceEnd::Finished)
    }
}

#[async_trait]
impl Source for MySource {
    fn notices(&mut self, sink: Arc<dyn NoticeSink>) {
        self.herald = Herald(Some(sink));
    }

    async fn run(self: Box<Self>, context: SourceContext) -> Result<SourceEnd> {
        let (cancel, settings) = (context.cancel.clone(), self.settings.clone());
        let mut catalog = Catalog::new(settings.clone());
        let done = {
            let work = async {
                match self.plan.mode {
                    SyncMode::Batch => self.batch(context, &mut catalog).await,
                    SyncMode::Continuous => self.continuous(context, &mut catalog).await,
                }
            };
            let mut work = std::pin::pin!(work);
            tokio::select! {
                done = &mut work => Some(done),
                // Quem lê também observa o cancelamento e sai com educação. Uma consulta lenta não segura a parada.
                () = cancel.cancelled() => timeout(Duration::from_secs(3), work).await.ok(),
            }
        };
        match done {
            Some(_) => catalog.close().await,
            // Ficou um comando no meio.
            None => drop(catalog),
        }
        settings.settled().await;
        done.unwrap_or(Ok(SourceEnd::Cancelled))
    }
}

/// Começa um arquivo novo de binlog. O servidor só troca de arquivo depois que toda transação do anterior confirmou.
/// `false`: o usuário não tem a permissão.
async fn rotate(session: &mut Session) -> Result<bool> {
    const WHAT: &str = "começar um arquivo novo de binlog";
    match timeout(QUICK, session.conn.query_drop("FLUSH BINARY LOGS")).await.map_err(|_| problem::slow(QUICK, WHAT))? {
        Ok(()) => Ok(true),
        Err(e) if problem::code(&e) == Some(1227) => Ok(false),
        Err(e) => Err(problem::explain(&e, WHAT)),
    }
}

pub fn reload_grant(user: &str) -> String {
    format!("Execute:\nGRANT RELOAD ON *.* TO '{user}'@'%';\nOu ligue o GTID no servidor, que dispensa essa permissão.")
}

/// O ponto do binlog de agora.
async fn point(session: &mut Session, server: &Server) -> Result<Log> {
    // As transações vêm antes do arquivo: só elas decidem de onde continuar, e o resto é para medir o atraso.
    let gtid = if server.gtid() {
        let text: Option<String> =
            session.value("ler as transações executadas", "SELECT @@GLOBAL.gtid_executed", ()).await?;
        Some(text.unwrap_or_default().parse::<GtidSet>()?.to_string())
    } else {
        None
    };
    let (file, at) = log_end(session).await?;
    Ok(Log { server: server.uuid().to_owned(), gtid, file, at, born: None })
}

/// Confere que o servidor ainda tem tudo o que vem depois da posição.
async fn resume(session: &mut Session, server: &Server, reached: &mut Reached) -> Result<()> {
    let again = "Refaça a carga.";
    let log = reached
        .log
        .as_mut()
        .ok_or_else(|| Error::position_lost("A posição gravada é de uma carga em batch.").with_fix(again))?;
    let same = log.server == server.uuid();
    if let Some(gtid) = log.gtid.as_ref().filter(|_| server.gtid()) {
        let ours: GtidSet = gtid.parse()?;
        let sql = "SELECT @@GLOBAL.gtid_purged, @@GLOBAL.gtid_executed";
        let rows: Vec<(String, String)> = session.rows("ler as transações executadas", sql, ()).await?;
        let (purged, executed) = rows.into_iter().next().unwrap_or_default();
        if !ours.contains(&purged.parse()?) {
            return Err(purged_log());
        }
        if !executed.parse::<GtidSet>()?.contains(&ours) {
            return Err(Error::position_lost("O servidor não tem transações que o Pipedeck já leu.").with_fix(
                "Isso acontece depois de restaurar um backup ou trocar para uma réplica atrasada. Refaça a carga.",
            ));
        }
        if !same {
            tracing::info!(from = %log.server, to = %server.uuid(), "continua a leitura em outro servidor do grupo");
            server.uuid().clone_into(&mut log.server);
        }
        return Ok(());
    }
    if !same {
        return Err(Error::position_lost("O endereço agora leva a outro servidor, com outro binlog.")
            .with_fix("Refaça a carga. Com gtid_mode = ON, o Pipedeck continua em outro servidor do mesmo grupo."));
    }
    // O modo mudou. O arquivo e o byte ainda valem, e as transações sem número não entrariam no conjunto.
    log.gtid = None;
    if reached.partial.as_ref().is_some_and(|p| p.gtid.is_some()) {
        reached.partial = None;
    }
    match log_files(session).await?.iter().find(|(name, _)| *name == log.file) {
        None => Err(purged_log()),
        Some((_, size)) if *size < log.at => {
            Err(Error::position_lost("O servidor voltou para um ponto antes do que o Pipedeck já leu.").with_fix(again))
        }
        Some(_) => Ok(()),
    }
}

pub fn purged_log() -> Error {
    Error::new(ErrorKind::PositionLost, "O MySQL apagou o binlog de que este pipeline precisava.")
        .with_fix("Refaça a carga. Para não repetir, aumente binlog_expire_logs_seconds no servidor.")
}

struct Known<'a> {
    /// As tabelas que entraram agora.
    late: Vec<&'a Stream>,
    /// As que já tinham mandado linhas e recomeçam do início.
    again: Vec<&'a Stream>,
}

/// Tira da posição o que saiu do pipeline e acrescenta o que entrou.
fn keep_known<'a>(reached: &mut Reached, streams: &'a [Stream]) -> Known<'a> {
    let mut old = std::mem::take(&mut reached.tables);
    let count = old.len();
    let mut known = Known { late: Vec::new(), again: Vec::new() };
    for stream in streams {
        let mut copied = old.remove(&*stream.name).unwrap_or_else(|| {
            known.late.push(stream);
            Copied { shape: stream.table.shape(), ..Copied::default() }
        });
        let order = stream.table.order();
        if copied.key != order && copied.after.take().is_some() {
            tracing::warn!(table = %stream.table.name, "a chave da tabela mudou, e a cópia dela recomeça do início");
            copied.begun = true;
        }
        if copied.begun && !copied.done {
            known.again.push(stream);
        }
        copied.key = order;
        reached.tables.insert(stream.name.to_string(), copied);
    }
    if !old.is_empty() || reached.tables.len() != count {
        // A conta das linhas de uma transação pela metade só vale para as mesmas tabelas. Repetir do começo é seguro.
        reached.partial = None;
    }
    known
}

fn unit(reached: &Reached, batches: Vec<ChangeBatch>, reading: Phase) -> Result<SourceUnit> {
    Ok(SourceUnit {
        batches,
        rejects: Vec::new(),
        position: reached.write()?,
        bytes: 0,
        reading,
        copied: Vec::new(),
        lag: SourceLag::default(),
    })
}

/// Entrega um passo. Devolve `false` quando alguém pediu para parar.
async fn emit(context: &mut SourceContext, unit: SourceUnit) -> Result<bool> {
    tokio::select! {
        () = context.cancel.cancelled() => Ok(false),
        sent = context.out.send(unit) => Ok(sent.is_ok()),
    }
}

/// Espera a primeira posição da carga ficar gravada.
async fn confirmed(context: &mut SourceContext, start: &Position) -> Result<bool> {
    let wait = async {
        loop {
            if context.acked.borrow_and_update().as_ref() == Some(start) {
                return true;
            }
            if context.acked.changed().await.is_err() {
                return false;
            }
        }
    };
    tokio::select! {
        () = context.cancel.cancelled() => Ok(false),
        done = timeout(FIRST_COMMIT, wait) => done.map_err(|_| {
            Error::unavailable(format!("O começo da carga não foi gravado em {} s.", FIRST_COMMIT.as_secs()))
                .with_fix("Confira se o destino está respondendo.")
        }),
    }
}
