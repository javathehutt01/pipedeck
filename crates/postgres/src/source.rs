//! A origem: a carga completa do batch, e a cópia seguida do log no contínuo.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use async_trait::async_trait;
use pipedeck_core::{
    Error, Result,
    change::ChangeBatch,
    driver::{NoticeSink, Reading, Source, SourceContext, SourceEnd, SourceLag, SourcePlan, SourceUnit},
    model::SyncMode,
};
use tokio::time::timeout;

use crate::{
    ages,
    conn::{Session, Settings, Side},
    copy::{self, Work},
    follow,
    names::{Lsn, TableName},
    notice::Sink,
    partitions,
    position::Reached,
    slot,
    tables::{self, Table},
    types::{Column, TypeCache},
    wire::Wire,
};

/// Quanto esperar para o Pipedeck gravar que a carga começou.
const FIRST_COMMIT: Duration = Duration::from_secs(60);

/// A opção do pipeline que decide o que fazer com o que já existe.
pub const INITIAL: &str = "initial_copy";
pub const READERS: &str = "readers";
pub const DEFAULT_READERS: usize = 4;

/// O catálogo da origem, por uma sessão que se refaz quando cai.
pub struct Catalog {
    settings: Settings,
    pub types: TypeCache,
    session: Mutex<Option<Arc<Session>>>,
}

impl Catalog {
    pub fn new(settings: Settings) -> Self {
        Self { settings, types: TypeCache::default(), session: Mutex::new(None) }
    }
    pub async fn session(&self) -> Result<Arc<Session>> {
        let current = self.session.lock().unwrap_or_else(PoisonError::into_inner).clone();
        if let Some(session) = current.filter(|s| !s.client.is_closed()) {
            return Ok(session);
        }
        let session = Arc::new(self.settings.connect(Side::Source).await?);
        *self.session.lock().unwrap_or_else(PoisonError::into_inner) = Some(session.clone());
        Ok(session)
    }
    async fn close(self) {
        let session = self.session.into_inner().unwrap_or_else(PoisonError::into_inner);
        if let Some(session) = session.and_then(Arc::into_inner) {
            session.close().await;
        }
    }
}

/// Um objeto do pipeline, com o que a leitura precisa saber dele.
#[derive(Clone)]
pub struct Stream {
    pub name: Arc<str>,
    pub table: Arc<Table>,
    pub columns: Arc<[Column]>,
    /// As colunas que identificam a linha no destino. Vazio: o destino só acrescenta.
    pub key: Arc<[String]>,
}

pub struct PgSource {
    settings: Settings,
    plan: SourcePlan,
    notices: Sink,
}

impl PgSource {
    pub fn new(settings: Settings, plan: SourcePlan) -> Self {
        Self { settings, plan, notices: None }
    }

    async fn streams(&self, catalog: &Catalog) -> Result<Vec<Stream>> {
        let continuous = self.plan.mode == SyncMode::Continuous;
        let mut specs = BTreeMap::new();
        for spec in &self.plan.streams {
            let table = TableName::parse(&spec.source, "public")?;
            if let Some(other) = specs.insert(table, spec) {
                return Err(Error::invalid(format!("{} e {} são a mesma tabela.", other.source, spec.source))
                    .with_fix("Deixe a tabela uma vez só no pipeline."));
            }
        }
        let names: Vec<TableName> = specs.keys().cloned().collect();
        let found = tables::find(&*catalog.session().await?, &catalog.types, &names).await?;
        found
            .into_iter()
            .zip(specs.into_values())
            .map(|(table, spec)| {
                readable(&table)?;
                // A chave do pipeline vem depois das etapas. Se uma etapa mudou o nome dela, vale a chave da tabela.
                let chosen = !spec.keys.is_empty() && spec.keys.iter().all(|k| table.column(k).is_some());
                let key = if chosen {
                    spec.keys.clone()
                } else if spec.keys.is_empty() {
                    Vec::new()
                } else {
                    table.key().to_vec()
                };
                if continuous {
                    if let Some((message, fix)) = table.continuous_problem() {
                        return Err(Error::invalid(message).with_fix(fix));
                    }
                    if !key.is_empty() && !table.identifies(&key) {
                        return Err(Error::invalid(format!(
                            "A chave escolhida para {} ({}) não chega nas exclusões.",
                            table.name,
                            key.join(", ")
                        ))
                        .with_fix(format!(
                            "Use a chave primária, ou execute:\nALTER TABLE {} REPLICA IDENTITY FULL;",
                            table.name.sql()
                        )));
                    }
                }
                let columns = table.columns.iter().filter(|c| !(continuous && c.generated)).cloned().collect();
                Ok(Stream { name: spec.source.as_str().into(), columns, key: key.into(), table: Arc::new(table) })
            })
            .collect()
    }

    fn readers(&self) -> usize {
        self.plan.options.get(READERS).and_then(|v| v.parse().ok()).unwrap_or(DEFAULT_READERS).clamp(1, 16)
    }

    /// As tabelas que ainda precisam de cópia.
    async fn work(&self, session: &Session, streams: &[Stream], reached: &Reached) -> Result<Vec<Work>> {
        let mut work = Vec::new();
        let missing: Vec<&Stream> =
            streams.iter().filter(|s| !reached.tables.get(&*s.name).is_some_and(|c| c.done)).collect();
        let files = tables::files(session, &missing.iter().map(|s| &*s.table).collect::<Vec<_>>()).await?;
        for (stream, files) in missing.into_iter().zip(files) {
            let copied = reached.tables.get(&*stream.name);
            // Sem chave não há como continuar do meio: a tabela inteira entra de novo, e nenhuma linha se perde.
            let after = copied.and_then(|c| c.after.clone());
            work.push(Work {
                stream: stream.name.clone(),
                table: stream.table.clone(),
                columns: stream.columns.clone(),
                keys: self.required(stream),
                after,
                again: None,
                files,
            });
        }
        Ok(work)
    }

    /// As colunas que toda linha traz. A cópia e o seguimento precisam do mesmo esquema.
    fn required(&self, stream: &Stream) -> Arc<[String]> {
        if stream.key.is_empty() { stream.table.key().into() } else { stream.key.clone() }
    }

    async fn batch(self, mut context: SourceContext, catalog: &Catalog, streams: Vec<Stream>) -> Result<SourceEnd> {
        let mut reached = context.from.as_ref().map(Reached::read).transpose()?.unwrap_or_default();
        keep_known(&mut reached, &streams);
        self.copy(&mut context, catalog, &streams, &mut reached, None).await
    }

    async fn continuous(
        self,
        mut context: SourceContext,
        catalog: &Catalog,
        streams: Vec<Stream>,
        before: Lsn,
    ) -> Result<SourceEnd> {
        let session = catalog.session().await?;
        let server = slot::Server::read(&session).await?;
        server.ready_to_follow(self.settings.flavor)?;
        let name = self.plan.pipeline.snake();
        let tables: Vec<&Table> = streams.iter().map(|s| &*s.table).collect();
        let from = context.from.as_ref().map(Reached::read).transpose()?;
        let mut reached;
        let links;
        let end = if let Some(from) = from {
            reached = from;
            let lsn = self.resume(&session, &name, &reached, &streams).await?;
            keep_known(&mut reached, &streams);
            let changed = slot::ensure_publication(&session, &name, &tables).await?;
            if changed {
                slot::settle(&session).await?;
            }
            links = link(&session, &name, &streams, &mut reached).await?;
            remember(&session, &streams, tables::files(&session, &tables).await?, &mut reached, Some(before)).await?;
            tracing::info!(slot = %name, %lsn, "retoma a leitura do log");
            self.copy(&mut context, catalog, &streams, &mut reached, None).await?
        } else {
            // A publicação vem antes do slot: o Postgres decodifica cada mudança com o catálogo da hora dela.
            slot::ensure_publication(&session, &name, &tables).await?;
            slot::drop_slot(&session, &name).await?;
            // O número dos arquivos vem antes do snapshot, para uma troca no meio sempre aparecer.
            let files = self.work(&session, &streams, &Reached::default()).await?;
            let mut wire = Wire::open(&self.settings).await?;
            let system = system_id(&mut wire).await?;
            let created = slot::create(&mut wire, &name, server.version).await?;
            tracing::info!(slot = %name, lsn = %created.start, "criou o slot de replicação");
            reached = Reached { system: Some(system), lsn: Some(created.start), ..Reached::default() };
            keep_known(&mut reached, &streams);
            links = link(&session, &name, &streams, &mut reached).await?;
            if self.plan.options.get(INITIAL) == Some("skip") {
                reached.tables.values_mut().for_each(|t| t.done = true);
            }
            if streams.iter().any(|s| s.table.partitioned) {
                let session = copy::open(&self.settings, &created.snapshot).await?;
                let now = ages::horizon(&session).await?;
                session.close().await;
                reached.tables.values_mut().for_each(|t| t.since = Some(now.low));
            }
            // Só depois desta confirmação uma linha pode sair. Uma queda antes dela recomeça com outro slot, e uma
            // exclusão entre os dois slots não chegaria a um destino que já tivesse a linha.
            let nodes = files.iter().map(|w| w.files.clone()).collect();
            remember(&session, &streams, nodes, &mut reached, None).await?;
            let first = unit(&reached, Vec::new(), Reading::Copy)?;
            if !emit(&mut context, first).await? || !confirmed(&mut context, created.start).await? {
                return Ok(SourceEnd::Cancelled);
            }
            let start = Start { snapshot: created.snapshot, wire, work: files };
            self.copy(&mut context, catalog, &streams, &mut reached, Some(start)).await?
        };
        if end == SourceEnd::Cancelled {
            return Ok(end);
        }
        follow::run(follow::Setup {
            settings: &self.settings,
            catalog,
            streams,
            reached,
            context,
            tuning: self.plan.tuning,
            slot: name,
            links,
            sender_timeout: server.sender_timeout,
            copies: self.plan.options.get(INITIAL) != Some("skip"),
            notices: self.notices,
        })
        .await
    }

    async fn read(self, context: SourceContext) -> Result<SourceEnd> {
        let cancel = context.cancel.clone();
        let catalog = Catalog::new(self.settings.clone());
        let end = {
            let work = async {
                match self.plan.mode {
                    SyncMode::Batch => {
                        let streams = self.streams(&catalog).await?;
                        self.batch(context, &catalog, streams).await
                    }
                    SyncMode::Continuous => {
                        // Vem antes das colunas: na dúvida, uma mudança bem nesta hora ganha um aviso a mais.
                        let before = current(&*catalog.session().await?).await?;
                        let streams = self.streams(&catalog).await?;
                        self.continuous(context, &catalog, streams, before).await
                    }
                }
            };
            let mut work = std::pin::pin!(work);
            let done = tokio::select! {
                done = &mut work => Some(done),
                () = cancel.cancelled() => None,
            };
            match done {
                Some(done) => done,
                // Quem lê também observa o cancelamento e sai com educação. Uma consulta lenta não segura a parada.
                None => timeout(Duration::from_secs(3), work).await.unwrap_or(Ok(SourceEnd::Cancelled)),
            }
        };
        if matches!(end, Ok(SourceEnd::Finished)) {
            catalog.close().await;
        }
        end
    }

    /// Confere que o servidor ainda tem tudo o que vem depois da posição.
    async fn resume(&self, session: &Session, name: &str, reached: &Reached, streams: &[Stream]) -> Result<Lsn> {
        let again = "Refaça a carga.";
        let lsn = reached
            .lsn
            .ok_or_else(|| Error::position_lost("A posição gravada é de uma carga em batch.").with_fix(again))?;
        let mut wire = Wire::open(&self.settings).await?;
        let system = system_id(&mut wire).await?;
        wire.close().await;
        if reached.system.as_ref().is_some_and(|s| *s != system) {
            return Err(Error::position_lost("O endereço agora leva a outro servidor, com outro log.").with_fix(again));
        }
        let slot = slot::find(session, name).await?.ok_or_else(slot::gone)?;
        if slot.status.as_deref() == Some("lost") {
            return Err(Error::position_lost("O Postgres apagou o log de que este pipeline precisava.")
                .with_fix("Refaça a carga. Para não repetir, aumente max_slot_wal_keep_size no servidor."));
        }
        if slot.confirmed.is_some_and(|c| c > lsn) {
            return Err(Error::position_lost("O slot já passou do ponto gravado, e o log do meio não existe mais.")
                .with_fix(again));
        }
        if current(session).await? < lsn {
            return Err(Error::position_lost("O servidor voltou para um ponto antes do que o Pipedeck já leu.")
                .with_fix("Isso acontece depois de restaurar um backup ou trocar de servidor. Refaça a carga."));
        }
        let known = streams.iter().filter_map(|s| {
            let copied = reached.tables.get(&*s.name)?;
            Some(slot::Link { table: s.table.name.clone(), oid: copied.oid, number: copied.link })
        });
        match slot::broken(session, name, &known.collect::<Vec<_>>()).await? {
            Some(error) => Err(error),
            None => Ok(lsn),
        }
    }

    /// Decide o que uma cópia retomada relê. `session` já está no snapshot dela.
    ///
    /// Uma linha que ainda não tinha passado pode ter mudado para uma chave que já passou. No contínuo, o log traz a
    /// mudança. No batch, só a idade da linha conta isso.
    async fn age(&self, session: &Session, floor: u64, work: &mut [Work], reached: &mut Reached) -> Result<()> {
        let now = ages::horizon(session).await?;
        for work in work {
            let Some(table) = reached.tables.get_mut(&*work.stream) else { continue };
            if self.plan.mode == SyncMode::Batch && work.after.is_some() {
                let since = table.since.and_then(|s| Some((s, ages::span(s, now)?)));
                work.again = match since {
                    // As linhas de uma partição que entrou no meio são mais velhas que a cópia.
                    Some((since, _))
                        if work.table.partitioned && partitions::joined(session, &work.table, since).await? =>
                    {
                        None
                    }
                    Some((since, span)) => Some(format!("{} < {span}", ages::distance("t.xmin", since))),
                    None => None,
                };
                if work.again.is_none() {
                    // Sem saber o que mudou, a tabela recomeça. Repetir uma linha é melhor que perder uma.
                    (work.after, table.after) = (None, None);
                }
            }
            if work.after.is_none() && (self.plan.mode == SyncMode::Batch || work.table.partitioned) {
                table.since = Some(floor);
            }
        }
        Ok(())
    }

    /// Copia o que falta. Sem `start`, cria um snapshot novo.
    async fn copy(
        &self,
        context: &mut SourceContext,
        catalog: &Catalog,
        streams: &[Stream],
        reached: &mut Reached,
        start: Option<Start>,
    ) -> Result<SourceEnd> {
        let session = catalog.session().await?;
        let mut holder = None;
        let (snapshot, wire, mut work) = match start {
            Some(start) => (start.snapshot, Some(start.wire), start.work),
            None => {
                let mut work = self.work(&session, streams, reached).await?;
                if work.is_empty() {
                    return Ok(SourceEnd::Finished);
                }
                let floor = ages::floor(&session).await?;
                let own = self.settings.connect(Side::Source).await?;
                own.run("abrir o snapshot da cópia", "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY").await?;
                let snapshot = own.value("abrir o snapshot da cópia", "SELECT pg_export_snapshot()", &[]).await?;
                self.age(&own, floor, &mut work, reached).await?;
                holder = Some(own);
                (snapshot, None, work)
            }
        };
        work.retain(|w| !reached.tables.get(&*w.stream).is_some_and(|t| t.done));
        let mut missing = work.len();
        let mut copy = copy::start(
            self.settings.clone(),
            snapshot,
            work,
            self.plan.tuning,
            self.readers(),
            context.cancel.clone(),
        );
        // Um erro aqui também chega pela primeira faixa, com a explicação.
        _ = (&mut copy.joined).await;
        if let Some(wire) = wire {
            wire.close().await;
        }
        if let Some(own) = holder {
            own.close().await;
        }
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
                if let Some(after) = piece.after.filter(|_| !stretch.again)
                    && let Some(table) = reached.tables.get_mut(&*stretch.stream)
                {
                    table.after = Some(after);
                }
                let mut unit = unit(reached, vec![piece.batch], Reading::Copy)?;
                unit.rejects = piece.rejects;
                unit.bytes = piece.bytes;
                if !emit(context, unit).await? {
                    return Ok(SourceEnd::Cancelled);
                }
            }
            if stretch.last {
                missing -= 1;
                if let Some(table) = reached.tables.get_mut(&*stretch.stream) {
                    table.done = true;
                    table.after = None;
                    table.since = table.since.filter(|_| self.plan.mode == SyncMode::Continuous);
                }
                let mut unit = unit(reached, Vec::new(), Reading::Copy)?;
                unit.copied = vec![stretch.stream];
                if !emit(context, unit).await? {
                    return Ok(SourceEnd::Cancelled);
                }
            }
        }
        Ok(SourceEnd::Finished)
    }
}

/// O snapshot do slot, que vale enquanto a conexão que o criou ficar parada.
struct Start {
    snapshot: String,
    wire: Wire,
    work: Vec<Work>,
}

#[async_trait]
impl Source for PgSource {
    fn notices(&mut self, sink: Arc<dyn NoticeSink>) {
        self.notices = Some(sink);
    }

    async fn run(self: Box<Self>, context: SourceContext) -> Result<SourceEnd> {
        let settings = self.settings.clone();
        let end = self.read(context).await;
        settings.settled().await;
        end
    }
}

pub fn readable(table: &Table) -> Result<()> {
    if !table.readable {
        return Err(Error::denied(format!("O usuário do conector não pode ler {}.", table.name))
            .with_fix(format!("Execute:\n{}", grant_read(&table.name))));
    }
    if table.filtered {
        return Err(Error::denied(format!("Uma política de segurança esconde linhas de {}.", table.name))
            .with_fix("Use um usuário com BYPASSRLS, ou tire a política para este usuário."));
    }
    Ok(())
}

pub fn grant_read(table: &TableName) -> String {
    let schema = crate::names::ident(&table.schema);
    format!("GRANT USAGE ON SCHEMA {schema} TO <usuário>;\nGRANT SELECT ON {} TO <usuário>;", table.sql())
}

/// Tira da posição o que saiu do pipeline e o que virou outra tabela, e acrescenta o que entrou.
fn keep_known(reached: &mut Reached, streams: &[Stream]) {
    let mut old = std::mem::take(&mut reached.tables);
    for stream in streams {
        let table = &stream.table;
        let native = |k: &String| table.column(k).map_or("", |c| c.native.as_str());
        let key: Vec<String> = table.key().iter().map(|k| format!("{k} {}", native(k))).collect();
        let mut copied = old.remove(&*stream.name).filter(|c| c.oid == table.oid).unwrap_or_default();
        if copied.key != key {
            copied.after = None;
        }
        (copied.oid, copied.key) = (table.oid, key);
        reached.tables.insert(stream.name.to_string(), copied);
    }
}

/// Anota como cada tabela é agora, para uma mudança durante a cópia ou com o pipeline parado também aparecer. O que a
/// posição já sabe fica: é com isso que o seguimento compara. `files` é de cada tabela, na ordem de `streams`.
///
/// Com `before`, uma tabela sem nenhuma linha copiada é vista de novo: a cópia dela só começa agora, com as colunas de
/// agora, e o que mudou até este ponto do log não separa os dois lados.
async fn remember(
    session: &Session,
    streams: &[Stream],
    files: Vec<String>,
    reached: &mut Reached,
    before: Option<Lsn>,
) -> Result<()> {
    for (stream, files) in streams.iter().zip(files) {
        let Some(table) = reached.tables.get_mut(&*stream.name) else { continue };
        if before.is_some() && !table.done && table.after.is_none() {
            table.from = before;
            table.shape.clear();
            table.numbers.clear();
            table.parts = None;
        }
        if table.shape.is_empty() {
            table.shape = stream.columns.iter().map(|c| (c.name.clone(), c.native.clone())).collect();
            table.files = files;
            let names: Vec<&str> = stream.columns.iter().map(|c| c.name.as_str()).collect();
            table.numbers = tables::numbers(session, stream.table.oid, &names, &table.numbers).await?;
        }
        if stream.table.partitioned && table.parts.is_none() {
            table.parts = Some(partitions::parts(session, &stream.table).await?);
        }
    }
    Ok(())
}

/// Anota o número de cada tabela na publicação, para uma retomada saber se ela saiu de lá.
async fn link(session: &Session, name: &str, streams: &[Stream], reached: &mut Reached) -> Result<Vec<slot::Link>> {
    let tables: Vec<_> = streams.iter().map(|s| (s.table.name.clone(), s.table.oid)).collect();
    let numbers = slot::links(session, name, &tables).await?;
    let mut links = Vec::with_capacity(streams.len());
    for ((stream, (table, oid)), number) in streams.iter().zip(tables).zip(numbers) {
        if number == 0 {
            return Err(Error::unavailable(format!("A tabela {table} mudou enquanto a leitura começava.")));
        }
        if let Some(copied) = reached.tables.get_mut(&*stream.name) {
            copied.link = number;
        }
        links.push(slot::Link { table, oid, number });
    }
    Ok(links)
}

/// Até onde o servidor já escreveu o log.
async fn current(session: &Session) -> Result<Lsn> {
    let text: String = session.value("ler a posição do log", "SELECT pg_current_wal_lsn()::text", &[]).await?;
    text.parse()
}

async fn system_id(wire: &mut Wire) -> Result<String> {
    let rows = wire.query("IDENTIFY_SYSTEM", "identificar o servidor").await?;
    let id = rows.into_iter().next().and_then(|r| r.into_iter().next()).flatten();
    id.ok_or_else(|| Error::internal("o Postgres não disse qual servidor ele é"))
}

fn unit(reached: &Reached, batches: Vec<ChangeBatch>, reading: Reading) -> Result<SourceUnit> {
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
async fn confirmed(context: &mut SourceContext, start: Lsn) -> Result<bool> {
    let wait = async {
        loop {
            let seen = context.acked.borrow_and_update().as_ref().and_then(follow::acked_lsn);
            if seen == Some(start) {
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
