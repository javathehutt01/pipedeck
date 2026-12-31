//! O seguimento: recebe as mudanças do slot, monta passos e confirma ao servidor só o que já está gravado.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use chrono::{DateTime, TimeDelta, Utc};
use pipedeck_core::{
    ChangeBatch, Error, Op, Position, Result,
    driver::{Reading, SourceContext, SourceEnd, SourceLag, SourceReject, SourceUnit, Tuning},
};
use tokio::{
    sync::watch,
    task::JoinSet,
    time::{Instant, MissedTickBehavior, interval, sleep_until},
};
use tracing::Instrument;

use crate::{
    conn::{Session, Settings, Side},
    names::{Lsn, TableName, ident, literal},
    notice::{self, Sink},
    partitions::Watched,
    pgoutput::{Cell, Message, Relation, Tuple},
    position::{Partial, Parts, Reached},
    problem::explain,
    slot,
    source::{Catalog, Stream},
    tables,
    types::{Column, written},
    values::RowSet,
    wire::{EPOCH_2000, Event},
};

/// De quanto em quanto tempo a posição anda quando só outras tabelas mudam.
const IDLE: Duration = Duration::from_secs(10);
/// O menor silêncio que quer dizer uma conexão morta.
const SILENCE: Duration = Duration::from_secs(90);
const WATCH: Duration = Duration::from_secs(10);

pub struct Setup<'a> {
    pub settings: &'a Settings,
    pub catalog: &'a Catalog,
    pub streams: Vec<Stream>,
    pub reached: Reached,
    pub context: SourceContext,
    pub tuning: Tuning,
    pub slot: String,
    pub links: Vec<slot::Link>,
    pub sender_timeout: Duration,
    /// O pipeline copia o que já existe, e não só o que muda.
    pub copies: bool,
    pub notices: Sink,
}

/// Informa se a conexão morreu. Enquanto o servidor decodifica uma transação grande sem nada nosso, ele não responde: com
/// o `wal_sender_timeout` longo ou desligado, isso passa de qualquer prazo. Desistir recomeçaria a mesma transação, sem
/// fim. Um servidor que trabalha está vivo, e um que espera por nós sem nos ouvir não está.
fn dead(quiet: Duration, working: Option<Instant>) -> bool {
    quiet > SILENCE && working.is_none_or(|at| at.elapsed() > SILENCE)
}

/// Só o ponto do log de uma posição confirmada.
pub fn acked_lsn(position: &Position) -> Option<Lsn> {
    position.0.get("lsn")?.as_str()?.parse().ok()
}

pub async fn run(setup: Setup<'_>) -> Result<SourceEnd> {
    let Setup {
        settings,
        catalog,
        streams,
        reached,
        mut context,
        tuning,
        slot,
        links,
        sender_timeout,
        copies,
        notices,
    } = setup;
    let from = reached.lsn.ok_or_else(|| Error::internal("o seguimento começou sem um ponto do log"))?;
    let session = catalog.session().await?;
    let mut wire = slot::follow(settings, &session, &slot, from).await?;
    drop(session);
    let watched = streams.iter().filter(|s| s.table.partitioned).map(|s| {
        let table = reached.tables.get(&*s.name);
        let known = table.and_then(|t| t.parts.as_ref()).map(Parts::open).transpose()?;
        Ok(Watched::new(s.name.clone(), s.table.clone(), table.and_then(|t| t.since), known, copies))
    });
    let watched = watched.collect::<Result<Vec<_>>>()?;
    let (health_tx, mut health) = watch::channel(Health::default());
    let mut tasks = JoinSet::new();
    // Sem o span do pipeline, um aviso daqui não apareceria no log dele.
    tasks.spawn(observe(settings.clone(), slot, links, watched, notices.clone(), health_tx).in_current_span());

    let mut assembler = Assembler::new(catalog, streams, reached, tuning);
    assembler.notices = notices;
    let pulse = match sender_timeout {
        Duration::ZERO => Duration::from_secs(10),
        limit => (limit / 4).clamp(Duration::from_millis(500), Duration::from_secs(10)),
    };
    let mut pulse = interval(pulse);
    pulse.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut confirmed = from;
    let mut watching = true;
    let mut heard = Instant::now();
    let mut ready: Option<SourceUnit> = None;
    // Um motivo para parar que espera o que veio antes dele ser entregue.
    let mut stop: Option<Error> = None;
    loop {
        if ready.is_none()
            && let Some(error) = stop.take()
        {
            wire.close().await;
            return Err(error);
        }
        let deadline = assembler.deadline().unwrap_or_else(|| Instant::now() + IDLE);
        tokio::select! {
            biased;
            () = context.cancel.cancelled() => {
                _ = wire.confirm(confirmed, false).await;
                wire.close().await;
                return Ok(SourceEnd::Cancelled);
            }
            changed = context.acked.changed(), if watching => {
                watching = changed.is_ok();
                let lsn = context.acked.borrow_and_update().as_ref().and_then(acked_lsn);
                if let Some(lsn) = lsn.filter(|l| *l > confirmed) {
                    confirmed = lsn;
                    wire.confirm(confirmed, false).await?;
                }
            }
            Ok(()) = health.changed() => {
                let Health { broken, since, .. } = health.borrow_and_update().clone();
                for (stream, since, parts) in since {
                    if let Some(table) = assembler.reached.tables.get_mut(&*stream) {
                        (table.since, table.parts) = (Some(since), Some(parts));
                    }
                }
                if let Some(error) = broken {
                    wire.close().await;
                    return Err(error);
                }
            }
            _ = pulse.tick() => {
                // Enquanto o destino não acompanha, a conexão não é lida, e o silêncio é nosso.
                if ready.is_some() {
                    heard = Instant::now();
                }
                let quiet = heard.elapsed();
                if dead(quiet, health.borrow().working) {
                    return Err(crate::problem::dropped("seguir o log"));
                }
                wire.confirm(confirmed, quiet > SILENCE / 3).await?;
            }
            permit = context.out.reserve(), if ready.is_some() => {
                let Ok(permit) = permit else { return Ok(SourceEnd::Cancelled) };
                if let Some(mut unit) = ready.take() {
                    health.borrow().fill(&mut unit.lag, assembler.lsn());
                    permit.send(unit);
                    // O motor pode ter demorado a ter lugar. O próximo passo junta o que chegou enquanto isso.
                    assembler.sent.0 = Instant::now();
                }
            }
            event = wire.event(), if ready.is_none() => {
                heard = Instant::now();
                match event? {
                    Event::Change { data } => {
                        // Um erro aqui descarta o que estava à espera: a posição ainda não passou por ele.
                        assembler.change(data).await?;
                        stop = assembler.stopped.take();
                        if assembler.full() || stop.is_some() {
                            ready = assembler.take()?;
                        }
                    }
                    Event::KeepAlive { end, reply } => {
                        assembler.idle(end);
                        if reply {
                            wire.confirm(confirmed, false).await?;
                        }
                        if assembler.waiting() == 0 && assembler.stale(if reply { Duration::from_secs(1) } else { IDLE }) {
                            ready = assembler.take()?;
                        }
                    }
                }
            }
            () = sleep_until(deadline), if ready.is_none() && assembler.deadline().is_some() => ready = assembler.take()?,
        }
    }
}

// ---------------------------------------------------------------- saúde

#[derive(Debug, Clone, Default)]
struct Health {
    /// O fim do log no servidor.
    end: Option<Lsn>,
    /// A última vez em que o servidor foi visto trabalhando nesta replicação.
    working: Option<Instant>,
    /// Quanto o relógio do servidor está à frente do nosso.
    skew: TimeDelta,
    /// Uma tabela saiu do log, e nada chegaria para avisar.
    broken: Option<Error>,
    /// Até onde as entradas de partição de cada objeto já foram conferidas, e as partições que ele tinha.
    since: Vec<(Arc<str>, u64, Parts)>,
}

impl Health {
    fn fill(&self, lag: &mut SourceLag, lsn: Lsn) {
        lag.bytes = self.end.map(|end| end.0.saturating_sub(lsn.0));
        // O atraso em tempo é a diferença para o nosso relógio, então a hora precisa estar nele.
        lag.at = lag.at.map(|at| at - self.skew);
    }
}

/// Mede o log e avisa quando o servidor está perto de apagar o que ainda não foi lido. Uma falha aqui não para a
/// leitura: a conexão de replicação tem os próprios sinais.
async fn observe(
    settings: Settings,
    name: String,
    links: Vec<slot::Link>,
    mut watched: Vec<Watched>,
    notices: Sink,
    health: watch::Sender<Health>,
) {
    let mut session = None;
    let mut working = None;
    let mut every = interval(WATCH);
    every.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        every.tick().await;
        if session.as_ref().is_none_or(|s: &crate::conn::Session| s.client.is_closed()) {
            session = settings.connect(Side::Source).await.ok();
        }
        let Some(open) = &session else { continue };
        let sent = Utc::now();
        let sql = "SELECT pg_current_wal_lsn()::text, clock_timestamp(), \
                   (SELECT wal_status FROM pg_replication_slots WHERE slot_name = $1), \
                   COALESCE((SELECT a.wait_event_type IS NULL OR a.wait_event_type NOT IN ('Activity', 'Client') \
                     FROM pg_replication_slots s JOIN pg_stat_activity a ON a.pid = s.active_pid WHERE s.slot_name = $1), false)";
        let Ok(rows) = open.rows("medir o atraso", sql, &[&name]).await else {
            session = None;
            continue;
        };
        let middle = sent + (Utc::now() - sent) / 2;
        let Some(row) = rows.first() else { continue };
        let end = row.try_get::<_, String>(0).ok().and_then(|t| t.parse().ok());
        let skew = row.try_get::<_, DateTime<Utc>>(1).map(|t| t - middle).unwrap_or_default();
        if let Ok(Some(status)) = row.try_get::<_, Option<String>>(2)
            && status == "unreserved"
        {
            tracing::warn!(slot = %name, "o Postgres está perto de apagar o log que este pipeline ainda não leu");
        }
        // Parado, ele espera por mais log ou por nós.
        if row.try_get(3).unwrap_or(false) {
            working = Some(Instant::now());
        }
        let mut broken = slot::broken(open, &name, &links).await.ok().flatten();
        // Uma tabela que saiu do log já para o pipeline, e as partições dela não têm mais o que dizer.
        let gone = broken.is_some();
        for table in watched.iter_mut().filter(|_| !gone) {
            match table.look(open, &notices).await {
                Ok(problem) => broken = broken.or(problem),
                // A próxima volta confere de novo, a partir do mesmo ponto.
                Err(e) => {
                    tracing::warn!(table = %table.table.name, error = %e, "não foi possível conferir as partições")
                }
            }
        }
        // Sem a lista nova, a posição fica com a de antes, e quem voltar confere de novo.
        let since = watched
            .iter()
            .filter_map(|w| Some((w.stream.clone(), w.since?, Parts::pack(w.known.as_ref()?).ok()?)))
            .collect();
        if health.send(Health { end, working, skew, broken, since }).is_err() {
            return;
        }
    }
}

// ---------------------------------------------------------------- montagem

/// Uma tabela como o servidor descreveu por último.
struct Live {
    stream: usize,
    /// As colunas que entram e a posição de cada uma na mudança.
    columns: Vec<(usize, Column)>,
    /// A posição de cada coluna da chave em `columns`.
    key: Vec<usize>,
    /// Uma chave que muda vira exclusão e inserção. Um destino que só acrescenta recebe só a linha nova.
    keyed: bool,
    /// Sobe a cada descrição nova. Um lote só tem linhas de uma descrição.
    version: u64,
}

struct Open {
    version: u64,
    unset: Vec<usize>,
    /// Os nomes ficam aqui: a tabela pode ganhar outra descrição antes de o lote fechar.
    unset_names: Arc<[String]>,
    rows: RowSet,
}

struct Transaction {
    commit: Lsn,
    at: DateTime<Utc>,
    /// Mudanças de linha que já chegaram, de qualquer tabela.
    seen: u64,
    /// As que já tinham passado antes da retomada.
    skip: u64,
}

struct Assembler<'a> {
    catalog: &'a Catalog,
    streams: Vec<Stream>,
    names: HashMap<TableName, usize>,
    tuning: Tuning,
    reached: Reached,
    relations: HashMap<u32, Option<Arc<Live>>>,
    version: u64,
    open: HashMap<usize, Open>,
    batches: Vec<ChangeBatch>,
    rejects: Vec<SourceReject>,
    rows: usize,
    bytes: usize,
    /// A hora em que a primeira linha à espera chegou.
    since: Option<Instant>,
    transaction: Option<Transaction>,
    /// A hora da última mudança que entrou.
    at: Option<DateTime<Utc>>,
    origin: String,
    sent: (Instant, Option<Lsn>),
    /// Por que a leitura não pode seguir. O que veio antes ainda precisa sair.
    stopped: Option<Error>,
    notices: Sink,
}

impl<'a> Assembler<'a> {
    fn new(catalog: &'a Catalog, streams: Vec<Stream>, reached: Reached, tuning: Tuning) -> Self {
        let names = streams.iter().enumerate().map(|(at, s)| (s.table.name.clone(), at)).collect();
        let sent = (Instant::now(), reached.lsn);
        Self {
            notices: None,
            catalog,
            streams,
            names,
            tuning,
            reached,
            relations: HashMap::new(),
            version: 0,
            open: HashMap::new(),
            batches: Vec::new(),
            rejects: Vec::new(),
            rows: 0,
            bytes: 0,
            since: None,
            transaction: None,
            at: None,
            origin: String::new(),
            sent,
            stopped: None,
        }
    }

    fn lsn(&self) -> Lsn {
        self.reached.lsn.unwrap_or_default()
    }
    fn waiting(&self) -> usize {
        self.rows
    }
    fn full(&self) -> bool {
        let overdue = self.deadline().is_some_and(|at| at <= Instant::now());
        self.rows > 0 && (overdue || self.rows >= self.tuning.rows || self.bytes >= self.tuning.bytes)
    }
    /// Quando entregar o que está à espera. No meio de uma transação, só o tamanho decide.
    fn deadline(&self) -> Option<Instant> {
        self.since.filter(|_| self.transaction.is_none()).map(|s| self.tuning.due(s, self.sent.0))
    }
    /// O log andou sem mudanças nas nossas tabelas.
    fn idle(&mut self, end: Lsn) {
        // Depois de uma retomada, a transação que estava pela metade ainda não voltou. Andar agora esqueceria o que dela
        // já passou.
        if self.transaction.is_none() && self.reached.partial.is_none() && self.reached.lsn < Some(end) {
            self.reached.lsn = Some(end);
        }
    }
    fn stale(&self, after: Duration) -> bool {
        self.transaction.is_none() && self.reached.lsn > self.sent.1 && self.sent.0.elapsed() >= after
    }

    /// Fecha o passo. A posição vale para tudo o que está nele, mesmo no meio de uma transação.
    fn take(&mut self) -> Result<Option<SourceUnit>> {
        // `Option` porque quem chama guarda o passo até o motor ter lugar.
        let mut open: Vec<_> = self.open.drain().collect();
        open.sort_unstable_by_key(|(stream, _)| *stream);
        for (_, open) in open {
            self.close(open)?;
        }
        if let Some(t) = &self.transaction {
            let partial = Partial { commit: t.commit, changes: t.seen.max(t.skip) };
            self.reached.partial = Some(partial).filter(|p| p.changes > 0);
        }
        self.sent = (Instant::now(), self.reached.lsn);
        self.rows = 0;
        self.since = None;
        Ok(Some(SourceUnit {
            batches: std::mem::take(&mut self.batches),
            rejects: std::mem::take(&mut self.rejects),
            position: self.reached.write()?,
            bytes: std::mem::take(&mut self.bytes) as u64,
            reading: Reading::Follow,
            copied: Vec::new(),
            lag: SourceLag { at: self.at.take(), ..SourceLag::default() },
        }))
    }

    fn close(&mut self, mut open: Open) -> Result<()> {
        if open.rows.is_empty() {
            return Ok(());
        }
        let rows = open.rows.finish(&self.origin, self.at, open.unset_names)?;
        self.rejects.extend(rows.rejects);
        if !rows.batch.is_empty() {
            self.batches.push(rows.batch);
        }
        Ok(())
    }

    async fn change(&mut self, data: Bytes) -> Result<()> {
        let message = Message::parse(data)?;
        match message {
            Message::Begin { commit, at } => {
                let skip = match self.reached.partial.take() {
                    None => 0,
                    Some(partial) if partial.commit == commit => partial.changes,
                    Some(_) => {
                        return Err(Error::position_lost("A transação que estava pela metade não voltou na retomada.")
                            .with_fix("Refaça a carga."));
                    }
                };
                let at = at.checked_add(EPOCH_2000).and_then(DateTime::from_timestamp_micros).unwrap_or_default();
                self.transaction = Some(Transaction { commit, at, seen: 0, skip });
                self.origin = commit.to_string();
            }
            Message::Commit { end } => {
                self.transaction = None;
                self.reached.partial = None;
                self.reached.lsn = self.reached.lsn.max(Some(end));
            }
            Message::Relation(relation) => {
                let oid = relation.oid;
                let live = self.describe(relation).await?;
                self.relations.insert(oid, live.map(Arc::new));
            }
            Message::Insert { relation, new } => {
                if let Some(live) = self.wanted(relation)? {
                    self.push(&live, Op::Insert, &new)?;
                }
            }
            Message::Update { relation, old, new } => {
                if let Some(live) = self.wanted(relation)? {
                    self.update(&live, old, new).await?;
                }
            }
            Message::Delete { relation, old } => {
                if let Some(live) = self.wanted(relation)? {
                    self.push(&live, Op::Delete, &old)?;
                }
            }
            Message::Truncate { relations } => {
                let ours = relations.iter().find_map(|r| self.relations.get(r)?.as_ref());
                if let Some(live) = ours {
                    let table = &self.streams[live.stream].table.name;
                    self.stopped = Some(
                        Error::position_lost(format!("Alguém esvaziou a tabela {table} com TRUNCATE."))
                            .with_fix(slot::STALE),
                    );
                }
            }
            Message::Other => {}
        }
        Ok(())
    }

    /// Conta a mudança e devolve a tabela, se ela é do pipeline e ainda não tinha passado.
    fn wanted(&mut self, relation: u32) -> Result<Option<Arc<Live>>> {
        let transaction =
            self.transaction.as_mut().ok_or_else(|| Error::internal("uma mudança chegou fora de uma transação"))?;
        transaction.seen += 1;
        if transaction.seen <= transaction.skip {
            return Ok(None);
        }
        let live = self.relations.get(&relation);
        live.cloned().ok_or_else(|| Error::internal("uma mudança chegou antes da descrição da tabela"))
    }

    async fn update(&mut self, live: &Live, old: Option<Tuple>, mut new: Tuple) -> Result<()> {
        let mut moved = false;
        if let Some(old) = &old {
            for (cell, before) in new.iter_mut().zip(old) {
                // `REPLICA IDENTITY FULL` manda o valor grande na linha antiga.
                if *cell == Cell::Unchanged && *before != Cell::Null {
                    *cell = before.clone();
                }
            }
            moved = live.keyed
                && live.key.iter().any(|k| {
                    let at = live.columns[*k].0;
                    new.get(at) != old.get(at)
                });
        }
        if !moved {
            return self.push(live, Op::Update, &new);
        }
        // A chave mudou: no destino são duas linhas, a que sai e a que entra.
        if let Some(old) = &old {
            self.push(live, Op::Delete, old)?;
        }
        if new.contains(&Cell::Unchanged) {
            self.fetch(live, &mut new).await?;
        }
        self.push(live, Op::Insert, &new)
    }

    /// Busca na tabela os valores grandes que o servidor não mandou. A linha nova não existe no destino, então não há
    /// de onde manter o valor. Se a linha já mudou de novo, a mudança seguinte traz a correção.
    async fn fetch(&self, live: &Live, new: &mut Tuple) -> Result<()> {
        const WHAT: &str = "buscar um valor grande";
        let missing: Vec<&(usize, Column)> =
            live.columns.iter().filter(|(at, _)| new.get(*at) == Some(&Cell::Unchanged)).collect();
        let mut filter = Vec::new();
        for (at, column) in live.key.iter().map(|k| &live.columns[*k]) {
            let Some(Cell::Text(value)) = new.get(*at) else { return Ok(()) };
            let value = literal(&String::from_utf8_lossy(value));
            filter.push(format!("t.{} = {value}::{}", ident(&column.name), column.native));
        }
        if missing.is_empty() || filter.is_empty() {
            return Ok(());
        }
        let columns: Vec<String> = missing.iter().map(|(_, c)| written(&format!("t.{}", ident(&c.name)))).collect();
        let table = self.streams[live.stream].table.name.sql();
        let sql = format!("SELECT {} FROM {table} t WHERE {}", columns.join(", "), filter.join(" AND "));
        let rows = self.catalog.session().await?.rows(WHAT, &sql, &[]).await?;
        let [row] = rows.as_slice() else { return Ok(()) };
        for (i, (at, _)) in missing.into_iter().enumerate() {
            let value: Option<String> = row.try_get(i).map_err(|e| explain(&e, WHAT))?;
            new[*at] = value.map_or(Cell::Null, |v| Cell::Text(v.into_bytes().into()));
        }
        Ok(())
    }

    fn push(&mut self, live: &Live, op: Op, cells: &Tuple) -> Result<()> {
        let unset: Vec<usize> =
            (0..live.columns.len()).filter(|c| cells.get(live.columns[*c].0) == Some(&Cell::Unchanged)).collect();
        if let Some(k) = live.key.iter().find(|k| unset.contains(k)) {
            let table = &self.streams[live.stream].table.name;
            return Err(Error::data(format!(
                "A chave {} de {table} é grande demais e não veio na mudança.",
                live.columns[*k].1.name
            ))
            .with_fix(format!("Execute e refaça a carga:\nALTER TABLE {} REPLICA IDENTITY FULL;", table.sql())));
        }
        let fits = self.open.get(&live.stream).is_some_and(|o| o.version == live.version && o.unset == unset);
        if !fits {
            if let Some(open) = self.open.remove(&live.stream) {
                self.close(open)?;
            }
            let stream = &self.streams[live.stream];
            let columns = live.columns.iter().enumerate().filter(|(c, _)| !unset.contains(c)).map(|(_, (_, c))| c);
            let keys: Vec<String> = live.key.iter().map(|k| live.columns[*k].1.name.clone()).collect();
            let rows = RowSet::new(stream.name.clone(), columns, &keys);
            let unset_names = unset.iter().map(|c| live.columns[*c].1.name.clone()).collect();
            self.open.insert(live.stream, Open { version: live.version, unset: unset.clone(), unset_names, rows });
        }
        if let Some(open) = self.open.get_mut(&live.stream) {
            let before = open.rows.bytes();
            let values = live.columns.iter().enumerate().filter(|(c, _)| !unset.contains(c)).map(|(_, (at, _))| {
                match cells.get(*at) {
                    Some(Cell::Text(value)) => Some(value.as_ref()),
                    _ => None,
                }
            });
            open.rows.push_text(op, values);
            self.bytes += open.rows.bytes() - before;
        }
        self.rows += 1;
        self.since.get_or_insert_with(Instant::now);
        self.at = self.transaction.as_ref().map(|t| t.at);
        Ok(())
    }

    /// Liga a descrição que o servidor mandou a um objeto do pipeline. `None`: a tabela não é nossa.
    async fn describe(&mut self, relation: Relation) -> Result<Option<Live>> {
        const WHAT: &str = "ler as colunas de uma tabela que mudou";
        let name = TableName::new(&relation.schema, &relation.name);
        let Some(stream) = self.names.get(&name).copied() else {
            if let Some(stream) = self.streams.iter().find(|s| s.table.oid == relation.oid) {
                return Err(Error::invalid(format!("A tabela {} agora se chama {name}.", stream.table.name))
                    .with_fix("Troque o nome no pipeline, ou volte o nome da tabela."));
            }
            return Ok(None);
        };
        let session = self.catalog.session().await?;
        self.catalog.types.load(&session, relation.columns.iter().map(|c| c.oid)).await?;
        // O nome do tipo vai no esquema do lote, e precisa ser igual ao da cópia.
        let oids: Vec<u32> = relation.columns.iter().map(|c| c.oid).collect();
        let modifiers: Vec<i32> = relation.columns.iter().map(|c| c.modifier).collect();
        let sql = "SELECT format_type(o, m) FROM unnest($1::oid[], $2::int4[]) WITH ORDINALITY u(o, m, n) ORDER BY n";
        let natives: Vec<String> = session
            .rows(WHAT, sql, &[&oids, &modifiers])
            .await?
            .iter()
            .map(|r| r.try_get(0))
            .collect::<Result<_, _>>()
            .map_err(|e| explain(&e, WHAT))?;
        // Os arquivos vêm antes das colunas: ver o fim de `compare`.
        let files = tables::files(&session, &[&self.streams[stream].table]).await?.pop().unwrap_or_default();
        let now = tables::columns(&session, &self.catalog.types, &[relation.oid]).await?.remove(&relation.oid);
        let now: HashMap<String, Column> = now.unwrap_or_default().into_iter().map(|c| (c.name.clone(), c)).collect();
        let mut columns = Vec::new();
        let mut identity = HashSet::new();
        for (at, (sent, native)) in relation.columns.into_iter().zip(natives).enumerate() {
            let current = now.get(&sent.name);
            if current.is_some_and(|c| c.generated) {
                continue;
            }
            if sent.identity {
                identity.insert(sent.name.clone());
            }
            let kind = self.catalog.types.kind(sent.oid, sent.modifier);
            let nullable = current.is_none_or(|c| c.nullable);
            columns.push((at, Column { name: sent.name, kind, native, nullable, generated: false }));
        }
        self.compare(&session, stream, &columns, &now, files).await?;
        let wanted = &self.streams[stream].key;
        // Sem chave escolhida, a da tabela só diz quais colunas são obrigatórias, como na cópia.
        let names: Vec<&String> = if wanted.is_empty() {
            self.streams[stream].table.key().iter().filter(|k| identity.contains(*k)).collect()
        } else {
            wanted.iter().collect()
        };
        let mut key = Vec::with_capacity(names.len());
        for name in names {
            let at = columns.iter().position(|(_, c)| c.name == *name).filter(|_| identity.contains(name));
            let table = &self.streams[stream].table.name;
            key.push(at.ok_or_else(|| {
                Error::invalid(format!("A coluna {name} não identifica mais uma linha de {table}.")).with_fix(
                    "A chave ou a REPLICA IDENTITY da tabela mudou. Ajuste a chave no pipeline e refaça a carga.",
                )
            })?);
        }
        let keyed = !self.streams[stream].key.is_empty();
        self.version += 1;
        Ok(Some(Live { stream, columns, key, keyed, version: self.version }))
    }

    /// Avisa quando as linhas antigas da origem ganharam outro valor sem passar pelo log. `ADD COLUMN` com um valor
    /// padrão, `ALTER TYPE` e `RENAME COLUMN` mudam todas elas, e o log só conta que as colunas são outras. `now` são as
    /// colunas de agora no catálogo, que pode estar à frente do log.
    async fn compare(
        &mut self,
        session: &Session,
        stream: usize,
        columns: &[(usize, Column)],
        now: &HashMap<String, Column>,
        files: String,
    ) -> Result<()> {
        const WHAT: &str = "conferir as colunas que mudaram";
        let shape: BTreeMap<String, String> = columns.iter().map(|(_, c)| (c.name.clone(), c.native.clone())).collect();
        let Stream { name, table, .. } = &self.streams[stream];
        let Some(past) = self.reached.tables.get(&**name) else { return Ok(()) };
        // Só um comando que reescreve as linhas muda os valores antigos.
        let rewritten = files != past.files;
        let at = self.transaction.as_ref().map(|t| t.commit).unwrap_or_default();
        // A cópia já trouxe a tabela como esta mudança a deixou.
        if past.from.is_some_and(|from| at < from) {
            return Ok(());
        }
        let mut found = Vec::new();
        let names: Vec<&str> = columns.iter().map(|(_, c)| c.name.as_str()).collect();
        let numbers = tables::numbers(session, table.oid, &names, &past.numbers).await?;
        // Para o log, uma coluna com outro nome é uma que sumiu e outra que nasceu. O destino faz o mesmo, e nele as linhas
        // antigas ficam sem a nova.
        let renamed: BTreeMap<&str, &str> = numbers
            .iter()
            .filter_map(|(to, number)| {
                let from = past.numbers.iter().find(|(name, n)| *n == number && *name != to)?.0;
                Some((to.as_str(), from.as_str()))
            })
            .collect();
        for (to, from) in &renamed {
            tracing::warn!(
                table = %table.name, %from, %to,
                "uma coluna mudou de nome, e as linhas antigas do destino têm o valor só na de antes; refaça a carga para igualar"
            );
            found.push(notice::renamed(&table.name, table.oid, from, to, at));
        }
        let fresh = |n: &&String| !past.shape.contains_key(*n) && !renamed.contains_key(n.as_str());
        let new: Vec<&str> = shape.keys().filter(fresh).map(String::as_str).collect();
        if !new.is_empty() {
            // Um valor padrão que não muda fica só no catálogo, e o Postgres não reescreve a tabela. Em uma tabela
            // particionada, ele fica nas partições, que têm as linhas.
            let sql = "SELECT a.attname::text FROM pg_attribute a WHERE a.attrelid = $1 AND a.attname = ANY($2) \
                       AND (a.atthasmissing OR $3 AND (a.atthasdef OR a.attidentity::text <> '') \
                         OR EXISTS (SELECT 1 FROM pg_partition_tree($1::oid::regclass) p JOIN pg_attribute l \
                           ON l.attrelid = p.relid AND l.attname = a.attname AND l.atthasmissing))";
            for row in session.rows(WHAT, sql, &[&table.oid, &new, &rewritten]).await? {
                let column: String = row.try_get(0).map_err(|e| explain(&e, WHAT))?;
                tracing::warn!(
                    table = %table.name, %column,
                    "uma coluna nova tem um valor padrão, e as linhas antigas do destino ficaram sem ele; refaça a carga para igualar"
                );
                found.push(notice::defaulted(&table.name, table.oid, &column, at));
            }
        }
        // Alargar um `varchar` não reescreve nada, e nenhum valor muda.
        for (column, to) in shape.iter().filter(|_| rewritten) {
            let Some(from) = past.shape.get(column).filter(|from| *from != to) else { continue };
            tracing::warn!(
                table = %table.name, %column, %from, %to,
                "uma coluna mudou de tipo, e as linhas antigas do destino ficaram com o valor anterior; refaça a carga para igualar"
            );
            found.push(notice::retyped(&table.name, table.oid, column, from, to, at));
        }
        for notice in found {
            notice::tell(&self.notices, notice).await?;
        }
        let same = now.values().filter(|c| !c.generated).all(|c| shape.get(&c.name) == Some(&c.native));
        if let Some(past) = self.reached.tables.get_mut(&**name) {
            // Enquanto o log não alcança o catálogo, os arquivos podem ser de uma mudança que ainda vai chegar. Trocar o
            // número agora a esconderia.
            if same {
                past.files = files;
            }
            (past.shape, past.numbers) = (shape, numbers);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn servidor_que_trabalha_calado_nao_esta_morto() {
        let (minute, now) = (Duration::from_secs(60), Instant::now());
        assert!(!dead(minute, None));
        assert!(dead(2 * minute, None));
        assert!(!dead(60 * minute, Some(now)));
        if let Some(before) = now.checked_sub(2 * minute) {
            assert!(dead(60 * minute, Some(before)));
        }
    }

    /// O servidor manda sinais de vida enquanto relê uma transação grande, antes de mandar o começo dela de novo.
    #[tokio::test]
    async fn sinal_de_vida_depois_da_retomada_nao_esquece_a_transacao_pela_metade() {
        let config = pipedeck_core::Config::from_values([("host", "x"), ("database", "x"), ("user", "x")]);
        let catalog = Catalog::new(Settings::new(crate::conn::Flavor::Postgres, &config).expect("configuração"));
        let partial = Partial { commit: Lsn(500), changes: 7 };
        let reached = Reached { lsn: Some(Lsn(100)), partial: Some(partial), ..Reached::default() };
        let mut assembler = Assembler::new(&catalog, Vec::new(), reached, Tuning::default());
        assembler.idle(Lsn(300));
        assert!(!assembler.stale(Duration::ZERO), "a posição andou sem a transação");
        let unit = assembler.take().expect("passo").expect("passo");
        assert_eq!(Reached::read(&unit.position).expect("posição").partial, Some(partial));
        // `BEGIN` da mesma transação: as sete primeiras mudanças continuam puladas.
        let mut begin = vec![b'B'];
        begin.extend(500_u64.to_be_bytes());
        begin.extend([0; 12]);
        assembler.change(begin.into()).await.expect("começa");
        assert_eq!(assembler.transaction.expect("aberta").skip, 7);
    }
}
