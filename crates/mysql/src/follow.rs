//! O seguimento: recebe os eventos do binlog, junta as linhas em passos e só fecha um passo no fim de uma transação.

use std::{borrow::Cow, collections::HashMap, sync::Arc, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use futures::StreamExt;
use mysql_async::{
    BinlogStream, BinlogStreamRequest,
    binlog::{
        EventType,
        events::{
            Event, EventData, OptionalMetaExtractor, OptionalMetadataField, RowsEventData, TableMapEvent,
            TransactionPayloadEvent,
        },
    },
    prelude::Queryable,
};
use pipedeck_core::{
    ChangeBatch, Error, Op, Result,
    driver::{Reading as Phase, SourceContext, SourceEnd, SourceLag, SourceReject, SourceUnit, Tuning},
};
use tokio::{
    sync::watch,
    task::JoinSet,
    time::{Instant, MissedTickBehavior, interval, sleep_until, timeout},
};
use uuid::Uuid;

use crate::{
    charset::{Charset, Charsets},
    conn::{QUICK, Settings, Side},
    gtid::{Gtid, GtidSet},
    image::{self, Raw, Wire, cell, split},
    names::TableName,
    position::{Log, Partial, Reached, digest},
    problem::{self, explain, within},
    server::{LogFile, log_files},
    source::{Catalog, Herald, Stream, purged_log},
    sql::{Effect, Rewrite, effect},
    tables,
    types::{Column, Kind, Reading},
    values::RowSet,
};

/// De quanto em quanto tempo a posição anda quando só outras tabelas mudam.
const IDLE: Duration = Duration::from_secs(10);
/// O servidor manda um sinal de vida neste ritmo quando não há mudanças.
const HEARTBEAT: Duration = Duration::from_secs(5);
/// Passar disto sem nenhum sinal é uma conexão morta.
const SILENCE: Duration = Duration::from_secs(60);
/// O maior tempo de um evento só a caminho. Um evento pode ter 1 GB, e o sinal de vida espera ele acabar.
const DELIVERY: Duration = Duration::from_secs(30 * 60);
/// O caminho mais lento que ainda conta como vivo, em bytes por segundo.
const SLOW_ROAD: u64 = 100_000;
const WATCH: Duration = Duration::from_secs(10);
/// O prazo de uma leitura à frente, para saber se há outra mudança de estrutura.
const AHEAD: Duration = Duration::from_secs(10 * 60);
/// Uma estrutura que só o próprio binlog descreve.
pub const CHANGED: &str = "-";
const TEXT_LOG: &str = "Não deixe nenhuma sessão mudar binlog_format: ele precisa ser ROW. Depois, refaça a carga.";

pub struct Setup<'a> {
    pub settings: &'a Settings,
    pub catalog: &'a mut Catalog,
    pub folds: bool,
    pub streams: Vec<Stream>,
    pub reached: Reached,
    pub context: SourceContext,
    pub tuning: Tuning,
    pub reading: Reading,
    pub pipeline: &'a str,
    pub herald: Herald,
}

pub async fn run(setup: Setup<'_>) -> Result<SourceEnd> {
    let Setup { settings, catalog, folds, streams, reached, context, tuning, reading, pipeline, herald } = setup;
    let log = reached.log.clone().ok_or_else(|| Error::internal("o seguimento começou sem um ponto do binlog"))?;
    let mut stream = open(settings, pipeline, &log, false).await?;
    let (health_tx, health) = watch::channel(Health::default());
    let mut tasks = JoinSet::new();
    tasks.spawn(observe(settings.clone(), health_tx));

    let mut assembler =
        Assembler::new(settings, catalog, pipeline, folds, streams, reached, log, tuning, reading, herald)?;
    let mut pulse = interval(SILENCE / 6);
    pulse.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut heard = Instant::now();
    let mut ready: Option<SourceUnit> = None;
    // Um motivo para parar que espera o que veio antes dele ser entregue.
    let mut stop: Option<Error> = None;
    loop {
        if ready.is_none()
            && let Some(error) = stop.take()
        {
            return Err(error);
        }
        let deadline = assembler.deadline().unwrap_or_else(|| Instant::now() + IDLE);
        tokio::select! {
            biased;
            () = context.cancel.cancelled() => {
                _ = timeout(Duration::from_secs(1), stream.close()).await;
                return Ok(SourceEnd::Cancelled);
            }
            _ = pulse.tick() => {
                // Enquanto o destino não acompanha, a conexão não é lida, e o silêncio é nosso.
                if ready.is_some() {
                    heard = Instant::now();
                }
                if silent(heard.elapsed(), health.borrow().missing(&assembler.log)) {
                    return Err(problem::dropped("seguir o binlog"));
                }
            }
            permit = context.out.reserve(), if ready.is_some() => {
                let Ok(permit) = permit else { return Ok(SourceEnd::Cancelled) };
                if let Some(mut unit) = ready.take() {
                    health.borrow().fill(&mut unit.lag, &assembler.log);
                    permit.send(unit);
                    // O motor pode ter demorado a ter lugar. O próximo passo junta o que chegou enquanto isso.
                    assembler.sent.0 = Instant::now();
                }
            }
            event = stream.next(), if ready.is_none() => {
                let event = event.ok_or_else(|| problem::dropped("seguir o binlog"))?.map_err(|e| broken(&e))?;
                // Um erro aqui descarta o que estava à espera: a posição ainda não passou por ele.
                assembler.event(&event).await?;
                // Olhar à frente depois de um `ALTER TABLE` demora, e nesse tempo o silêncio é nosso.
                heard = Instant::now();
                stop = assembler.stopped.take();
                if assembler.full() || assembler.stale() || (stop.is_some() && assembler.rows > 0) {
                    ready = Some(assembler.take()?);
                }
            }
            () = sleep_until(deadline), if ready.is_none() && assembler.deadline().is_some() => ready = Some(assembler.take()?),
        }
    }
}

/// Informa se a conexão morreu. `missing`: quantos bytes do binlog ainda não chegaram. O servidor não serve para dizer
/// isso, porque ele dá o envio como feito com os bytes ainda no caminho.
fn silent(quiet: Duration, missing: Option<u64>) -> bool {
    let travel = Duration::from_secs(missing.unwrap_or(0) / SLOW_ROAD);
    quiet > (SILENCE + travel).min(DELIVERY)
}

/// Pede o binlog a partir de um ponto. `ahead`: até o fim de agora, sem esperar o que vem.
async fn open(settings: &Settings, pipeline: &str, log: &Log, ahead: bool) -> Result<BinlogStream> {
    const WHAT: &str = "abrir o binlog";
    let mut session = settings.connect(Side::Source).await?;
    // O servidor derruba uma leitura antiga com a mesma identidade. Assim, uma conexão que ficou de uma queda não sobra.
    let role = if ahead { "olhar à frente" } else { "seguir" };
    let (high, low) = (digest([pipeline, role]), digest([role, pipeline]));
    let id = Uuid::from_u64_pair(high, low);
    let beat = HEARTBEAT.as_nanos();
    session
        .run(
            WHAT,
            &format!(
                "SET @source_heartbeat_period = {beat}, @master_heartbeat_period = {beat}, @replica_uuid = '{id}', @slave_uuid = '{id}'"
            ),
        )
        .await?;
    // Zero e os números pequenos costumam ser de servidores de verdade.
    let number = (high >> 32) as u32 | 0x8000_0000;
    let mut request = BinlogStreamRequest::new(number);
    if ahead {
        request = request.with_non_blocking();
    }
    let place;
    if let Some(gtid) = &log.gtid {
        request = request.with_gtid().with_gtid_set(gtid.parse::<GtidSet>()?.blocks());
    } else {
        place = placed(log, || async { log_files(&mut session).await }).await?;
        request = request.with_filename(place.0.as_bytes()).with_pos(place.1);
    }
    timeout(QUICK, session.into_conn().get_binlog_stream(request))
        .await
        .map_err(|_| problem::slow(QUICK, WHAT))?
        .map_err(|e| broken(&e))
}

/// O pedido por arquivo só tem 32 bits para o byte. Um arquivo passa disso quando uma única transação é maior que
/// 4 GB, e nesse caso o servidor troca de arquivo logo depois dela.
async fn placed<F: Future<Output = Result<Vec<LogFile>>>>(
    log: &Log,
    files: impl FnOnce() -> F,
) -> Result<(String, u64)> {
    if log.at <= u64::from(u32::MAX) {
        return Ok((log.file.clone(), log.at));
    }
    let files = files().await?;
    let next = files
        .iter()
        .position(|(name, size)| *name == log.file && *size <= log.at + 1_024)
        .and_then(|at| files.get(at + 1));
    next.map(|(name, _)| (name.clone(), 4)).ok_or_else(|| {
        Error::unavailable("O arquivo do binlog passou de 4 GB, e o MySQL ainda não abriu o próximo.")
            .with_fix("Execute na origem:\nFLUSH BINARY LOGS;")
    })
}

/// Traduz um erro da leitura do binlog. O mesmo código serve para tudo, e a diferença está no texto.
fn broken(e: &mysql_async::Error) -> Error {
    let mysql_async::Error::Server(said) = e else { return explain(e, "seguir o binlog") };
    let text = said.message.to_lowercase();
    let has = |parts: &[&str]| parts.iter().any(|p| text.contains(p));
    match said.code {
        1236 | 1789 if has(&["max_allowed_packet"]) => {
            Error::invalid("Uma mudança é maior que max_allowed_packet no servidor.")
                .with_fix("Execute na origem:\nSET GLOBAL max_allowed_packet = 1073741824;")
        }
        1236 | 1789
            if has(&[
                "purged",
                "could not find",
                "impossible position",
                "file size",
                "does not exist",
                "more gtids",
            ]) =>
        {
            purged_log()
        }
        1236 if has(&["same server_uuid", "same server_id", "same server-id"]) => {
            Error::unavailable("Outra leitura deste mesmo pipeline tomou o lugar desta.")
        }
        1236 => Error::unavailable(format!("O MySQL parou de mandar o binlog: {}.", said.message)),
        1227 | 1045 => explain(e, "seguir o binlog").with_fix(crate::server::replication_grant("<usuário>")),
        _ => explain(e, "seguir o binlog"),
    }
}

/// A hora em que um arquivo do binlog nasceu. O servidor manda a descrição do arquivo antes de tudo.
pub async fn born(settings: &Settings, pipeline: &str, file: &str) -> Result<u32> {
    let start = Log { file: file.to_owned(), at: crate::source::FILE_START, ..Log::default() };
    let mut stream = open(settings, pipeline, &start, true).await?;
    let first = async {
        while let Some(event) = stream.next().await {
            let event = event.map_err(|e| broken(&e))?;
            if event.header().event_type() == Ok(EventType::FORMAT_DESCRIPTION_EVENT) {
                return Ok(event.header().timestamp());
            }
        }
        Err(strange("o começo de um arquivo"))
    };
    timeout(QUICK, first).await.map_err(|_| problem::slow(QUICK, "ler o começo do binlog"))?
}

/// O arquivo tem o nome de antes e é outro. O mesmo byte cairia no meio de mudanças que ninguém leu.
pub fn reborn() -> Error {
    Error::position_lost("O servidor recomeçou o binlog, e o ponto gravado é do binlog antigo.")
        .with_fix("Isso acontece depois de um RESET BINARY LOGS. Refaça a carga.")
}

/// Quais tabelas mudam de estrutura entre um ponto e o fim do binlog. Sem tempo para saber, todas.
pub async fn changed_ahead(
    settings: &Settings,
    pipeline: &str,
    log: &Log,
    folds: bool,
    names: &[&TableName],
) -> Result<Vec<bool>> {
    let mut changed = vec![false; names.len()];
    let mut ahead = open(settings, pipeline, log, true).await?;
    let scan = async {
        while let Some(event) = ahead.next().await {
            let event = event.map_err(|e| broken(&e))?;
            if event.header().event_type() != Ok(EventType::QUERY_EVENT) {
                continue;
            }
            let Ok(Some(EventData::QueryEvent(query))) = event.read_data() else { continue };
            for (name, changed) in names.iter().zip(&mut changed).filter(|(_, changed)| !**changed) {
                let ours = |t: &TableName| {
                    let (t, name) = (fold(t.clone(), folds), fold((*name).clone(), folds));
                    t.database == name.database && (t.name == "*" || t.name == name.name)
                };
                let effect = effect(&query.query(), &query.schema(), ours, |_| false);
                *changed = matches!(effect, Effect::Altered(..) | Effect::Lost(..));
            }
            if !changed.contains(&false) {
                break;
            }
        }
        Ok::<_, Error>(())
    };
    match timeout(AHEAD, scan).await {
        Ok(done) => done.map(|()| changed),
        Err(_) => Ok(vec![true; names.len()]),
    }
}

// ---------------------------------------------------------------- saúde

#[derive(Debug, Clone, Default)]
struct Health {
    files: Vec<LogFile>,
    /// Quanto o relógio do servidor está à frente do nosso.
    skew: TimeDelta,
}

impl Health {
    /// Quantos bytes do binlog faltam depois deste ponto.
    fn missing(&self, log: &Log) -> Option<u64> {
        // A medida é de até dez segundos atrás, e a leitura pode já ter passado dela.
        self.files.iter().position(|(name, _)| *name == log.file).map(|at| {
            let total: u64 = self.files[at..].iter().map(|(_, size)| size).sum();
            total.saturating_sub(log.at)
        })
    }

    fn fill(&self, lag: &mut SourceLag, log: &Log) {
        lag.bytes = self.missing(log);
        // O atraso em tempo é a diferença para o nosso relógio, então a hora precisa estar nele.
        lag.at = lag.at.map(|at| at - self.skew);
    }
}

/// Mede o binlog. Uma falha aqui não para a leitura: ela tem os próprios sinais.
async fn observe(settings: Settings, health: watch::Sender<Health>) {
    let mut session = None;
    let mut every = interval(WATCH);
    every.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        every.tick().await;
        if session.is_none() {
            session = settings.connect(Side::Source).await.ok();
        }
        let Some(open) = &mut session else { continue };
        let sent = Utc::now();
        let clock = within(
            QUICK,
            "medir o atraso",
            open.conn.query_first::<f64, _>("SELECT CAST(UNIX_TIMESTAMP(NOW(6)) AS DOUBLE)"),
        )
        .await;
        let middle = sent + (Utc::now() - sent) / 2;
        let (Ok(Some(clock)), Ok(files)) = (clock, log_files(open).await) else {
            session = None;
            continue;
        };
        let skew = DateTime::from_timestamp_micros((clock * 1e6) as i64).map(|t| t - middle).unwrap_or_default();
        if health.send(Health { files, skew }).is_err() {
            return;
        }
    }
}

// ---------------------------------------------------------------- montagem

/// Uma tabela como o binlog descreveu por último.
struct Live {
    stream: usize,
    wires: Vec<Wire>,
    /// As colunas que entram, uma para cada posição da linha.
    columns: Vec<(Column, Charset)>,
    /// A posição de cada coluna da chave.
    key: Vec<usize>,
    /// Uma chave que muda vira exclusão e inserção. Um destino que só acrescenta recebe só a linha nova.
    keyed: bool,
    /// Muda quando as colunas mudam. Um lote só tem linhas de uma descrição.
    shape: u64,
}

struct Open {
    shape: u64,
    rows: RowSet,
}

struct Transaction {
    gtid: Option<Gtid>,
    at: DateTime<Utc>,
    /// Linhas das nossas tabelas que já chegaram.
    seen: u64,
    /// As que já tinham passado antes da retomada.
    skip: u64,
    /// Depois de `BEGIN`. Sem ele, um comando sozinho já é a transação inteira.
    begun: bool,
    /// Uma transação em duas fases pode ser desfeita depois, em outro lugar do binlog.
    two_phase: bool,
}

struct Assembler<'a> {
    settings: &'a Settings,
    catalog: &'a mut Catalog,
    pipeline: &'a str,
    folds: bool,
    streams: Vec<Stream>,
    names: HashMap<TableName, usize>,
    tuning: Tuning,
    reading: Reading,
    reached: Reached,
    /// Até onde tudo passou.
    log: Log,
    done: Option<GtidSet>,
    /// Onde a leitura está agora, talvez no meio de uma transação.
    file: String,
    at: u64,
    /// A hora em que `file` nasceu.
    born: Option<u32>,
    /// Os eventos vêm de dentro de uma transação comprimida, e a posição deles não é do arquivo.
    packed: bool,
    charsets: Charsets,
    /// O conjunto de caracteres de cada número de ordenação.
    collations: HashMap<u16, String>,
    /// As colunas no ponto em que a leitura está, para um binlog sem nomes. `None`: ninguém sabe mais.
    layouts: Vec<Option<Vec<Column>>>,
    lives: HashMap<u64, Option<Arc<Live>>>,
    open: HashMap<usize, Open>,
    batches: Vec<ChangeBatch>,
    rejects: Vec<SourceReject>,
    rows: usize,
    bytes: usize,
    /// A hora em que a primeira linha à espera chegou.
    since: Option<Instant>,
    transaction: Option<Transaction>,
    /// A hora da última mudança que entrou.
    changed: Option<DateTime<Utc>>,
    sent: (Instant, Log),
    /// Por que a leitura não pode seguir. O que veio antes ainda precisa sair.
    stopped: Option<Error>,
    herald: Herald,
}

fn fold(name: TableName, folds: bool) -> TableName {
    if folds { TableName::new(name.database.to_lowercase(), name.name.to_lowercase()) } else { name }
}

fn again(message: String) -> Error {
    Error::position_lost(message)
        .with_fix("Refaça a carga. Ligue a opção de refletir exclusões para as linhas antigas saírem do destino.")
}

fn strange(what: &str) -> Error {
    Error::internal(format!("o binlog trouxe {what} em uma forma que o Pipedeck não lê"))
}

impl<'a> Assembler<'a> {
    #[allow(clippy::too_many_arguments)]
    fn new(
        settings: &'a Settings,
        catalog: &'a mut Catalog,
        pipeline: &'a str,
        folds: bool,
        streams: Vec<Stream>,
        reached: Reached,
        log: Log,
        tuning: Tuning,
        reading: Reading,
        herald: Herald,
    ) -> Result<Self> {
        let names = streams.iter().enumerate().map(|(at, s)| (fold(s.table.name.clone(), folds), at)).collect();
        let layouts = streams
            .iter()
            .map(|s| {
                let known = reached.tables.get(&*s.name).is_some_and(|c| c.shape == s.table.shape());
                known.then(|| s.table.columns.clone())
            })
            .collect();
        Ok(Self {
            settings,
            catalog,
            pipeline,
            folds,
            streams,
            names,
            tuning,
            reading,
            reached,
            done: log.gtid.as_deref().map(str::parse).transpose()?,
            file: log.file.clone(),
            at: log.at,
            born: log.born,
            packed: false,
            charsets: Charsets::default(),
            collations: HashMap::new(),
            layouts,
            lives: HashMap::new(),
            open: HashMap::new(),
            batches: Vec::new(),
            rejects: Vec::new(),
            rows: 0,
            bytes: 0,
            since: None,
            transaction: None,
            changed: None,
            sent: (Instant::now(), log.clone()),
            log,
            stopped: None,
            herald,
        })
    }

    fn full(&self) -> bool {
        let overdue = self.deadline().is_some_and(|at| at <= Instant::now());
        self.rows > 0 && (overdue || self.rows >= self.tuning.rows || self.bytes >= self.tuning.bytes)
    }
    /// Quando entregar o que está à espera. No meio de uma transação, só o tamanho decide.
    fn deadline(&self) -> Option<Instant> {
        self.since.filter(|_| self.transaction.is_none()).map(|s| self.tuning.due(s, self.sent.0))
    }
    /// O binlog andou sem mudanças nas nossas tabelas.
    fn stale(&self) -> bool {
        self.rows == 0 && self.transaction.is_none() && self.log != self.sent.1 && self.sent.0.elapsed() >= IDLE
    }

    /// Fecha o passo. A posição vale para tudo o que está nele, mesmo no meio de uma transação.
    fn take(&mut self) -> Result<SourceUnit> {
        let mut open: Vec<_> = self.open.drain().collect();
        open.sort_unstable_by_key(|(stream, _)| *stream);
        for (_, open) in open {
            self.close(open)?;
        }
        // Uma retomada que ainda não achou a transação pela metade continua à procura dela.
        if let Some(transaction) = self.transaction.as_ref().filter(|t| t.seen.max(t.skip) > 0) {
            let gtid = transaction.gtid.as_ref().filter(|_| self.done.is_some()).map(Gtid::to_string);
            self.reached.partial = Some(Partial { gtid, rows: transaction.seen.max(transaction.skip) });
        }
        self.log.gtid = self.done.as_ref().map(GtidSet::to_string);
        self.reached.log = Some(self.log.clone());
        self.sent = (Instant::now(), self.log.clone());
        self.rows = 0;
        self.since = None;
        Ok(SourceUnit {
            batches: std::mem::take(&mut self.batches),
            rejects: std::mem::take(&mut self.rejects),
            position: self.reached.write()?,
            bytes: std::mem::take(&mut self.bytes) as u64,
            reading: Phase::Follow,
            copied: Vec::new(),
            lag: SourceLag { at: self.changed.take(), ..SourceLag::default() },
        })
    }

    fn close(&mut self, mut open: Open) -> Result<()> {
        if open.rows.is_empty() {
            return Ok(());
        }
        let rows = open.rows.finish(&format!("{}:{}", self.file, self.at), self.changed)?;
        self.rejects.extend(rows.rejects);
        if !rows.batch.is_empty() {
            self.batches.push(rows.batch);
        }
        Ok(())
    }

    async fn event(&mut self, event: &Event) -> Result<()> {
        let header = event.header();
        // O servidor pode ser mais novo que o Pipedeck. Ele marca como dispensável o que uma réplica pode pular.
        let Ok(kind) = header.event_type() else {
            const IGNORABLE: u16 = 0x80;
            return if header.flags_raw() & IGNORABLE != 0 { Ok(()) } else { Err(strange("um evento novo")) };
        };
        if !self.packed
            && header.log_pos() != 0
            && !matches!(kind, EventType::ROTATE_EVENT | EventType::HEARTBEAT_EVENT)
        {
            self.at = widen(self.at, header.log_pos());
        }
        let seconds = DateTime::from_timestamp(header.timestamp().into(), 0).unwrap_or_default();
        match kind {
            EventType::TABLE_MAP_EVENT => return self.map(event).await,
            EventType::WRITE_ROWS_EVENT
            | EventType::UPDATE_ROWS_EVENT
            | EventType::DELETE_ROWS_EVENT
            | EventType::WRITE_ROWS_EVENT_V1
            | EventType::UPDATE_ROWS_EVENT_V1
            | EventType::DELETE_ROWS_EVENT_V1
            | EventType::PARTIAL_UPDATE_ROWS_EVENT => return self.change(event),
            EventType::XID_EVENT => return self.commit(),
            EventType::XA_PREPARE_LOG_EVENT => return self.commit(),
            EventType::TRANSACTION_PAYLOAD_EVENT => {
                // O cliente ignora em silêncio um pacote que não abre, e as linhas dele se perderiam.
                let payload = event
                    .read_event::<TransactionPayloadEvent<'_>>()
                    .map_err(|_| strange("uma transação comprimida"))?;
                payload.decompressed().map_err(|_| strange("uma transação comprimida"))?;
                self.packed = true;
                return Ok(());
            }
            _ => {}
        }
        let data = event.read_data().map_err(|_| strange("um evento"))?;
        match data {
            Some(EventData::RotateEvent(next)) => {
                // Um arquivo só termina entre duas transações.
                let name = next.name().into_owned();
                if name != self.file {
                    self.born = None;
                }
                self.file = name;
                self.at = next.position();
                if self.transaction.is_none() {
                    self.log.born = self.born;
                    self.log.file.clone_from(&self.file);
                    self.log.at = self.at;
                }
            }
            Some(EventData::FormatDescriptionEvent(_)) => {
                let born = header.timestamp();
                // Com GTID, as transações dizem de onde continuar, e o arquivo pode ser de outro servidor.
                if self.done.is_none() && self.born.is_some_and(|b| b != born) {
                    return Err(reborn());
                }
                self.born = Some(born);
                if self.log.file == self.file {
                    self.log.born = self.born;
                }
                // Depois de reiniciar, o servidor dá números novos às tabelas.
                self.lives.clear();
                if self.transaction.take().is_some_and(|t| t.seen > 0) {
                    return Err(again("O MySQL caiu no meio de uma transação que o Pipedeck já estava lendo.".into()));
                }
            }
            Some(EventData::GtidEvent(gtid)) => {
                let number = Gtid {
                    server: Uuid::from_bytes(gtid.sid()),
                    tag: gtid.tag().map(ToString::to_string).unwrap_or_default(),
                    number: gtid.gno(),
                };
                self.begin(Some(number), exact(gtid.immediate_commit_timestamp()).unwrap_or(seconds));
            }
            Some(EventData::AnonymousGtidEvent(_)) => self.begin(None, seconds),
            Some(EventData::QueryEvent(query)) => {
                self.query(&query.query(), &query.schema(), seconds).await?;
            }
            Some(EventData::ExecuteLoadQueryEvent(query)) => {
                self.query(&query.query(), &query.schema(), seconds).await?;
            }
            Some(EventData::IncidentEvent(_)) => {
                self.stopped = Some(again("O MySQL avisou que perdeu eventos do binlog.".into()));
            }
            _ => {}
        }
        Ok(())
    }

    fn begin(&mut self, gtid: Option<Gtid>, at: DateTime<Utc>) {
        let ours = self.reached.partial.as_ref().is_some_and(|p| match &p.gtid {
            Some(half) => gtid.as_ref().is_some_and(|g| g.to_string() == *half),
            None => true,
        });
        let skip = if ours { self.reached.partial.take().map_or(0, |p| p.rows) } else { 0 };
        self.transaction = Some(Transaction { gtid, at, seen: 0, skip, begun: false, two_phase: false });
    }

    /// Fecha a transação. A posição passa por ela.
    fn commit(&mut self) -> Result<()> {
        self.packed = false;
        if let Some(transaction) = self.transaction.take() {
            if transaction.seen < transaction.skip {
                return Err(again("A transação que estava pela metade voltou diferente na retomada.".into()));
            }
            if transaction.seen > 0 {
                self.reached.partial = None;
            }
            if let (Some(done), Some(gtid)) = (&mut self.done, transaction.gtid) {
                done.add(gtid);
            }
        }
        self.log.file.clone_from(&self.file);
        self.log.at = self.at;
        self.log.born = self.born;
        Ok(())
    }

    fn stream_of(&self, name: &TableName) -> Option<usize> {
        self.names.get(&fold(name.clone(), self.folds)).copied()
    }

    async fn query(&mut self, sql: &str, database: &str, at: DateTime<Utc>) -> Result<()> {
        if self.transaction.is_none() {
            // Um servidor antigo não anuncia a transação.
            self.begin(None, at);
        }
        let same = |a: &str, b: &str| if self.folds { a.to_lowercase() == b.to_lowercase() } else { a == b };
        let ours = |t: &TableName| match t.name.as_str() {
            "*" => self.streams.iter().any(|s| same(&s.table.name.database, &t.database)),
            _ => self.stream_of(t).is_some(),
        };
        let effect = effect(sql, database, ours, |name| self.streams.iter().any(|s| same(&s.table.name.name, name)));
        let begun = self.transaction.as_ref().is_some_and(|t| t.begun);
        let touched = self.transaction.as_ref().is_some_and(|t| t.seen > 0);
        match effect {
            Effect::Begin | Effect::XaStart => {
                if let Some(transaction) = &mut self.transaction {
                    transaction.begun = true;
                    transaction.two_phase = effect == Effect::XaStart;
                }
                return Ok(());
            }
            Effect::Commit => return self.commit(),
            Effect::Rollback | Effect::RollbackTo if touched => {
                return Err(again(
                    "Uma transação desfeita misturou tabelas com e sem transação, e o binlog não separa as duas."
                        .into(),
                ));
            }
            Effect::RollbackTo => return Ok(()),
            Effect::Rollback => return self.commit(),
            Effect::Lost(table, how) => {
                // O que veio antes sai, e a posição fica antes deste comando.
                self.stopped = Some(again(format!("Alguém {how}: {table}.")));
                return Ok(());
            }
            Effect::Statement(table) => {
                self.stopped = Some(
                    again(format!("Uma sessão mudou {table} com o binlog em texto, que não traz as linhas."))
                        .with_fix(TEXT_LOG),
                );
                return Ok(());
            }
            Effect::Function => {
                self.stopped = Some(
                    again(
                        "Uma sessão chamou uma função com o binlog em texto, que não diz quais tabelas ela mudou."
                            .into(),
                    )
                    .with_fix(TEXT_LOG),
                );
                return Ok(());
            }
            Effect::Altered(table, rewrite) => {
                let gtid = self.transaction.as_ref().and_then(|t| t.gtid.as_ref()).map(Gtid::to_string);
                let place = gtid.unwrap_or_else(|| format!("{}:{}:{}", self.log.server, self.file, self.at));
                if !begun {
                    self.commit()?;
                }
                return self.altered(&table, rewrite, &place).await;
            }
            Effect::None => {}
        }
        if begun { Ok(()) } else { self.commit() }
    }

    /// As colunas de uma tabela mudaram. `place` diz em que ponto do binlog.
    async fn altered(&mut self, table: &TableName, rewrite: Rewrite, place: &str) -> Result<()> {
        let Some(stream) = self.stream_of(table) else { return Ok(()) };
        tracing::info!(%table, "a estrutura da tabela mudou");
        let name = self.streams[stream].table.name.clone();
        let now = tables::search(self.catalog.session().await?, &[name], self.reading).await?.0.pop();
        // O catálogo mostra a tabela de agora, e não a deste ponto. Sem outra mudança depois, as duas são iguais.
        if now.as_ref().is_some_and(|t| t.cascades) {
            self.herald.cascade(&self.streams[stream].table.name).await?;
        }
        let changes = match rewrite {
            Rewrite::None => false,
            Rewrite::Filled => true,
            // Sem as colunas de antes ou as de depois, não dá para afirmar que os valores são os mesmos.
            Rewrite::Retyped => match (&self.layouts[stream], &now) {
                (Some(old), Some(now)) => !old.iter().all(|o| now.columns.iter().any(|n| o.keeps(n))),
                _ => true,
            },
        };
        if changes {
            let name = &self.streams[stream].table.name;
            let message = format!(
                "Um ALTER TABLE pode ter mudado linhas que já existiam em {name}, e o binlog não mostra isso. O destino continua com os valores antigos nelas."
            );
            self.herald.tell(format!("alter:{place}:{name}"), message, "Refaça a carga desta tabela.").await?;
        }
        self.layouts[stream] = match now {
            Some(now) if !self.changes_ahead(stream).await? => {
                self.shape(stream, now.shape());
                Some(now.columns)
            }
            _ => {
                self.shape(stream, CHANGED.to_owned());
                None
            }
        };
        Ok(())
    }

    fn shape(&mut self, stream: usize, shape: String) {
        if let Some(copied) = self.reached.tables.get_mut(&*self.streams[stream].name) {
            copied.shape = shape;
        }
    }

    /// Informa se a tabela muda de estrutura entre este ponto e o fim do binlog.
    async fn changes_ahead(&mut self, stream: usize) -> Result<bool> {
        self.log.gtid = self.done.as_ref().map(GtidSet::to_string);
        let name = &self.streams[stream].table.name;
        Ok(changed_ahead(self.settings, self.pipeline, &self.log, self.folds, &[name]).await?.contains(&true))
    }

    async fn map(&mut self, event: &Event) -> Result<()> {
        let map = event.read_event::<TableMapEvent<'_>>().map_err(|_| strange("a descrição de uma tabela"))?;
        if !self.lives.contains_key(&map.table_id()) {
            let live = self.describe(&map).await?;
            self.lives.insert(map.table_id(), live.map(Arc::new));
        }
        Ok(())
    }

    fn change(&mut self, event: &Event) -> Result<()> {
        let odd = || strange("uma mudança de linhas");
        let Some(EventData::RowsEvent(rows)) = event.read_data().map_err(|_| odd())? else { return Err(odd()) };
        let live = self.lives.get(&rows.table_id()).cloned();
        let Some(live) = live.ok_or_else(|| Error::internal("uma mudança chegou antes da descrição da tabela"))?
        else {
            return Ok(());
        };
        let table = &self.streams[live.stream].table.name;
        for image in [rows.columns_before_image(), rows.columns_after_image()].into_iter().flatten() {
            if image.count_ones() < live.wires.len() {
                self.stopped = Some(
                    Error::position_lost(format!("Uma mudança de {table} veio sem todas as colunas.")).with_fix(
                        "Não deixe nenhuma sessão mudar binlog_row_image: ele precisa ser FULL. Depois, refaça a carga.",
                    ),
                );
                return Ok(());
            }
        }
        let Some(transaction) = &self.transaction else {
            return Err(Error::internal("uma mudança chegou fora de uma transação"));
        };
        if transaction.two_phase {
            self.stopped = Some(again(format!("Uma transação XA mudou {table}, e ela pode ser desfeita depois.")).with_fix(
                "O contínuo não lê transações XA nas tabelas do pipeline. Use uma transação comum, ou o modo batch.",
            ));
            return Ok(());
        }
        let patches = matches!(rows, RowsEventData::PartialUpdateRowsEvent(_));
        let (before, after) = (rows.columns_before_image().is_some(), rows.columns_after_image().is_some());
        let mut data = rows.rows_data();
        while !data.is_empty() {
            let old = if before { Some(split(&mut data, &live.wires, false)?) } else { None };
            let new = if after { Some(split(&mut data, &live.wires, patches)?) } else { None };
            if let Some(transaction) = &mut self.transaction {
                transaction.seen += 1;
                if transaction.seen <= transaction.skip {
                    continue;
                }
            }
            match (old, new) {
                (None, Some(new)) => self.push(&live, Op::Insert, &new, None)?,
                (Some(old), None) => self.push(&live, Op::Delete, &old, None)?,
                (Some(old), Some(new)) if live.keyed && live.key.iter().any(|k| old[*k] != new[*k]) => {
                    // A chave mudou: no destino são duas linhas, a que sai e a que entra.
                    self.push(&live, Op::Delete, &old, None)?;
                    self.push(&live, Op::Insert, &new, Some(&old))?;
                }
                (Some(old), Some(new)) => self.push(&live, Op::Update, &new, Some(&old))?,
                (None, None) => return Err(odd()),
            }
            if let Some(open) = self.open.get(&live.stream).filter(|o| o.shape != live.shape) {
                return Err(Error::internal(format!("um lote misturou duas estruturas ({:x})", open.shape)));
            }
        }
        Ok(())
    }

    fn push(&mut self, live: &Live, op: Op, new: &[Raw<'_>], old: Option<&[Raw<'_>]>) -> Result<()> {
        if self.open.get(&live.stream).is_some_and(|o| o.shape != live.shape)
            && let Some(open) = self.open.remove(&live.stream)
        {
            self.close(open)?;
        }
        let stream = &self.streams[live.stream];
        let open = self.open.entry(live.stream).or_insert_with(|| {
            let keys: Vec<String> = live.key.iter().map(|k| live.columns[*k].0.name.clone()).collect();
            let rows = RowSet::new(stream.name.clone(), live.columns.iter().map(|c| &c.0), &keys, self.reading);
            Open { shape: live.shape, rows }
        });
        let before = open.rows.bytes();
        open.rows.push(
            op,
            live.columns.iter().enumerate().map(|(at, (column, charset))| {
                cell(new[at], old.map(|o| o[at]), live.wires[at], &column.kind, charset)
            }),
        );
        self.bytes += open.rows.bytes() - before;
        self.rows += 1;
        self.since.get_or_insert_with(Instant::now);
        self.changed = self.transaction.as_ref().map(|t| t.at);
        Ok(())
    }

    /// Liga a descrição do binlog a um objeto do pipeline. `None`: a tabela não é nossa.
    async fn describe(&mut self, map: &TableMapEvent<'_>) -> Result<Option<Live>> {
        let name = TableName::new(map.database_name(), map.table_name());
        let Some(stream) = self.stream_of(&name) else { return Ok(None) };
        let odd = || strange("a descrição de uma tabela");
        let count = usize::try_from(map.columns_count()).map_err(|_| odd())?;
        let wires: Vec<Wire> = (0..count)
            .map(|at| {
                let code = map.get_raw_column_type(at).ok().flatten().ok_or_else(odd)?;
                Ok(Wire::new(code as u8, map.get_column_metadata(at).unwrap_or(&[])))
            })
            .collect::<Result<_>>()?;
        let columns = match Sent::read(map, &wires).ok_or_else(odd)? {
            Some(sent) => self.named(stream, &wires, sent).await?,
            None => self.unnamed(stream, &wires)?,
        };
        let mut paired = Vec::with_capacity(columns.len());
        for column in columns {
            let charset = self.charsets.get(self.catalog.session().await?, &column.charset).await?;
            paired.push((column, charset));
        }
        let wanted = self.streams[stream].required();
        let mut key = Vec::with_capacity(wanted.len());
        for name in wanted.iter() {
            let at = paired.iter().position(|(c, _)| c.name == *name);
            let table = &self.streams[stream].table.name;
            key.push(at.ok_or_else(|| {
                Error::invalid(format!("A coluna {name}, que é da chave, saiu de {table}."))
                    .with_fix("Ajuste a chave no pipeline e refaça a carga.")
            })?);
        }
        // O tipo do catálogo é o de agora. A lista de um `ENUM` vem do binlog, e só ela diz se o número mudou de nome.
        let shape = digest(paired.iter().flat_map(|(c, _)| {
            let names: &[String] = match &c.kind {
                Kind::Enum(names) | Kind::Set(names) => names,
                _ => &[],
            };
            [c.name.as_str(), c.native.as_str(), c.charset.as_str()].into_iter().chain(names.iter().map(String::as_str))
        }));
        let keyed = !self.streams[stream].key.is_empty();
        Ok(Some(Live { stream, wires, columns: paired, key, keyed, shape }))
    }

    /// Um binlog sem nomes. Só serve a estrutura que era a da tabela neste ponto.
    fn unnamed(&self, stream: usize, wires: &[Wire]) -> Result<Vec<Column>> {
        let table = &self.streams[stream].table.name;
        let fits = |columns: &&Vec<Column>| {
            columns.len() == wires.len() && columns.iter().zip(wires).all(|(c, w)| w.fits(&c.kind))
        };
        self.layouts[stream].as_ref().filter(fits).cloned().ok_or_else(|| {
            Error::position_lost(format!(
                "A estrutura de {table} mudou mais de uma vez, ou com o pipeline parado, e o binlog não traz o nome das colunas."
            ))
            .with_fix("Execute na origem e refaça a carga:\nSET GLOBAL binlog_row_metadata = 'FULL';")
        })
    }

    /// Um binlog com nomes. O catálogo só ajuda com o que o binlog não diz, como `TINYINT(1)`.
    async fn named(&mut self, stream: usize, wires: &[Wire], sent: Sent) -> Result<Vec<Column>> {
        if self.collations.is_empty() {
            let sql =
                "SELECT ID, CHARACTER_SET_NAME FROM information_schema.COLLATIONS WHERE ID IS NOT NULL AND ID < 65536";
            let rows: Vec<(u16, String)> =
                self.catalog.session().await?.rows("ler os conjuntos de caracteres", sql, ()).await?;
            self.collations = rows.into_iter().collect();
        }
        let name = self.streams[stream].table.name.clone();
        let now = tables::search(self.catalog.session().await?, &[name], self.reading).await?.0.pop();
        let now = now.map(|t| t.columns).unwrap_or_default();
        let past = self.streams[stream].table.clone();
        let mut out = Vec::with_capacity(wires.len());
        for ((column, wire), at) in sent.columns.into_iter().zip(wires).zip(0..) {
            let charset = column.collation.and_then(|id| self.collations.get(&id)).cloned().unwrap_or_default();
            let bytes = charset == "binary";
            let known = now.iter().chain(&past.columns).find(|c| {
                c.name == column.name
                    && wire.fits(&c.kind)
                    && matches!(&c.kind, Kind::Binary(_))
                        == (bytes && matches!(wire.code, image::VARCHAR | image::STRING | image::BLOB))
                    && (c.charset.is_empty() || c.charset == charset)
                    && unsigned(&c.kind).is_none_or(|u| u == column.unsigned)
            });
            let mut chosen = match known {
                Some(known) => known.clone(),
                None => {
                    let native = native(*wire, column.unsigned, bytes, &column.values).ok_or_else(|| {
                        Error::invalid(format!("A coluna {} tem um tipo que o Pipedeck não lê.", column.name))
                    })?;
                    let charset = if bytes { "" } else { charset.as_str() };
                    Column::new(&column.name, &native, true, charset, self.reading)?
                }
            };
            if let Kind::Enum(names) | Kind::Set(names) = &mut chosen.kind {
                // Os nomes deste ponto do binlog, e não os de agora: a pessoa pode ter trocado a ordem deles.
                let charset = self.charsets.get(self.catalog.session().await?, &charset).await?;
                let read = |raw: &Vec<u8>| charset.decode(raw).map(|t| String::from_utf8_lossy(&t).into_owned());
                let values: Option<Vec<String>> = column.values.iter().map(read).collect();
                *names = values
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| strange(&format!("os nomes da coluna {at}")))?
                    .into();
            }
            out.push(chosen);
        }
        Ok(out)
    }
}

/// O que o binlog diz de uma coluna além do tipo.
#[derive(Debug, Default)]
struct SentColumn {
    name: String,
    unsigned: bool,
    collation: Option<u16>,
    /// Os nomes de um `ENUM` ou `SET`.
    values: Vec<Vec<u8>>,
}

struct Sent {
    columns: Vec<SentColumn>,
}

impl Sent {
    /// `Some(None)`: o servidor não manda os nomes. `None`: a descrição não está na forma esperada.
    fn read(map: &TableMapEvent<'_>, wires: &[Wire]) -> Option<Option<Self>> {
        let extra = OptionalMetaExtractor::new(map.iter_optional_meta()).ok()?;
        let names =
            extra.iter_column_name().map(|n| n.map(|n| n.name().into_owned())).collect::<Result<Vec<_>, _>>().ok()?;
        if names.is_empty() {
            return Some(None);
        }
        if names.len() != wires.len() {
            return None;
        }
        let (mut enums, mut sets) = (Vec::new(), Vec::new());
        for field in map.iter_optional_meta() {
            match field.ok()? {
                OptionalMetadataField::EnumStrValue(all) => {
                    for one in all.iter_values() {
                        enums.push(one.ok()?.values().iter().map(|v| v.value_raw().to_vec()).collect::<Vec<_>>());
                    }
                }
                OptionalMetadataField::SetStrValue(all) => {
                    for one in all.iter_values() {
                        sets.push(one.ok()?.values().iter().map(|v| v.value_raw().to_vec()).collect::<Vec<_>>());
                    }
                }
                _ => {}
            }
        }
        let (mut enums, mut sets) = (enums.into_iter(), sets.into_iter());
        let (mut signs, mut texts, mut lists) =
            (extra.iter_signedness(), extra.iter_charset(), extra.iter_enum_and_set_charset());
        let mut columns = Vec::with_capacity(names.len());
        for (name, wire) in names.into_iter().zip(wires) {
            let mut column = SentColumn { name, ..SentColumn::default() };
            match wire.code {
                image::TINY
                | image::SHORT
                | image::INT24
                | image::LONG
                | image::LONGLONG
                | image::DECIMAL
                | image::FLOAT
                | image::DOUBLE
                | image::YEAR => column.unsigned = signs.next()?,
                image::STRING | image::VARCHAR | image::BLOB => column.collation = Some(texts.next()?.ok()?),
                image::ENUM | image::SET => {
                    column.collation = Some(lists.next()?.ok()?);
                    column.values = if wire.code == image::ENUM { enums.next()? } else { sets.next()? };
                }
                _ => {}
            }
            columns.push(column);
        }
        Some(Some(Self { columns }))
    }
}

fn unsigned(kind: &Kind) -> Option<bool> {
    match kind {
        Kind::Bool => Some(false),
        Kind::TinyInt(u) | Kind::SmallInt(u) | Kind::MediumInt(u) | Kind::Int(u) | Kind::BigInt(u) => Some(*u),
        _ => None,
    }
}

/// O tipo de uma coluna que o catálogo não tem mais, escrito como ele escreveria.
fn native(wire: Wire, unsigned: bool, bytes: bool, values: &[Vec<u8>]) -> Option<String> {
    let [first, second] = wire.meta;
    let sign = if unsigned { " unsigned" } else { "" };
    let list = || {
        let names: Vec<Cow<'_, str>> = values.iter().map(|v| String::from_utf8_lossy(v)).collect();
        let quoted: Vec<String> = names.iter().map(|n| format!("'{}'", n.replace('\'', "''"))).collect();
        quoted.join(",")
    };
    Some(match wire.code {
        image::TINY => format!("tinyint{sign}"),
        image::SHORT => format!("smallint{sign}"),
        image::INT24 => format!("mediumint{sign}"),
        image::LONG => format!("int{sign}"),
        image::LONGLONG => format!("bigint{sign}"),
        image::FLOAT => "float".into(),
        image::DOUBLE => "double".into(),
        image::DECIMAL => format!("decimal({first},{second})"),
        image::DATE => "date".into(),
        image::YEAR => "year".into(),
        image::DATETIME2 => "datetime".into(),
        image::TIMESTAMP2 => "timestamp".into(),
        image::TIME2 => "time".into(),
        image::BIT => format!("bit({})", second.checked_mul(8)?.checked_add(first)?),
        image::ENUM => format!("enum({})", list()),
        image::SET => format!("set({})", list()),
        image::STRING if bytes => format!("binary({})", wire.length()),
        image::VARCHAR if bytes => "varbinary".into(),
        image::BLOB if bytes => "blob".into(),
        image::STRING => "char".into(),
        image::VARCHAR => "varchar".into(),
        image::BLOB => "text".into(),
        image::JSON => "json".into(),
        image::GEOMETRY => "geometry".into(),
        image::VECTOR => "vector".into(),
        _ => return None,
    })
}

/// O cabeçalho só tem 32 bits da posição, e um arquivo pode passar de 4 GB. Dentro de um arquivo, ela só cresce.
fn widen(at: u64, low: u32) -> u64 {
    let next = at & !u64::from(u32::MAX) | u64::from(low);
    if next < at { next + (1 << 32) } else { next }
}

/// A hora exata da confirmação, que existe desde o MySQL 8.0. Em microssegundos, nos 55 bits de baixo.
fn exact(stamp: u64) -> Option<DateTime<Utc>> {
    let micros = stamp & ((1 << 55) - 1);
    if micros == 0 { None } else { DateTime::from_timestamp_micros(micros.cast_signed()) }
}

#[cfg(test)]
mod tests {
    use mysql_async::ServerError;
    use pipedeck_core::ErrorKind;

    use super::*;

    #[test]
    fn posicao_passa_de_4_gb() {
        assert_eq!(widen(100, 200), 200);
        assert_eq!(widen(u64::from(u32::MAX) - 5, 10), (1 << 32) + 10);
        assert_eq!(widen((1 << 32) + 10, 10), (1 << 32) + 10);
    }

    #[tokio::test]
    async fn arquivo_enorme_continua_no_seguinte() {
        let files = || async { Ok(vec![("a.1".to_owned(), 5_000_000_000), ("a.2".to_owned(), 90)]) };
        let log = |at| Log { file: "a.1".into(), at, ..Log::default() };
        assert_eq!(placed(&log(77), files).await.expect("curto"), ("a.1".to_owned(), 77));
        assert_eq!(placed(&log(5_000_000_000), files).await.expect("fim"), ("a.2".to_owned(), 4));
        assert_eq!(placed(&log(4_900_000_000), files).await.expect_err("meio").kind, ErrorKind::Unavailable);
    }

    #[test]
    fn evento_enorme_a_caminho_nao_e_uma_conexao_morta() {
        let quiet = Duration::from_secs(61);
        assert!(silent(quiet, None));
        assert!(silent(quiet, Some(0)));
        assert!(!silent(quiet, Some(12_000_000)));
        assert!(silent(quiet * 4, Some(12_000_000)), "o prazo cresce só com o que falta");
        assert!(silent(Duration::from_secs(3_600), Some(u64::MAX)), "nem um envio pode durar para sempre");
    }

    #[test]
    fn mesmo_codigo_com_tres_reacoes() {
        let read = |message: &str| {
            broken(&mysql_async::Error::Server(ServerError {
                code: 1236,
                message: message.into(),
                state: "HY000".into(),
            }))
            .kind
        };
        assert_eq!(read("Could not find first log file name in binary log index file"), ErrorKind::PositionLost);
        assert_eq!(read("Cannot replicate because the source purged required binary logs."), ErrorKind::PositionLost);
        assert_eq!(
            read("log event entry exceeded max_allowed_packet; Increase max_allowed_packet"),
            ErrorKind::Invalid
        );
        assert_eq!(
            read("A replica with the same server_uuid/server_id as this replica has connected"),
            ErrorKind::Unavailable
        );
        assert_eq!(read("algo novo"), ErrorKind::Unavailable);
    }

    #[test]
    fn coluna_que_saiu_do_catalogo_volta_do_binlog() {
        let read = |code, meta: [u8; 2], unsigned, bytes| {
            let wire = Wire::new(code, &meta);
            let native = native(wire, unsigned, bytes, &[b"a".to_vec(), b"it's".to_vec()]).expect("tipo");
            let kind = Column::new("c", &native, true, "", Reading::default()).expect("coluna").kind;
            assert!(wire.fits(&kind), "{native}");
            kind
        };
        assert_eq!(read(image::LONGLONG, [0, 0], true, false), Kind::BigInt(true));
        assert_eq!(read(image::DECIMAL, [12, 3], false, false), Kind::Decimal { precision: 12, scale: 3 });
        assert_eq!(read(image::STRING, [image::STRING, 16], false, true), Kind::Binary(16));
        assert_eq!(read(image::STRING, [image::ENUM, 1], false, false), Kind::Enum(["a".into(), "it's".into()].into()));
        assert_eq!(read(image::BIT, [2, 1], false, false), Kind::Bit(10));
        assert_eq!(read(image::BLOB, [2, 0], false, false), Kind::Text);
    }

    #[test]
    fn atraso_soma_os_arquivos_que_faltam() {
        let health = Health { files: vec![("a".into(), 100), ("b".into(), 50)], skew: TimeDelta::zero() };
        let mut lag = SourceLag::default();
        health.fill(&mut lag, &Log { file: "a".into(), at: 40, ..Log::default() });
        assert_eq!(lag.bytes, Some(110));
        health.fill(&mut lag, &Log { file: "z".into(), at: 40, ..Log::default() });
        assert_eq!(lag.bytes, None);
    }
}
