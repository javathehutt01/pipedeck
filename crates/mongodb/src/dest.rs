//! O destino: documentos e posição na mesma transação.
//!
//! Em uma transação, o MongoDB desfaz tudo no primeiro documento que recusa. Por isso, uma recusa encerra a tentativa, o
//! documento sai da lista e a entrega recomeça. Uma sondagem procura as recusas seguintes de uma vez.
//!
//! Sem replica set não há transação. Os documentos entram antes da posição, e repetir a entrega grava os mesmos
//! documentos por cima. O mesmo caminho serve para uma entrega que a memória do servidor não aceita em uma transação.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};

use arrow::{
    array::{ArrayRef, AsArray, Int64Array, RecordBatch},
    datatypes::{DataType, Field, Int64Type, Schema},
};
use async_trait::async_trait;
use chrono::{DateTime, SecondsFormat, Utc};
use mongodb::{
    ClientSession, Database,
    bson::{Bson, Document, RawArrayBuf, RawBson, RawDocument, RawDocumentBuf, doc, oid::ObjectId},
    error::Error as Mongo,
    options::{ReadConcern, WriteConcern},
};
use pipedeck_core::{
    ChangeBatch, Commit, Error, ErrorKind, Op, Position, Result,
    change::LOAD_COLUMN,
    compact::last_per_key,
    driver::{
        Delivery, Destination, DestinationPlan, Receipt, RejectSink, RowReject, Sweep, TableChanges, Tuning, vanished,
    },
};
use tokio::time::{sleep, timeout};

use crate::{
    collections::{self, check_name},
    conn::{Server, Settings},
    encode::{Dates, Encoder, check_fields},
    problem::{DUPLICATE, QUICK, code, data_reason, explain, from_code, is_data, slow, within},
};

/// Guarda quem é o dono de cada pipeline e a última entrega.
pub const COMMITS: &str = "_pipedeck_commits";
/// A opção do pipeline com a forma das datas.
pub const DATES: &str = "dates";
/// De onde uma linha veio: o lote e a posição nele, antes da compactação.
const ROW: &str = "_pipedeck_row";
const COMMAND: Duration = Duration::from_secs(2 * 60);
const SWEEP: Duration = Duration::from_secs(2 * 60 * 60);
const ATTEMPTS: u32 = 7;
/// Um comando maior que isto não grava mais rápido.
const STATEMENT: usize = 4 << 20;
const LINES: usize = 10_000;
/// O limite de um documento.
const DOCUMENT: usize = 16 << 20;
/// Um servidor desfaz uma transação de 60 s. Perto disso, repetir a mesma transação daria no mesmo.
const LONG: Duration = Duration::from_secs(50);
/// O maior tempo separando documentos que repetem um índice único, um por vez.
const UNIQUE: Duration = Duration::from_secs(5 * 60);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Verb {
    // A ordem importa: uma exclusão pode liberar o valor de um índice único para o próximo documento.
    Delete,
    /// Troca o documento inteiro, ou cria.
    Put,
    Add,
    /// Muda só os campos que vieram.
    Set,
}

/// Uma linha pronta para um comando.
struct Line {
    table: usize,
    batch: usize,
    row: usize,
    /// Linhas do mesmo grupo têm chaves diferentes. Um grupo entra depois do anterior.
    group: usize,
    verb: Verb,
    id: RawBson,
    /// O item da lista do comando.
    item: RawDocumentBuf,
}

/// As linhas de uma entrega, em ordem, e os nomes das coleções.
struct Lines {
    names: HashMap<usize, String>,
    all: Vec<Line>,
    /// Toda coleção tem chave, e repetir a entrega não cria documentos a mais.
    keyed: bool,
    bytes: u64,
}

/// A tabela, o lote e a linha.
type Place = (usize, usize, usize);

/// O que não entrou, pela posição em [`Lines::all`].
type Refused = BTreeMap<usize, String>;

struct Batch {
    verb: Verb,
    table: usize,
    lines: Vec<usize>,
    items: RawArrayBuf,
}

/// O que fazer depois de uma falha.
enum Stop {
    Again(Error),
    /// A transação não coube no servidor ou no prazo dela.
    Heavy(Error),
    Fail(Error),
}

impl From<Error> for Stop {
    fn from(e: Error) -> Self {
        if e.retryable() { Self::Again(e) } else { Self::Fail(e) }
    }
}

fn classify(e: &Mongo, what: &str) -> Stop {
    let error = explain(e, what);
    match code(e) {
        Some(290 | 388) => Stop::Heavy(error),
        // Alguém apagou uma coleção no meio. A próxima tentativa confere se ela já tinha documentos nossos.
        Some(26 | 263) => Stop::Again(error),
        _ if e.contains_label("TransientTransactionError") => Stop::Again(error),
        _ => error.into(),
    }
}

struct Open {
    server: Server,
    db: Database,
    /// Uma só para a vida inteira: uma transação nova nela encerra a anterior no servidor.
    session: ClientSession,
    /// As coleções que já foram conferidas, com o `uuid` de cada uma.
    ready: Seen,
}

/// O nome e o `uuid` de cada coleção. O `uuid` muda quando alguém apaga e cria a coleção de novo.
type Seen = BTreeMap<String, Option<String>>;

pub struct MongoDestination {
    settings: Settings,
    plan: DestinationPlan,
    dates: Dates,
    open: Option<Open>,
    /// As recusas que o motor já guardou, e o que ele respondeu.
    told: Option<(Vec<Place>, Commit)>,
    /// As coleções que já receberam documentos nesta carga. Se uma delas sumir, criar outra esconderia a falta deles.
    filled: Seen,
    /// As coleções da última entrega e das anteriores, como a posição guarda.
    saved: Seen,
}

fn fenced() -> Error {
    Error::fenced("Outro worker assumiu este pipeline. Nada mais foi gravado por este.")
}

fn gone() -> Error {
    Error::invalid(format!("O documento deste pipeline sumiu de {COMMITS}."))
        .with_fix("Pare e inicie o pipeline de novo.")
}

pub fn dates(options: &pipedeck_core::Config) -> Dates {
    if options.get(DATES) == Some("date") { Dates::Native } else { Dates::Text }
}

/// Acrescenta a cada linha o lugar dela na entrega. A compactação tira linhas, e uma recusa precisa citar a original.
fn numbered(batch: usize, changes: &ChangeBatch) -> Result<ChangeBatch> {
    let base = (batch as i64) << 32;
    let numbers: ArrayRef = Arc::new(Int64Array::from_iter_values((0..changes.len() as i64).map(|r| base | r)));
    let mut fields = changes.rows.schema_ref().fields().to_vec();
    fields.push(Arc::new(Field::new(ROW, DataType::Int64, false)));
    let mut columns = changes.rows.columns().to_vec();
    columns.push(numbers);
    Ok(ChangeBatch { rows: RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?, ..changes.clone() })
}

/// Transforma a entrega em itens de comando. As linhas que não viram um documento já saem recusadas.
fn encode(tables: &[TableChanges], dates: Dates, load: Option<i64>) -> Result<(Lines, Vec<RowReject>)> {
    let mut lines = Lines { names: HashMap::new(), all: Vec::new(), keyed: true, bytes: 0 };
    let mut refused = Vec::new();
    let mut group = 0;
    for (table, changes) in tables.iter().enumerate() {
        lines.names.insert(table, changes.target.trim().to_owned());
        lines.keyed &= !changes.keys.is_empty();
        let filled = changes.batches.iter().enumerate().filter(|(_, b)| !b.is_empty());
        let batches = filled.map(|(at, batch)| numbered(at, batch)).collect::<Result<Vec<_>>>()?;
        for batch in last_per_key(&batches, &changes.keys)? {
            let encoder = Encoder::new(&batch.rows, &changes.keys, dates, ROW)?;
            let numbers =
                batch.rows.column_by_name(ROW).ok_or_else(|| Error::internal("um lote perdeu o número das linhas"))?;
            let numbers = numbers.as_primitive::<Int64Type>();
            let partial = !batch.unset.is_empty();
            let start = lines.all.len();
            for row in 0..batch.len() {
                let number = numbers.value(row);
                let (batch_at, row_at) = ((number >> 32) as usize, (number & 0xFFFF_FFFF) as usize);
                match line(&encoder, row, batch.op(row)?, partial, load) {
                    Ok((verb, id, item)) => {
                        lines.bytes += item.as_bytes().len() as u64;
                        lines.all.push(Line { table, batch: batch_at, row: row_at, group, verb, id, item });
                    }
                    Err(reason) => refused.push(RowReject { table, batch: batch_at, row: row_at, reason }),
                }
            }
            lines.all[start..].sort_by_key(|l| l.verb);
            group += 1;
        }
    }
    Ok((lines, refused))
}

fn line(
    encoder: &Encoder,
    row: usize,
    op: Op,
    partial: bool,
    load: Option<i64>,
) -> Result<(Verb, RawBson, RawDocumentBuf), String> {
    let key = encoder.id(row)?;
    let mut item = RawDocumentBuf::new();
    let filter = |id: &RawBson| {
        let mut filter = RawDocumentBuf::new();
        filter.append("_id", id.clone());
        filter
    };
    if op == Op::Delete {
        let id = key.ok_or("Uma exclusão chegou sem chave.")?;
        item.append("q", filter(&id));
        item.append("limit", 1);
        return Ok((Verb::Delete, id, item));
    }
    let mut body = RawDocumentBuf::new();
    if !partial {
        body.append("_id", key.clone().unwrap_or_else(|| ObjectId::new().into()));
    }
    encoder.fill(row, &mut body)?;
    if let Some(load) = load {
        body.append(LOAD_COLUMN, load);
    }
    if body.as_bytes().len() > DOCUMENT {
        return Err(data_reason(10334, ""));
    }
    let Some(id) = key else {
        if partial {
            // Sem chave não há como achar o documento que tem o resto do valor.
            return Err("A origem não mandou todos os valores, e sem chave não há como achar o documento.".into());
        }
        let id = body.get("_id").ok().flatten().map(|id| id.to_raw_bson()).ok_or("O documento ficou sem _id.")?;
        return Ok((Verb::Add, id, body));
    };
    item.append("q", filter(&id));
    if partial {
        let mut set = RawDocumentBuf::new();
        set.append("$set", body);
        item.append("u", set);
        return Ok((Verb::Set, id, item));
    }
    item.append("u", body);
    item.append("upsert", true);
    Ok((Verb::Put, id, item))
}

impl Lines {
    /// O próximo comando a partir de `at`, sem os recusados. `None` no fim.
    fn next(&self, at: &mut usize, refused: &Refused, most: usize) -> Option<Batch> {
        let mut batch: Option<Batch> = None;
        let mut size = 0;
        while let Some(line) = self.all.get(*at) {
            if refused.contains_key(at) {
                *at += 1;
                continue;
            }
            let open = batch.get_or_insert_with(|| Batch {
                verb: line.verb,
                table: line.table,
                lines: Vec::new(),
                items: RawArrayBuf::new(),
            });
            let first = open.lines.first().map(|l| self.all[*l].group);
            let weight = line.item.as_bytes().len();
            if first.is_some_and(|g| g != line.group)
                || open.verb != line.verb
                || open.lines.len() >= most
                || (size > 0 && size + weight > STATEMENT)
            {
                break;
            }
            size += weight;
            open.lines.push(*at);
            open.items.push(line.item.clone());
            *at += 1;
        }
        batch
    }

    /// As coleções que recebem alguma linha.
    fn touched(&self, refused: &Refused) -> Vec<String> {
        let kept = self.all.iter().enumerate().filter(|(at, _)| !refused.contains_key(at));
        let tables: HashSet<usize> = kept.map(|(_, line)| line.table).collect();
        tables.iter().filter_map(|table| self.names.get(table).cloned()).collect()
    }

    fn reject(&self, at: usize, reason: String) -> RowReject {
        let line = &self.all[at];
        RowReject { table: line.table, batch: line.batch, row: line.row, reason }
    }
}

impl MongoDestination {
    pub fn new(settings: Settings, plan: DestinationPlan) -> Self {
        let dates = dates(&plan.options);
        let filled = plan.written.iter().map(|t| (t.trim().to_owned(), None)).collect();
        Self { settings, plan, dates, open: None, told: None, filled, saved: Seen::new() }
    }

    async fn open(&mut self) -> Result<&mut Open> {
        if self.open.is_none() {
            let server = self.settings.connect().await?;
            let session = within(QUICK, "abrir uma sessão", server.client.start_session().into_future()).await?;
            self.open = Some(Open { db: server.durable(), server, session, ready: Seen::new() });
        }
        self.open.as_mut().ok_or_else(|| Error::internal("o destino não está conectado"))
    }

    fn id(&self) -> &str {
        &self.plan.pipeline.id
    }

    fn last(&self, found: &Document) -> Result<Option<Commit>> {
        let broken = || Error::internal(format!("a última entrega gravada em {COMMITS} não pôde ser lida"));
        let Some(seq) = found.get("seq").and_then(Bson::as_i64) else { return Ok(None) };
        let text = |name| found.get_str(name).map_err(|_| broken());
        Ok(Some(Commit {
            epoch: found.get_i64("writer").map_err(|_| broken())?,
            seq: u64::try_from(seq).map_err(|_| broken())?,
            position: Position(serde_json::from_str(text("position")?).map_err(|_| broken())?),
            totals: serde_json::from_str(text("totals")?).map_err(|_| broken())?,
            load: found.get_i64("load").map_err(|_| broken())?,
            at: text("at")?.parse::<DateTime<Utc>>().map_err(|_| broken())?,
        }))
    }

    /// Assume o destino. Depois da época nova, a transação do dono antigo não consegue mais confirmar: ela mexe no mesmo
    /// documento.
    async fn take_over(&mut self) -> Result<Option<Commit>> {
        const WHAT: &str = "assumir o destino";
        let (id, slug, epoch) = (self.id().to_owned(), self.plan.pipeline.slug.clone(), self.plan.epoch);
        let open = self.open().await?;
        if !open.server.writable() {
            return Err(Error::unavailable("O endereço leva a um servidor que não aceita gravações.")
                .with_fix("Use o endereço do replica set inteiro, com replicaSet=nome."));
        }
        create(&open.db, COMMITS).await?;
        let commits = open.db.collection::<Document>(COMMITS);
        let ours = open.session.id().clone();
        for _ in 0..60 {
            let find = commits.find_one(doc! { "_id": &id }).read_concern(ReadConcern::majority());
            if let Some(old) = within(QUICK, WHAT, find.into_future()).await? {
                if old.get_i64("epoch").is_ok_and(|e| e > epoch) {
                    return Err(fenced());
                }
                if let Some(session) = old.get_document("session").ok().filter(|s| **s != ours) {
                    // A transação de um worker que morreu seguraria o documento por até um minuto.
                    let kill = open.db.run_command(doc! { "killSessions": [session.clone()] });
                    if let Err(e) = within(QUICK, WHAT, kill.into_future()).await {
                        tracing::debug!(error = %e, "não encerrou a sessão antiga no destino");
                    }
                }
            }
            let claim = doc! {
                "findAndModify": COMMITS,
                "query": { "_id": &id, "epoch": { "$lte": epoch } },
                "update": { "$set": { "epoch": epoch, "name": &slug, "session": &ours } },
                "upsert": true, "new": true, "maxTimeMS": 3_000, "writeConcern": { "w": "majority" },
            };
            let done = timeout(QUICK, open.db.run_command(claim).into_future()).await.map_err(|_| slow(QUICK, WHAT))?;
            match done {
                Ok(reply) => {
                    let found =
                        reply.get_document("value").map_err(|_| Error::internal("o MongoDB não devolveu o dono"))?;
                    self.saved = saved(found);
                    for (name, uuid) in &mut self.filled {
                        *uuid = self.saved.get(name).cloned().flatten();
                    }
                    let last = self.last(found)?;
                    let names: Vec<String> = self.filled.keys().cloned().collect();
                    self.still_there(&names).await?;
                    return Ok(last);
                }
                // O documento existe com uma época maior, e por isso a busca não achou nenhum para mudar.
                Err(e) if code(&e) == Some(DUPLICATE) => {}
                Err(e) if matches!(code(&e), Some(50 | 112 | 262)) => {}
                Err(e) => return Err(explain(&e, WHAT)),
            }
            sleep(Duration::from_millis(250)).await;
        }
        Err(Error::unavailable("Uma transação antiga deste pipeline continua aberta no destino.")
            .with_fix("Espere um minuto. O MongoDB encerra uma transação esquecida sozinho."))
    }

    /// Confere se as coleções que já receberam documentos ainda são as mesmas.
    async fn still_there(&mut self, names: &[String]) -> Result<()> {
        let known: Vec<(&String, &Option<String>)> =
            names.iter().filter_map(|name| self.filled.get_key_value(name)).collect();
        if known.is_empty() {
            return Ok(());
        }
        let open = self.open.as_ref().ok_or_else(|| Error::internal("o destino não está conectado"))?;
        let now = now(&open.db, known.iter().map(|k| k.0.as_str()).collect()).await?;
        match known.into_iter().find(|(name, uuid)| !now.get(*name).is_some_and(|now| same(uuid, now))) {
            Some((name, _)) => Err(vanished(name)),
            None => Ok(()),
        }
    }

    /// Confere os campos e a coleção de cada tabela, e cria a que falta.
    async fn prepare(&mut self, tables: &[TableChanges]) -> Result<()> {
        for changes in tables {
            let name = changes.target.trim();
            for batch in changes.batches.iter().filter(|b| !b.is_empty()) {
                let schema = batch.schema();
                check_fields(schema.fields().iter().map(|f| f.name().as_str()), &changes.keys, name)?;
            }
            let empty = changes.batches.iter().all(ChangeBatch::is_empty);
            if empty || self.open().await?.ready.contains_key(name) {
                continue;
            }
            check_name(name)?;
            self.still_there(&[name.to_owned()]).await?;
            let open = self.open().await?;
            let mut found = collections::search(&open.db, &[name]).await?.pop();
            if found.is_none() {
                create(&open.db, name).await?;
                found = collections::search(&open.db, &[name]).await?.pop();
            }
            let found = found.ok_or_else(|| moved(name))?;
            if let Some(problem) = found.target_problem(!changes.keys.is_empty()) {
                return Err(problem);
            }
            open.ready.insert(name.to_owned(), found.uuid);
        }
        Ok(())
    }

    /// Confere, com os documentos já gravados e antes da posição, se eles entraram nas coleções que [`Self::prepare`] viu.
    /// Uma gravação cria sozinha a coleção que falta. Em uma transação, ninguém apaga nem troca o nome da coleção até ela
    /// acabar, então esta resposta vale até a confirmação.
    async fn unmoved(&mut self, touched: &[String]) -> Result<Seen, Stop> {
        if touched.is_empty() {
            return Ok(Seen::new());
        }
        let open = self.open().await?;
        let now = now(&open.db, touched.iter().map(String::as_str).collect()).await?;
        for name in touched {
            let seen = self.open().await?.ready.get(name).cloned().flatten();
            if !now.get(name).is_some_and(|now| same(&seen, now)) {
                let error = if self.filled.contains_key(name) { vanished(name) } else { moved(name) };
                return Err(error.into());
            }
        }
        Ok(now)
    }

    /// Manda um comando. Devolve as linhas que o banco recusou, com o código.
    async fn send(&mut self, lines: &Lines, batch: Batch, inside: bool) -> Result<Vec<(usize, i32, String)>, Stop> {
        let name = &lines.names[&batch.table];
        let what = format!("gravar em {name}");
        let (command, list) = match batch.verb {
            Verb::Delete => ("delete", "deletes"),
            Verb::Put | Verb::Set => ("update", "updates"),
            Verb::Add => ("insert", "documents"),
        };
        let mut body = RawDocumentBuf::new();
        body.append(command, name.as_str());
        body.append("ordered", false);
        if !inside {
            let mut concern = RawDocumentBuf::new();
            concern.append("w", "majority");
            concern.append("j", true);
            body.append("writeConcern", concern);
        }
        body.append(list, batch.items);
        let open = self.open().await?;
        let sent = open.db.run_raw_command(body).session(&mut open.session).as_raw();
        let reply = match timeout(COMMAND, sent).await.map_err(|_| Stop::Again(slow(COMMAND, &what)))? {
            Ok(reply) => reply,
            // Um documento perto do limite não cabe no comando com o resto dele.
            Err(e) if code(&e) == Some(10334) && batch.lines.len() == 1 => {
                return Ok(vec![(batch.lines[0], 10334, data_reason(10334, ""))]);
            }
            Err(e) => return Err(classify(&e, &what)),
        };
        let mut refused = write_errors(&reply, &batch.lines, batch.verb, &what)?;
        let matched = reply.get("n").ok().flatten().and_then(|n| n.as_i32()).unwrap_or(0);
        if batch.verb == Verb::Set && refused.is_empty() && (matched as usize) < batch.lines.len() {
            for at in self.missing(lines, &batch.lines, &what).await? {
                let reason = "A origem não mandou um valor grande que não mudou, e o documento não existe no destino. \
                              Refaça a carga da tabela.";
                refused.push((at, 0, reason.to_owned()));
            }
        }
        Ok(refused)
    }

    /// As linhas cujo documento não existe.
    async fn missing(&mut self, lines: &Lines, places: &[usize], what: &str) -> Result<Vec<usize>, Stop> {
        let ids: Vec<Bson> = places
            .iter()
            .map(|at| {
                Bson::try_from(lines.all[*at].id.clone()).map_err(|_| Error::internal("uma chave não virou BSON"))
            })
            .collect::<Result<_>>()?;
        let name = &lines.names[&lines.all[places[0]].table];
        let open = self.open().await?;
        let coll = open.db.collection::<RawDocumentBuf>(name);
        let find = coll.find(doc! { "_id": { "$in": ids } }).projection(doc! { "_id": 1 });
        let read = async {
            let mut cursor = find.session(&mut open.session).await?;
            let mut found = HashSet::new();
            while cursor.advance(&mut open.session).await? {
                found.insert(cursor.current().as_bytes().to_vec());
            }
            Ok(found)
        };
        let found: HashSet<Vec<u8>> = timeout(COMMAND, read)
            .await
            .map_err(|_| Stop::Again(slow(COMMAND, what)))?
            .map_err(|e| classify(&e, what))?;
        let absent = |at: &&usize| {
            let mut id = RawDocumentBuf::new();
            id.append("_id", lines.all[**at].id.clone());
            !found.contains(id.as_bytes())
        };
        Ok(places.iter().filter(absent).copied().collect())
    }

    async fn begin(&mut self) -> Result<(), Stop> {
        let open = self.open().await?;
        let begin = open
            .session
            .start_transaction()
            .read_concern(ReadConcern::snapshot())
            .write_concern(WriteConcern::majority());
        begin.await.map_err(|e| classify(&e, "começar a gravação"))
    }

    async fn abort(&mut self) {
        if let Some(open) = &mut self.open {
            // O servidor pode já ter desfeito. Uma transação nova na mesma sessão também encerra esta.
            _ = timeout(Duration::from_secs(5), open.session.abort_transaction().into_future()).await;
        }
    }

    /// Trava o documento do dono e confere se a entrega é nova. `false`: ela já foi gravada.
    async fn guard(&mut self, seq: i64) -> Result<bool, Stop> {
        const WHAT: &str = "conferir o dono do destino";
        let (id, epoch) = (self.id().to_owned(), self.plan.epoch);
        let open = self.open().await?;
        let lock = doc! {
            "findAndModify": COMMITS, "query": { "_id": &id, "epoch": epoch }, "update": { "$inc": { "turn": 1_i64 } },
        };
        let sent = open.db.run_command(lock).session(&mut open.session);
        let reply = timeout(QUICK, sent.into_future()).await.map_err(|_| Stop::Again(slow(QUICK, WHAT)))?;
        let reply = reply.map_err(|e| classify(&e, WHAT))?;
        match reply.get_document("value") {
            Ok(found) => Ok(found.get_i64("seq").is_ok_and(|last| last >= seq)).map(|old| !old),
            Err(_) => {
                self.abort().await;
                Err(Stop::Fail(self.owner().await?.err().unwrap_or_else(fenced)))
            }
        }
    }

    /// Lê o dono, fora de uma transação. O erro de dentro diz por que ele não é este worker.
    async fn owner(&mut self) -> Result<Result<Option<i64>>> {
        const WHAT: &str = "conferir o dono do destino";
        let (id, epoch) = (self.id().to_owned(), self.plan.epoch);
        let open = self.open().await?;
        let commits = open.db.collection::<Document>(COMMITS);
        let find = commits.find_one(doc! { "_id": id }).read_concern(ReadConcern::majority());
        Ok(match within(QUICK, WHAT, find.into_future()).await? {
            None => Err(gone()),
            Some(found) if found.get_i64("epoch") != Ok(epoch) => Err(fenced()),
            Some(found) => Ok(found.get_i64("seq").ok()),
        })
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
        if let Some((_, commit)) = self.told.as_ref().filter(|(old, c)| *old == rows && c.seq == delivery.commit.seq) {
            return Ok(commit.clone());
        }
        let commit = sink.reject(refused).await?;
        self.told = Some((rows, commit.clone()));
        Ok(commit)
    }

    /// O comando que grava a posição. Ele só vale enquanto a época é a nossa e a entrega é nova.
    fn confirmation(&self, commit: &Commit, seq: i64, touched: &Seen) -> Result<Document> {
        let json = |v: serde_json::Result<String>| v.map_err(|_| Error::internal("as contas não viraram JSON"));
        let mut collections = self.saved.clone();
        collections.extend(touched.clone());
        let collections: Vec<Bson> =
            collections.into_iter().map(|(name, uuid)| doc! { "name": name, "uuid": uuid }.into()).collect();
        let set = doc! {
            "collections": collections,
            "writer": self.plan.epoch, "seq": seq, "load": commit.load,
            "position": json(serde_json::to_string(&commit.position))?,
            "totals": json(serde_json::to_string(&commit.totals))?,
            "at": commit.at.to_rfc3339_opts(SecondsFormat::Micros, true),
        };
        let fresh = doc! { "$or": [{ "seq": { "$exists": false } }, { "seq": { "$lt": seq } }] };
        let mut query = doc! { "_id": self.id(), "epoch": self.plan.epoch };
        query.extend(fresh);
        Ok(doc! { "update": COMMITS, "updates": [{ "q": query, "u": { "$set": set } }] })
    }

    async fn confirm(&mut self, mut command: Document, inside: bool) -> Result<(), Stop> {
        const WHAT: &str = "confirmar a entrega";
        if !inside {
            command.insert("writeConcern", doc! { "w": "majority", "j": true });
        }
        let open = self.open().await?;
        let sent = open.db.run_raw_command(
            RawDocumentBuf::from_document(&command).map_err(|_| Error::internal("a confirmação não virou BSON"))?,
        );
        let reply = timeout(QUICK, sent.session(&mut open.session).as_raw()).await;
        let reply = reply.map_err(|_| Stop::Again(slow(QUICK, WHAT)))?.map_err(|e| classify(&e, WHAT))?;
        write_errors(&reply, &[0], Verb::Set, WHAT)?;
        if reply.get("n").ok().flatten().and_then(|n| n.as_i32()) != Some(1) {
            return Err(Stop::Fail(fenced()));
        }
        Ok(())
    }

    /// Confirma a transação. Uma resposta perdida é pedida de novo: o servidor responde o mesmo.
    async fn commit(&mut self) -> Result<(), Stop> {
        const WHAT: &str = "confirmar a entrega";
        let open = self.open().await?;
        let end = Instant::now() + COMMAND;
        loop {
            let done = timeout(COMMAND, open.session.commit_transaction().into_future()).await;
            match done.map_err(|_| Stop::Again(slow(COMMAND, WHAT)))? {
                Ok(()) => return Ok(()),
                Err(e) if e.contains_label("UnknownTransactionCommitResult") && Instant::now() < end => {
                    tracing::warn!("a resposta da confirmação se perdeu, e o Pipedeck pergunta de novo");
                    sleep(Duration::from_millis(200)).await;
                }
                Err(e) => return Err(classify(&e, WHAT)),
            }
        }
    }

    /// Procura, em transações que nunca confirmam, os próximos documentos que o banco recusa.
    async fn probe(&mut self, lines: &Lines, mut at: usize, refused: &mut Refused) -> Result<(), Stop> {
        let mut most = 64;
        self.begin().await?;
        while let Some(batch) = lines.next(&mut at, refused, most) {
            let found = self.send(lines, batch, true).await?;
            // Uma linha órfã aqui pode depender do que a sondagem pulou. A tentativa de verdade decide.
            let Some((bad, code, reason)) = found.into_iter().find(|f| f.1 != 0) else {
                most = (most * 2).min(LINES);
                continue;
            };
            // Um valor repetido pode ser só porque a sondagem pulou o documento que sairia do lugar.
            if code == DUPLICATE {
                break;
            }
            refused.insert(bad, reason);
            (at, most) = (bad + 1, (most / 4).max(8));
            self.abort().await;
            self.begin().await?;
        }
        self.abort().await;
        Ok(())
    }

    /// Grava tudo em uma transação.
    async fn whole(
        &mut self,
        delivery: &Delivery,
        lines: &Lines,
        early: &[RowReject],
        refused: &mut Refused,
        sink: &dyn RejectSink,
        seq: i64,
    ) -> Result<Receipt, Stop> {
        let start = Instant::now();
        'again: loop {
            self.begin().await?;
            if !self.guard(seq).await? {
                // A confirmação anterior chegou ao banco e a resposta se perdeu.
                self.abort().await;
                return Ok(Receipt::default());
            }
            let mut at = 0;
            while let Some(batch) = lines.next(&mut at, refused, LINES) {
                for (bad, code, reason) in self.send(lines, batch, true).await? {
                    refused.insert(bad, reason);
                    if code == 0 {
                        // Só faltava o documento, e a transação continua.
                        continue;
                    }
                    self.abort().await;
                    if code != DUPLICATE {
                        self.probe(lines, bad + 1, refused).await?;
                    } else if start.elapsed() > UNIQUE {
                        return Err(Stop::Fail(
                            Error::data("Documentos demais repetem o valor de um índice único do destino.")
                                .with_fix("Tire o índice único do destino, ou corrija os valores repetidos."),
                        ));
                    }
                    continue 'again;
                }
            }
            let all = early.iter().cloned().chain(refused.iter().map(|(at, why)| lines.reject(*at, why.clone())));
            let commit = self.settle(delivery, all.collect(), sink).await?;
            let touched = self.unmoved(&lines.touched(refused)).await?;
            let command = self.confirmation(&commit, seq, &touched)?;
            self.confirm(command, true).await?;
            self.commit().await?;
            return Ok(Receipt { bytes: lines.bytes });
        }
    }

    /// Grava os documentos e, por último, a posição. Uma linha que uma tentativa anterior recusou continua de fora: o motor
    /// pode já ter guardado a recusa.
    async fn direct(
        &mut self,
        delivery: &Delivery,
        lines: &Lines,
        early: &[RowReject],
        refused: &mut Refused,
        sink: &dyn RejectSink,
        seq: i64,
    ) -> Result<Receipt, Stop> {
        // Aqui nada desfaz uma linha que entrou em uma coleção criada de novo.
        self.unmoved(&lines.touched(refused)).await?;
        let mut at = 0;
        loop {
            // Sem transação, esta é a trava possível contra um worker antigo.
            if self.owner().await??.is_some_and(|last| last >= seq) {
                return Ok(Receipt::default());
            }
            let Some(batch) = lines.next(&mut at, refused, LINES) else { break };
            for (bad, _, reason) in self.send(lines, batch, false).await? {
                refused.insert(bad, reason);
            }
        }
        let all = early.iter().cloned().chain(refused.iter().map(|(at, why)| lines.reject(*at, why.clone())));
        let commit = self.settle(delivery, all.collect(), sink).await?;
        let touched = self.unmoved(&lines.touched(refused)).await?;
        let command = self.confirmation(&commit, seq, &touched)?;
        self.confirm(command, false).await?;
        Ok(Receipt { bytes: lines.bytes })
    }

    /// Apaga os documentos de cargas antigas de uma coleção, em partes pequenas.
    async fn sweep_one(&mut self, name: &str, load: i64) -> Result<u64, Stop> {
        const WHAT: &str = "apagar os documentos antigos";
        let transactional = self.open().await?.server.replicated();
        let mut removed = 0;
        loop {
            let open = self.open().await?;
            let coll = open.db.collection::<RawDocumentBuf>(name);
            let old = doc! { LOAD_COLUMN: { "$lt": load } };
            let find = coll.find(old).projection(doc! { "_id": 1 }).limit(LINES as i64);
            let read = async {
                let mut cursor = find.await?;
                let (mut items, mut count, mut size) = (RawArrayBuf::new(), 0_usize, 0);
                while size < STATEMENT && cursor.advance().await? {
                    let mut query = cursor.current().to_raw_document_buf();
                    size += query.as_bytes().len();
                    query.append(LOAD_COLUMN, older(load));
                    let mut item = RawDocumentBuf::new();
                    item.append("q", query);
                    item.append("limit", 1);
                    items.push(item);
                    count += 1;
                }
                Ok((items, count))
            };
            let (items, count) = timeout(SWEEP, read)
                .await
                .map_err(|_| Stop::Again(slow(SWEEP, WHAT)))?
                .map_err(|e| classify(&e, WHAT))?;
            if count == 0 {
                return Ok(removed);
            }
            let lines = Lines { names: HashMap::from([(0, name.to_owned())]), all: Vec::new(), keyed: true, bytes: 0 };
            let batch = Batch { verb: Verb::Delete, table: 0, lines: (0..count).collect(), items };
            if transactional {
                self.begin().await?;
                self.guard(i64::MAX).await?;
            } else {
                self.owner().await??;
            }
            if let Some((_, _, reason)) = self.send(&lines, batch, transactional).await?.pop() {
                return Err(Stop::Fail(Error::data(reason)));
            }
            if transactional {
                self.commit().await?;
            }
            removed += count as u64;
        }
    }

    async fn sweep_all(&mut self, load: i64, confirmed: bool) -> Result<Sweep, Stop> {
        const WHAT: &str = "contar os documentos antigos";
        self.owner().await??;
        // A última entrega já passou, e só aqui uma coleção apagada depois dela aparece.
        let names: Vec<String> = self.filled.keys().cloned().collect();
        self.still_there(&names).await?;
        let mut tables: BTreeMap<String, bool> = BTreeMap::new();
        for stream in &self.plan.streams {
            tables.insert(stream.target.trim().to_owned(), stream.keys.is_empty());
        }
        let mut stale = Vec::new();
        for (name, append) in tables {
            let open = self.open().await?;
            let old = doc! { "$cond": [{ "$lt": [format!("${LOAD_COLUMN}"), load] }, 1, 0] };
            let stages = [
                doc! { "$match": { LOAD_COLUMN: { "$type": "number" } } },
                doc! { "$group": { "_id": null, "total": { "$sum": 1 }, "old": { "$sum": old } } },
            ];
            let coll = open.db.collection::<Document>(&name);
            let read = async {
                let mut cursor = coll.aggregate(stages).await?;
                if cursor.advance().await? { cursor.deserialize_current().map(Some) } else { Ok(None) }
            };
            let counted: Option<Document> =
                timeout(SWEEP, read).await.map_err(|_| slow(SWEEP, WHAT))?.map_err(|e| classify(&e, WHAT))?;
            // Uma carga sem documentos não cria a coleção, e aí não há o que limpar.
            let Some(counted) = counted else { continue };
            let count = |name| counted.get(name).and_then(|n| n.as_i64().or(n.as_i32().map(i64::from))).unwrap_or(0);
            let (total, old) = (count("total"), count("old"));
            if !confirmed && Sweep::too_many(total.unsigned_abs(), old.unsigned_abs(), append) {
                return Ok(Sweep {
                    removed: 0,
                    held: Some(Sweep::loss(old.unsigned_abs(), total.unsigned_abs(), "documentos", &name)),
                });
            }
            if old > 0 {
                stale.push(name);
            }
        }
        let mut removed = 0;
        for name in stale {
            removed += self.sweep_one(&name, load).await?;
        }
        Ok(Sweep { removed, held: None })
    }
}

fn older(load: i64) -> RawDocumentBuf {
    let mut older = RawDocumentBuf::new();
    older.append("$lt", load);
    older
}

/// O nome e o `uuid` das coleções que existem agora.
async fn now(db: &Database, names: Vec<&str>) -> Result<Seen> {
    Ok(collections::search(db, &names).await?.into_iter().map(|found| (found.name, found.uuid)).collect())
}

/// Sem um dos dois lados, só dá para saber que a coleção existe.
fn same(old: &Option<String>, new: &Option<String>) -> bool {
    old.is_none() || new.is_none() || old == new
}

/// Ainda não havia nada nosso nela.
fn moved(name: &str) -> Error {
    Error::unavailable(format!("Alguém apagou ou trocou a coleção {name} durante a gravação."))
        .with_fix("O Pipedeck tenta de novo sozinho.")
}

/// As coleções que a posição guarda. Uma posição de antes desta lista não tem nenhuma.
fn saved(found: &Document) -> Seen {
    let list = found.get_array("collections").into_iter().flatten().filter_map(Bson::as_document);
    list.filter_map(|c| Some((c.get_str("name").ok()?.to_owned(), c.get_str("uuid").ok().map(str::to_owned)))).collect()
}

/// Cria uma coleção. Se ela já existe, não faz nada.
async fn create(db: &Database, name: &str) -> Result<()> {
    let what = format!("criar a coleção {name}");
    match timeout(QUICK, db.create_collection(name).into_future()).await.map_err(|_| slow(QUICK, &what))? {
        Err(e) if code(&e) != Some(48) => {
            // Quem só pode gravar no que já existe segue em frente quando a coleção está lá.
            if explain(&e, &what).kind == ErrorKind::Denied && !collections::search(db, &[name]).await?.is_empty() {
                return Ok(());
            }
            Err(explain(&e, &what))
        }
        _ => Ok(()),
    }
}

/// As linhas que o banco recusou, com o código e o motivo sem o valor.
fn write_errors(
    reply: &RawDocument,
    lines: &[usize],
    verb: Verb,
    what: &str,
) -> Result<Vec<(usize, i32, String)>, Stop> {
    let odd = || Error::internal(format!("o MongoDB respondeu com outra forma ao {what}"));
    let mut refused = Vec::new();
    if let Ok(list) = reply.get_array("writeErrors") {
        for error in list {
            let error = error.ok().and_then(|e| e.as_document()).ok_or_else(odd)?;
            let code = error.get_i32("code").map_err(|_| odd())?;
            let message = error.get_str("errmsg").unwrap_or_default();
            let place =
                error.get_i32("index").ok().and_then(|i| lines.get(usize::try_from(i).ok()?)).ok_or_else(odd)?;
            if verb == Verb::Add && code == DUPLICATE && message.contains("index: _id_ ") {
                // O `_id` é novo e só nosso: a tentativa anterior gravou este documento, e a resposta se perdeu.
                continue;
            }
            if !is_data(code) {
                return Err(from_code(code, message, what).into());
            }
            refused.push((*place, code, data_reason(code, message)));
        }
    }
    if let Ok(error) = reply.get_document("writeConcernError") {
        // Gravado no principal, e ainda não na maioria. Repetir é seguro.
        return Err(Stop::Again(from_code(error.get_i32("code").unwrap_or(64), "", what)));
    }
    Ok(refused)
}

#[async_trait]
impl Destination for MongoDestination {
    fn tuning(&self) -> Tuning {
        // Uma transação grande enche a memória do servidor e passa do prazo dele.
        Tuning { rows: 20_000, bytes: 16 << 20, wait: Duration::from_millis(200) }
    }

    async fn recover(&mut self) -> Result<Option<Commit>> {
        self.open = None;
        self.take_over().await
    }

    async fn write(&mut self, delivery: Delivery, rejects: &dyn RejectSink) -> Result<Receipt> {
        let seq =
            i64::try_from(delivery.commit.seq).map_err(|_| Error::internal("o número da entrega é grande demais"))?;
        let delivery = Arc::new(delivery);
        let load = self.plan.track_load.then_some(delivery.commit.load);
        let (dates, tables) = (self.dates, delivery.clone());
        self.prepare(&delivery.tables).await?;
        let work = tokio::task::spawn_blocking(move || encode(&tables.tables, dates, load));
        let (lines, early) = work.await.map_err(|_| Error::internal("a escrita de um lote falhou"))??;
        let mut whole = self.open().await?.server.replicated();
        let mut refused = Refused::new();
        let mut pause = Duration::from_millis(200);
        let mut attempt = 1;
        loop {
            let start = Instant::now();
            let done = if whole {
                self.whole(&delivery, &lines, &early, &mut refused, rejects, seq).await
            } else {
                self.direct(&delivery, &lines, &early, &mut refused, rejects, seq).await
            };
            let stop = match done {
                Ok(receipt) => {
                    self.told = None;
                    let ready = self.open().await?.ready.clone();
                    let touched = lines.touched(&refused);
                    let touched = touched.into_iter().map(|n| (n.clone(), ready.get(&n).cloned().flatten()));
                    let touched: Seen = touched.collect();
                    self.saved.extend(touched.clone());
                    self.filled.extend(touched);
                    return Ok(receipt);
                }
                Err(stop) => stop,
            };
            if whole {
                self.abort().await;
            }
            let error = match stop {
                Stop::Fail(e) => return Err(e),
                Stop::Again(e) if !(whole && start.elapsed() > LONG) => e,
                Stop::Again(e) | Stop::Heavy(e) => {
                    if !whole || !lines.keyed {
                        return Err(e.with_fix("Diminua o tamanho dos lotes ou aumente a memória do MongoDB."));
                    }
                    tracing::warn!(pipeline = %self.plan.pipeline.slug, "a entrega não coube em uma transação do MongoDB, e entra em partes");
                    whole = false;
                    e
                }
            };
            if attempt >= ATTEMPTS {
                return Err(error);
            }
            // Alguém pode ter apagado uma coleção: a próxima tentativa confere de novo.
            self.open().await?.ready.clear();
            tracing::warn!(pipeline = %self.plan.pipeline.slug, attempt, error = %error, "repete uma entrega no MongoDB");
            sleep(pause).await;
            pause = (pause * 2).min(Duration::from_secs(10));
            attempt += 1;
            self.prepare(&delivery.tables).await?;
        }
    }

    async fn occupied(&mut self, target: &str) -> Result<bool> {
        let open = self.open().await?;
        let coll = open.db.collection::<RawDocumentBuf>(target.trim());
        let first = coll.find_one(doc! {}).projection(doc! { "_id": 1 }).into_future();
        Ok(within(QUICK, "ver se a coleção tem documentos", first).await?.is_some())
    }

    async fn sweep(&mut self, load: i64, confirmed: bool) -> Result<Sweep> {
        match self.sweep_all(load, confirmed).await {
            Ok(sweep) => Ok(sweep),
            Err(Stop::Again(e) | Stop::Heavy(e) | Stop::Fail(e)) => {
                self.abort().await;
                Err(e)
            }
        }
    }

    async fn close(&mut self) -> Result<()> {
        if let Some(open) = self.open.take() {
            let Open { server, session, .. } = open;
            // O encerramento espera quem ainda usa uma sessão.
            drop(session);
            _ = timeout(Duration::from_secs(2), server.client.shutdown().into_future()).await;
        }
        Ok(())
    }
}
