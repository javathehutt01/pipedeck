//! Junta os passos em entregas, grava e confirma. É a única tarefa que fala com o destino e que muda a posição.

use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    future::pending,
    sync::{Arc, Mutex, OnceLock, PoisonError},
    time::Duration,
};

use async_trait::async_trait;
use chrono::Utc;
use pipedeck_core::{
    Commit, Error, ErrorKind, Position, Result,
    driver::{Delivery, Destination, PipelineKey, Receipt, RejectSink, RowReject, SourceEnd, Sweep, Tuning},
    model::{Limits, Outcome},
    state::{DeadLetterChanges, Replay, StateStore},
    text::thousands,
};
use tokio::{
    sync::watch,
    task::spawn_blocking,
    time::{Instant, sleep_until, timeout},
};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use super::{
    envelope::Envelope,
    feed::{Feed, Item, Shared, Stream, defect},
    limits::Throttle,
    report::Reporter,
    settle::{At, Key, Prepared, Refused, Settled, Waiting, follow, locate, prepare, rejections, settle},
    unit::{Group, Unit},
};
use crate::{Cleaned, RunEnd};

/// Quanto uma gravação em andamento ainda tem depois de um pedido para parar. Com o fechamento, cabe em 5 s.
const GRACE: Duration = Duration::from_secs(4);
/// O tempo mínimo para fechar conexões e guardar a memória.
const CLOSING: Duration = Duration::from_millis(700);
/// De quanto em quanto tempo uma posição sem linhas é gravada.
const IDLE_COMMIT: Duration = Duration::from_secs(5);
const TICK: Duration = Duration::from_secs(1);
const REPLAYS_EVERY: Duration = Duration::from_secs(2);
const REPLAYS_RETRY: Duration = Duration::from_secs(30);
const REPLAYS_AT_ONCE: usize = 100;
const UNMARKED: &str = "As linhas gravadas com a limpeza desligada não têm a marca da carga. As que já saíram da \
                        entrada podem continuar no destino.";

/// O prazo depois de um pedido para parar.
#[derive(Clone)]
pub struct Grace {
    pub cancel: CancellationToken,
    ends: Arc<OnceLock<Instant>>,
}

impl Grace {
    pub fn new(cancel: CancellationToken) -> Self {
        Self { cancel, ends: Arc::default() }
    }
    async fn over(&self) {
        self.cancel.cancelled().await;
        sleep_until(*self.ends.get_or_init(|| Instant::now() + GRACE)).await;
    }
    /// Quanto o fechamento pode demorar.
    fn left(&self) -> Duration {
        let left = self.ends.get().map_or(GRACE, |at| at.saturating_duration_since(Instant::now()));
        if self.cancel.is_cancelled() { left.max(CLOSING) } else { GRACE }
    }
}

pub struct Writer {
    pub pipeline: PipelineKey,
    pub shared: Arc<Shared>,
    pub state: Arc<dyn StateStore>,
    pub destination: Box<dyn Destination>,
    pub tuning: Tuning,
    /// A última entrega confirmada.
    pub base: Commit,
    /// O que vai com ela no lugar da posição.
    pub envelope: Envelope,
    pub waiting: Arc<Waiting>,
    pub acked: watch::Sender<Option<Position>>,
    pub limits: watch::Receiver<Limits>,
    pub write: Throttle,
    pub report: Reporter,
    pub grace: Grace,
    pub expected: Arc<OnceLock<BTreeMap<String, u64>>>,
    /// `Some`: no fim da carga, limpa o destino.
    pub sweep: Option<Rules>,
    pub deduplicates: bool,
    pub replays: Replays,
    pub committed_at: Instant,
    /// A entrega da memória gravada.
    pub saved: Option<u64>,
}

/// O que se sabe sobre a limpeza antes de a carga começar.
#[derive(Clone, Copy)]
pub struct Rules {
    /// Uma pessoa leu o que a limpeza apagaria e confirmou.
    pub confirmed: bool,
    /// Outra configuração já gravou parte desta carga.
    pub mixed: bool,
    /// A carga lê tudo o que a origem tem.
    pub copies: bool,
}

/// Os reenvios em andamento.
pub struct Replays {
    todo: VecDeque<Replay>,
    in_flight: usize,
    next: Instant,
    /// Chaves entregues desde que a lista foi pedida. Um reenvio delas chegou tarde.
    passed: HashSet<Key>,
}

impl Replays {
    pub fn new() -> Self {
        Self { todo: VecDeque::new(), in_flight: 0, next: Instant::now(), passed: HashSet::new() }
    }
    fn idle(&self) -> bool {
        self.todo.is_empty() && self.in_flight == 0
    }
}

impl Writer {
    pub async fn run(mut self, mut feed: Feed) -> Result<RunEnd> {
        let grace = self.grace.clone();
        // O que estiver no meio ainda tem um prazo depois do pedido para parar. Isso vale também para o estado.
        let out = tokio::select! {
            out = self.work(&mut feed) => out,
            () = grace.over() => Ok(RunEnd::Cancelled),
        };
        let kept = !matches!(&out, Err(e) if e.kind == ErrorKind::Fenced);
        let left = self.grace.left();
        let memory = async {
            if kept && self.deduplicates {
                timeout(
                    left,
                    save_memory(&self.shared, &*self.state, &self.pipeline, &self.base, &mut self.saved, true),
                )
                .await
                .unwrap_or_else(|_| Err(Error::unavailable("O banco de estado não respondeu a tempo.")))
            } else {
                Ok(())
            }
        };
        let (memory, closed, ()) = tokio::join!(memory, timeout(left, self.destination.close()), feed.close(left));
        // Nada disso perde dados: sem a memória, uma repetição passa, e a gravação por chave a absorve.
        if let Err(e) = memory {
            tracing::warn!(error = %e, "a memória da deduplicação não foi guardada");
        }
        if !matches!(closed, Ok(Ok(()))) {
            tracing::warn!("o destino não fechou a conexão direito");
        }
        out
    }

    async fn work(&mut self, feed: &mut Feed) -> Result<RunEnd> {
        self.take_replays().await?;
        self.full_queue(self.replays.idle()).await?;
        let mut group = Group::default();
        let mut started = Instant::now();
        let mut tick = tokio::time::interval(TICK);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let cancel = self.grace.cancel.clone();
        let mut ended = false;
        loop {
            // O grupo já saiu inteiro: o fim de uma cópia fecha a entrega.
            if let Some(rules) = self.cleaning_due().filter(|_| !cancel.is_cancelled()) {
                let done = self.clean(rules).await?;
                self.report.swept(done);
            }
            if ended && self.replays.idle() {
                if self.replays.next <= Instant::now() + REPLAYS_EVERY {
                    self.take_replays().await?;
                }
                if self.replays.idle() {
                    return self.finish().await;
                }
            }
            let due = match (group.is_empty(), group.rows) {
                (true, _) => None,
                (false, 0) => Some(self.committed_at + IDLE_COMMIT),
                (false, _) => Some(self.tuning.due(started, self.committed_at)),
            };
            tokio::select! {
                biased;
                () = cancel.cancelled() => return Ok(RunEnd::Cancelled),
                _ = tick.tick() => self.tick(group.is_empty()).await?,
                () = async { match due { Some(at) => sleep_until(at).await, None => pending().await } } => {
                    self.flush(&mut group).await?;
                }
                Ok(slot) = feed.replays.reserve(), if !self.replays.todo.is_empty() => {
                    if let Some(replay) = self.replays.todo.pop_front() {
                        self.replays.in_flight += 1;
                        slot.send(replay);
                    }
                }
                item = feed.items.recv() => match item {
                    None => return Err(Error::internal("uma tarefa do motor parou antes da hora")),
                    Some(Item::Unit(unit)) if unit.replay.is_some() => {
                        // O reenvio só sai da conta no fim: o que está no grupo ainda pode superar este registro.
                        self.flush(&mut group).await?;
                        self.replay(*unit).await?;
                        self.replays.in_flight -= 1;
                    }
                    Some(Item::Unit(unit)) => {
                        self.report.read(unit.reading, unit.took);
                        if !group.fits(&unit, &self.tuning) {
                            self.flush(&mut group).await?;
                        }
                        if group.rows == 0 {
                            started = Instant::now();
                        }
                        // O fim de uma cópia aparece na tela na hora.
                        let copied = !unit.copied.is_empty();
                        group.push(*unit);
                        if copied || group.full(&self.tuning) {
                            self.flush(&mut group).await?;
                        }
                    }
                    Some(Item::LostReplay { id, reason }) => {
                        self.replays.in_flight -= 1;
                        match reason {
                            Some(reason) => {
                                let changes = DeadLetterChanges { refused: vec![(id, reason)], ..Default::default() };
                                self.flush(&mut group).await?;
                                let commit = self.commit(&Settled::only(changes.clone()), 1)?;
                                self.save(commit, &changes).await?;
                            }
                            None => self.replays.next = Instant::now() + REPLAYS_RETRY,
                        }
                    }
                    Some(Item::End(end)) => {
                        // O que veio antes de um erro ainda vale.
                        self.flush(&mut group).await?;
                        match end? {
                            SourceEnd::Finished => ended = true,
                            SourceEnd::Cancelled if cancel.is_cancelled() => return Ok(RunEnd::Cancelled),
                            SourceEnd::Cancelled => {
                                return Err(Error::unavailable("A leitura parou antes do fim, sem dizer por quê."));
                            }
                        }
                    }
                },
            }
        }
    }

    async fn tick(&mut self, idle: bool) -> Result<()> {
        if let Some(rows) = self.expected.get() {
            self.report.expected(rows);
        }
        let oldest = self.shared.undelivered.lock().unwrap_or_else(PoisonError::into_inner).oldest();
        self.report.tick(oldest, &self.shared);
        if self.replays.idle() && self.replays.next <= Instant::now() {
            self.take_replays().await?;
        }
        if self.deduplicates && idle && self.committed_at.elapsed() >= IDLE_COMMIT {
            save_memory(&self.shared, &*self.state, &self.pipeline, &self.base, &mut self.saved, false).await?;
        }
        Ok(())
    }

    async fn take_replays(&mut self) -> Result<()> {
        self.replays.next = Instant::now() + REPLAYS_EVERY;
        let replays = self.state.take_replays(&self.pipeline.id, REPLAYS_AT_ONCE).await?;
        if !replays.is_empty() {
            self.replays.passed.clear();
            self.replays.todo = replays.into();
        }
        Ok(())
    }

    async fn flush(&mut self, group: &mut Group) -> Result<()> {
        if group.is_empty() {
            return Ok(());
        }
        self.traced(std::mem::take(group)).await
    }

    async fn traced(&mut self, group: Group) -> Result<()> {
        let seq = self.base.seq + 1;
        let span = tracing::info_span!("delivery", pipeline = %self.pipeline.slug, seq, rows = group.rows);
        self.deliver(group).instrument(span).await
    }

    async fn replay(&mut self, unit: Unit) -> Result<()> {
        let ticket = unit.ticket;
        let late = unit.pieces.iter().any(|p| {
            // O lote tem uma linha só, e o código dela custa pouco.
            let key = p.hashes().ok().and_then(|h| h.first().copied().flatten());
            key.is_some_and(|h| self.replays.passed.contains(&(p.stream, h)))
        });
        if late {
            // A entrega que passou à frente já marcou este registro como superado.
            self.shared.memory.lock().unwrap_or_else(PoisonError::into_inner).confirm(ticket);
            return Ok(());
        }
        let mut group = Group::default();
        group.push(unit);
        self.traced(group).await?;
        // A mesma chave pode ter outros registros à espera, e só o estado sabe quais.
        let open = waiting_keys(&*self.state, &self.pipeline, &self.shared).await?;
        Arc::make_mut(&mut self.waiting).refresh(open);
        Ok(())
    }

    /// O próximo `Commit`, com as contas de `settled` somadas. `step` é zero quando só a posição anda.
    fn commit(&self, settled: &Settled, step: u64) -> Result<Commit> {
        let accounts = Accounts { base: &self.base, envelope: &self.envelope, shared: &self.shared };
        accounts.commit(settled, step)
    }

    /// Confirma no estado e só então libera a origem.
    async fn save(&mut self, mut commit: Commit, changes: &DeadLetterChanges) -> Result<()> {
        // O estado aplica as mudanças da fila agora. Só o destino precisa carregá-las.
        let envelope = Envelope::open(&commit.position)?.settled();
        commit.position = envelope.seal(&DeadLetterChanges::default())?;
        self.state.save_commit(&self.pipeline.id, &commit, changes).await?;
        self.acked.send_if_modified(|acked| {
            let moved = *acked != envelope.source;
            acked.clone_from(&envelope.source);
            moved
        });
        self.base = commit;
        self.envelope = envelope;
        self.committed_at = Instant::now();
        Ok(())
    }

    async fn deliver(&mut self, mut group: Group) -> Result<()> {
        if let Some(position) = group.position.take() {
            self.envelope.source = Some(position);
        }
        for stream in group.copied() {
            let name = &self.shared.streams[stream].spec.source;
            self.envelope.streams.entry(name.clone()).or_default().copied = true;
        }
        for piece in group.pieces() {
            let name = &self.shared.streams[piece.stream].spec.source;
            if !piece.applied.masked.is_empty() {
                let masked = self.envelope.masked.entry(name.clone()).or_default();
                masked.extend(piece.applied.masked.iter().cloned());
            }
            if !piece.applied.found.is_empty() {
                self.envelope.paths.insert(name.clone(), piece.paths.as_ref().clone());
            }
        }
        let ticket = group.units.last().map_or(0, |u| u.ticket);
        let (prepared, waiting) = {
            let (shared, waiting) = (self.shared.clone(), self.waiting.clone());
            let work = spawn_blocking(move || prepare(group, &shared, &waiting).map(|p| (p, waiting)));
            work.await.map_err(|e| defect(&e))??
        };
        let Prepared { group, held, tables, places, settled, rejections, recent } = prepared;
        let staged = !rejections.is_empty();
        // Uma posição que andou sem linhas é a mesma entrega. Assim a memória da deduplicação continua valendo.
        let step = u64::from(group.rows > 0);
        if !tables.is_empty() {
            self.envelope.written = Some(self.base.seq + step);
        }
        let commit = self.commit(&settled, step)?;
        if !rejections.is_empty() {
            self.state.stage_rejections(&self.pipeline.id, commit.epoch, commit.seq, rejections).await?;
        }
        let before = self.base.totals;
        let mut took = None;
        let (mut commit, settled, refused) = if tables.is_empty() {
            (commit, settled, Refused::new())
        } else {
            let started = Instant::now();
            let sink = Sink {
                accounts: Accounts { base: &self.base, envelope: &self.envelope, shared: &self.shared },
                state: &*self.state,
                pipeline: &self.pipeline,
                shared: self.shared.clone(),
                group: group.clone(),
                waiting,
                places,
                answer: Mutex::new(Answer { commit: commit.clone(), settled, refused: Refused::new(), staged }),
            };
            let Receipt { bytes } = self.destination.write(Delivery { commit, tables }, &sink).await?;
            took = Some(started.elapsed());
            let Answer { mut commit, settled, refused, .. } =
                sink.answer.into_inner().unwrap_or_else(PoisonError::into_inner);
            commit.totals.written_bytes += bytes;
            (commit, settled, refused)
        };
        commit.at = Utc::now();
        let written = commit.totals.written_bytes - before.written_bytes;
        self.save(commit, &settled.changes).await?;
        self.after(&group, ticket, &settled, &refused, &held)?;
        if group.rows > 0 {
            let delta = pipedeck_core::change::Totals { written_bytes: written, ..settled.totals };
            self.report.delivered(&delta, self.base.totals, self.envelope.load_start, took);
            let pairs = recent.into_iter().map(|(at, mut pair)| {
                if let Some(reason) = at.and_then(|at| refused.get(&at)) {
                    (pair.outcome, pair.reason, pair.after) = (Outcome::Rejected, reason.clone(), None);
                }
                pair
            });
            self.report.recent(pairs.collect());
        }
        self.report.streams(&self.envelope.streams);
        if let Some(unit) = group.units.last().filter(|u| u.replay.is_none()) {
            self.report.behind(&unit.lag);
        }
        self.report.publish();
        tracing::debug!(read = settled.totals.read, rejected = settled.totals.rejected, "entrega confirmada");
        if settled.totals.rejected > 0 {
            self.full_queue(true).await?;
        }
        tokio::select! {
            () = self.write.pay(written) => {}
            () = self.grace.cancel.cancelled() => {}
        }
        Ok(())
    }

    /// Atualiza a memória do motor depois de uma entrega confirmada.
    fn after(&mut self, group: &Group, ticket: u64, settled: &Settled, refused: &Refused, held: &[At]) -> Result<()> {
        if self.deduplicates {
            let mut memory = self.shared.memory.lock().unwrap_or_else(PoisonError::into_inner);
            for (i, piece) in group.pieces().enumerate() {
                let late = held.iter().filter(|(place, _)| *place == i);
                let rows = refused.range((i, 0)..=(i, u32::MAX)).map(|(at, _)| at).chain(late);
                let rows: Vec<u32> = rows.map(|(_, row)| *row).collect();
                if !rows.is_empty() {
                    memory.refuse(&piece.marks, &rows);
                }
            }
            memory.confirm(ticket);
        }
        self.shared.undelivered.lock().unwrap_or_else(PoisonError::into_inner).delivered(ticket);
        if !(settled.superseded.is_empty() && settled.opened.is_empty() && self.waiting.by_destination.is_empty()) {
            Arc::make_mut(&mut self.waiting).update(settled, refused, group)?;
            if !self.replays.idle() {
                self.replays.passed.extend(&settled.superseded);
            }
        }
        Ok(())
    }

    /// Para quando a fila de erros chega ao limite.
    async fn full_queue(&mut self, check: bool) -> Result<()> {
        if !check {
            return Ok(());
        }
        let limit = self.limits.borrow().max_dead_letters.max(1);
        let waiting = self.state.waiting_dead_letters(&self.pipeline.id).await?;
        if waiting < limit {
            return Ok(());
        }
        Err(Error::data(format!("A fila de erros tem {waiting} registros e chegou ao limite deste pipeline, {limit}."))
            .with_fix("Reenvie ou descarte os registros da fila, ou aumente o limite. Depois inicie de novo."))
    }

    /// A cópia de um contínuo terminou, e a limpeza dela ainda não foi decidida.
    fn cleaning_due(&self) -> Option<Rules> {
        let copied = |s: &Stream| self.envelope.streams.get(&s.spec.source).is_some_and(|c| c.copied);
        self.sweep.filter(|rules| {
            self.report.cleaning
                && self.envelope.source.is_some()
                && (!rules.copies || self.shared.streams.iter().all(copied))
        })
    }

    /// Apaga do destino o que esta carga não trouxe, ou diz por que não.
    ///
    /// Uma queda em qualquer ponto daqui repete a limpeza, e repetir é seguro: ela só alcança linhas com o número de uma
    /// carga anterior, e toda linha que esta carga gravou tem o número dela.
    async fn clean(&mut self, rules: Rules) -> Result<Cleaned> {
        // Confirmada, a limpeza passa por tudo o que uma pessoa pode avaliar. Se parou assim mesmo, repetir não resolve.
        let ask = |message| Cleaned { removed: None, message, can_confirm: !rules.confirmed };
        let done = if let Some(message) = self.obstacle(rules) {
            Cleaned { message, ..Cleaned::default() }
        } else if self.first_load() {
            // Antes desta carga, o pipeline não entregou nada.
            Cleaned { removed: Some(0), message: self.caveat(), can_confirm: false }
        } else if let Some(message) = self.doubt().filter(|_| !rules.confirmed) {
            ask(message)
        } else {
            self.report.sweeping();
            match self.destination.sweep(self.base.load, rules.confirmed).await? {
                Sweep { held: Some(message), .. } => ask(message),
                Sweep { removed, held: None } => {
                    Cleaned { removed: Some(removed), message: self.caveat(), can_confirm: false }
                }
            }
        };
        self.envelope.cleaning.done = Some(done.clone());
        let commit = self.commit(&Settled::default(), 0)?;
        self.save(commit, &DeadLetterChanges::default()).await?;
        Ok(done)
    }

    /// O que a limpeza não alcança, ou nada.
    fn caveat(&self) -> String {
        let mut texts = Vec::new();
        if let Some(text) = self.occupied() {
            texts.push(format!("{text} As que não existem na entrada podem continuar no destino."));
        }
        if self.envelope.cleaning.unmarked {
            texts.push(UNMARKED.into());
        }
        texts.join(" ")
    }

    fn occupied(&self) -> Option<String> {
        let names: Vec<&str> = self.envelope.cleaning.occupied.iter().map(String::as_str).collect();
        match names[..] {
            [] => None,
            [name] => Some(format!("{name} já tinha linhas antes de este pipeline gravar nela.")),
            [a, b] => Some(format!("{a} e {b} já tinham linhas antes de este pipeline gravar nelas.")),
            [first, ref rest @ ..] => Some(format!(
                "{first} e mais {} tabelas já tinham linhas antes de este pipeline gravar nelas.",
                rest.len()
            )),
        }
    }

    fn first_load(&self) -> bool {
        self.envelope.load_start.is_some_and(|start| start.read == 0)
    }

    /// Por que esta carga não pode limpar o destino. Uma carga incompleta ou sem a marca apagaria linhas que existem, e a
    /// confirmação de uma pessoa não muda isso.
    fn obstacle(&self, rules: Rules) -> Option<String> {
        let cleaning = &self.envelope.cleaning;
        if rules.mixed {
            return Some("A configuração mudou no meio da carga. A próxima carga limpa.".into());
        }
        if self.first_load() {
            return None;
        }
        if !rules.copies {
            return Some(
                "Este pipeline não copia o que já existe na entrada, e por isso não dá para saber o que saiu dela. \
                 Nada foi apagado do destino."
                    .into(),
            );
        }
        if !cleaning.marked {
            return Some(
                "A limpeza foi ligada no meio da carga, e parte das linhas não tem a marca dela. A próxima carga limpa."
                    .into(),
            );
        }
        let rejected = self.envelope.load_start.map(|start| self.base.totals.rejected.saturating_sub(start.rejected));
        match rejected {
            Some(0) => None,
            Some(n) => {
                let n = thousands(n);
                Some(format!("A carga teve recusados ({n}), e por isso nada foi apagado do destino."))
            }
            None => Some("Não dá para saber se a carga teve recusados, e por isso nada foi apagado do destino.".into()),
        }
    }

    /// O que uma pessoa precisa avaliar antes de a limpeza apagar linhas que ainda existem na origem.
    fn doubt(&self) -> Option<String> {
        let cleaning = &self.envelope.cleaning;
        if cleaning.kept > 0 {
            return Some(format!(
                "Uma etapa tirou linhas desta carga ({}) e está com \"Apagar no destino o que deixou de atender\" \
                 desligado. A limpeza apagaria essas linhas do destino. Nada foi apagado.",
                thousands(cleaning.kept)
            ));
        }
        if let Some(text) = self.occupied() {
            return Some(format!(
                "{text} A limpeza pode apagar linhas que não vieram deste pipeline. Nada foi apagado."
            ));
        }
        (cleaning.others > 0).then(|| {
            format!(
                "A deduplicação tirou linhas desta carga ({}) porque outra chave trouxe o mesmo evento antes. Elas \
                 existem na entrada, e a limpeza as apagaria do destino. Nada foi apagado.",
                thousands(cleaning.others)
            )
        })
    }

    async fn finish(&mut self) -> Result<RunEnd> {
        let Some(rules) = self.sweep else { return Ok(RunEnd::Finished { sweep: None }) };
        Ok(RunEnd::Finished { sweep: Some(self.clean(rules).await?) })
    }
}

/// O que forma o próximo `Commit`.
struct Accounts<'a> {
    base: &'a Commit,
    envelope: &'a Envelope,
    shared: &'a Shared,
}

impl Accounts<'_> {
    fn commit(&self, settled: &Settled, step: u64) -> Result<Commit> {
        let mut envelope = self.envelope.clone();
        for (stream, new) in &settled.counts {
            let counts = envelope.streams.entry(self.shared.streams[*stream].spec.source.clone()).or_default();
            counts.read += new.read;
            counts.delivered += new.delivered;
            counts.rejected += new.rejected;
        }
        envelope.cleaning.kept += settled.kept;
        envelope.cleaning.others += settled.others;
        let (mut totals, new) = (self.base.totals, &settled.totals);
        totals.read += new.read;
        totals.delivered += new.delivered;
        totals.filtered += new.filtered;
        totals.duplicated += new.duplicated;
        totals.rejected += new.rejected;
        totals.resent += new.resent;
        totals.read_bytes += new.read_bytes;
        balanced(&totals)?;
        Ok(Commit {
            seq: self.base.seq + step,
            position: envelope.seal(&settled.changes)?,
            totals,
            at: Utc::now(),
            ..self.base.clone()
        })
    }
}

/// Todo registro lido precisa ter um fim conhecido.
pub fn balanced(totals: &pipedeck_core::change::Totals) -> Result<()> {
    match totals.imbalance() {
        0 => Ok(()),
        n => Err(Error::data(format!("As contas deste pipeline não fecham: a diferença é de {n} registros."))
            .with_fix("Compare a origem e o destino com a verificação. Depois refaça a carga.")),
    }
}

pub async fn waiting_keys(state: &dyn StateStore, pipeline: &PipelineKey, shared: &Shared) -> Result<Vec<Key>> {
    let keys = state.waiting_keys(&pipeline.id).await?;
    Ok(keys.into_iter().filter_map(|(stream, hash)| Some((shared.index(&stream)?, hash))).collect())
}

/// Guarda a memória da deduplicação da entrega `base`. Com `last`, desfaz antes o que não se confirmou.
async fn save_memory(
    shared: &Arc<Shared>,
    state: &dyn StateStore,
    pipeline: &PipelineKey,
    base: &Commit,
    saved: &mut Option<u64>,
    last: bool,
) -> Result<()> {
    let (shared, same) = (shared.clone(), *saved == Some(base.seq));
    let work = spawn_blocking(move || {
        let mut memory = shared.memory.lock().unwrap_or_else(PoisonError::into_inner);
        if last {
            memory.rollback();
        }
        (!same && memory.settled() || memory.worth_saving()).then(|| memory.encode())
    });
    if let Some(bytes) = work.await.map_err(|e| defect(&e))? {
        state.save_memory(&pipeline.id, base.epoch, base.seq, bytes).await?;
        *saved = Some(base.seq);
    }
    Ok(())
}

struct Answer {
    commit: Commit,
    settled: Settled,
    refused: Refused,
    /// Esta entrega já guardou recusados.
    staged: bool,
}

/// Guarda o que o destino recusou antes de ele confirmar, e corrige as contas.
struct Sink<'a> {
    accounts: Accounts<'a>,
    state: &'a dyn StateStore,
    pipeline: &'a PipelineKey,
    shared: Arc<Shared>,
    group: Arc<Group>,
    waiting: Arc<Waiting>,
    places: Vec<Vec<usize>>,
    answer: Mutex<Answer>,
}

#[async_trait]
impl RejectSink for Sink<'_> {
    async fn reject(&self, rows: Vec<RowReject>) -> Result<Commit> {
        let found: Vec<(At, String)> = locate(&self.group, &self.places, rows)?;
        let (known, mut all, staged) = {
            let answer = self.answer.lock().unwrap_or_else(PoisonError::into_inner);
            (answer.commit.clone(), answer.refused.clone(), answer.staged)
        };
        // O destino pode repetir a transação e avisar de novo sobre a mesma linha.
        let before = all.len();
        for (at, reason) in found {
            all.entry(at).or_insert(reason);
        }
        if all.len() == before {
            return Ok(known);
        }
        let (group, shared, waiting) = (self.group.clone(), self.shared.clone(), self.waiting.clone());
        let work = spawn_blocking(move || {
            follow(&group, &mut all)?;
            let settled = settle(&group, &shared, &waiting, &all)?;
            let rejections = rejections(&group, &shared, &all, &settled)?;
            Ok::<_, Error>((all, settled, rejections))
        });
        let (refused, settled, rejections) = work.await.map_err(|e| defect(&e))??;
        let commit = self.accounts.commit(&settled, 1)?;
        if staged {
            // Uma recusa do destino pode vir antes, na ordem da origem, do que uma etapa já recusou, e pode mudar quem
            // foi superado. A lista inteira é guardada de novo. O destino ainda não confirmou nada.
            self.state.discard_staged(&self.pipeline.id, commit.epoch, self.accounts.base.seq).await?;
        }
        let staged = !rejections.is_empty();
        if staged {
            self.state.stage_rejections(&self.pipeline.id, commit.epoch, commit.seq, rejections).await?;
        }
        *self.answer.lock().unwrap_or_else(PoisonError::into_inner) =
            Answer { commit: commit.clone(), settled, refused, staged };
        Ok(commit)
    }
}
