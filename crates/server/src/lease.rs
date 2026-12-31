//! Posse: quem manda em um pipeline, em uma verificação ou na agenda.
//!
//! Uma posse tem dono, prazo e `epoch`. O `epoch` sobe a cada troca e nunca volta, mesmo quando a posse é solta. Toda
//! escrita de um worker confere o `epoch` dentro da própria transação ([`fence`]), e por isso um worker que congelou e
//! voltou não grava nada, mesmo que ele ainda não saiba que perdeu a posse.
//!
//! O destino também confere o `epoch`, e ele não volta no tempo com o banco de estado. Um contador de 1 em 1 recomeçaria
//! baixo depois de restaurar uma cópia, e dois bancos com a mesma cópia dariam o mesmo número a dois donos. Por isso o
//! `epoch` vem do relógio do banco, com um final ao acaso: quem assume por último tem o maior, em qualquer banco.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, Instant},
};

use pipedeck_core::{Error, Result};
use sqlx::AnyConnection;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::db::{Db, Get, Tx, db_error};

pub const LEADER: &str = "leader";

pub fn pipeline(id: &str) -> String {
    format!("pipeline:{id}")
}

pub fn verification(id: &str) -> String {
    format!("verification:{id}")
}

/// Tenta assumir. Vazio: outro tem a posse, e o prazo dele não acabou.
pub async fn claim(db: &Db, name: &str, holder: &str, ttl: Duration) -> Result<Option<i64>> {
    let mut tx = db.begin().await?;
    // A troca de dono espera as transações que conferiram a posse ([`fence`]). O dono novo já vê o que elas gravaram.
    let lock = if db.is_postgres() { "FOR UPDATE" } else { "" };
    let free = sqlx::query(db.sql(&format!(
        "SELECT epoch FROM leases WHERE name = $1 AND (holder IS NULL OR expires_at <= {{now}}) {lock}"
    )))
    .bind(name)
    .fetch_optional(&mut *tx)
    .await
    .map_err(db_error)?;
    let text = if free.is_some() {
        "UPDATE leases SET holder = $2, expires_at = {now} + $3,
                epoch = CASE WHEN epoch >= {now} * 1000000 + $4 THEN epoch + 1 ELSE {now} * 1000000 + $4 END
         WHERE name = $1 RETURNING epoch"
    } else {
        "INSERT INTO leases (name, holder, epoch, expires_at) VALUES ($1, $2, {now} * 1000000 + $4, {now} + $3)
         ON CONFLICT (name) DO NOTHING RETURNING epoch"
    };
    let row = sqlx::query(db.sql(text))
        .bind(name)
        .bind(holder)
        .bind(millis(ttl))
        // Dois bancos podem assumir no mesmo milissegundo.
        .bind(rand::random_range(0..1_000_000_i64))
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?;
    let epoch = row.map(|r| r.int("epoch")).transpose()?;
    tx.commit().await.map_err(db_error)?;
    Ok(epoch)
}

/// Estende o prazo das posses de `holder` que estão em `names` e devolve o nome e o `epoch` de cada uma. Uma posse
/// vencida não volta.
///
/// Só entra em `names` o que o processo ainda usa. Uma posse que ele largou sem conseguir soltar precisa vencer, ou o
/// pipeline fica sem ninguém até o processo morrer.
pub async fn renew(db: &Db, holder: &str, names: &[String], ttl: Duration) -> Result<HashMap<String, i64>> {
    let mut alive = HashMap::with_capacity(names.len());
    for names in names.chunks(500) {
        let list = (3..names.len() + 3).map(|n| format!("${n}")).collect::<Vec<_>>().join(", ");
        let text = db.sql(&format!(
            "UPDATE leases SET expires_at = {{now}} + $2
             WHERE holder = $1 AND expires_at > {{now}} AND name IN ({list}) RETURNING name, epoch"
        ));
        let mut query = sqlx::query(text).bind(holder).bind(millis(ttl));
        for name in names {
            query = query.bind(name);
        }
        for row in query.fetch_all(db.write()).await.map_err(db_error)? {
            alive.insert(row.text("name")?, row.int("epoch")?);
        }
    }
    Ok(alive)
}

/// Solta a posse, se ela ainda é desta troca.
pub async fn release(db: &Db, name: &str, epoch: i64) -> Result<()> {
    release_in(&mut *db.write().acquire().await.map_err(db_error)?, name, epoch).await
}

/// O mesmo que [`release`], na transação que grava a última situação: ninguém vê "parado" com dono.
pub async fn release_in(connection: &mut AnyConnection, name: &str, epoch: i64) -> Result<()> {
    sqlx::query("UPDATE leases SET holder = NULL, expires_at = 0 WHERE name = $1 AND epoch = $2")
        .bind(name)
        .bind(epoch)
        .execute(connection)
        .await
        .map_err(db_error)?;
    Ok(())
}

/// Confere a posse e impede que ela troque de dono até o fim da transação. Quem quer assumir espera; quem perdeu, falha
/// aqui.
pub async fn fence(db: &Db, tx: &mut Tx, name: &str, epoch: i64) -> Result<()> {
    // `FOR KEY SHARE` barra a troca, que pede `FOR UPDATE`, e deixa passar a renovação. Uma trava mais forte prenderia
    // a renovação de todas as posses do processo atrás de uma gravação longa.
    let lock = if db.is_postgres() { "FOR KEY SHARE" } else { "" };
    let row = sqlx::query(db.sql(&format!(
        "SELECT epoch FROM leases
         WHERE name = $1 AND epoch = $2 AND holder IS NOT NULL AND expires_at > {{now}} {lock}"
    )))
    .bind(name)
    .bind(epoch)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?;
    if row.is_none() {
        return Err(Error::fenced("Este worker não tem mais a posse do pipeline."));
    }
    Ok(())
}

/// Tranca a linha da posse sem exigir uma, para a API e um worker não mexerem na mesma fila ao mesmo tempo. No SQLite,
/// a transação de escrita já é única.
pub async fn hold(db: &Db, tx: &mut Tx, name: &str) -> Result<()> {
    if db.is_postgres() {
        sqlx::query("SELECT epoch FROM leases WHERE name = $1 FOR UPDATE")
            .bind(name)
            .fetch_optional(&mut **tx)
            .await
            .map_err(db_error)?;
    }
    Ok(())
}

fn millis(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

/// O prazo de uma posse, visto de dentro do processo. `None`: perdida.
type Deadline = Option<Instant>;

struct Held {
    epoch: i64,
    since: Instant,
    deadline: watch::Sender<Deadline>,
}

/// As posses deste processo. O [`Keeper`] renova todas de uma vez.
#[derive(Clone, Default)]
pub struct Holdings(Arc<Mutex<HashMap<String, Held>>>);

/// Uma posse em uso. Ao sair do escopo, ela sai da lista de renovação.
pub struct Lease {
    pub name: String,
    pub epoch: i64,
    margin: Duration,
    deadline: watch::Receiver<Deadline>,
    holdings: Holdings,
}

impl Holdings {
    /// Assume e passa a renovar.
    pub async fn claim(&self, db: &Db, name: &str, holder: &str, ttl: Duration) -> Result<Option<Lease>> {
        // O prazo local conta desde antes do pedido. Ele sempre acaba antes do prazo que o banco anotou.
        let since = Instant::now();
        let Some(epoch) = claim(db, name, holder, ttl).await? else { return Ok(None) };
        let (sender, deadline) = watch::channel(Some(since + ttl));
        self.lock().insert(name.to_owned(), Held { epoch, since: Instant::now(), deadline: sender });
        Ok(Some(Lease { name: name.to_owned(), epoch, margin: ttl / 5, deadline, holdings: self.clone() }))
    }

    pub fn count(&self, prefix: &str) -> usize {
        self.lock().keys().filter(|k| k.starts_with(prefix)).count()
    }

    fn names(&self) -> Vec<String> {
        self.lock().keys().cloned().collect()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Held>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn renewed(&self, asked: Instant, ttl: Duration, alive: &HashMap<String, i64>) {
        for (name, held) in self.lock().iter() {
            if alive.get(name) == Some(&held.epoch) {
                held.deadline.send_replace(Some(asked + ttl));
            } else if held.since < asked {
                // Uma posse mais nova que o pedido ainda não estava na resposta.
                held.deadline.send_replace(None);
            }
        }
    }
}

impl Lease {
    /// Volta quando a posse se perdeu ou quando está perto demais do prazo para continuar.
    pub async fn lost(&self) {
        let mut deadline = self.deadline.clone();
        loop {
            let Some(until) = *deadline.borrow_and_update() else { return };
            let stop = until.checked_sub(self.margin).unwrap_or(until);
            tokio::select! {
                () = tokio::time::sleep_until(stop.into()) => return,
                changed = deadline.changed() => if changed.is_err() { return },
            }
        }
    }

    /// Quanto falta para outro poder assumir.
    pub fn remaining(&self) -> Duration {
        self.deadline.borrow().map_or(Duration::ZERO, |d| d.saturating_duration_since(Instant::now()))
    }

    pub async fn release(self, db: &Db) {
        if let Err(e) = release(db, &self.name, self.epoch).await {
            // O prazo resolve: ninguém mais renova esta posse.
            tracing::warn!(lease = %self.name, error = %e, "não foi possível soltar a posse");
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut held = self.holdings.lock();
        if held.get(&self.name).is_some_and(|h| h.epoch == self.epoch) {
            held.remove(&self.name);
        }
    }
}

/// O que mais a renovação faz a cada volta, como anotar o sinal de vida.
pub type Beat = Box<dyn Fn(&Db) -> futures::future::BoxFuture<'_, Result<()>> + Send + Sync>;

/// Renova as posses em uma thread só dela, com runtime e conexão próprios. Um pipeline que ocupa todos os núcleos ou
/// todas as conexões não atrasa a renovação.
pub struct Keeper {
    stop: CancellationToken,
    thread: Option<std::thread::JoinHandle<()>>,
    beat: watch::Receiver<Instant>,
}

impl Keeper {
    pub fn start(
        db: &Db,
        holder: &str,
        holdings: Holdings,
        ttl: Duration,
        every: Duration,
        on_beat: Beat,
    ) -> Result<Self> {
        let stop = CancellationToken::new();
        let (sender, beat) = watch::channel(Instant::now());
        let (db, holder, token) = (db.clone(), holder.to_owned(), stop.clone());
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| Error::internal(format!("Não foi possível criar a renovação das posses: {e}.")))?;
        let work = async move {
            let mut own: Option<Db> = None;
            let mut tick = tokio::time::interval(every);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    () = token.cancelled() => break,
                    _ = tick.tick() => {}
                }
                let asked = Instant::now();
                let round = async {
                    if own.is_none() {
                        own = Some(db.sibling().await?);
                    }
                    let Some(db) = &own else { return Ok(()) };
                    let alive = renew(db, &holder, &holdings.names(), ttl).await?;
                    holdings.renewed(asked, ttl, &alive);
                    on_beat(db).await
                };
                match tokio::time::timeout(ttl / 3, round).await {
                    Ok(Ok(())) => {
                        sender.send_replace(Instant::now());
                    }
                    Ok(Err(e)) => tracing::warn!(error = %e, "a renovação das posses falhou"),
                    Err(_) => {
                        // A conexão pode estar presa. Uma nova volta antes do prazo.
                        own = None;
                        tracing::warn!("a renovação das posses não teve resposta");
                    }
                }
            }
            if let Some(db) = own {
                db.close().await;
            }
        };
        let thread = std::thread::Builder::new()
            .name("pipedeck-lease".into())
            .spawn(move || runtime.block_on(work))
            .map_err(|e| Error::internal(format!("Não foi possível criar a renovação das posses: {e}.")))?;
        Ok(Self { stop, thread: Some(thread), beat })
    }

    /// A última volta que deu certo. `/healthz` e `/readyz` olham para ela.
    pub fn last_beat(&self) -> watch::Receiver<Instant> {
        self.beat.clone()
    }

    pub async fn stop(mut self) {
        self.stop.cancel();
        if let Some(thread) = self.thread.take() {
            let _ = tokio::task::spawn_blocking(move || thread.join()).await;
        }
    }
}

impl Drop for Keeper {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
