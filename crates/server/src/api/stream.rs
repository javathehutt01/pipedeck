//! O canal ao vivo (SSE).
//!
//! Uma tarefa por processo lê o banco a cada segundo e reparte o que mudou. Cem navegadores abertos fazem a mesma
//! consulta que um, e zero navegadores não fazem nenhuma. Como a fonte é o banco, o canal vale em qualquer réplica.

use std::{
    collections::{HashMap, HashSet},
    convert::Infallible,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use axum::{
    extract::State,
    http::{HeaderMap, Method, StatusCode},
    response::{
        IntoResponse, Sse,
        sse::{Event as Message, KeepAlive},
    },
};
use pipedeck_core::{
    Result,
    api::LiveStatus,
    model::{AccessRole, Event, Reference},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, broadcast};
use tokio_util::sync::CancellationToken;

use super::{ApiError, Caller, Reply, Shared, identify};
use crate::{
    App,
    db::{Db, now_ms},
    store::{accounts, connectors, history, pipelines},
};

const MAX_OPEN: usize = 500;
/// Telas abertas de uma pessoa ou de um token. Sem isto, uma conta só ocuparia todos os lugares.
const MAX_EACH: usize = 50;
const EVERY: Duration = Duration::from_secs(1);
/// Um canal calado por mais tempo que isto manda um `ping`. O navegador não mostra à tela um comentário do SSE, e sem um
/// evento com nome ela não saberia separar um servidor quieto de uma conexão que morreu.
const PING: Duration = Duration::from_secs(15);
/// Os relógios das máquinas não são iguais. A leitura olha um pouco para trás e descarta o que já enviou.
const OVERLAP: i64 = 10_000;
/// De quanto em quanto tempo ler tudo. Uma posse que vence muda a situação sem mudar nenhuma linha dela.
const FULL_EVERY: u32 = 5;

#[derive(Clone)]
enum Live {
    Status(Arc<Vec<LiveStatus>>),
    Event(Arc<Event>),
    Connector(Arc<Reference>),
    /// Pipelines que não existem mais. Sem isto, eles ficariam nas listas de quem está com a tela aberta.
    Gone(Arc<Vec<String>>),
    /// Uma conta ou um token mudou. Cada tela confere se quem a abriu ainda pode ver.
    Access,
}

pub struct Hub {
    sender: broadcast::Sender<Live>,
    open: Arc<Semaphore>,
    /// Quantas telas cada conta tem abertas.
    people: Arc<Mutex<HashMap<String, usize>>>,
    /// A última situação enviada de cada pipeline.
    seen: Mutex<HashMap<String, (String, LiveStatus)>>,
    /// Quando a primeira tela abriu e o último evento até ali. Sem isto, o que acontece antes da primeira leitura se perde.
    opened: Mutex<Option<Opened>>,
}

#[derive(Clone, Copy)]
struct Opened {
    at: i64,
    last_event: i64,
}

impl Default for Hub {
    fn default() -> Self {
        Self {
            sender: broadcast::channel(1024).0,
            open: Arc::new(Semaphore::new(MAX_OPEN)),
            people: Arc::default(),
            seen: Mutex::default(),
            opened: Mutex::default(),
        }
    }
}

impl Hub {
    /// Guarda a situação e devolve só o que mudou, e quem sumiu quando `all` está completa.
    fn changed(&self, all: Vec<LiveStatus>, complete: bool) -> (Vec<LiveStatus>, Vec<String>) {
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        let mut gone = Vec::new();
        if complete {
            let ids: HashSet<&str> = all.iter().map(|s| s.id.as_str()).collect();
            gone.extend(seen.keys().filter(|id| !ids.contains(id.as_str())).cloned());
            seen.retain(|id, _| ids.contains(id.as_str()));
        }
        let changed = all
            .into_iter()
            .filter(|status| {
                let text = serde_json::to_string(status).unwrap_or_default();
                if seen.get(&status.id).is_some_and(|(old, _)| *old == text) {
                    return false;
                }
                seen.insert(status.id.clone(), (text, status.clone()));
                true
            })
            .collect();
        (changed, gone)
    }

    /// Lê o banco enquanto alguém ouve.
    pub async fn watch(&self, db: &Db, cancel: CancellationToken) {
        let mut tick = tokio::time::interval(EVERY);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut cursor: Option<Cursor> = None;
        let mut round = 0_u32;
        loop {
            tokio::select! {
                () = cancel.cancelled() => return,
                _ = tick.tick() => {}
            }
            if self.sender.receiver_count() == 0 {
                cursor = None;
                self.seen.lock().unwrap_or_else(PoisonError::into_inner).clear();
                continue;
            }
            round = round.wrapping_add(1);
            if let Err(e) = self.poll(db, &mut cursor, round.is_multiple_of(FULL_EVERY)).await {
                tracing::warn!(error = %e, "o canal ao vivo não conseguiu ler o estado");
            }
        }
    }

    async fn poll(&self, db: &Db, cursor: &mut Option<Cursor>, full: bool) -> Result<()> {
        let now = now_ms();
        let Some(at) = cursor else {
            // Quem abre a tela lê as listas pela API. O canal só leva o que vem depois.
            let opened = *self.opened.lock().unwrap_or_else(PoisonError::into_inner);
            let Some(Opened { at: since, last_event: last }) = opened else { return Ok(()) };
            let mut touched = connectors::touched(db, since - OVERLAP).await?;
            touched.retain(|(_, at)| *at < since);
            *cursor = Some(Cursor {
                since,
                first: last,
                last,
                sent: HashSet::new(),
                connectors: touched.into_iter().map(|(reference, at)| (reference.id, at)).collect(),
                // O zero faz a próxima volta conferir uma vez: o que mudou antes desta leitura não se perde.
                access: 0,
            });
            return Ok(());
        };
        // Antes do resto: quem perdeu o acesso não recebe o que mudou depois.
        let access = accounts::last_change(db).await?;
        if access != std::mem::replace(&mut at.access, access) {
            let _ = self.sender.send(Live::Access);
        }
        let rows = if full {
            pipelines::list(db).await?.iter().map(|r| pipelines::live(&r.pipeline)).collect()
        } else {
            pipelines::changed(db, at.since - OVERLAP).await?
        };
        let (changed, gone) = self.changed(rows, full);
        if !changed.is_empty() {
            let _ = self.sender.send(Live::Status(Arc::new(changed)));
        }
        if !gone.is_empty() {
            let _ = self.sender.send(Live::Gone(Arc::new(gone)));
        }
        // O Postgres dá o número antes de a transação terminar: um número menor pode aparecer depois de um maior.
        let floor = at.first.max(at.last - 200);
        for event in history::events_after(db, floor).await? {
            if at.sent.insert(event.id) {
                at.last = at.last.max(event.id);
                let _ = self.sender.send(Live::Event(Arc::new(event)));
            }
        }
        at.sent.retain(|id| *id > floor);
        for (reference, touched) in connectors::touched(db, at.since - OVERLAP).await? {
            if at.connectors.insert(reference.id.clone(), touched) != Some(touched) {
                let _ = self.sender.send(Live::Connector(Arc::new(reference)));
            }
        }
        at.since = now;
        Ok(())
    }
}

struct Cursor {
    since: i64,
    first: i64,
    last: i64,
    sent: HashSet<i64>,
    connectors: HashMap<String, i64>,
    /// A última mudança de acesso já avisada.
    access: i64,
}

/// O lugar de uma tela. Volta quando ela fecha.
struct Place {
    people: Arc<Mutex<HashMap<String, usize>>>,
    who: String,
    _shared: OwnedSemaphorePermit,
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut people = self.people.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(count) = people.get_mut(&self.who) {
            *count -= 1;
            if *count == 0 {
                people.remove(&self.who);
            }
        }
    }
}

/// Um navegador ouvindo.
struct Listener {
    app: Arc<App>,
    headers: HeaderMap,
    receiver: broadcast::Receiver<Live>,
    first: Option<Vec<LiveStatus>>,
    recheck: tokio::time::Interval,
    _place: Place,
}

fn message<T: serde::Serialize>(name: &str, value: &T) -> Option<Message> {
    Message::default().event(name).json_data(value).ok()
}

impl Listener {
    /// A sessão pode ter acabado, e a pessoa pode ter sido bloqueada. Uma falha do banco não fecha a tela.
    async fn still_in(&self) -> bool {
        let who = identify(&self.app, &self.headers, &Method::GET, AccessRole::Viewer).await;
        !who.is_err_and(|e| !e.status.is_server_error())
    }

    async fn next(&mut self) -> Option<Message> {
        if let Some(all) = self.first.take() {
            return message("status", &all);
        }
        loop {
            tokio::select! {
                () = self.app.stopping.cancelled() => return None,
                _ = self.recheck.tick() => {
                    if !self.still_in().await {
                        return None;
                    }
                }
                live = self.receiver.recv() => match live {
                    Ok(Live::Status(list)) => return message("status", &*list),
                    Ok(Live::Event(event)) => return message("event", &*event),
                    Ok(Live::Connector(reference)) => return message("connector", &*reference),
                    Ok(Live::Gone(ids)) => return message("gone", &*ids),
                    Ok(Live::Access) => {
                        if !self.still_in().await {
                            return None;
                        }
                    }
                    // O navegador ficou para trás. Ele abre o canal de novo e lê tudo o que está na tela outra vez: o que se
                    // perdeu pode ser um evento, um pipeline apagado ou o fim do acesso.
                    Err(_) => return None,
                },
            }
        }
    }
}

impl Hub {
    fn place(&self, who: &str) -> Result<Place, ApiError> {
        let shared = self.open.clone().try_acquire_owned().map_err(|_| {
            ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "Há telas demais abertas neste servidor.")
                .with_fix("Feche abas que você não usa ou suba outra réplica do servidor.")
        })?;
        let mut people = self.people.lock().unwrap_or_else(PoisonError::into_inner);
        let count = people.entry(who.to_owned()).or_default();
        if *count >= MAX_EACH {
            return Err(ApiError::new(StatusCode::TOO_MANY_REQUESTS, "Você tem telas demais abertas.")
                .with_fix("Feche abas que você não usa."));
        }
        *count += 1;
        Ok(Place { people: self.people.clone(), who: who.to_owned(), _shared: shared })
    }

    async fn listen(&self, db: &Db) -> Result<broadcast::Receiver<Live>> {
        let now = Opened { at: now_ms(), last_event: history::last_event(db).await? };
        let mut opened = self.opened.lock().unwrap_or_else(PoisonError::into_inner);
        // Outra tela que abriu antes pode ainda esperar a primeira leitura.
        if self.sender.receiver_count() == 0 || opened.is_none() {
            *opened = Some(now);
        }
        Ok(self.sender.subscribe())
    }

    fn snapshot(&self) -> Vec<LiveStatus> {
        self.seen.lock().unwrap_or_else(PoisonError::into_inner).values().map(|(_, s)| s.clone()).collect()
    }
}

fn alive(every: Duration) -> KeepAlive {
    KeepAlive::new().interval(every).event(Message::default().event("ping").data("vivo"))
}

pub(super) async fn stream(State(app): State<Shared>, caller: Caller, headers: HeaderMap) -> Reply {
    let place = app.hub.place(&caller.who.id)?;
    let receiver = app.hub.listen(&app.db).await?;
    let mut first = app.hub.snapshot();
    if first.is_empty() {
        first = pipelines::list(&app.db).await?.iter().map(|r| pipelines::live(&r.pipeline)).collect();
    }
    let every = Duration::from_secs(30);
    let recheck = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
    let listener = Listener { app, headers, receiver, first: Some(first), recheck, _place: place };
    let messages = futures::stream::unfold(listener, |mut listener| async {
        listener.next().await.map(|message| (Ok::<_, Infallible>(message), listener))
    });
    let mut response = Sse::new(messages).keep_alive(alive(PING)).into_response();
    // Um proxy que junta a resposta em blocos atrasaria cada aviso.
    response.headers_mut().insert("x-accel-buffering", axum::http::HeaderValue::from_static("no"));
    Ok(response)
}

#[cfg(test)]
mod tests {
    use futures::StreamExt;

    use super::*;

    #[tokio::test]
    async fn um_canal_calado_manda_um_evento_que_a_tela_enxerga() {
        let silent = Sse::new(futures::stream::pending::<Result<Message, Infallible>>())
            .keep_alive(alive(Duration::from_millis(5)));
        let mut body = silent.into_response().into_body().into_data_stream();
        let first = tokio::time::timeout(Duration::from_secs(10), body.next()).await.expect("o canal ficou calado");
        let first = first.expect("o canal fechou").expect("o canal falhou");
        assert_eq!(&first[..], b"event: ping\ndata: vivo\n\n");
    }
}
