//! A origem: a carga completa do batch, e a cópia seguida do change stream no contínuo.
//!
//! O ponto do change stream é gravado antes da cópia. Uma mudança feita durante a cópia chega duas vezes, uma na cópia e
//! outra no change stream, e a segunda corrige a primeira pela chave.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use mongodb::bson::Timestamp;
use pipedeck_core::{
    Error, Position, Result,
    change::ChangeBatch,
    driver::{Notice, NoticeSink, Reading, Source, SourceContext, SourceEnd, SourceLag, SourcePlan, SourceUnit},
    model::SyncMode,
};
use tokio::time::timeout;

use crate::{
    collections::{self, Found},
    conn::{Server, Settings, replica_needed},
    copy::{Copy, Work},
    follow,
    learn::{SAMPLE, check_keys, learn, whole_document},
    position::{Copied, Log, Reached},
};

/// Quanto esperar para o Pipedeck gravar que a carga começou.
const FIRST_COMMIT: Duration = Duration::from_secs(60);

/// A opção do pipeline que decide o que fazer com o que já existe.
pub const INITIAL: &str = "initial_copy";
pub const READERS: &str = "readers";
pub const DEFAULT_READERS: usize = 4;

/// Um objeto do pipeline, com o que a leitura precisa saber dele.
#[derive(Clone)]
pub struct Stream {
    pub name: Arc<str>,
    pub found: Arc<Found>,
    /// A chave que o pipeline usa no destino, com os nomes de depois das etapas.
    pub keys: Vec<String>,
}

/// Leva um aviso até a pessoa.
#[derive(Clone, Default)]
pub struct Herald {
    sink: Option<Arc<dyn NoticeSink>>,
    load: i64,
}

impl Herald {
    /// Um objeto sem chave pode ter documentos a mais no destino. Uma vez por carga.
    pub async fn repeats(&self, name: &str) -> Result<()> {
        let message = format!(
            "O destino pode ter documentos repetidos de {name}: parte da coleção foi lida duas vezes, e sem uma chave o \
             documento relido entra de novo."
        );
        tracing::warn!("{message}");
        let Some(sink) = &self.sink else { return Ok(()) };
        let fix = "Escolha no pipeline os campos que identificam o documento e refaça a carga.".into();
        sink.notice(Notice { id: format!("repeat:{}:{name}", self.load), message, fix }).await
    }
}

pub struct MongoSource {
    settings: Settings,
    plan: SourcePlan,
    herald: Herald,
}

impl MongoSource {
    pub fn new(settings: Settings, plan: SourcePlan) -> Self {
        let herald = Herald { sink: None, load: plan.load };
        Self { settings, plan, herald }
    }

    /// As coleções do pipeline. `reached`: até onde uma leitura anterior chegou nelas.
    async fn streams(&self, server: &Server, reached: Option<&Reached>) -> Result<Vec<Stream>> {
        let names: Vec<&str> = self.plan.streams.iter().map(|s| s.source.trim()).collect();
        let found = collections::search(&server.db, &names).await?;
        let mut streams: Vec<Stream> = Vec::with_capacity(names.len());
        for spec in &self.plan.streams {
            let name = spec.source.trim();
            if streams.iter().any(|s| s.found.name == name) {
                continue;
            }
            let found = found.iter().find(|f| f.name == name).ok_or_else(|| {
                // Uma coleção que já foi lida e sumiu não é um nome errado.
                let known = reached.is_some_and(|r| r.collections.contains_key(spec.source.as_str()));
                if known { replaced(name) } else { collections::missing(&server.db, name) }
            })?;
            if self.plan.mode == SyncMode::Continuous
                && let Some(problem) = found.continuous_problem()
            {
                return Err(problem);
            }
            streams.push(Stream {
                name: spec.source.as_str().into(),
                found: Arc::new(found.clone()),
                keys: spec.keys.clone(),
            });
        }
        Ok(streams)
    }

    fn document(&self) -> bool {
        whole_document(&self.plan.options)
    }

    async fn batch(&self, context: &mut SourceContext, server: &Server) -> Result<SourceEnd> {
        let from = context.from.as_ref().map(Reached::read).transpose()?;
        let streams = self.streams(server, from.as_ref()).await?;
        let mut reached = from.unwrap_or_default();
        known(&mut reached, &streams, server.place())?;
        for stream in streams.iter().filter(|s| s.keys.is_empty() && !s.found.seekable()) {
            // Uma visão não tem de onde continuar: o que já saiu dela sai de novo.
            if reached.collections.get(&*stream.name).is_some_and(|c| !c.done && c.learned.is_some()) {
                self.herald.repeats(&stream.name).await?;
            }
        }
        self.copy(context, server, &streams, &mut reached, None).await
    }

    async fn continuous(&self, context: &mut SourceContext, server: &Server) -> Result<SourceEnd> {
        if !server.replicated() {
            return Err(replica_needed());
        }
        let from = context.from.as_ref().map(Reached::read).transpose()?;
        let streams = self.streams(server, from.as_ref()).await?;
        let mut reached;
        if let Some(from) = from {
            reached = from;
            known(&mut reached, &streams, server.place())?;
            still_there(server, &reached).await?;
        } else {
            // A hora vem antes de qualquer leitura: o que mudar daqui em diante aparece no change stream.
            let now = server.now().await?;
            reached = Reached { log: Some(Log::Time { t: now.time, i: now.increment }), ..Reached::default() };
            known(&mut reached, &streams, server.place())?;
            if self.plan.options.get(INITIAL) == Some("skip") {
                for stream in &streams {
                    let learned = learn(&stream.found, self.document(), SAMPLE, &[]).await?;
                    if let Some(copied) = reached.collections.get_mut(&*stream.name) {
                        (copied.done, copied.learned) = (true, learned);
                    }
                }
            }
            tracing::info!(log = ?reached.log, "guardou o ponto do change stream antes da cópia");
            // Só depois desta confirmação um documento pode sair. Uma queda antes dela recomeça em outro ponto, e uma
            // exclusão entre os dois pontos não chegaria a um destino que já tivesse o documento.
            let first = unit(&reached, Vec::new(), Reading::Copy)?;
            let start = first.position.clone();
            if !emit(context, first).await? || !confirmed(context, &start).await? {
                return Ok(SourceEnd::Cancelled);
            }
        }
        // A cópia precisa ver tudo o que veio antes do ponto. O que veio depois, o change stream traz.
        let since = reached.log.as_ref().and_then(Log::time);
        if self.copy(context, server, &streams, &mut reached, since).await? == SourceEnd::Cancelled {
            return Ok(SourceEnd::Cancelled);
        }
        for stream in &streams {
            if let Some(learned) = reached.collections.get(&*stream.name).and_then(|c| c.learned.as_ref()) {
                check_keys(&stream.name, &stream.keys, learned)?;
            }
        }
        follow::run(server, streams, reached, context, self.plan.tuning, self.document(), &self.herald).await
    }

    fn readers(&self) -> usize {
        self.plan.options.get(READERS).and_then(|v| v.parse().ok()).unwrap_or(DEFAULT_READERS).clamp(1, 16)
    }

    /// Copia as coleções que ainda faltam.
    async fn copy(
        &self,
        context: &mut SourceContext,
        server: &Server,
        streams: &[Stream],
        reached: &mut Reached,
        since: Option<Timestamp>,
    ) -> Result<SourceEnd> {
        let work = streams.iter().filter_map(|stream| {
            let copied = reached.collections.get(&*stream.name).filter(|c| !c.done)?;
            Some(Work {
                stream: stream.name.clone(),
                found: stream.found.clone(),
                keys: stream.keys.clone(),
                learned: copied.learned.clone(),
                after: copied.after.clone(),
            })
        });
        let mut copy =
            Copy::new(server.clone(), work.collect(), self.document(), since, self.readers(), self.plan.tuning);
        let cut =
            || Error::unavailable("Uma leitura da cópia parou no meio.").with_fix("O Pipedeck tenta de novo sozinho.");
        while let Some(mut stretch) = copy.next().await? {
            let stream = streams.iter().find(|s| s.name == stretch.stream);
            if let (Some(learned), Some(stream), SyncMode::Continuous) = (&stretch.learned, stream, self.plan.mode) {
                check_keys(&stream.name, &stream.keys, learned)?;
            }
            if let Some(copied) = reached.collections.get_mut(&*stretch.stream) {
                copied.learned = stretch.learned.take();
            }
            while let Some(piece) = stretch.pieces.recv().await.ok_or_else(cut)?? {
                if let Some(after) = piece.after
                    && let Some(copied) = reached.collections.get_mut(&*stretch.stream)
                {
                    copied.after = Some(after);
                }
                let mut unit = unit(reached, vec![piece.decoded.batch], Reading::Copy)?;
                unit.rejects = piece.decoded.rejects;
                unit.bytes = piece.bytes;
                if !emit(context, unit).await? {
                    return Ok(SourceEnd::Cancelled);
                }
            }
            if stretch.last {
                if let Some(stream) = stream {
                    unswapped(server, stream).await?;
                }
                let keyless = stream.is_some_and(|s| s.keys.is_empty());
                let until = if keyless && since.is_some() { Some(server.now().await?) } else { None };
                if let Some(copied) = reached.collections.get_mut(&*stretch.stream) {
                    (copied.done, copied.after) = (true, None);
                    copied.until = until.map(|t| (t.time, t.increment));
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

#[async_trait]
impl Source for MongoSource {
    fn notices(&mut self, sink: Arc<dyn NoticeSink>) {
        self.herald.sink = Some(sink);
    }

    async fn run(self: Box<Self>, mut context: SourceContext) -> Result<SourceEnd> {
        let cancel = context.cancel.clone();
        let work = async {
            let server = self.settings.connect().await?;
            let end = match self.plan.mode {
                SyncMode::Batch => self.batch(&mut context, &server).await,
                SyncMode::Continuous => self.continuous(&mut context, &server).await,
            };
            // Fecha as conexões e os cursores. Um servidor que não responde não segura a parada.
            _ = timeout(Duration::from_secs(2), server.client.shutdown()).await;
            end
        };
        tokio::select! {
            done = work => done,
            // Nada daqui precisa de despedida: a posição já saiu com cada passo.
            () = cancel.cancelled() => Ok(SourceEnd::Cancelled),
        }
    }
}

/// Tira da posição o que saiu do pipeline, acrescenta o que entrou e confere se o lugar e cada coleção são os mesmos.
fn known(reached: &mut Reached, streams: &[Stream], place: Option<String>) -> Result<()> {
    if reached.collections.is_empty() {
        reached.place = place;
    } else if reached.place != place {
        return Err(Error::position_lost("O endereço agora leva a outro servidor do MongoDB, com outro histórico.")
            .with_fix("Volte ao endereço anterior ou refaça a carga."));
    }
    let mut old = std::mem::take(&mut reached.collections);
    for stream in streams {
        let uuid = &stream.found.uuid;
        let copied = old.remove(&*stream.name).unwrap_or_else(|| Copied { uuid: uuid.clone(), ..Copied::default() });
        if copied.uuid != *uuid {
            return Err(replaced(&stream.name));
        }
        reached.collections.insert(stream.name.to_string(), Copied { uuid: uuid.clone(), ..copied });
    }
    Ok(())
}

/// Confere, no fim da cópia, se a coleção ainda é a do começo. Ler uma que sumiu não dá erro: ela só parece vazia, e a
/// carga terminaria com uma parte dos documentos.
async fn unswapped(server: &Server, stream: &Stream) -> Result<()> {
    let name = &stream.found.name;
    let now = collections::search(&server.db, &[name]).await?.pop();
    if now.is_some_and(|now| now.uuid == stream.found.uuid) {
        return Ok(());
    }
    Err(Error::position_lost(format!("A coleção {name} foi apagada ou trocada durante a cópia.")).with_fix(
        "Refaça a carga. Se um processo recria a coleção sempre, como um $out, rode a carga em outro horário.",
    ))
}

pub fn replaced(name: &str) -> Error {
    Error::position_lost(format!("A coleção {name} foi apagada, trocada ou mudou de nome depois da última leitura."))
        .with_fix("Se o endereço do conector mudou, confira se ele leva ao mesmo banco. Se não, refaça a carga. Se um processo recria a coleção sempre, como um $out, use o modo batch.")
}

/// Um servidor restaurado de um backup fica atrás do que o Pipedeck já leu. Ele esperaria em silêncio até alcançar.
async fn still_there(server: &Server, reached: &Reached) -> Result<()> {
    let log = reached.log.as_ref().ok_or_else(|| {
        Error::position_lost("A posição gravada é de uma carga em batch.").with_fix("Refaça a carga.")
    })?;
    let now = server.now().await?;
    if log.time().is_some_and(|t| (t.time, t.increment) > (now.time, now.increment)) {
        return Err(Error::position_lost("O servidor voltou para um ponto antes do que o Pipedeck já leu.")
            .with_fix("Isso acontece depois de restaurar um backup. Refaça a carga."));
    }
    tracing::info!(?log, "retoma a leitura do change stream");
    Ok(())
}

pub fn unit(reached: &Reached, batches: Vec<ChangeBatch>, reading: Reading) -> Result<SourceUnit> {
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
pub async fn emit(context: &mut SourceContext, unit: SourceUnit) -> Result<bool> {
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
