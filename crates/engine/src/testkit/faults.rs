use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use pipedeck_core::{Error, Result};

/// Um lugar onde uma falha pode acontecer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Point {
    /// A origem vai abrir.
    OpenSource,
    /// A origem vai enviar um passo.
    SourceUnit,
    OpenDestination,
    /// Uma lista de objetos, uma amostra ou uma leitura de chaves.
    Query,
    Recover,
    /// O destino ainda não gravou nada desta entrega.
    BeforeWrite,
    /// O destino já devolveu os recusados e ainda não confirmou a transação.
    BeforeCommit,
    /// A transação do destino está gravada, e a resposta ainda não saiu.
    AfterWrite,
    /// A limpeza ainda não apagou nada.
    Sweep,
    /// A limpeza terminou uma tabela, e a resposta ainda não saiu.
    AfterSweep,
    LoadCommit,
    TakeReplays,
    /// Os recusados ainda não foram guardados.
    BeforeStage,
    AfterStage,
    BeforeSaveCommit,
    /// A confirmação está gravada, e a resposta ainda não saiu.
    AfterSaveCommit,
    SaveMemory,
    /// O aviso da origem ainda não foi gravado.
    Notice,
}

impl Point {
    /// Os pontos por onde passa uma entrega, na ordem.
    pub const DELIVERY: [Self; 8] = [
        Self::SourceUnit,
        Self::BeforeStage,
        Self::AfterStage,
        Self::BeforeWrite,
        Self::BeforeCommit,
        Self::AfterWrite,
        Self::BeforeSaveCommit,
        Self::AfterSaveCommit,
    ];
}

#[derive(Debug, Clone)]
pub enum Fault {
    /// Devolve este erro.
    Error(Error),
    /// Entra em pânico, como um defeito do conector.
    Panic,
    /// Nunca responde.
    Hang,
}

#[derive(Default)]
struct Inner {
    hits: HashMap<Point, u64>,
    planned: Vec<(Point, u64, Fault)>,
    always: HashMap<Point, Fault>,
    slow: HashMap<Point, Duration>,
}

/// As falhas que um teste pediu. Clonar olha as mesmas falhas.
#[derive(Clone, Default)]
pub struct Faults(Arc<Mutex<Inner>>);

impl Faults {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Falha uma vez, na passagem de número `nth` a partir de agora. A próxima passagem é a 1.
    pub fn fail_once(&self, point: Point, nth: u64) {
        self.once(point, nth, Fault::Error(Error::unavailable("queda provocada pelo teste")));
    }

    pub fn once(&self, point: Point, nth: u64, fault: Fault) {
        let mut inner = self.lock();
        let at = inner.hits.get(&point).copied().unwrap_or(0) + nth;
        inner.planned.push((point, at, fault));
    }

    /// Falha em toda passagem, até [`Faults::clear`].
    pub fn always(&self, point: Point, fault: Fault) {
        self.lock().always.insert(point, fault);
    }

    /// Demora em toda passagem.
    pub fn slow(&self, point: Point, delay: Duration) {
        self.lock().slow.insert(point, delay);
    }

    pub fn clear(&self) {
        *self.lock() = Inner::default();
    }

    /// Quantas vezes o ponto já foi alcançado.
    pub fn hits(&self, point: Point) -> u64 {
        self.lock().hits.get(&point).copied().unwrap_or(0)
    }

    pub(super) async fn hit(&self, point: Point) -> Result<()> {
        let (delay, fault) = {
            let mut inner = self.lock();
            let count = inner.hits.entry(point).or_default();
            *count += 1;
            let count = *count;
            let planned = inner.planned.iter().position(|(p, at, _)| *p == point && *at == count);
            let fault = planned.map(|i| inner.planned.remove(i).2).or_else(|| inner.always.get(&point).cloned());
            (inner.slow.get(&point).copied(), fault)
        };
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
        match fault {
            None => Ok(()),
            Some(Fault::Error(e)) => Err(e),
            Some(Fault::Panic) => std::panic::panic_any("pânico provocado pelo teste"),
            Some(Fault::Hang) => std::future::pending().await,
        }
    }
}
