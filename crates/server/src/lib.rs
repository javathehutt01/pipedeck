//! O servidor do Pipedeck: estado, acesso, API, agenda, supervisor e observabilidade.
//!
//! [`run`](run()) sobe o que o modo pede e só volta quando tudo parou.

pub mod access;
pub mod api;
mod checks;
pub mod db;
mod door;
pub mod drivers;
pub mod lease;
pub mod observe;
pub mod options;
pub mod run;
pub mod schedule;
pub mod store;
pub mod vault;

use std::{net::SocketAddr, sync::Arc, time::Duration};

use pipedeck_core::{Error, Result, Secret};
use tokio::{net::TcpListener, sync::Semaphore, task::JoinSet};
use tokio_util::sync::CancellationToken;

use crate::{access::Limiter, access::Passwords, api::Hub, db::Db, run::Engine, vault::Vault};
pub use crate::{drivers::Drivers, options::Options};

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// O que as partes do servidor dividem.
pub struct App {
    pub options: Options,
    pub db: Db,
    pub vault: Vault,
    pub drivers: Drivers,
    pub engine: Engine,
    /// A chave do método `hmac` da etapa de máscara.
    pub mask_key: Secret,
    pub passwords: Passwords,
    pub limiter: Limiter,
    pub hub: Hub,
    /// Conversas com sistemas das pessoas ao mesmo tempo: teste, lista de objetos, prévia e conferência.
    pub slow: Arc<Semaphore>,
    pub health: observe::Health,
    /// O processo está parando.
    pub stopping: CancellationToken,
}

impl App {
    pub async fn open(options: Options, drivers: Drivers, engine: Engine) -> Result<Arc<Self>> {
        let vault = Vault::open(options.master_key.as_ref(), &options.data_dir)?;
        let connections = (options.worker_capacity + 8).clamp(8, 64);
        let db = Db::open(options.database_url().expose(), connections).await?;
        vault::claim(&db, &vault, options.accept_master_key.as_deref()).await?;
        Ok(Arc::new(Self {
            mask_key: vault.derive("mask/v1"),
            passwords: Passwords::new()?,
            limiter: Limiter::default(),
            hub: Hub::default(),
            slow: Arc::new(Semaphore::new(8)),
            health: observe::Health::default(),
            stopping: CancellationToken::new(),
            options,
            db,
            vault,
            drivers,
            engine,
        }))
    }
}

/// O que este processo faz.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// API, agenda e pipelines no mesmo processo.
    All,
    Server,
    Worker,
}

/// Sobe o processo e volta quando `shutdown` dispara e tudo terminou, ou quando algo essencial falha.
pub async fn run(options: Options, drivers: Drivers, mode: Mode, shutdown: CancellationToken) -> Result<()> {
    if mode == Mode::Worker && options.database_url.is_none() {
        return Err(Error::invalid("Um worker sozinho precisa do banco de estado do servidor.")
            .with_fix("Defina PIPEDECK_DATABASE_URL com o Postgres que o servidor usa."));
    }
    if mode == Mode::Worker && options.master_key.is_none() {
        tracing::warn!(
            "sem PIPEDECK_MASTER_KEY, o worker usa a chave de PIPEDECK_DATA_DIR; ela precisa ser a do servidor"
        );
    }
    let app = App::open(options, drivers, run::engine()).await?;
    let result = serve(&app, mode, shutdown).await;
    app.db.close().await;
    result
}

async fn listen(address: SocketAddr, name: &str) -> Result<TcpListener> {
    TcpListener::bind(address).await.map_err(|e| {
        Error::invalid(format!("Não foi possível abrir {address}: {e}."))
            .with_fix(format!("Pare o programa que usa esta porta ou mude {name}."))
    })
}

/// O mesmo que [`run`](run()), com o estado já aberto. Os testes usam este.
pub async fn serve(app: &Arc<App>, mode: Mode, shutdown: CancellationToken) -> Result<()> {
    // As portas abrem antes de tudo: uma porta ocupada não pode derrubar um pipeline que acabou de começar.
    let main = if mode == Mode::Worker { None } else { Some(listen(app.options.listen, "PIPEDECK_LISTEN").await?) };
    let side = match app.options.metrics_listen {
        Some(address) => Some(listen(address, "PIPEDECK_METRICS_LISTEN").await?),
        None => None,
    };
    let mut tasks: JoinSet<Result<()>> = JoinSet::new();
    // As partes param em ordem: a porta fecha, os pipelines entregam, e só então as tarefas de apoio acabam.
    let support = CancellationToken::new();
    if mode != Mode::Worker {
        first_account(app).await?;
        app.health.serves_state.store(true, std::sync::atomic::Ordering::Relaxed);
        let (watcher, token) = (app.clone(), support.clone());
        tasks.spawn(async move {
            watcher.hub.watch(&watcher.db, token).await;
            Ok(())
        });
        let (leader, token) = (app.clone(), support.clone());
        tasks.spawn(async move { run::leader::run(leader, token).await });
    }
    let (upkeep, token) = (app.clone(), support.clone());
    tasks.spawn(async move {
        observe::upkeep(&upkeep, token).await;
        Ok(())
    });
    let mut servers: JoinSet<Result<()>> = JoinSet::new();
    if let Some(listener) = main {
        tracing::info!(address = %app.options.listen, version = VERSION, "servidor pronto");
        servers.spawn(http(listener, api::router(app), app.stopping.clone()));
    }
    if let Some(listener) = side {
        servers.spawn(http(listener, observe::router(app), support.clone()));
    }
    if mode != Mode::Server {
        run::worker::check_capacity(app.options.worker_capacity)?;
    }
    let mut worker = (mode != Mode::Server).then(|| run::worker::Worker::start(app)).transpose()?;

    let failed = tokio::select! {
        () = shutdown.cancelled() => None,
        Some(done) = tasks.join_next() => Some(done),
        Some(done) = servers.join_next() => Some(done),
        Some(e) = async { Some(worker.as_mut()?.broke().await) } => Some(Ok(Err(e))),
    };
    tracing::info!("o processo está parando");
    app.stopping.cancel();
    if let Some(worker) = worker {
        worker.stop().await;
    }
    support.cancel();
    let rest = async {
        while servers.join_next().await.is_some() {}
        while tasks.join_next().await.is_some() {}
    };
    if tokio::time::timeout(Duration::from_secs(10), rest).await.is_err() {
        tracing::warn!("uma tarefa não terminou a tempo e foi interrompida");
    }
    match failed {
        None => Ok(()),
        Some(Ok(Ok(()))) => Err(Error::internal("Uma parte do servidor parou sozinha.")),
        Some(Ok(Err(e))) => Err(e),
        Some(Err(_)) => Err(Error::internal("Uma parte do servidor parou por um defeito.")),
    }
}

async fn http(listener: TcpListener, router: axum::Router, stop: CancellationToken) -> Result<()> {
    let service = router.into_make_service_with_connect_info::<SocketAddr>();
    axum::serve(door::door(listener), service)
        .with_graceful_shutdown(stop.cancelled_owned())
        .await
        .map_err(|e| Error::internal(format!("O servidor HTTP parou: {e}.")))
}

/// Prepara a primeira conta: das variáveis, ou pelo código que só quem lê o log conhece.
async fn first_account(app: &Arc<App>) -> Result<()> {
    if store::accounts::count(&mut *app.db.read().acquire().await.map_err(db::db_error)?).await? > 0 {
        return Ok(());
    }
    if let (Some(login), Some(password)) = (&app.options.admin_login, &app.options.admin_password) {
        return api::create_admin(app, login, password.expose()).await;
    }
    if !app.options.local() {
        tracing::warn!(
            code = %app.vault.setup_code(),
            "crie a primeira conta na tela, com este código. Ele vale até a conta existir"
        );
    }
    Ok(())
}
