//! O que quem instala escolhe. O programa lê da linha de comando e das variáveis `PIPEDECK_*`.

use std::{net::SocketAddr, path::PathBuf, time::Duration};

use pipedeck_core::Secret;

use crate::access::Network;

#[derive(Debug, Clone)]
pub struct Options {
    /// Vazio: um SQLite em `data_dir`.
    pub database_url: Option<Secret>,
    pub data_dir: PathBuf,
    pub listen: SocketAddr,
    /// Uma porta só para métricas e saúde. O worker sozinho só tem esta.
    pub metrics_listen: Option<SocketAddr>,
    pub master_key: Option<Secret>,
    /// O código que aceita outra chave mestra, quando a antiga se perdeu.
    pub accept_master_key: Option<String>,
    pub trusted_proxies: Vec<Network>,
    pub admin_login: Option<String>,
    pub admin_password: Option<Secret>,
    /// Pipelines ao mesmo tempo neste worker.
    pub worker_capacity: u32,
    pub worker_name: String,
    pub timings: Timings,
}

/// Os prazos do supervisor. Os testes usam valores curtos.
#[derive(Debug, Clone, Copy)]
pub struct Timings {
    pub lease: Duration,
    pub renew: Duration,
    /// De quanto em quanto tempo o worker procura trabalho e a réplica que comanda olha a agenda.
    pub poll: Duration,
    pub sample: Duration,
    /// A primeira espera depois de uma falha. Ela dobra até `backoff_max`.
    pub backoff: Duration,
    pub backoff_max: Duration,
    /// Quanto o encerramento espera pelos pipelines.
    pub drain: Duration,
}

impl Default for Timings {
    fn default() -> Self {
        Self {
            lease: Duration::from_secs(15),
            renew: Duration::from_secs(2),
            poll: Duration::from_secs(1),
            sample: Duration::from_secs(5),
            backoff: Duration::from_secs(1),
            backoff_max: Duration::from_secs(300),
            drain: Duration::from_secs(20),
        }
    }
}

/// O nome da máquina, ou do contêiner. É o nome padrão do worker.
pub fn machine_name() -> String {
    sysinfo::System::host_name().ok().filter(|n| !n.is_empty()).unwrap_or_else(|| "worker".into())
}

impl Options {
    /// Só esta máquina alcança o servidor. Um proxy conhecido ao lado dele traz pedidos de qualquer lugar.
    pub fn local(&self) -> bool {
        self.listen.ip().is_loopback() && self.trusted_proxies.is_empty()
    }

    pub fn database_url(&self) -> Secret {
        self.database_url
            .clone()
            .filter(|u| !u.is_empty())
            .unwrap_or_else(|| Secret::new(format!("sqlite:{}", self.data_dir.join("pipedeck.db").display())))
    }
}
