//! O programa: lê as opções, registra os conectores e sobe o que o comando pede.

use std::{io::IsTerminal, net::SocketAddr, path::PathBuf, process::ExitCode, str::FromStr};

use anyhow::Context;
use clap::{Args, Parser, Subcommand};
use pipedeck_core::Secret;
use pipedeck_server::{
    Drivers, Mode, Options,
    access::Network,
    observe::{self, LogOptions},
    options::machine_name,
};
use tokio_util::sync::CancellationToken;

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Os conectores deste programa, na ordem em que a tela mostra. Para ligar um novo, acrescente uma linha.
fn drivers() -> Drivers {
    Drivers::default()
        .with(pipedeck_postgres::Postgres)
        .with(pipedeck_postgres::CloudSqlPostgres)
        .with(pipedeck_mysql::MySql)
        .with(pipedeck_mysql::CloudSqlMySql)
        .with(pipedeck_mongodb::MongoDb)
        .with(pipedeck_kafka::Kafka)
        .with(pipedeck_object::S3)
        .with(pipedeck_object::Gcs)
        .with(pipedeck_object::AzureBlob)
        .with(pipedeck_bigquery::BigQuery)
}

const VARIABLES: &str = "\
Segredos só entram por variável, porque a linha de comando aparece na lista de processos:
  PIPEDECK_DATABASE_URL    postgres://usuario:senha@servidor/banco; sem ela, um SQLite na pasta de dados
  PIPEDECK_MASTER_KEY      32 bytes em base64; sem ela, um arquivo na pasta de dados
  PIPEDECK_ACCEPT_MASTER_KEY  aceita outra chave mestra, com o código que o erro de partida mostra
  PIPEDECK_ADMIN_LOGIN     cria a primeira conta sem passar pela tela
  PIPEDECK_ADMIN_PASSWORD  a senha dessa conta

Também valem RUST_LOG (padrão: info) e as variáveis OTEL_EXPORTER_OTLP_*.
Uma variável vazia conta como ausente.";

#[derive(Parser)]
#[command(name = "pipedeck", version, about = "Leva dados de uma entrada para uma saída.", after_help = VARIABLES)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
    #[command(flatten)]
    flags: Flags,
}

#[derive(Clone, Copy, Subcommand)]
enum Command {
    /// API, tela e agenda, sem executar pipelines. Aceita várias réplicas.
    Server,
    /// Só executa pipelines. Precisa do Postgres e da chave mestra do servidor.
    Worker,
    /// Pergunta ao processo desta máquina se ele está bem. O código de saída é a resposta.
    Healthcheck,
}

/// Um valor que pode vir vazio. O Compose manda uma variável vazia quando ninguém a definiu.
#[derive(Debug, Clone)]
struct Maybe<T>(Option<T>);

impl<T: FromStr> FromStr for Maybe<T> {
    type Err = T::Err;
    fn from_str(text: &str) -> Result<Self, T::Err> {
        let text = text.trim();
        if text.is_empty() { Ok(Self(None)) } else { text.parse().map(|v| Self(Some(v))) }
    }
}

#[derive(Args)]
struct Flags {
    /// Endereço da API e da tela. Padrão: 127.0.0.1:8090.
    #[arg(long, global = true, env = "PIPEDECK_LISTEN", default_value = "", hide_default_value = true)]
    listen: Maybe<SocketAddr>,
    /// Endereço de /metrics, /healthz e /readyz. O worker só abre este.
    #[arg(long, global = true, env = "PIPEDECK_METRICS_LISTEN", default_value = "", hide_default_value = true)]
    metrics_listen: Maybe<SocketAddr>,
    /// Pasta do SQLite e da chave mestra. Padrão: pipedeck-data.
    #[arg(long, global = true, env = "PIPEDECK_DATA_DIR", default_value = "", hide_default_value = true)]
    data_dir: Maybe<PathBuf>,
    /// Pipelines ao mesmo tempo neste processo. Padrão: 8.
    #[arg(long, global = true, env = "PIPEDECK_WORKER_CAPACITY", default_value = "", hide_default_value = true)]
    worker_capacity: Maybe<u32>,
    /// O nome deste worker na tela. Padrão: o nome da máquina.
    #[arg(long, global = true, env = "PIPEDECK_WORKER_NAME", default_value = "", hide_default_value = true)]
    worker_name: Maybe<String>,
    /// Redes dos proxies que podem dizer o endereço de quem chama, como 10.0.0.0/8,192.168.1.5.
    #[arg(long, global = true, env = "PIPEDECK_TRUSTED_PROXIES", default_value = "", hide_default_value = true)]
    trusted_proxies: String,
    /// text ou json. Padrão: texto em um terminal e JSON fora dele.
    #[arg(long, global = true, env = "PIPEDECK_LOG_FORMAT", default_value = "", hide_default_value = true)]
    log_format: Maybe<LogFormat>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LogFormat {
    Text,
    Json,
}

impl FromStr for LogFormat {
    type Err = String;
    fn from_str(text: &str) -> Result<Self, String> {
        match text {
            "text" => Ok(Self::Text),
            "json" => Ok(Self::Json),
            _ => Err("use text ou json".into()),
        }
    }
}

fn variable(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

impl Flags {
    fn listen(&self) -> SocketAddr {
        self.listen.0.unwrap_or(SocketAddr::from(([127, 0, 0, 1], 8090)))
    }

    fn options(self) -> anyhow::Result<Options> {
        let networks = self.trusted_proxies.split(',').map(str::trim).filter(|n| !n.is_empty());
        let trusted_proxies = networks
            .map(|n| {
                n.parse::<Network>().map_err(|_| anyhow::anyhow!("PIPEDECK_TRUSTED_PROXIES tem uma rede inválida: {n}"))
            })
            .collect::<Result<_, _>>()?;
        Ok(Options {
            listen: self.listen(),
            database_url: variable("PIPEDECK_DATABASE_URL").map(Secret::new),
            data_dir: self.data_dir.0.unwrap_or_else(|| "pipedeck-data".into()),
            metrics_listen: self.metrics_listen.0,
            master_key: variable("PIPEDECK_MASTER_KEY").map(Secret::new),
            accept_master_key: variable("PIPEDECK_ACCEPT_MASTER_KEY"),
            trusted_proxies,
            admin_login: variable("PIPEDECK_ADMIN_LOGIN"),
            admin_password: variable("PIPEDECK_ADMIN_PASSWORD").map(Secret::new),
            worker_capacity: self.worker_capacity.0.unwrap_or(8),
            worker_name: self.worker_name.0.unwrap_or_else(machine_name),
            timings: Default::default(),
        })
    }
}

/// Dispara no primeiro Ctrl+C ou SIGTERM. O segundo encerra na hora.
fn shutdown() -> anyhow::Result<CancellationToken> {
    use tokio::signal::unix::{SignalKind, signal};
    let (mut interrupt, mut terminate) = (signal(SignalKind::interrupt())?, signal(SignalKind::terminate())?);
    let token = CancellationToken::new();
    let stop = token.clone();
    tokio::spawn(async move {
        for again in [false, true] {
            tokio::select! {
                _ = interrupt.recv() => {}
                _ = terminate.recv() => {}
            }
            if again {
                tracing::warn!("segundo pedido para parar; o processo saiu sem esperar");
                std::process::exit(130);
            }
            stop.cancel();
        }
    });
    Ok(token)
}

async fn execute(cli: Cli) -> anyhow::Result<()> {
    let mode = match cli.command {
        Some(Command::Healthcheck) => {
            observe::probe(cli.flags.listen(), cli.flags.metrics_listen.0).await?;
            return Ok(());
        }
        None => Mode::All,
        Some(Command::Server) => Mode::Server,
        Some(Command::Worker) => Mode::Worker,
    };
    let json = cli.flags.log_format.0.map_or(!std::io::stderr().is_terminal(), |f| f == LogFormat::Json);
    let service = if mode == Mode::Worker { "pipedeck-worker" } else { "pipedeck" };
    let log = LogOptions { filter: variable("RUST_LOG"), json, service: service.into() };
    let tracing = observe::init(&log)?;
    // Sem um provedor escolhido, a primeira conexão TLS de um conector falharia.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let result =
        pipedeck_server::run(cli.flags.options()?, drivers(), mode, shutdown().context("sinais do sistema")?).await;
    // O envio dos últimos rastros bloqueia a thread.
    let _ = tokio::task::spawn_blocking(move || drop(tracing)).await;
    result.map_err(Into::into)
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build();
    let result = runtime.map_err(Into::into).and_then(|runtime| {
        let result = runtime.block_on(execute(cli));
        // Uma tarefa presa em uma chamada do sistema não pode segurar a saída.
        runtime.shutdown_timeout(std::time::Duration::from_secs(2));
        result
    });
    let Err(error) = result else { return ExitCode::SUCCESS };
    eprintln!("pipedeck: {error:#}");
    if let Some(fix) = error.downcast_ref::<pipedeck_core::Error>().and_then(|e| e.fix.as_deref()) {
        eprintln!("{fix}");
    }
    ExitCode::FAILURE
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use clap::CommandFactory;

    use super::*;

    #[test]
    fn a_linha_de_comando_e_valida_e_um_valor_vazio_conta_como_ausente() {
        Cli::command().debug_assert();
        let cli = Cli::try_parse_from(["pipedeck", "worker", "--listen", "", "--worker-capacity", " "]).unwrap();
        let options = cli.flags.options().unwrap();
        assert_eq!(options.listen.to_string(), "127.0.0.1:8090");
        assert_eq!(options.worker_capacity, 8);
        assert!(!options.worker_name.is_empty());
        assert!(Cli::try_parse_from(["pipedeck", "--listen", "nada"]).is_err());
    }

    /// O servidor falso da tela lê este arquivo. Uma cópia à mão ficaria para trás, e os testes da tela provariam um
    /// formulário que não existe.
    #[test]
    fn a_tela_de_exemplo_usa_o_catalogo_deste_programa() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../web/mock/catalog.json");
        let catalog = pipedeck_core::catalog::Catalog {
            drivers: drivers().specs(),
            steps: pipedeck_engine::steps(),
            templates: pipedeck_engine::templates(),
            functions: pipedeck_engine::functions(),
        };
        let text = serde_json::to_string_pretty(&catalog).unwrap() + "\n";
        if std::env::var_os("UPDATE_TYPES").is_some() {
            std::fs::write(path, &text).unwrap();
        }
        let current = std::fs::read_to_string(path).unwrap_or_default();
        assert!(current == text, "o catálogo mudou. Rode make types");
    }
}
