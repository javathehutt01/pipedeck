//! Como chegar ao servidor: endereço, TLS, senha e o preparo de cada sessão.

use std::{
    net::IpAddr,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use mysql_async::{
    Conn, DriverError, OptsBuilder, Params, Row, SslOpts,
    prelude::{FromRow, FromValue, Queryable},
};
use pipedeck_core::{Config, Error, Result, Secret, net};
use rustls::RootCertStore;
use rustls_pki_types::{CertificateDer, pem::PemObject};
use tokio::time::{sleep, timeout};
use tokio_util::task::TaskTracker;
use uuid::Uuid;

use crate::problem::{bad_ca, explain, within};

/// Prazo para abrir a conexão, com DNS, TCP, TLS e senha.
pub const CONNECT: Duration = Duration::from_secs(15);
/// Prazo de uma consulta ao catálogo.
pub const QUICK: Duration = Duration::from_secs(60);
/// Quanto o fim de uma leitura espera pelo encerramento do que ficou no meio.
const GOODBYE: Duration = Duration::from_millis(1_500);
/// Uma conexão parada sai sozinha neste tempo.
const LEAVE: Duration = Duration::from_millis(50);
/// O maior pacote que o protocolo aceita.
const PACKET: usize = 1 << 30;

/// Diferenças de texto e de requisito entre um MySQL comum e o do Cloud SQL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Flavor {
    MySql,
    CloudSql,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsMode {
    Disabled,
    /// Cifra quando o servidor aceita.
    Preferred,
    /// Sempre cifra. Não confere quem é o servidor.
    Required,
    /// Cifra e confere o certificado e o nome.
    VerifyIdentity,
}

#[derive(Debug, Clone)]
pub struct Settings {
    pub flavor: Flavor,
    pub host: String,
    pub port: u16,
    pub database: String,
    pub user: String,
    password: Secret,
    pub tls: TlsMode,
    ca: Option<String>,
    left: Left,
}

/// As conexões que ninguém espera mais. O servidor não olha a rede enquanto trabalha: sem um pedido, uma consulta longa,
/// ou que espera uma trava, continuaria a gastar o banco da pessoa.
#[derive(Debug, Clone, Default)]
struct Left {
    marks: Arc<Mutex<Vec<String>>>,
    tasks: TaskTracker,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Source,
    Destination,
}

impl Settings {
    pub fn new(flavor: Flavor, config: &Config) -> Result<Self> {
        let default_tls = if flavor == Flavor::CloudSql { "required" } else { "preferred" };
        let port = config.get_or("port", "3306");
        let settings = Self {
            flavor,
            host: config.require("host", "Endereço")?.to_owned(),
            port: port.parse().ok().filter(|p| *p > 0).ok_or_else(|| {
                Error::invalid(format!("A porta {port} não é válida.")).with_fix("Use um número de 1 a 65535.")
            })?,
            database: config.require("database", "Banco")?.to_owned(),
            user: config.require("user", "Usuário")?.to_owned(),
            password: config.secret("password").cloned().unwrap_or_default(),
            tls: match config.get_or("tls", default_tls) {
                "disabled" => TlsMode::Disabled,
                "preferred" => TlsMode::Preferred,
                "required" => TlsMode::Required,
                "verify_identity" => TlsMode::VerifyIdentity,
                _ => return Err(Error::invalid("O modo de TLS não é válido.").with_fix("Escolha um modo da lista.")),
            },
            ca: config.get("ca").map(str::to_owned),
            left: Left::default(),
        };
        settings.check_ca()?;
        Ok(settings)
    }

    /// O cliente só diria que o TLS falhou. Aqui a pessoa sabe que o problema é o texto colado.
    fn check_ca(&self) -> Result<()> {
        let Some(pem) = self.ca.as_ref().filter(|_| self.tls == TlsMode::VerifyIdentity) else { return Ok(()) };
        let mut roots = RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(pem.as_bytes()) {
            roots.add(cert.map_err(|_| bad_ca())?).map_err(|_| bad_ca())?;
        }
        if roots.is_empty() { Err(bad_ca()) } else { Ok(()) }
    }

    fn tls_options(&self) -> Option<SslOpts> {
        match self.tls {
            TlsMode::Disabled => None,
            TlsMode::Preferred | TlsMode::Required => {
                Some(SslOpts::default().with_danger_accept_invalid_certs(true).with_danger_skip_domain_validation(true))
            }
            TlsMode::VerifyIdentity => Some(match &self.ca {
                Some(pem) => SslOpts::default()
                    .with_disable_built_in_roots(true)
                    .with_root_certs(vec![pem.clone().into_bytes().into()]),
                None => SslOpts::default(),
            }),
        }
    }

    /// `ips`: os endereços já conferidos. O nome continua servindo para o certificado.
    fn options(&self, ips: &[IpAddr], tls: Option<SslOpts>) -> OptsBuilder {
        OptsBuilder::default()
            .ip_or_hostname(&self.host)
            .tcp_port(self.port)
            // Resolver o nome de novo poderia levar a outro lugar.
            .resolved_ips(Some(ips.to_vec()))
            .user(Some(&self.user))
            .pass(Some(self.password.expose()))
            .db_name(Some(&self.database))
            // Um socket local mudaria de servidor em silêncio quando o endereço é um túnel.
            .prefer_socket(false)
            // Um servidor que some sem fechar a conexão só aparece com estes sinais.
            .tcp_keepalive(Some(Duration::from_secs(30)))
            .tcp_nodelay(true)
            // Sem este valor, uma linha maior que o limite da sessão faria o cliente desistir da leitura.
            .max_allowed_packet(Some(PACKET))
            .stmt_cache_size(64)
            .ssl_opts(tls)
    }

    async fn open(&self) -> Result<Conn> {
        // O cliente usa o provedor do processo. Quem chegou antes já escolheu, e qualquer um serve.
        _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let place = format!("{}:{}", self.host, self.port);
        let open = async {
            // O cliente junta todas as falhas de rede em uma. Separar aqui diz à pessoa onde procurar.
            let addresses = tokio::net::lookup_host((self.host.as_str(), self.port)).await.map_err(|_| {
                Error::unavailable(format!("O endereço {} não foi encontrado.", self.host))
                    .with_fix("Confira o nome. Ele precisa resolver na rede onde o Pipedeck roda.")
            })?;
            let ips: Vec<IpAddr> = net::allowed(&self.host, addresses)?.iter().map(|a| a.ip()).collect();
            if ips.is_empty() {
                return Err(Error::unavailable(format!("O endereço {} não tem nenhum IP.", self.host))
                    .with_fix("Confira o nome no DNS."));
            }
            match Conn::new(self.options(&ips, self.tls_options())).await {
                Err(mysql_async::Error::Driver(DriverError::NoClientSslFlagFromServer))
                    if self.tls == TlsMode::Preferred =>
                {
                    Conn::new(self.options(&ips, None)).await
                }
                done => done,
            }
            .map_err(|e| match &e {
                mysql_async::Error::Io(mysql_async::IoError::Io(io)) => match io.kind() {
                    std::io::ErrorKind::ConnectionRefused => Error::unavailable(format!("Nada responde em {place}."))
                        .with_fix("Confira a porta e se o MySQL está no ar e aceita conexões de fora (bind_address)."),
                    std::io::ErrorKind::HostUnreachable | std::io::ErrorKind::NetworkUnreachable => {
                        Error::unavailable(format!("Não há rota até {place}."))
                            .with_fix("Confira o firewall, a VPN e as regras de rede entre o Pipedeck e o banco.")
                    }
                    _ => explain(&e, "entrar no banco"),
                },
                _ => explain(&e, "entrar no banco"),
            })
        };
        timeout(CONNECT, open).await.unwrap_or_else(|_| {
            Err(Error::unavailable(format!("{place} não respondeu em {} s.", CONNECT.as_secs()))
                .with_fix("Confira o firewall, a VPN e as regras de rede entre o Pipedeck e o banco."))
        })
    }

    /// Uma sessão pronta para ler ou gravar.
    pub async fn connect(&self, side: Side) -> Result<Session> {
        let conn = self.open().await?;
        let version = conn.server_version();
        let mark = Mark { name: None, settings: self.clone() };
        let mut session = Session { conn, version, user: self.user.clone(), mark };
        session.prepare(side).await?;
        Ok(session)
    }

    /// Espera o servidor encerrar o que ficou no meio, por pouco tempo.
    pub async fn settled(&self) {
        self.left.tasks.close();
        _ = timeout(GOODBYE, self.left.tasks.wait()).await;
    }

    /// Encerra as conexões da lista que ainda trabalham. Uma conexão nova serve para todas.
    async fn end_left(self) {
        sleep(LEAVE).await;
        let marks = std::mem::take(&mut *self.left.marks.lock().unwrap_or_else(PoisonError::into_inner));
        if marks.is_empty() {
            return;
        }
        let Ok(mut conn) = self.open().await else { return };
        for mark in marks {
            // A trava diz o número da conexão neste servidor. O número que o cliente viu pode ser o de um proxy, ou o de
            // outra réplica no mesmo endereço, e encerraria a conexão de outra pessoa.
            let id = conn.exec_first::<Option<u64>, _, _>("SELECT IS_USED_LOCK(?)", (mark,)).await;
            if let Ok(Some(Some(id))) = id {
                _ = conn.query_drop(format!("KILL {id}")).await;
            }
        }
        _ = conn.disconnect().await;
    }
}

/// Uma sessão aberta. Ao sair de uso, ela fecha a conexão e encerra no servidor o que ainda estiver no meio.
pub struct Session {
    pub conn: Conn,
    pub version: (u16, u16, u16),
    pub user: String,
    // Depois de `conn`: a conexão fecha primeiro.
    mark: Mark,
}

/// A trava com nome único que diz qual é esta conexão no servidor.
struct Mark {
    name: Option<String>,
    settings: Settings,
}

impl Drop for Mark {
    fn drop(&mut self) {
        // Sem um runtime, o processo está no fim.
        let (Some(name), Ok(runtime)) = (self.name.take(), tokio::runtime::Handle::try_current()) else { return };
        let left = &self.settings.left;
        left.marks.lock().unwrap_or_else(PoisonError::into_inner).push(name);
        let end = self.settings.clone().end_left();
        left.tasks.spawn_on(async { _ = timeout(CONNECT, end).await }, &runtime);
    }
}

impl Session {
    /// Fixa tudo o que muda a forma ou a conferência de um valor.
    async fn prepare(&mut self, side: Side) -> Result<()> {
        const WHAT: &str = "preparar a sessão";
        // Os prazos longos existem porque um destino lento deixa a leitura parada por muito tempo. O resto desfaz um padrão
        // do servidor que mudaria um comando nosso: `sql_select_limit` corta uma leitura no meio sem nenhum erro, e sem
        // `autocommit` uma consulta ao catálogo seguraria a tabela.
        let common = "SET NAMES utf8mb4, time_zone = '+00:00', net_write_timeout = 86400, net_read_timeout = 3600, \
                      wait_timeout = 604800, autocommit = 1, completion_type = 0, sql_select_limit = 18446744073709551615, \
                      sql_big_selects = 1, sql_safe_updates = 0";
        self.run(WHAT, common).await?;
        let mark = format!("pipedeck:{}", Uuid::new_v4().simple());
        // Quem não deixa criar a trava só perde o encerramento.
        if let Ok(Some(1)) = self.value::<i64>(WHAT, "SELECT GET_LOCK(?, 0)", (mark.as_str(),)).await {
            self.mark.name = Some(mark);
        }
        // O servidor pode ser antigo e não conhecer esta variável. Sem ela, também não há limite para tirar.
        _ = self.run(WHAT, "SET SESSION max_execution_time = 0").await;
        // O servidor guarda o tamanho das tabelas por um dia. A divisão em faixas precisa do tamanho de agora.
        _ = self.run(WHAT, "SET SESSION information_schema_stats_expiry = 0").await;
        match side {
            Side::Source => {
                self.run(WHAT, "SET SESSION sql_mode = ''").await?;
                self.run(WHAT, "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ").await
            }
            // Sem o modo estrito, o MySQL corta um texto longo e troca uma data inválida por zeros, só com um aviso.
            Side::Destination => {
                self.run(
                    WHAT,
                    "SET SESSION sql_mode = 'STRICT_ALL_TABLES,NO_ZERO_DATE,NO_ZERO_IN_DATE,ERROR_FOR_DIVISION_BY_ZERO,\
                     NO_ENGINE_SUBSTITUTION,NO_AUTO_VALUE_ON_ZERO', innodb_lock_wait_timeout = 30, lock_wait_timeout = 60, \
                     unique_checks = 1",
                )
                .await
            }
        }
    }

    pub async fn run(&mut self, what: &str, sql: &str) -> Result<()> {
        within(QUICK, what, self.conn.query_drop(sql)).await
    }

    pub async fn rows<T: FromRow + Send + 'static>(
        &mut self,
        what: &str,
        sql: &str,
        params: impl Into<Params> + Send,
    ) -> Result<Vec<T>> {
        let rows: Vec<Row> = within(QUICK, what, self.conn.exec(sql, params.into())).await?;
        rows.into_iter().map(|r| T::from_row_opt(r).map_err(|_| odd(what))).collect()
    }

    /// O primeiro valor da primeira linha. `None` quando não há linha ou o valor é nulo.
    pub async fn value<T: FromValue>(
        &mut self,
        what: &str,
        sql: &str,
        params: impl Into<Params> + Send,
    ) -> Result<Option<T>> {
        let row: Option<Row> = within(QUICK, what, self.conn.exec_first(sql, params.into())).await?;
        match row.and_then(|mut r| r.take_opt::<Option<T>, _>(0)) {
            None => Ok(None),
            Some(value) => value.map_err(|_| odd(what)),
        }
    }

    /// Um comando que o servidor não aceita preparar, como um `SHOW`.
    pub async fn plain<T: FromRow + Send + 'static>(&mut self, what: &str, sql: &str) -> Result<Vec<T>> {
        let rows: Vec<Row> = within(QUICK, what, self.conn.query(sql)).await?;
        rows.into_iter().map(|r| T::from_row_opt(r).map_err(|_| odd(what))).collect()
    }

    /// Despede-se do servidor. Sem isto, ele anota uma queda no log dele. Só serve quando nenhum comando ficou no meio.
    pub async fn close(self) {
        _ = timeout(Duration::from_secs(2), self.into_conn().disconnect()).await;
    }

    /// Só a conexão, para quem cuida dela de outro jeito.
    pub fn into_conn(mut self) -> Conn {
        self.mark.name = None;
        self.conn
    }
}

pub fn odd(what: &str) -> Error {
    Error::internal(format!("o MySQL respondeu com outra forma ao {what}"))
}

#[cfg(test)]
mod tests {
    use pipedeck_core::ErrorKind;

    use super::*;

    #[tokio::test]
    async fn servidor_de_metadados_da_nuvem_e_recusado_sem_conectar() {
        for host in ["169.254.169.254", "::ffff:169.254.169.254"] {
            let config = Config::from_values([("host", host), ("database", "loja"), ("user", "ana")]);
            let settings = Settings::new(Flavor::MySql, &config).expect("configuração");
            let error = settings.connect(Side::Source).await.err().expect("recusa");
            assert_eq!(error.kind, ErrorKind::Invalid, "{error}");
        }
    }
}
