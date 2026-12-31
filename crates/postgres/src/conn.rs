//! Como chegar ao servidor: endereço, TLS, senha e o preparo de cada sessão.

use std::{
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use pipedeck_core::{Config, Error, Result, Secret};
use rustls::{
    ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature},
};
use rustls_pki_types::{CertificateDer, ServerName, UnixTime, pem::PemObject};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::TcpStream,
    time::timeout,
};
use tokio_postgres::{Client, NoTls};
use tokio_rustls::{TlsConnector, client::TlsStream};
use tokio_util::task::{AbortOnDropHandle, TaskTracker, task_tracker::TaskTrackerToken};

use crate::problem::{explain, slow, within};

/// Prazo para abrir a conexão, com DNS, TCP, TLS e senha.
pub const CONNECT: Duration = Duration::from_secs(15);
/// Prazo de uma consulta ao catálogo.
pub const QUICK: Duration = Duration::from_secs(60);

/// Quanto o fim de uma leitura espera pelos pedidos de cancelamento.
const GOODBYE: Duration = Duration::from_millis(1_500);
/// Uma sessão parada se despede neste tempo. Passar dele quer dizer que o servidor ainda trabalha.
const BUSY: Duration = Duration::from_millis(100);

/// Diferenças de texto e de requisito entre um Postgres comum e o do Cloud SQL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Flavor {
    Postgres,
    CloudSql,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsMode {
    Disable,
    /// Cifra quando o servidor aceita.
    Prefer,
    /// Sempre cifra. Não confere quem é o servidor.
    Require,
    /// Cifra e confere o certificado e o nome.
    VerifyFull,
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
    /// Aparece em `pg_stat_activity`.
    pub application: String,
    /// As conexões abertas com esta configuração, e os pedidos de cancelamento a caminho.
    open: TaskTracker,
}

impl Settings {
    pub fn new(flavor: Flavor, config: &Config) -> Result<Self> {
        let default_tls = if flavor == Flavor::CloudSql { "require" } else { "prefer" };
        let port = config.get_or("port", "5432");
        Ok(Self {
            flavor,
            host: config.require("host", "Endereço")?.to_owned(),
            port: port.parse().map_err(|_| {
                Error::invalid(format!("A porta {port} não é válida.")).with_fix("Use um número de 1 a 65535.")
            })?,
            database: config.require("database", "Banco")?.to_owned(),
            user: config.require("user", "Usuário")?.to_owned(),
            password: config.secret("password").cloned().unwrap_or_default(),
            tls: match config.get_or("sslmode", default_tls) {
                "disable" => TlsMode::Disable,
                "prefer" => TlsMode::Prefer,
                "require" => TlsMode::Require,
                "verify-full" => TlsMode::VerifyFull,
                _ => return Err(Error::invalid("O modo de TLS não é válido.").with_fix("Escolha um modo da lista.")),
            },
            ca: config.get("ca").map(str::to_owned),
            application: "pipedeck".into(),
            open: TaskTracker::new(),
        })
    }

    #[must_use]
    pub fn named(mut self, application: impl Into<String>) -> Self {
        self.application = application.into();
        self
    }

    pub fn password(&self) -> &str {
        self.password.expose()
    }

    /// Abre a conexão e negocia o TLS. A senha ainda não passou por ela.
    pub async fn dial(&self) -> Result<Stream> {
        let place = format!("{}:{}", self.host, self.port);
        let addresses: Vec<_> = tokio::net::lookup_host((self.host.as_str(), self.port))
            .await
            .map_err(|_| {
                Error::unavailable(format!("O endereço {} não foi encontrado.", self.host))
                    .with_fix("Confira o nome. Ele precisa resolver na rede onde o Pipedeck roda.")
            })?
            .collect();
        // O laço conecta no endereço conferido, sem resolver o nome de novo.
        let addresses = pipedeck_core::net::allowed(&self.host, addresses)?;
        let mut last = None;
        for address in addresses {
            match TcpStream::connect(address).await {
                Ok(stream) => return self.secure(stream).await,
                Err(e) => last = Some(e),
            }
        }
        Err(match last.map(|e| e.kind()) {
            Some(io::ErrorKind::ConnectionRefused) => Error::unavailable(format!("Nada responde em {place}."))
                .with_fix("Confira a porta e se o Postgres está no ar e aceita conexões de fora (listen_addresses)."),
            _ => Error::unavailable(format!("Não há rota até {place}."))
                .with_fix("Confira o firewall, a VPN e as regras de rede entre o Pipedeck e o banco."),
        })
    }

    async fn secure(&self, stream: TcpStream) -> Result<Stream> {
        stream.set_nodelay(true).map_err(|e| Error::unavailable(format!("falha ao preparar a conexão: {e}")))?;
        // Um servidor que some sem fechar a conexão só aparece com estes sinais.
        let alive =
            socket2::TcpKeepalive::new().with_time(Duration::from_secs(30)).with_interval(Duration::from_secs(10));
        socket2::SockRef::from(&stream)
            .set_tcp_keepalive(&alive)
            .map_err(|e| Error::unavailable(format!("falha ao preparar a conexão: {e}")))?;
        if self.tls == TlsMode::Disable {
            return Ok(Stream::Plain(stream));
        }
        let mut stream = stream;
        let mut ask = bytes::BytesMut::new();
        postgres_protocol::message::frontend::ssl_request(&mut ask);
        let cut = |_| {
            Error::unavailable("O servidor fechou a conexão antes do TLS.")
                .with_fix("Confira se o endereço e a porta são mesmo de um Postgres.")
        };
        stream.write_all(&ask).await.map_err(cut)?;
        // Um byte só: o que viesse a mais seria texto sem cifra que alguém no caminho injetou.
        match stream.read_u8().await.map_err(cut)? {
            b'S' => {}
            b'N' if self.tls == TlsMode::Prefer => return Ok(Stream::Plain(stream)),
            b'N' => {
                return Err(Error::invalid("O servidor não aceita TLS.")
                    .with_fix("Ligue o TLS no Postgres (ssl = on) ou mude o modo de TLS do conector."));
            }
            _ => {
                return Err(Error::invalid("O endereço respondeu, mas não é um Postgres.").with_fix("Confira a porta."));
            }
        }
        let name = ServerName::try_from(self.host.clone())
            .map_err(|_| Error::invalid("O endereço não serve para o TLS.").with_fix("Use um nome ou um IP."))?;
        let tls = TlsConnector::from(Arc::new(self.tls_config()?));
        Ok(Stream::Tls(Box::new(tls.connect(name, stream).await.map_err(|e| tls_problem(&e))?)))
    }

    fn tls_config(&self) -> Result<ClientConfig> {
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let builder = ClientConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(|e| Error::internal(format!("falha ao preparar o TLS: {e}")))?;
        if self.tls != TlsMode::VerifyFull {
            let verifier = Arc::new(AnyCertificate(provider));
            return Ok(builder.dangerous().with_custom_certificate_verifier(verifier).with_no_client_auth());
        }
        let mut roots = RootCertStore::empty();
        match &self.ca {
            Some(pem) => {
                let bad = || {
                    Error::invalid("O certificado da CA não é válido.")
                        .with_fix("Cole o arquivo PEM inteiro, com as linhas BEGIN CERTIFICATE e END CERTIFICATE.")
                };
                for cert in CertificateDer::pem_slice_iter(pem.as_bytes()) {
                    roots.add(cert.map_err(|_| bad())?).map_err(|_| bad())?;
                }
                if roots.is_empty() {
                    return Err(bad());
                }
            }
            None => roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned()),
        }
        Ok(builder.with_root_certificates(roots).with_no_client_auth())
    }

    pub fn opened(&self) -> TaskTrackerToken {
        self.open.token()
    }

    /// Pede ao servidor para parar um comando. Ele não olha a conexão enquanto trabalha: sem o pedido, uma consulta longa
    /// continuaria a gastar o banco da pessoa depois de ninguém mais esperar por ela.
    pub fn interrupt(&self, ask: impl Future<Output = ()> + Send + 'static) {
        // Sem um runtime, o processo está no fim.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            self.open.spawn_on(async { _ = timeout(CONNECT, ask).await }, &runtime);
        }
    }

    /// Espera as conexões fecharem e os pedidos de cancelamento saírem, por pouco tempo.
    pub async fn settled(&self) {
        self.open.close();
        _ = timeout(GOODBYE, self.open.wait()).await;
    }

    /// Uma sessão pronta para ler ou gravar.
    pub async fn connect(&self, side: Side) -> Result<Session> {
        let open = async {
            let stream = self.dial().await?;
            let mut config = tokio_postgres::Config::new();
            // O TLS já foi negociado em `dial`.
            config.ssl_mode(tokio_postgres::config::SslMode::Disable);
            config
                .user(&self.user)
                .password(self.password())
                .dbname(&self.database)
                .application_name(&self.application);
            let (client, connection) =
                config.connect_raw(stream, NoTls).await.map_err(|e| explain(&e, "entrar no banco"))?;
            let task = AbortOnDropHandle::new(tokio::spawn(async move {
                // O erro da conexão chega a quem espera por uma resposta. Aqui ele não tem a quem avisar.
                _ = connection.await;
            }));
            Ok::<_, Error>(Session { client, task: Some(task), side, settings: self.clone(), _open: self.opened() })
        };
        let session = timeout(CONNECT, open).await.unwrap_or_else(|_| {
            Err(Error::unavailable(format!("{}:{} não respondeu em {} s.", self.host, self.port, CONNECT.as_secs()))
                .with_fix("Confira o firewall, a VPN e as regras de rede entre o Pipedeck e o banco."))
        })?;
        within(QUICK, "preparar a sessão", session.client.batch_execute(&setup(side))).await?;
        Ok(session)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    /// Só vê nomes com esquema. Uma política de linha que esconderia registros vira erro.
    Source,
    Destination,
}

/// Fixa tudo o que muda a forma de um valor em texto.
pub const TEXT_FORMAT: &str = "SET datestyle = 'ISO, YMD'; SET intervalstyle = 'postgres'; SET timezone = 'UTC'; \
     SET extra_float_digits = 3; SET bytea_output = 'hex'; SET standard_conforming_strings = on;";

/// Uma sessão nossa fica parada de propósito quando segura um snapshot. As duas últimas só existem em versões novas.
pub const NO_IDLE_LIMIT: &str = "SELECT set_config(name, '0', false) FROM pg_catalog.pg_settings WHERE name IN \
     ('idle_in_transaction_session_timeout', 'idle_session_timeout', 'transaction_timeout');";

/// Até a versão 17, `enable_seqscan = off` infla o custo estimado, e o servidor compila código em cada comando: uma
/// gravação de 300 linhas passa de 4 para 200 ms.
const NO_JIT: &str = "SELECT set_config('jit', 'off', false) WHERE current_setting('jit', true) IS NOT NULL;";

fn setup(side: Side) -> String {
    let own = match side {
        Side::Source => {
            "SET row_security = off; SET search_path = ''; SET statement_timeout = 0; SET lock_timeout = '60s';"
        }
        // Uma confirmação só pode voltar depois de os dados chegarem ao disco.
        Side::Destination => {
            "SET statement_timeout = '15min'; SET lock_timeout = '30s'; \
             SELECT set_config('synchronous_commit', 'on', false) WHERE current_setting('synchronous_commit') = 'off';"
        }
    };
    format!("{TEXT_FORMAT} SET client_min_messages = warning; {own} {NO_JIT} {NO_IDLE_LIMIT}")
}

/// Uma sessão aberta. Ao sair de uso, ela fecha a conexão, e cancela na origem o que ainda estiver no meio.
pub struct Session {
    pub client: Client,
    task: Option<AbortOnDropHandle<()>>,
    side: Side,
    settings: Settings,
    // O último campo: quem espera por ele já vê o pedido de cancelamento.
    _open: TaskTrackerToken,
}

impl Session {
    /// Despede-se do servidor. Sem isto, ele anota uma queda no log dele.
    pub async fn close(mut self) {
        let task = self.task.take();
        drop(self);
        if let Some(task) = task {
            _ = timeout(Duration::from_secs(2), task).await;
        }
    }

    /// Uma consulta curta ao catálogo, com um valor só.
    pub async fn value<T: for<'a> tokio_postgres::types::FromSql<'a>>(
        &self,
        what: &str,
        sql: &str,
        params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> Result<T> {
        let row = within(QUICK, what, self.client.query_one(sql, params)).await?;
        row.try_get(0).map_err(|e| explain(&e, what))
    }

    pub async fn rows(
        &self,
        what: &str,
        sql: &str,
        params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> Result<Vec<tokio_postgres::Row>> {
        within(QUICK, what, self.client.query(sql, params)).await
    }

    pub async fn run(&self, what: &str, sql: &str) -> Result<()> {
        within(QUICK, what, self.client.batch_execute(sql)).await
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        let Some(mut end) = self.task.take() else { return };
        if self.side == Side::Source && !self.client.is_closed() {
            let (token, settings) = (self.client.cancel_token(), self.settings.clone());
            self.settings.interrupt(async move {
                if timeout(BUSY, &mut end).await.is_err()
                    && let Ok(stream) = settings.dial().await
                {
                    _ = token.cancel_query_raw(stream, NoTls).await;
                }
            });
        }
    }
}

/// A conexão, com ou sem TLS.
pub enum Stream {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl AsyncRead for Stream {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Self::Tls(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Stream {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Self::Tls(s) => Pin::new(s).poll_write(cx, buf),
        }
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::Tls(s) => Pin::new(s).poll_flush(cx),
        }
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::Tls(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

/// `prefer` e `require` cifram sem conferir quem é o servidor, como no `libpq`. A assinatura do aperto de mão é
/// conferida mesmo assim.
#[derive(Debug)]
struct AnyCertificate(Arc<CryptoProvider>);

impl ServerCertVerifier for AnyCertificate {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(message, cert, dss, &self.0.signature_verification_algorithms)
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(message, cert, dss, &self.0.signature_verification_algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

fn tls_problem(e: &io::Error) -> Error {
    use rustls::CertificateError as Bad;
    let inner = e.get_ref().and_then(|e| e.downcast_ref::<rustls::Error>());
    match inner {
        Some(rustls::Error::InvalidCertificate(bad)) => match bad {
            Bad::UnknownIssuer => Error::invalid("O certificado do servidor vem de uma CA desconhecida.")
                .with_fix("Cole o certificado da CA no conector, ou use o modo require, que não confere."),
            Bad::NotValidForName | Bad::NotValidForNameContext { .. } => {
                Error::invalid("O certificado do servidor é de outro endereço.")
                    .with_fix("Use o nome que está no certificado, ou o modo require, que não confere.")
            }
            Bad::Expired | Bad::ExpiredContext { .. } => {
                Error::invalid("O certificado do servidor venceu.").with_fix("Renove o certificado no servidor.")
            }
            other => Error::invalid(format!("O certificado do servidor não é aceito: {other}."))
                .with_fix("Confira o certificado do servidor e a CA."),
        },
        Some(other) => Error::invalid(format!("O TLS com o servidor falhou: {other}."))
            .with_fix("Confira a versão de TLS que o servidor aceita. O Pipedeck usa TLS 1.2 ou 1.3."),
        None => Error::unavailable("O servidor fechou a conexão durante o TLS.").with_fix("Tente de novo."),
    }
}

/// Espera por algo que não é uma consulta, com prazo.
pub async fn limited<T>(limit: Duration, what: &str, work: impl Future<Output = Result<T>>) -> Result<T> {
    timeout(limit, work).await.unwrap_or_else(|_| Err(slow(limit, what)))
}

#[cfg(test)]
mod tests {
    use pipedeck_core::ErrorKind;

    use super::*;

    #[tokio::test]
    async fn endereco_de_metadados_e_recusado_antes_de_conectar() {
        let dial = async |host: &str| {
            let config = Config::from_values([("host", host), ("port", "1"), ("database", "x"), ("user", "x")]);
            let settings = Settings::new(Flavor::Postgres, &config).expect("configuração");
            timeout(Duration::from_secs(5), settings.dial()).await.expect("na hora").err().expect("nada responde").kind
        };
        assert_eq!(dial("169.254.169.254").await, ErrorKind::Invalid);
        // A própria máquina vale, e a tentativa chega até a porta fechada.
        assert_eq!(dial("127.0.0.1").await, ErrorKind::Unavailable);
    }
}
