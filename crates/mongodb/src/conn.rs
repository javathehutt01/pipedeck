//! Como chegar ao servidor, e que tipo de servidor é.

use std::time::Duration;

use mongodb::{
    Client, Database,
    bson::{Document, Timestamp, doc},
    options::{ClientOptions, Credential, ReadConcern, ReadPreference, SelectionCriteria, ServerAddress, WriteConcern},
};
use pipedeck_core::{Config, Error, Result, Secret, net};
use tokio::time::timeout;

use crate::problem::{QUICK, not_in_dns, within};

/// Prazo para achar um servidor, com DNS, TCP, TLS e senha.
const CONNECT: Duration = Duration::from_secs(15);

const LOOKUP: Duration = Duration::from_secs(5);

#[derive(Debug, Clone)]
pub struct Settings {
    /// Sem usuário e sem senha: o endereço aparece na tela.
    uri: String,
    pub database: String,
    user: Option<String>,
    password: Option<Secret>,
    auth_source: String,
}

/// O que há de errado no endereço, sem citar o que ele tem.
pub fn uri_problem(uri: &str) -> Option<&'static str> {
    let Some(rest) = uri.strip_prefix("mongodb://").or_else(|| uri.strip_prefix("mongodb+srv://")) else {
        return Some("O endereço precisa começar com mongodb:// ou mongodb+srv://.");
    };
    let hosts = rest.split(['/', '?']).next().unwrap_or_default();
    // Uma senha com barra faria o resto dela parecer um caminho.
    if rest.contains('@') {
        return Some("Tire o usuário e a senha do endereço. Eles têm campos próprios.");
    }
    if hosts.is_empty() { Some("O endereço não tem o nome do servidor.") } else { None }
}

impl Settings {
    pub fn new(config: &Config) -> Result<Self> {
        let uri = config.require("uri", "Endereço")?;
        if let Some(problem) = uri_problem(uri) {
            return Err(
                Error::invalid(problem).with_fix("Exemplo: mongodb://banco.empresa.interna:27017/?replicaSet=rs0")
            );
        }
        let database = config.require("database", "Banco")?;
        if database.len() > 63 || database.contains(['/', '\\', '.', ' ', '"', '$', '\0']) {
            return Err(Error::invalid("O nome do banco tem um caractere que o MongoDB não aceita.")
                .with_fix("Confira o nome com show dbs."));
        }
        Ok(Self {
            uri: uri.to_owned(),
            database: database.to_owned(),
            user: config.get("user").map(str::to_owned),
            password: config.secret("password").cloned(),
            auth_source: config.get_or("auth_source", "admin").to_owned(),
        })
    }

    pub async fn connect(&self) -> Result<Server> {
        const WHAT: &str = "entrar no banco";
        let mut options = within(CONNECT, "ler o endereço", ClientOptions::parse(&self.uri).into_future()).await?;
        check_hosts(&options.hosts).await?;
        options.app_name = Some("pipedeck".into());
        options.connect_timeout = Some(CONNECT);
        options.server_selection_timeout = Some(CONNECT);
        if let Some(user) = &self.user {
            // O endereço pode escolher o mecanismo, e ele continua valendo.
            let credential = options.credential.get_or_insert_with(Credential::default);
            credential.username = Some(user.clone());
            credential.password = self.password.as_ref().map(|p| p.expose().to_owned());
            credential.source = Some(self.auth_source.clone());
        }
        let client = Client::with_options(options).map_err(|e| crate::problem::explain(&e, WHAT))?;
        let db = client.database(&self.database);
        // O `ping` só responde depois da senha. O `hello` responde antes.
        within(CONNECT + Duration::from_secs(5), WHAT, db.run_command(doc! { "ping": 1 }).into_future()).await?;
        let hello = within(QUICK, WHAT, db.run_command(doc! { "hello": 1 }).into_future()).await?;
        Ok(Server { client, db, hello })
    }
}

/// Recusa a rede interna da máquina e da nuvem. O driver resolve cada nome de novo e também segue os membros que o
/// servidor anuncia, então isto barra o endereço digitado, e não um DNS que muda entre as duas consultas.
async fn check_hosts(hosts: &[ServerAddress]) -> Result<()> {
    let mut unknown = 0;
    for host in hosts {
        let ServerAddress::Tcp { host, port } = host else {
            return Err(Error::invalid("O endereço do MongoDB precisa ser de rede, e não um arquivo desta máquina.")
                .with_fix("Use a forma mongodb://host:27017."));
        };
        let look = tokio::net::lookup_host((host.as_str(), port.unwrap_or(27017)));
        // Um membro fora do ar pode não resolver. O driver usa os outros e diz quando não sobra nenhum.
        match timeout(LOOKUP, look).await {
            Ok(Ok(found)) => _ = net::allowed(host, found)?,
            Ok(Err(_)) => unknown += 1,
            Err(_) => {}
        }
    }
    if unknown == hosts.len() { Err(not_in_dns()) } else { Ok(()) }
}

/// Um servidor que respondeu.
#[derive(Clone)]
pub struct Server {
    pub client: Client,
    pub db: Database,
    hello: Document,
}

impl Server {
    /// Informa se o servidor tem transações e change streams.
    pub fn replicated(&self) -> bool {
        self.hello.contains_key("setName") || self.hello.get_str("msg") == Ok("isdbgrid")
    }

    /// O nome do replica set, ou que o endereço leva a um cluster com partições.
    pub fn place(&self) -> Option<String> {
        self.hello.get_str("setName").or_else(|_| self.hello.get_str("msg")).ok().map(str::to_owned)
    }

    pub fn writable(&self) -> bool {
        self.hello.get_bool("isWritablePrimary").unwrap_or(false)
    }

    pub async fn version(&self) -> Result<String> {
        const WHAT: &str = "ler a versão do servidor";
        let info = within(QUICK, WHAT, self.db.run_command(doc! { "buildInfo": 1 }).into_future()).await?;
        Ok(info.get_str("version").unwrap_or("de versão desconhecida").to_owned())
    }

    /// A hora do relógio do banco. Toda gravação confirmada até agora vem antes ou exatamente nela.
    pub async fn now(&self) -> Result<Timestamp> {
        const WHAT: &str = "ler a hora do banco";
        let mut session = within(QUICK, WHAT, self.client.start_session().into_future()).await?;
        let ping = self.db.run_command(doc! { "ping": 1 }).session(&mut session);
        within(QUICK, WHAT, ping.into_future()).await?;
        session.operation_time().ok_or_else(replica_needed)
    }

    /// O banco para gravar: sempre no principal, e só com `Ok` quando a maioria tem o dado em disco.
    pub fn durable(&self) -> Database {
        let options = mongodb::options::DatabaseOptions::builder()
            .read_concern(ReadConcern::majority())
            .write_concern(WriteConcern::majority())
            .selection_criteria(SelectionCriteria::ReadPreference(ReadPreference::Primary))
            .build();
        self.client.database_with_options(self.db.name(), options)
    }
}

pub fn replica_needed() -> Error {
    Error::invalid("O modo contínuo precisa de um replica set, e este servidor não faz parte de um.")
        .with_fix("Suba o servidor com --replSet e execute rs.initiate(). Um nó só basta. O batch não precisa disso.")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endereco_com_senha_ou_sem_servidor_e_recusado() {
        assert_eq!(uri_problem("mongodb://a:27017,b/?replicaSet=rs0"), None);
        assert_eq!(uri_problem("mongodb+srv://cluster.exemplo.net"), None);
        for wrong in
            ["mongo://a", "a:27017", "mongodb://", "mongodb:///x", "mongodb://ana:s3nh4@a", "mongodb://ana:s/3@a"]
        {
            let problem = uri_problem(wrong).expect(wrong);
            assert!(!problem.contains("s3nh4"));
        }
    }

    #[tokio::test]
    async fn rede_interna_da_maquina_e_socket_local_sao_recusados_sem_conectar() {
        for uri in
            ["mongodb://169.254.169.254", "mongodb://127.0.0.1:1,[::ffff:a9fe:a9fe]:80", "mongodb://%2Ftmp%2Fx.sock"]
        {
            let config = Config::from_values([("uri", uri), ("database", "loja")]);
            let error = Settings::new(&config).expect("configuração").connect().await.err().expect("recusa");
            assert_eq!(error.kind, pipedeck_core::ErrorKind::Invalid, "{uri}: {error}");
        }
    }

    #[test]
    fn senha_nao_aparece_na_configuracao() {
        let config = Config::from_values([("uri", "mongodb://db"), ("database", "loja"), ("user", "ana")])
            .with_secret("password", "s3nh4");
        assert!(!format!("{:?}", Settings::new(&config).expect("configuração")).contains("s3nh4"));
    }
}
