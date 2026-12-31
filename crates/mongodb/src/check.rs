//! O teste de conexão: cada requisito é um item, na ordem em que a pessoa resolveria, com o conserto.

use std::time::Duration;

use mongodb::bson::{Bson, Document, doc};
use pipedeck_core::{
    Error, ErrorKind, Result,
    driver::CheckScope,
    model::{Check, Role, SyncMode},
};
use tokio::time::timeout;

use crate::{
    collections::{self, Found},
    conn::{Server, Settings},
    follow,
    position::Start,
    problem::{QUICK, explain, slow, within},
};

const CONNECTION: &str = "Conexão";
const READ: &str = "Leitura das coleções";
const REPLICA: &str = "Replica set";
const STREAM: &str = "Change stream";
const OPLOG: &str = "Tempo que o oplog fica guardado";
const PRIMARY: &str = "Servidor principal";
const TRANSACTION: &str = "Transações";
const WRITE: &str = "Permissão de gravação";
const TARGETS: &str = "Coleções do destino";

/// Menos que isto não cobre um fim de semana parado.
const SAFE_HOURS: f64 = 72.0;

pub async fn run(settings: Result<Settings>, role: Role, scope: &CheckScope) -> Vec<Check> {
    let names: &[&str] = match (role, scope.mode) {
        (Role::Destination, _) => &[PRIMARY, TRANSACTION, WRITE, TARGETS],
        (Role::Source, Some(SyncMode::Batch)) => &[READ],
        (Role::Source, _) => &[READ, REPLICA, STREAM, OPLOG],
    };
    let opened = async {
        let settings = settings?;
        let server = settings.connect().await?;
        let version = server.version().await?;
        Ok::<_, Error>((server, version))
    };
    let (server, version) = match opened.await {
        Ok(opened) => opened,
        Err(e) => {
            let skipped = names.iter().map(|n| Check::skipped(*n));
            return std::iter::once(failed(CONNECTION, &e)).chain(skipped).collect();
        }
    };
    let ok = Check::ok(CONNECTION, format!("MongoDB {version}, no banco {}.", server.db.name()));
    let mut test = Test { server: &server, scope, checks: vec![ok] };
    let done = match role {
        Role::Source => test.source().await,
        Role::Destination => test.destination().await,
    };
    let mut checks = test.checks;
    if let Err(e) = done {
        // A resposta parou no meio: o item da vez falhou e os outros não rodaram.
        let rest: Vec<&str> = names.iter().copied().filter(|n| !checks.iter().any(|c| c.name == *n)).collect();
        checks.push(failed(rest.first().unwrap_or(&CONNECTION), &e));
        checks.extend(rest.iter().skip(1).map(|n| Check::skipped(*n)));
    }
    _ = timeout(Duration::from_secs(2), server.client.shutdown().into_future()).await;
    checks
}

fn failed(name: &str, e: &Error) -> Check {
    Check::failed(name, e.message.clone(), e.fix.clone().unwrap_or_else(|| "Tente de novo.".into()))
}

struct Test<'a> {
    server: &'a Server,
    scope: &'a CheckScope,
    checks: Vec<Check>,
}

impl Test<'_> {
    fn ok(&mut self, name: &str, message: impl Into<String>) {
        self.checks.push(Check::ok(name, message));
    }
    fn fail(&mut self, name: &str, message: impl Into<String>, fix: impl Into<String>) {
        self.checks.push(Check::failed(name, message, fix));
    }
    fn warn(&mut self, name: &str, message: impl Into<String>, fix: impl Into<String>) {
        self.checks.push(Check::warning(name, message, fix));
    }
    /// O que só o contínuo precisa. Sem um modo escolhido, a falta não impede o batch.
    fn lacks(&mut self, name: &str, message: &str, fix: &str) {
        if self.scope.mode == Some(SyncMode::Continuous) {
            self.fail(name, message, fix);
        } else {
            self.warn(name, format!("{message} Isso só impede o modo contínuo."), fix);
        }
    }

    async fn source(&mut self) -> Result<()> {
        let found = self.read().await?;
        if self.scope.mode == Some(SyncMode::Batch) {
            return Ok(());
        }
        if !self.server.replicated() {
            let e = crate::conn::replica_needed();
            self.lacks(REPLICA, &e.message, e.fix.as_deref().unwrap_or_default());
            self.checks.extend([STREAM, OPLOG].map(Check::skipped));
            return Ok(());
        }
        self.ok(REPLICA, "O servidor faz parte de um replica set.");
        self.stream(&found).await?;
        self.oplog().await
    }

    /// As coleções do pipeline, ou todas, quando ninguém escolheu ainda.
    async fn read(&mut self) -> Result<Vec<Found>> {
        let db = &self.server.db;
        if self.scope.objects.is_empty() {
            let found = collections::discover(db).await?;
            if let Some(first) = found.first() {
                readable(first).await?;
                self.ok(READ, format!("O usuário vê {} coleções.", found.len()));
            } else {
                self.warn(
                    READ,
                    format!("O banco {} não tem nenhuma coleção.", db.name()),
                    "Confira o nome do banco. O MongoDB aceita um nome que não existe.",
                );
            }
            return Ok(found);
        }
        let names: Vec<&str> = self.scope.objects.iter().map(|o| o.trim()).collect();
        let found = collections::search(db, &names).await?;
        if let Some(missing) = names.iter().find(|n| !found.iter().any(|f| f.name == **n)) {
            let e = collections::missing(db, missing);
            self.checks.push(failed(READ, &e));
            return Ok(found);
        }
        for collection in &found {
            readable(collection).await?;
        }
        self.ok(READ, format!("O usuário pode ler as {} coleções do pipeline.", found.len()));
        Ok(found)
    }

    async fn stream(&mut self, found: &[Found]) -> Result<()> {
        if self.scope.mode == Some(SyncMode::Continuous)
            && let Some(e) = found.iter().find_map(Found::continuous_problem)
        {
            self.checks.push(failed(STREAM, &e));
            return Ok(());
        }
        let names: Vec<&str> = found.iter().map(|f| f.name.as_str()).collect();
        // Abrir de verdade é a única conferência que vale para todo tipo de permissão.
        let now = self.server.now().await?;
        match follow::open(self.server, &names, Start::Time(now), QUICK).await {
            Ok(_) => self.ok(STREAM, "O usuário pode seguir as mudanças do banco."),
            Err(e) if e.kind == ErrorKind::Denied => {
                let fix = format!(
                    "Execute no banco da autenticação:\ndb.grantRolesToUser(\"usuario\", [{{role: \"read\", db: \"{}\"}}])",
                    self.server.db.name()
                );
                self.lacks(STREAM, "O usuário não pode seguir as mudanças do banco inteiro.", &fix);
            }
            Err(e) => return Err(e),
        }
        Ok(())
    }

    /// Quantas horas de mudanças o servidor guarda.
    async fn oplog(&mut self) -> Result<()> {
        let fix = "Aumente o oplog no servidor principal:\ndb.adminCommand({replSetResizeOplog: 1, size: 51200, minRetentionHours: 72})";
        let Some(hours) = self.window().await else {
            self.warn(
                OPLOG,
                "O usuário não pode ver o tamanho do oplog. Se o pipeline ficar parado por mais tempo do que ele guarda, a carga recomeça.",
                "Dê o papel clusterMonitor ao usuário para o Pipedeck conferir, ou confira com rs.printReplicationInfo().",
            );
            return Ok(());
        };
        match hours {
            None => self.ok(OPLOG, "O oplog ainda tem espaço livre, e nada saiu dele."),
            Some(hours) if hours >= SAFE_HOURS => self.ok(OPLOG, format!("O oplog guarda {hours:.0} horas.")),
            Some(hours) => self.warn(
                OPLOG,
                format!("O oplog guarda só {hours:.1} horas. Uma parada maior que isso pede uma carga nova."),
                fix,
            ),
        }
        Ok(())
    }

    /// `None`: sem permissão, ou o servidor não tem um oplog à vista. `Some(None)`: ele ainda não encheu.
    async fn window(&self) -> Option<Option<f64>> {
        let local = self.server.client.database("local");
        let log = local.collection::<Document>("oplog.rs");
        let read = async {
            let stats = local.run_command(doc! { "collStats": "oplog.rs" }).await?;
            let first = log.find_one(doc! {}).sort(doc! { "$natural": 1 }).projection(doc! { "ts": 1 }).await?;
            let last = log.find_one(doc! {}).sort(doc! { "$natural": -1 }).projection(doc! { "ts": 1 }).await?;
            Ok::<_, mongodb::error::Error>((stats, first, last))
        };
        let (stats, first, last) = timeout(QUICK, read).await.ok()?.ok()?;
        let number = |name| match stats.get(name) {
            Some(Bson::Int32(v)) => Some(f64::from(*v)),
            Some(Bson::Int64(v)) => Some(*v as f64),
            Some(Bson::Double(v)) => Some(*v),
            _ => None,
        };
        if number("size")? < number("maxSize")? * 0.9 {
            return Some(None);
        }
        let time = |doc: Option<Document>| Some(doc?.get_timestamp("ts").ok()?.time);
        Some(Some(f64::from(time(last)?.saturating_sub(time(first)?)) / 3_600.0))
    }

    async fn destination(&mut self) -> Result<()> {
        if self.server.writable() {
            self.ok(PRIMARY, "O endereço leva a um servidor que aceita gravações.");
        } else {
            self.fail(
                PRIMARY,
                "O endereço leva a um servidor que não aceita gravações.",
                "Use o endereço do replica set inteiro, com replicaSet=nome.",
            );
        }
        if self.server.replicated() {
            self.ok(TRANSACTION, "Os documentos e a posição entram na mesma transação.");
        } else {
            self.warn(
                TRANSACTION,
                "Sem replica set não há transação. Depois de uma queda, o Pipedeck grava os mesmos documentos de novo, e um \
                 objeto sem chave pode ter documentos repetidos.",
                "Suba o servidor com --replSet e execute rs.initiate(). Um nó só basta.",
            );
        }
        self.write().await?;
        self.targets().await
    }

    /// O que o usuário pode fazer no banco, pelo que o próprio servidor informa.
    async fn write(&mut self) -> Result<()> {
        const WHAT: &str = "ler as permissões do usuário";
        const NEEDED: [&str; 5] = ["find", "insert", "update", "remove", "createCollection"];
        let ask = doc! { "connectionStatus": 1, "showPrivileges": true };
        let status = within(QUICK, WHAT, self.server.db.run_command(ask).into_future()).await?;
        let info = status.get_document("authInfo").cloned().unwrap_or_default();
        if info.get_array("authenticatedUsers").is_ok_and(Vec::is_empty) {
            self.ok(WRITE, "O servidor não pede usuário, e qualquer um pode gravar.");
            return Ok(());
        }
        let name = self.server.db.name();
        let mut can: Vec<&str> = Vec::new();
        for privilege in
            info.get_array("authenticatedUserPrivileges").into_iter().flatten().filter_map(Bson::as_document)
        {
            let Ok(place) = privilege.get_document("resource") else { continue };
            let all = place.get_bool("anyResource") == Ok(true);
            // Um papel em uma coleção só não deixa criar as outras.
            let here = place.get_str("db").is_ok_and(|db| db.is_empty() || db == name)
                && place.get_str("collection") == Ok("");
            if all || here {
                can.extend(privilege.get_array("actions").into_iter().flatten().filter_map(Bson::as_str));
            }
        }
        let lacks: Vec<&str> = NEEDED.into_iter().filter(|action| !can.contains(action)).collect();
        if lacks.is_empty() {
            self.ok(WRITE, "O usuário pode criar coleções e gravar no banco.");
        } else {
            self.fail(
                WRITE,
                format!("O usuário não tem estas permissões no banco {name}: {}.", lacks.join(", ")),
                format!(
                    "Execute no banco da autenticação:\ndb.grantRolesToUser(\"usuario\", [{{role: \"readWrite\", db: \"{name}\"}}])"
                ),
            );
        }
        Ok(())
    }

    /// As coleções que já existem no destino e podem recusar documentos.
    async fn targets(&mut self) -> Result<()> {
        let names: Vec<&str> = self.scope.objects.iter().map(|o| o.trim()).collect();
        for name in &names {
            if let Err(e) = collections::check_name(name) {
                self.checks.push(failed(TARGETS, &e));
                return Ok(());
            }
        }
        for found in collections::search(&self.server.db, &names).await? {
            let name = &found.name;
            if let Some(e) = found.target_problem(true) {
                self.checks.push(failed(TARGETS, &e));
                return Ok(());
            }
            let what = format!("ler os índices de {name}");
            let read = async {
                let mut cursor = found.coll.list_indexes().await?;
                let mut unique = Vec::new();
                while cursor.advance().await? {
                    let index = cursor.current();
                    if index.get_bool("unique") == Ok(true) {
                        unique.push(index.get_str("name").unwrap_or_default().to_owned());
                    }
                }
                Ok::<_, mongodb::error::Error>(unique)
            };
            let unique = timeout(QUICK, read).await.map_err(|_| slow(QUICK, &what))?.map_err(|e| explain(&e, &what))?;
            if !unique.is_empty() {
                self.warn(
                    TARGETS,
                    format!(
                        "{name} tem índices únicos além do _id: {}. Um documento que repete o valor é recusado.",
                        unique.join(", ")
                    ),
                    "Tire os índices únicos se a origem não garante a mesma regra.",
                );
                return Ok(());
            }
        }
        self.ok(TARGETS, "Nada no destino impede a gravação.");
        Ok(())
    }
}

/// Lê um documento, para saber se o usuário pode.
async fn readable(found: &Found) -> Result<()> {
    let what = format!("ler {}", found.name);
    within(QUICK, &what, found.coll.find_one(doc! {}).into_future()).await.map(|_| ())
}
