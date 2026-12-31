//! O banco de estado: SQLite em um arquivo, para um processo, ou Postgres, para vários.
//!
//! A mesma consulta roda nos dois. Por isso só há texto, inteiro de 64 bits, real e bytes, os parâmetros são `$1` e a
//! hora é um inteiro em milissegundos. As duas diferenças que sobram ficam aqui: o relógio do banco e as travas.

use std::{
    path::{Path, PathBuf},
    str::FromStr,
    sync::{Arc, Once},
    time::Duration,
};

use chrono::{DateTime, TimeZone, Utc};
use pipedeck_core::{Error, Result};
use sqlx::{
    Any, AssertSqlSafe, Executor, Row,
    any::{AnyConnectOptions, AnyPoolOptions, AnyRow},
};

pub type Pool = sqlx::Pool<Any>;
/// Uma transação de escrita. Quem a perde sem `commit` desfaz tudo.
pub type Tx = sqlx::Transaction<'static, Any>;

/// As migrações, em ordem. Uma migração publicada nunca muda; a correção é outra migração.
const MIGRATIONS: &[(i64, &str)] = &[
    (1, include_str!("../migrations/0001_initial.sql")),
    (2, include_str!("../migrations/0002_load_settings.sql")),
    (3, include_str!("../migrations/0003_indexes.sql")),
    (4, include_str!("../migrations/0004_token_owner.sql")),
    (5, include_str!("../migrations/0005_load_can_confirm.sql")),
    (6, include_str!("../migrations/0006_event_notice.sql")),
];

/// O que precisa de uma trava entre réplicas, porque lê antes de escrever.
#[derive(Debug, Clone, Copy)]
pub enum Lock {
    Migrations = 1,
    Accounts = 2,
    Resources = 3,
    Samples = 4,
}

#[derive(Clone)]
pub struct Db {
    read: Pool,
    write: Pool,
    postgres: bool,
    /// Segura o arquivo enquanto o processo vive: o SQLite serve a um processo só.
    _lock: Option<Arc<std::fs::File>>,
    url: Arc<str>,
}

impl Db {
    /// Abre o banco e aplica as migrações que faltam.
    pub async fn open(url: &str, connections: u32) -> Result<Self> {
        let db = Self::connect(url, connections, true).await?;
        db.migrate().await?;
        Ok(db)
    }

    /// Outra ligação com o mesmo banco, com conexões próprias. A renovação das posses usa uma destas, para não esperar
    /// na fila das outras consultas.
    pub async fn sibling(&self) -> Result<Self> {
        let mut db = Self::connect(&self.url, 1, false).await?;
        db._lock.clone_from(&self._lock);
        Ok(db)
    }

    async fn connect(url: &str, connections: u32, exclusive: bool) -> Result<Self> {
        static DRIVERS: Once = Once::new();
        DRIVERS.call_once(sqlx::any::install_default_drivers);
        let postgres = url.starts_with("postgres://") || url.starts_with("postgresql://");
        let mut lock = None;
        let target = if postgres {
            url.to_owned()
        } else {
            let path = sqlite_path(url)?;
            if exclusive {
                lock = Some(Arc::new(prepare_file(&path)?));
            }
            sqlite_url(&path)?
        };
        let options = AnyConnectOptions::from_str(&target)
            .map_err(|_| Error::invalid("O endereço do banco de estado não é válido.").with_fix(URL_HELP))?;
        let pool = |max: u32| {
            AnyPoolOptions::new()
                .max_connections(max)
                .acquire_timeout(Duration::from_secs(10))
                .idle_timeout(Duration::from_secs(300))
                .after_connect(move |connection, _| {
                    Box::pin(async move {
                        let setup = if postgres { POSTGRES_SETUP } else { SQLITE_SETUP };
                        connection.execute(sqlx::raw_sql(setup)).await.map(|_| ())
                    })
                })
        };
        let (read, write) = if postgres {
            let pool = pool(connections.max(1)).connect_with(options).await.map_err(db_error)?;
            (pool.clone(), pool)
        } else {
            // Um escritor só: as escritas esperam na fila do processo, e não na trava do arquivo.
            let write = pool(1).connect_with(options.clone()).await.map_err(db_error)?;
            (pool(connections.clamp(1, 8)).connect_with(options).await.map_err(db_error)?, write)
        };
        Ok(Self { read, write, postgres, _lock: lock, url: url.into() })
    }

    pub fn is_postgres(&self) -> bool {
        self.postgres
    }

    pub fn read(&self) -> &Pool {
        &self.read
    }

    /// Para uma escrita de um comando só.
    pub fn write(&self) -> &Pool {
        &self.write
    }

    pub async fn begin(&self) -> Result<Tx> {
        // `IMMEDIATE` pega a vez de escrever já no começo. Sem isso, uma transação que lê antes de escrever pode
        // falhar no meio porque outra conexão escreveu.
        let tx = if self.postgres { self.write.begin().await } else { self.write.begin_with("BEGIN IMMEDIATE").await };
        tx.map_err(db_error)
    }

    /// Uma transação de leitura em que todas as consultas veem o mesmo instante. Fora dela, no Postgres, cada consulta vê
    /// o que se gravou até ela começar.
    pub async fn snapshot(&self) -> Result<Tx> {
        let tx = if self.postgres {
            self.read.begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY").await
        } else {
            self.read.begin().await
        };
        tx.map_err(db_error)
    }

    /// Espera a vez entre as réplicas, até o fim da transação. No SQLite, a transação de escrita já é única.
    pub async fn serialize(&self, tx: &mut Tx, lock: Lock) -> Result<()> {
        if self.postgres {
            sqlx::query("SELECT CAST(pg_advisory_xact_lock($1) AS TEXT)")
                .bind(0x7069_7065_0000 + lock as i64)
                .execute(&mut **tx)
                .await
                .map_err(db_error)?;
        }
        Ok(())
    }

    /// Troca `{now}` pela hora do banco. Prazos de posse usam um relógio só, mesmo com várias máquinas.
    pub fn sql(&self, text: &str) -> AssertSqlSafe<String> {
        let now = if self.postgres {
            "CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT)"
        } else {
            "CAST(unixepoch('subsec') * 1000 AS INTEGER)"
        };
        AssertSqlSafe(text.replace("{now}", now))
    }

    pub async fn ping(&self) -> Result<()> {
        sqlx::query("SELECT COUNT(*) AS n FROM settings").fetch_one(&self.read).await.map_err(db_error)?;
        Ok(())
    }

    pub async fn close(&self) {
        self.read.close().await;
        self.write.close().await;
    }

    async fn migrate(&self) -> Result<()> {
        let mut tx = self.begin().await?;
        self.serialize(&mut tx, Lock::Migrations).await?;
        (&mut *tx)
            .execute(sqlx::raw_sql(
                "CREATE TABLE IF NOT EXISTS schema_versions (version BIGINT PRIMARY KEY, applied_at BIGINT NOT NULL)",
            ))
            .await
            .map_err(db_error)?;
        let current: i64 = sqlx::query("SELECT COALESCE(MAX(version), 0) AS v FROM schema_versions")
            .fetch_one(&mut *tx)
            .await
            .map_err(db_error)?
            .int("v")?;
        let last = MIGRATIONS.last().map_or(0, |m| m.0);
        if current > last {
            return Err(Error::invalid(format!(
                "O banco de estado está na versão {current}, e este programa só conhece até a {last}."
            ))
            .with_fix("Use uma versão mais nova do Pipedeck."));
        }
        let (serial, bytes) = if self.postgres {
            ("BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY", "BYTEA")
        } else {
            ("INTEGER PRIMARY KEY AUTOINCREMENT", "BLOB")
        };
        for (version, text) in MIGRATIONS.iter().filter(|m| m.0 > current) {
            let text = text.replace("{serial}", serial).replace("{bytes}", bytes);
            (&mut *tx).execute(sqlx::raw_sql(AssertSqlSafe(text))).await.map_err(db_error)?;
            sqlx::query("INSERT INTO schema_versions (version, applied_at) VALUES ($1, $2)")
                .bind(*version)
                .bind(now_ms())
                .execute(&mut *tx)
                .await
                .map_err(db_error)?;
        }
        if !self.postgres {
            // O arquivo tem uma trava de processo. Uma posse que ficou aqui é de um processo que já morreu.
            sqlx::query("UPDATE leases SET holder = NULL, expires_at = 0").execute(&mut *tx).await.map_err(db_error)?;
            sqlx::query("DELETE FROM workers").execute(&mut *tx).await.map_err(db_error)?;
        }
        tx.commit().await.map_err(db_error)
    }
}

const URL_HELP: &str = "Use sqlite:///caminho/pipedeck.db ou postgres://usuario:senha@servidor/banco.";

/// `synchronous=FULL`: a origem apaga o log dela depois que gravamos a posição. Uma posição perdida em uma queda de
/// energia seria um dado perdido.
const SQLITE_SETUP: &str = "PRAGMA busy_timeout = 10000; PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; \
     PRAGMA foreign_keys = ON; PRAGMA temp_store = MEMORY; PRAGMA cache_size = -8000;";
const POSTGRES_SETUP: &str = "SET statement_timeout = '30s'; SET lock_timeout = '10s'; \
     SET idle_in_transaction_session_timeout = '30s'; SET timezone = 'UTC'; SET client_min_messages = 'warning';";

fn sqlite_path(url: &str) -> Result<PathBuf> {
    let path = url.strip_prefix("sqlite://").or_else(|| url.strip_prefix("sqlite:")).unwrap_or(url);
    let path = path.split('?').next().unwrap_or_default();
    if path.is_empty() || path.contains("://") || path.contains(":memory:") {
        return Err(Error::invalid("O endereço do banco de estado não é válido.").with_fix(URL_HELP));
    }
    std::path::absolute(path).map_err(|_| Error::invalid("O caminho do banco de estado não é válido."))
}

fn sqlite_url(path: &Path) -> Result<String> {
    let mut url = url::Url::parse("sqlite:///").map_err(|_| Error::internal("endereço do SQLite não é válido"))?;
    let text = path.to_str().ok_or_else(|| Error::invalid("O caminho do banco de estado precisa ser texto UTF-8."))?;
    url.set_path(text);
    url.set_query(Some("mode=rwc"));
    Ok(url.into())
}

/// Cria a pasta e o arquivo só para o dono e tranca o arquivo ao lado. Um segundo processo no mesmo SQLite para aqui.
fn prepare_file(path: &Path) -> Result<std::fs::File> {
    let failed = |what: &str, e: std::io::Error| {
        Error::invalid(format!("Não foi possível {what} em {}: {e}.", path.display()))
            .with_fix("Confira a pasta e a permissão, ou mude PIPEDECK_DATA_DIR.")
    };
    if let Some(dir) = path.parent() {
        create_private_dir(dir).map_err(|e| failed("criar a pasta do banco", e))?;
    }
    private_file(path).map_err(|e| failed("abrir o banco", e))?;
    let lock = private_file(&path.with_extension("lock")).map_err(|e| failed("abrir a trava do banco", e))?;
    match lock.try_lock() {
        Ok(()) => Ok(lock),
        Err(std::fs::TryLockError::WouldBlock) => {
            Err(Error::invalid(format!("Outro Pipedeck já usa o banco {}.", path.display())).with_fix(
                "Pare o outro processo. Para ter vários processos, use um Postgres em PIPEDECK_DATABASE_URL.",
            ))
        }
        Err(std::fs::TryLockError::Error(e)) => Err(failed("trancar o banco", e)),
    }
}

pub(crate) fn create_private_dir(dir: &Path) -> std::io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(dir)
}

fn private_file(path: &Path) -> std::io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)
}

pub fn now_ms() -> i64 {
    Utc::now().timestamp_millis()
}

pub fn time(ms: i64) -> DateTime<Utc> {
    Utc.timestamp_millis_opt(ms).single().unwrap_or_default()
}

/// Tira o que um campo de texto do Postgres não aceita.
pub fn clean(text: &str) -> String {
    text.replace('\0', "\u{fffd}")
}

/// Um erro do banco de estado, sem o texto original: ele vai só para o log.
pub fn db_error(e: sqlx::Error) -> Error {
    let away = || {
        Error::unavailable("O banco de estado não respondeu.")
            .with_fix("Confira se o banco de estado está no ar e se tem espaço em disco.")
    };
    match &e {
        sqlx::Error::RowNotFound => return Error::not_found("Não encontrado."),
        sqlx::Error::Database(d) => {
            let code = d.code().unwrap_or_default();
            // SQLite: ocupado, trancado, disco com erro, disco cheio. Postgres: conexão, recursos, parada, conflito.
            let passing = matches!(code.as_ref(), "5" | "6" | "10" | "13" | "261" | "517")
                || ["08", "40", "53", "55", "57", "58"].iter().any(|c| code.len() == 5 && code.starts_with(c));
            tracing::warn!(code = %code, error = %d.message(), "o banco de estado recusou um comando");
            if passing {
                return away();
            }
            return Error::internal("O banco de estado recusou um comando.");
        }
        _ => {}
    }
    tracing::warn!(error = %e, "falha no banco de estado");
    match e {
        sqlx::Error::PoolTimedOut
        | sqlx::Error::PoolClosed
        | sqlx::Error::WorkerCrashed
        | sqlx::Error::Io(_)
        | sqlx::Error::Tls(_)
        | sqlx::Error::Protocol(_) => away(),
        _ => Error::internal("Falha ao ler o banco de estado."),
    }
}

/// O comando falhou porque o valor já existe.
pub fn is_duplicate(e: &sqlx::Error) -> bool {
    e.as_database_error().is_some_and(|d| d.is_unique_violation())
}

/// Leitura de uma linha com os poucos tipos que o estado usa.
pub trait Get {
    fn text(&self, name: &str) -> Result<String>;
    fn opt_text(&self, name: &str) -> Result<Option<String>>;
    fn int(&self, name: &str) -> Result<i64>;
    fn opt_int(&self, name: &str) -> Result<Option<i64>>;
    fn real(&self, name: &str) -> Result<f64>;
    fn opt_real(&self, name: &str) -> Result<Option<f64>>;
    fn bytes(&self, name: &str) -> Result<Vec<u8>>;

    fn time(&self, name: &str) -> Result<DateTime<Utc>> {
        self.int(name).map(time)
    }
    fn opt_time(&self, name: &str) -> Result<Option<DateTime<Utc>>> {
        Ok(self.opt_int(name)?.map(time))
    }
    fn uint(&self, name: &str) -> Result<u64> {
        Ok(u64::try_from(self.int(name)?).unwrap_or(0))
    }
    fn json<T: serde::de::DeserializeOwned>(&self, name: &str) -> Result<T> {
        from_json(&self.text(name)?)
    }
    /// Um enum do modelo, gravado como o texto do JSON dele, sem aspas.
    fn word<T: serde::de::DeserializeOwned>(&self, name: &str) -> Result<T> {
        serde_json::from_value(serde_json::Value::String(self.text(name)?)).map_err(|_| broken(name))
    }
}

fn broken(name: &str) -> Error {
    Error::internal(format!("O banco de estado tem um valor que não vale em {name}."))
}

impl Get for AnyRow {
    fn text(&self, name: &str) -> Result<String> {
        self.try_get(name).map_err(db_error)
    }
    fn opt_text(&self, name: &str) -> Result<Option<String>> {
        self.try_get(name).map_err(db_error)
    }
    fn int(&self, name: &str) -> Result<i64> {
        self.try_get(name).map_err(db_error)
    }
    fn opt_int(&self, name: &str) -> Result<Option<i64>> {
        self.try_get(name).map_err(db_error)
    }
    fn real(&self, name: &str) -> Result<f64> {
        self.try_get(name).map_err(db_error)
    }
    fn opt_real(&self, name: &str) -> Result<Option<f64>> {
        self.try_get(name).map_err(db_error)
    }
    fn bytes(&self, name: &str) -> Result<Vec<u8>> {
        self.try_get(name).map_err(db_error)
    }
}

pub fn to_json<T: serde::Serialize>(value: &T) -> Result<String> {
    serde_json::to_string(value).map_err(|_| Error::internal("Não foi possível montar o JSON para o banco de estado."))
}

pub fn from_json<T: serde::de::DeserializeOwned>(text: &str) -> Result<T> {
    serde_json::from_str(text).map_err(|e| {
        Error::internal(format!(
            "O banco de estado tem um JSON que este programa não entende, na coluna {}.",
            e.column()
        ))
    })
}

/// O texto de um enum do modelo, como `running`.
pub fn word<T: serde::Serialize>(value: &T) -> String {
    match serde_json::to_value(value) {
        Ok(serde_json::Value::String(s)) => s,
        _ => String::new(),
    }
}

/// Um contador do motor no tipo do banco.
pub fn signed(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}
