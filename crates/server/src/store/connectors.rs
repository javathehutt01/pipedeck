//! Conectores e os segredos cifrados deles.

use std::collections::{BTreeMap, HashMap};

use pipedeck_core::{
    Config, Error, Result, Secret,
    model::{Connector, ConnectorStatus, Reference},
};
use sqlx::{AnyConnection, any::AnyRow};

use crate::{
    db::{Db, Get, clean, db_error, is_duplicate, now_ms, to_json, word},
    vault::Vault,
};

const CONNECTOR: &str = "SELECT id, name, description, kind, role, config, secret_names, config_revision, status, \
     created_by, created_at, updated_at FROM connectors ";

fn connector(r: &AnyRow) -> Result<Connector> {
    Ok(Connector {
        id: r.text("id")?,
        name: r.text("name")?,
        description: r.text("description")?,
        kind: r.text("kind")?,
        role: r.word("role")?,
        config: r.json("config")?,
        secrets: r.json("secret_names")?,
        // Outra versão pode ter gravado um estado que esta não conhece. O próximo teste do conector grava de novo.
        status: r.json("status").unwrap_or_default(),
        pipelines: Vec::new(),
        created_at: r.time("created_at")?,
        updated_at: r.time("updated_at")?,
        created_by: r.text("created_by")?,
    })
}

/// O nome sem diferença de maiúscula, para dois conectores não ficarem iguais na tela.
pub fn name_key(name: &str) -> String {
    name.trim().to_lowercase()
}

pub async fn list(connection: &mut AnyConnection) -> Result<Vec<Connector>> {
    let mut used: HashMap<String, Vec<Reference>> = HashMap::new();
    for r in sqlx::query("SELECT id, name, source_id, destination_id FROM pipelines ORDER BY name")
        .fetch_all(&mut *connection)
        .await
        .map_err(db_error)?
    {
        let reference = Reference { id: r.text("id")?, name: r.text("name")? };
        used.entry(r.text("source_id")?).or_default().push(reference.clone());
        used.entry(r.text("destination_id")?).or_default().push(reference);
    }
    sqlx::query(sqlx::AssertSqlSafe(format!("{CONNECTOR} ORDER BY name_key")))
        .fetch_all(connection)
        .await
        .map_err(db_error)?
        .iter()
        .map(|r| {
            let mut found = connector(r)?;
            found.pipelines = used.remove(&found.id).unwrap_or_default();
            Ok(found)
        })
        .collect()
}

pub async fn find(connection: &mut AnyConnection, id: &str) -> Result<Connector> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!("{CONNECTOR} WHERE id = $1")))
        .bind(id)
        .fetch_optional(&mut *connection)
        .await
        .map_err(db_error)?
        .ok_or_else(|| Error::not_found("Este conector não existe."))?;
    let mut found = connector(&row)?;
    let rows = sqlx::query("SELECT id, name FROM pipelines WHERE source_id = $1 OR destination_id = $1 ORDER BY name")
        .bind(id)
        .fetch_all(connection)
        .await
        .map_err(db_error)?;
    found.pipelines =
        rows.iter().map(|r| Ok(Reference { id: r.text("id")?, name: r.text("name")? })).collect::<Result<_>>()?;
    Ok(found)
}

pub async fn secrets(connection: &mut AnyConnection, vault: &Vault, id: &str) -> Result<BTreeMap<String, Secret>> {
    let row = sqlx::query("SELECT sealed FROM secrets WHERE connector_id = $1")
        .bind(id)
        .fetch_optional(connection)
        .await
        .map_err(db_error)?;
    row.map_or_else(|| Ok(BTreeMap::new()), |r| vault.unseal(id, &r.bytes("sealed")?))
}

/// Um conector pronto para o `Driver` usar.
pub struct Ready {
    pub connector: Connector,
    pub config: Config,
    pub revision: i64,
}

pub async fn ready(connection: &mut AnyConnection, vault: &Vault, id: &str) -> Result<Ready> {
    let connector = find(connection, id).await?;
    let secrets = secrets(connection, vault, id).await?;
    let row = sqlx::query("SELECT config_revision FROM connectors WHERE id = $1").bind(id).fetch_one(connection).await;
    let revision = row.map_err(db_error)?.int("config_revision")?;
    Ok(Ready { config: Config { values: connector.config.clone(), secrets }, connector, revision })
}

/// O erro de um nome repetido, separado dos outros para a API responder 409.
pub enum Saved {
    Done,
    NameTaken,
}

fn saved(result: Result<sqlx::any::AnyQueryResult, sqlx::Error>) -> Result<Saved> {
    match result {
        Ok(_) => Ok(Saved::Done),
        Err(e) if is_duplicate(&e) => Ok(Saved::NameTaken),
        Err(e) => Err(db_error(e)),
    }
}

pub async fn insert(connection: &mut AnyConnection, c: &Connector) -> Result<Saved> {
    saved(
        sqlx::query(
            "INSERT INTO connectors (id, name, name_key, description, kind, role, config, secret_names,
                                     config_revision, status, created_by, created_at, updated_at, touched_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 1, $9, $10, $11, $11, $11)",
        )
        .bind(c.id.as_str())
        .bind(c.name.as_str())
        .bind(name_key(&c.name))
        .bind(c.description.as_str())
        .bind(c.kind.as_str())
        .bind(word(&c.role))
        .bind(to_json(&c.config)?)
        .bind(to_json(&c.secrets)?)
        .bind(to_json(&c.status)?)
        .bind(c.created_by.as_str())
        .bind(c.created_at.timestamp_millis())
        .execute(connection)
        .await,
    )
}

/// `changed`: um campo ou um segredo mudou, e quem usa o conector precisa abrir de novo.
pub async fn update(connection: &mut AnyConnection, c: &Connector, changed: bool) -> Result<Saved> {
    saved(
        sqlx::query(
            "UPDATE connectors SET name = $2, name_key = $3, description = $4, config = $5, secret_names = $6,
                    status = $7, config_revision = config_revision + $8, updated_at = $9, touched_at = $9
             WHERE id = $1",
        )
        .bind(c.id.as_str())
        .bind(c.name.as_str())
        .bind(name_key(&c.name))
        .bind(c.description.as_str())
        .bind(to_json(&c.config)?)
        .bind(to_json(&c.secrets)?)
        .bind(to_json(&c.status)?)
        .bind(i64::from(changed))
        .bind(now_ms())
        .execute(connection)
        .await,
    )
}

pub async fn save_secrets(
    connection: &mut AnyConnection,
    vault: &Vault,
    id: &str,
    secrets: &BTreeMap<String, Secret>,
) -> Result<()> {
    if secrets.is_empty() {
        sqlx::query("DELETE FROM secrets WHERE connector_id = $1")
            .bind(id)
            .execute(connection)
            .await
            .map_err(db_error)?;
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO secrets (connector_id, sealed) VALUES ($1, $2)
         ON CONFLICT (connector_id) DO UPDATE SET sealed = excluded.sealed",
    )
    .bind(id)
    .bind(vault.seal(id, secrets)?)
    .execute(connection)
    .await
    .map_err(db_error)?;
    Ok(())
}

/// Anota o resultado de um teste, se o conector ainda é o mesmo que foi testado.
pub async fn set_status(db: &Db, id: &str, revision: i64, status: &ConnectorStatus) -> Result<()> {
    let mut status = status.clone();
    status.message = clean(&status.message);
    sqlx::query("UPDATE connectors SET status = $2, touched_at = $3 WHERE id = $1 AND config_revision = $4")
        .bind(id)
        .bind(clean(&to_json(&status)?))
        .bind(now_ms())
        .bind(revision)
        .execute(db.write())
        .await
        .map_err(db_error)?;
    Ok(())
}

pub async fn delete(connection: &mut AnyConnection, id: &str) -> Result<()> {
    sqlx::query("DELETE FROM connectors WHERE id = $1").bind(id).execute(connection).await.map_err(db_error)?;
    Ok(())
}

/// Um pipeline ainda tem algo para limpar neste conector.
pub async fn has_cleanup(connection: &mut AnyConnection, id: &str) -> Result<bool> {
    let row = sqlx::query("SELECT COUNT(*) AS n FROM cleanups WHERE connector_id = $1")
        .bind(id)
        .fetch_one(connection)
        .await
        .map_err(db_error)?;
    Ok(row.int("n")? > 0)
}

pub async fn touched(db: &Db, since: i64) -> Result<Vec<(Reference, i64)>> {
    sqlx::query("SELECT id, name, touched_at FROM connectors WHERE touched_at >= $1")
        .bind(since)
        .fetch_all(db.read())
        .await
        .map_err(db_error)?
        .iter()
        .map(|r| Ok((Reference { id: r.text("id")?, name: r.text("name")? }, r.int("touched_at")?)))
        .collect()
}
