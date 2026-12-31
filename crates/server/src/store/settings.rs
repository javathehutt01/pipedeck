//! As configurações da plataforma, em um JSON só.

use pipedeck_core::{Result, api::Settings};
use sqlx::AnyConnection;

use crate::db::{Get, db_error, to_json};

const NAME: &str = "platform";

pub async fn load(connection: &mut AnyConnection) -> Result<Settings> {
    let row = sqlx::query("SELECT value FROM settings WHERE name = $1")
        .bind(NAME)
        .fetch_optional(connection)
        .await
        .map_err(db_error)?;
    row.map_or_else(|| Ok(Settings::default()), |r| r.json("value"))
}

pub async fn save(connection: &mut AnyConnection, settings: &Settings) -> Result<()> {
    sqlx::query(
        "INSERT INTO settings (name, value) VALUES ($1, $2) ON CONFLICT (name) DO UPDATE SET value = excluded.value",
    )
    .bind(NAME)
    .bind(to_json(settings)?)
    .execute(connection)
    .await
    .map_err(db_error)?;
    Ok(())
}
