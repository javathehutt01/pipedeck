//! Contas, sessões e tokens. Um token de sessão ou de API fica guardado só como hash.

use chrono::{DateTime, Utc};
use pipedeck_core::{
    Result,
    api::{Token, User, UserState},
    model::AccessRole,
};
use sqlx::{AnyConnection, any::AnyRow};

use crate::db::{Db, Get, db_error, now_ms, word};

/// Uma conta com o hash da senha. Não sai deste crate.
pub struct Account {
    pub user: User,
    pub password: String,
}

/// A consulta de contas. A hora entra no texto porque é um número nosso, e assim o `$1` fica para quem chama.
fn user_query(rest: &str) -> sqlx::AssertSqlSafe<String> {
    let now = now_ms();
    sqlx::AssertSqlSafe(format!(
        "SELECT id, login, name, role, state, note, password, created_at, last_seen_at,
           (SELECT COUNT(*) FROM tokens t WHERE t.user_id = users.id AND (t.expires_at IS NULL OR t.expires_at > {now}))
             AS tokens
         FROM users {rest}"
    ))
}

fn account(r: &AnyRow) -> Result<Account> {
    Ok(Account {
        user: User {
            id: r.text("id")?,
            login: r.text("login")?,
            name: r.text("name")?,
            role: r.word("role")?,
            state: r.word("state")?,
            note: r.text("note")?,
            created_at: r.time("created_at")?,
            last_seen_at: r.opt_time("last_seen_at")?,
            tokens: u32::try_from(r.int("tokens")?).unwrap_or(u32::MAX),
        },
        password: r.text("password")?,
    })
}

async fn one(connection: &mut AnyConnection, condition: &str, value: &str) -> Result<Option<Account>> {
    sqlx::query(user_query(&format!("WHERE {condition}")))
        .bind(value)
        .fetch_optional(connection)
        .await
        .map_err(db_error)?
        .as_ref()
        .map(account)
        .transpose()
}

pub async fn by_login(connection: &mut AnyConnection, login: &str) -> Result<Option<Account>> {
    one(connection, "login = $1", login).await
}

pub async fn by_id(connection: &mut AnyConnection, id: &str) -> Result<Option<Account>> {
    one(connection, "id = $1", id).await
}

pub async fn list(db: &Db) -> Result<Vec<User>> {
    let query = user_query("ORDER BY CASE state WHEN 'pending' THEN 0 ELSE 1 END, name, login");
    let rows = sqlx::query(query).fetch_all(db.read()).await.map_err(db_error)?;
    rows.iter().map(|r| account(r).map(|a| a.user)).collect()
}

pub async fn count(connection: &mut AnyConnection) -> Result<i64> {
    let row = sqlx::query("SELECT COUNT(*) AS n FROM users").fetch_one(connection).await.map_err(db_error)?;
    row.int("n")
}

pub async fn count_pending(connection: &mut AnyConnection) -> Result<i64> {
    let row = sqlx::query("SELECT COUNT(*) AS n FROM users WHERE state = 'pending'").fetch_one(connection).await;
    row.map_err(db_error)?.int("n")
}

/// Admins que ainda podem entrar, sem contar `except`.
pub async fn other_admins(connection: &mut AnyConnection, except: &str) -> Result<i64> {
    let row = sqlx::query("SELECT COUNT(*) AS n FROM users WHERE role = 'admin' AND state = 'active' AND id <> $1")
        .bind(except)
        .fetch_one(connection)
        .await;
    row.map_err(db_error)?.int("n")
}

pub async fn insert(connection: &mut AnyConnection, user: &User, password: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO users (id, login, name, role, state, note, password, created_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
    )
    .bind(user.id.as_str())
    .bind(user.login.as_str())
    .bind(user.name.as_str())
    .bind(word(&user.role))
    .bind(word(&user.state))
    .bind(user.note.as_str())
    .bind(password)
    .bind(user.created_at.timestamp_millis())
    .execute(connection)
    .await
    .map_err(db_error)?;
    Ok(())
}

pub async fn update(connection: &mut AnyConnection, user: &User, password: &str) -> Result<()> {
    sqlx::query("UPDATE users SET name = $2, role = $3, state = $4, password = $5 WHERE id = $1")
        .bind(user.id.as_str())
        .bind(user.name.as_str())
        .bind(word(&user.role))
        .bind(word(&user.state))
        .bind(password)
        .execute(connection)
        .await
        .map_err(db_error)?;
    Ok(())
}

pub async fn delete(connection: &mut AnyConnection, id: &str) -> Result<()> {
    sqlx::query("DELETE FROM users WHERE id = $1").bind(id).execute(connection).await.map_err(db_error)?;
    Ok(())
}

pub async fn open_session(connection: &mut AnyConnection, hash: &str, user: &str, expires_at: i64) -> Result<()> {
    sqlx::query("INSERT INTO sessions (hash, user_id, created_at, expires_at) VALUES ($1, $2, $3, $4)")
        .bind(hash)
        .bind(user)
        .bind(now_ms())
        .bind(expires_at)
        .execute(connection)
        .await
        .map_err(db_error)?;
    Ok(())
}

pub async fn close_session(connection: &mut AnyConnection, hash: &str) -> Result<()> {
    sqlx::query("DELETE FROM sessions WHERE hash = $1").bind(hash).execute(connection).await.map_err(db_error)?;
    Ok(())
}

pub async fn close_sessions(connection: &mut AnyConnection, user: &str) -> Result<()> {
    sqlx::query("DELETE FROM sessions WHERE user_id = $1").bind(user).execute(connection).await.map_err(db_error)?;
    Ok(())
}

/// Quem está por trás de uma credencial agora.
#[derive(Debug, Clone)]
pub struct Identity {
    pub id: String,
    pub login: String,
    pub name: String,
    pub role: AccessRole,
    /// O nome do token, quando não é uma pessoa.
    pub token: Option<String>,
}

/// A conta de uma sessão que vale agora. Uma conta que não está ativa não entra, mesmo com a sessão guardada.
pub async fn by_session(db: &Db, hash: &str) -> Result<Option<Identity>> {
    let now = now_ms();
    let row = sqlx::query(
        "SELECT u.id, u.login, u.name, u.role, u.last_seen_at FROM sessions s JOIN users u ON u.id = s.user_id
         WHERE s.hash = $1 AND s.expires_at > $2 AND u.state = 'active'",
    )
    .bind(hash)
    .bind(now)
    .fetch_optional(db.read())
    .await
    .map_err(db_error)?;
    let Some(r) = row else { return Ok(None) };
    let id = r.text("id")?;
    if r.opt_int("last_seen_at")?.is_none_or(|t| now - t > 60_000) {
        sqlx::query("UPDATE users SET last_seen_at = $2 WHERE id = $1")
            .bind(id.as_str())
            .bind(now)
            .execute(db.write())
            .await
            .map_err(db_error)?;
    }
    Ok(Some(Identity { login: r.text("login")?, name: r.text("name")?, role: r.word("role")?, token: None, id }))
}

const TOKEN: &str = "SELECT id, name, role, prefix, created_by, created_at, expires_at, last_used_at FROM tokens ";

fn token(r: &AnyRow) -> Result<Token> {
    Ok(Token {
        id: r.text("id")?,
        name: r.text("name")?,
        role: r.word("role")?,
        prefix: r.text("prefix")?,
        created_by: r.text("created_by")?,
        created_at: r.time("created_at")?,
        expires_at: r.opt_time("expires_at")?,
        last_used_at: r.opt_time("last_used_at")?,
    })
}

pub async fn by_token(db: &Db, hash: &str) -> Result<Option<Identity>> {
    let now = now_ms();
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "{TOKEN} WHERE hash = $1 AND (expires_at IS NULL OR expires_at > $2)"
    )))
    .bind(hash)
    .bind(now)
    .fetch_optional(db.read())
    .await
    .map_err(db_error)?;
    let Some(found) = row.as_ref().map(token).transpose()? else { return Ok(None) };
    if found.last_used_at.is_none_or(|t| now - t.timestamp_millis() > 60_000) {
        sqlx::query("UPDATE tokens SET last_used_at = $2 WHERE id = $1")
            .bind(found.id.as_str())
            .bind(now)
            .execute(db.write())
            .await
            .map_err(db_error)?;
    }
    Ok(Some(Identity {
        id: found.id,
        login: String::new(),
        name: found.created_by,
        role: found.role,
        token: Some(found.name),
    }))
}

pub async fn tokens(db: &Db) -> Result<Vec<Token>> {
    let text = format!("{TOKEN} ORDER BY created_at DESC");
    sqlx::query(sqlx::AssertSqlSafe(text)).fetch_all(db.read()).await.map_err(db_error)?.iter().map(token).collect()
}

pub async fn token_by_id(connection: &mut AnyConnection, id: &str) -> Result<Option<Token>> {
    let text = format!("{TOKEN} WHERE id = $1");
    let row = sqlx::query(sqlx::AssertSqlSafe(text)).bind(id).fetch_optional(connection).await.map_err(db_error)?;
    row.as_ref().map(token).transpose()
}

pub async fn insert_token(connection: &mut AnyConnection, token: &Token, hash: &str, owner: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO tokens (id, name, role, prefix, hash, created_by, created_at, expires_at, user_id)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
    )
    .bind(token.id.as_str())
    .bind(token.name.as_str())
    .bind(word(&token.role))
    .bind(token.prefix.as_str())
    .bind(hash)
    .bind(token.created_by.as_str())
    .bind(token.created_at.timestamp_millis())
    .bind(token.expires_at.map(|t| t.timestamp_millis()))
    .bind(owner)
    .execute(connection)
    .await
    .map_err(db_error)?;
    Ok(())
}

pub async fn delete_token(connection: &mut AnyConnection, id: &str) -> Result<()> {
    sqlx::query("DELETE FROM tokens WHERE id = $1").bind(id).execute(connection).await.map_err(db_error)?;
    Ok(())
}

/// Apaga os tokens que uma pessoa criou.
pub async fn delete_tokens_of(connection: &mut AnyConnection, user: &str) -> Result<()> {
    sqlx::query("DELETE FROM tokens WHERE user_id = $1").bind(user).execute(connection).await.map_err(db_error)?;
    Ok(())
}

/// O número da última mudança que pode ter tirado o acesso de alguém. Quem grava uma delas segura [`Lock::Accounts`],
/// e por isso os números aparecem em ordem.
///
/// [`Lock::Accounts`]: crate::db::Lock::Accounts
pub async fn last_change(db: &Db) -> Result<i64> {
    let row = sqlx::query(
        "SELECT COALESCE(MAX(id), 0) AS n FROM audit
         WHERE action IN ('user.update', 'user.delete', 'user.self', 'token.delete')",
    )
    .fetch_one(db.read())
    .await;
    row.map_err(db_error)?.int("n")
}

/// Uma conta nova, ainda sem gravar.
pub fn new_user(login: &str, name: &str, role: AccessRole, state: UserState, note: &str, at: DateTime<Utc>) -> User {
    User {
        id: uuid::Uuid::now_v7().to_string(),
        login: login.into(),
        name: name.into(),
        role,
        state,
        note: note.into(),
        created_at: at,
        last_seen_at: None,
        tokens: 0,
    }
}
