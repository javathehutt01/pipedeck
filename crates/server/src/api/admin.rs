//! Pessoas, tokens, auditoria, configurações e workers.

use axum::{
    extract::{Path, State},
    http::StatusCode,
};
use chrono::{TimeDelta, Utc};
use pipedeck_core::api::{
    Change, CreateToken, CreateUser, CreatedToken, Token, UpdateSettings, UpdateUser, User, UserState,
};
use pipedeck_core::model::{AccessRole, Reference};

use super::{
    ApiError, Caller, Input, Query, Record, Reply, Shared, changes, empty, json, ok,
    session::{clean_name, new_account},
};
use crate::{
    access::{self, password_problem},
    db::{Lock, Tx},
    store::{accounts, accounts::new_user, history, settings as platform, workers as store},
};

/// Um segredo na auditoria: que ele mudou, e nunca o valor.
pub(super) fn secret_change(field: &str) -> Change {
    Change { field: field.into(), before: String::new(), after: "alterado".into() }
}

fn role_name(role: AccessRole) -> &'static str {
    match role {
        AccessRole::Admin => "admin",
        AccessRole::Editor => "editor",
        AccessRole::Viewer => "leitor",
    }
}

fn reference(user: &User) -> Reference {
    Reference { id: user.id.clone(), name: user.name.clone() }
}

/// Derruba os tokens de quem perde o acesso, ou diz que eles ficaram. Um token é um acesso que a pessoa levou anotado.
async fn end_tokens(tx: &mut Tx, user: &mut User, revoke: bool) -> Result<String, ApiError> {
    let count = match user.tokens {
        0 => return Ok(String::new()),
        1 => "1 token".to_owned(),
        n => format!("{n} tokens"),
    };
    if !revoke {
        return Ok(format!(" e manteve {count}"));
    }
    accounts::delete_tokens_of(tx, &user.id).await?;
    user.tokens = 0;
    Ok(format!(" e revogou {count}"))
}

pub(super) async fn users(State(app): State<Shared>) -> Reply {
    ok(&accounts::list(&app.db).await?)
}

pub(super) async fn create_user(State(app): State<Shared>, caller: Caller, Input(input): Input<CreateUser>) -> Reply {
    let (name, login) = new_account(&input.name, &input.login, &input.password)?;
    let hash = app.passwords.hash(&input.password).await?;
    let mut tx = app.db.begin().await?;
    app.db.serialize(&mut tx, Lock::Accounts).await?;
    if accounts::by_login(&mut tx, &login).await?.is_some() {
        let mut error = ApiError::field("login", "Este usuário já existe.");
        error.status = StatusCode::CONFLICT;
        return Err(error);
    }
    let user = new_user(&login, &name, input.role, UserState::Active, "", Utc::now());
    accounts::insert(&mut tx, &user, &hash).await?;
    let target = reference(&user);
    let did = format!("criou a conta de {name} como {}", role_name(input.role));
    let record = Record { action: "user.create", did, target: Some(&target), changes: Vec::new() };
    caller.audit(&mut tx, record).await?;
    tx.commit().await?;
    json(StatusCode::CREATED, &user)
}

/// Recusa o que deixaria a plataforma sem ninguém para cuidar dela.
async fn keep_an_admin(tx: &mut Tx, before: &User, stays: bool) -> Result<(), ApiError> {
    let was = before.role == AccessRole::Admin && before.state == UserState::Active;
    if was && !stays && accounts::other_admins(tx, &before.id).await? == 0 {
        return Err(ApiError::conflict("Esta é a última conta de admin ativa.")
            .with_fix("Dê o perfil admin a outra pessoa antes."));
    }
    Ok(())
}

pub(super) async fn update_user(
    State(app): State<Shared>,
    Path(id): Path<String>,
    caller: Caller,
    Input(input): Input<UpdateUser>,
) -> Reply {
    let new_password = input.password.as_deref().filter(|p| !p.is_empty());
    let hash = match new_password {
        None => None,
        Some(password) => {
            // A tela de um admin esquecida aberta não pode dar a conta dele a quem passar.
            if caller.who.id == id {
                return Err(ApiError::field("password", "Troque a sua senha em Minha conta, com a senha atual."));
            }
            let account = accounts::by_id(&mut *app.db.read().acquire().await?, &id).await?;
            let login = account.map(|a| a.user.login).unwrap_or_default();
            if let Some(problem) = password_problem(password, &login) {
                return Err(ApiError::field("password", problem));
            }
            Some(app.passwords.hash(password).await?)
        }
    };
    let mut tx = app.db.begin().await?;
    app.db.serialize(&mut tx, Lock::Accounts).await?;
    let account = accounts::by_id(&mut tx, &id)
        .await?
        .ok_or_else(|| ApiError::new(StatusCode::NOT_FOUND, "Esta conta não existe."))?;
    let before = account.user;
    let mut user = before.clone();
    if let Some(name) = &input.name {
        user.name = clean_name(name).map_err(|problem| ApiError::field("name", problem))?;
    }
    user.role = input.role.unwrap_or(user.role);
    user.state = input.state.unwrap_or(user.state);
    if user.state == UserState::Pending && before.state != UserState::Pending {
        return Err(ApiError::field("state", "Uma conta aprovada não volta a ser um pedido."));
    }
    let power = user.role != before.role || user.state != before.state;
    if power && caller.who.id == id {
        return Err(
            ApiError::conflict("Ninguém muda o próprio perfil nem o próprio acesso.").with_fix("Peça a outro admin.")
        );
    }
    keep_an_admin(&mut tx, &before, user.role == AccessRole::Admin && user.state == UserState::Active).await?;
    accounts::update(&mut tx, &user, hash.as_deref().unwrap_or(&account.password)).await?;
    if power || hash.is_some() {
        accounts::close_sessions(&mut tx, &id).await?;
    }
    let blocks = user.state == UserState::Blocked && before.state != UserState::Blocked;
    // Quem perde o perfil de admin ainda teria os tokens de admin que criou.
    let ended = if blocks || user.role < before.role {
        end_tokens(&mut tx, &mut user, input.revoke_tokens.unwrap_or(true)).await?
    } else {
        String::new()
    };
    let mut diff = changes(&before, &user);
    if hash.is_some() {
        diff.push(secret_change("password"));
    }
    let did = match (before.state, user.state) {
        (UserState::Pending, UserState::Active) => format!("aprovou {} como {}", user.name, role_name(user.role)),
        _ if blocks => format!("bloqueou a conta de {}{ended}", user.name),
        (UserState::Blocked, UserState::Active) => format!("devolveu o acesso de {}{ended}", user.name),
        _ => format!("mudou a conta de {}{ended}", user.name),
    };
    let target = reference(&user);
    let record = Record { action: "user.update", did, target: Some(&target), changes: diff };
    caller.audit(&mut tx, record).await?;
    tx.commit().await?;
    ok(&user)
}

pub(super) async fn delete_user(
    State(app): State<Shared>,
    Path(id): Path<String>,
    query: Query,
    caller: Caller,
) -> Reply {
    let revoke = match query.get("revoke_tokens").map(String::as_str) {
        None | Some("true") => true,
        Some("false") => false,
        // Um valor que não se entende não pode deixar um acesso de pé, nem apagar sem dizer.
        Some(_) => return Err(ApiError::field("revoke_tokens", "Use true ou false.")),
    };
    let mut tx = app.db.begin().await?;
    app.db.serialize(&mut tx, Lock::Accounts).await?;
    let before = accounts::by_id(&mut tx, &id)
        .await?
        .ok_or_else(|| ApiError::new(StatusCode::NOT_FOUND, "Esta conta não existe."))?
        .user;
    let mut user = before.clone();
    keep_an_admin(&mut tx, &user, false).await?;
    if caller.who.id == id {
        return Err(ApiError::conflict("Ninguém apaga a própria conta.").with_fix("Peça a outro admin."));
    }
    // Antes da conta: apagar a conta solta os tokens dela.
    let ended = end_tokens(&mut tx, &mut user, revoke).await?;
    accounts::delete(&mut tx, &id).await?;
    let did = match user.state {
        UserState::Pending => format!("recusou o pedido de conta de {}", user.name),
        _ => format!("apagou a conta de {}{ended}", user.name),
    };
    let target = reference(&user);
    let record = Record { action: "user.delete", did, target: Some(&target), changes: changes(&before, &user) };
    caller.audit(&mut tx, record).await?;
    tx.commit().await?;
    empty(StatusCode::NO_CONTENT)
}

pub(super) async fn tokens(State(app): State<Shared>) -> Reply {
    ok(&accounts::tokens(&app.db).await?)
}

pub(super) async fn create_token(State(app): State<Shared>, caller: Caller, Input(input): Input<CreateToken>) -> Reply {
    let name = clean_name(&input.name).map_err(|problem| ApiError::field("name", problem))?;
    let now = Utc::now();
    let expires_at = match input.expires_in_days {
        None => None,
        Some(days @ 1..=3650) => Some(now + TimeDelta::days(i64::from(days))),
        Some(_) => return Err(ApiError::field("expires_in_days", "Use de 1 a 3650 dias, ou deixe sem prazo.")),
    };
    let secret = format!("{}{}", access::TOKEN_PREFIX, access::new_token());
    let token = Token {
        id: uuid::Uuid::now_v7().to_string(),
        name,
        role: input.role,
        prefix: secret.chars().take(10).collect(),
        created_by: caller.who.name.clone(),
        created_at: now,
        expires_at,
        last_used_at: None,
    };
    let mut tx = app.db.begin().await?;
    app.db.serialize(&mut tx, Lock::Accounts).await?;
    // O acesso pode ter caído depois da entrada deste pedido. Um token criado agora escaparia da revogação.
    accounts::by_id(&mut tx, &caller.who.id)
        .await?
        .filter(|a| a.user.state == UserState::Active && a.user.role == AccessRole::Admin)
        .ok_or_else(|| ApiError::new(StatusCode::UNAUTHORIZED, "Entre para continuar."))?;
    accounts::insert_token(&mut tx, &token, &access::token_hash(&secret), &caller.who.id).await?;
    let target = Reference { id: token.id.clone(), name: token.name.clone() };
    let did = format!("criou o token {} como {}", token.name, role_name(token.role));
    let record = Record { action: "token.create", did, target: Some(&target), changes: Vec::new() };
    caller.audit(&mut tx, record).await?;
    tx.commit().await?;
    json(StatusCode::CREATED, &CreatedToken { token, secret })
}

pub(super) async fn delete_token(State(app): State<Shared>, Path(id): Path<String>, caller: Caller) -> Reply {
    let mut tx = app.db.begin().await?;
    app.db.serialize(&mut tx, Lock::Accounts).await?;
    let token = accounts::token_by_id(&mut tx, &id)
        .await?
        .ok_or_else(|| ApiError::new(StatusCode::NOT_FOUND, "Este token não existe."))?;
    accounts::delete_token(&mut tx, &id).await?;
    let target = Reference { id: token.id, name: token.name };
    let did = format!("apagou o token {}", target.name);
    let record = Record { action: "token.delete", did, target: Some(&target), changes: Vec::new() };
    caller.audit(&mut tx, record).await?;
    tx.commit().await?;
    empty(StatusCode::NO_CONTENT)
}

pub(super) async fn audit(State(app): State<Shared>, query: Query) -> Reply {
    let text = |name: &str| query.get(name).map_or("", String::as_str);
    ok(&history::audit(&app.db, query.get("cursor").map(String::as_str), text("actor"), text("action")).await?)
}

pub(super) async fn settings(State(app): State<Shared>) -> Reply {
    ok(&platform::load(&mut *app.db.read().acquire().await?).await?)
}

pub(super) async fn save_settings(
    State(app): State<Shared>,
    caller: Caller,
    Input(update): Input<UpdateSettings>,
) -> Reply {
    let mut tx = app.db.begin().await?;
    app.db.serialize(&mut tx, Lock::Accounts).await?;
    let before = platform::load(&mut tx).await?;
    let new = update.over(&before);
    let mut problems = Vec::new();
    if !(1..=720).contains(&new.session_hours) {
        problems.push(("session_hours".to_owned(), "Use de 1 a 720 horas.".to_owned()));
    }
    if !(1..=3650).contains(&new.retention_days) {
        problems.push(("retention_days".to_owned(), "Use de 1 a 3650 dias.".to_owned()));
    }
    if !(30..=3650).contains(&new.audit_days) {
        problems.push(("audit_days".to_owned(), "Use de 30 a 3650 dias.".to_owned()));
    }
    if !problems.is_empty() {
        return Err(ApiError::fields(problems));
    }
    if before != new {
        platform::save(&mut tx, &new).await?;
        let did = "mudou as configurações".to_owned();
        let record = Record { action: "settings.update", did, target: None, changes: changes(&before, &new) };
        caller.audit(&mut tx, record).await?;
    }
    tx.commit().await?;
    ok(&new)
}

pub(super) async fn workers(State(app): State<Shared>) -> Reply {
    ok(&store::list(&app.db).await?)
}
