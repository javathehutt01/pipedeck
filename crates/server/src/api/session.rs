//! Primeira conta, entrada, pedido de conta e a própria conta.

use axum::{
    extract::State,
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use axum_extra::extract::cookie::CookieJar;
use chrono::{TimeDelta, Utc};
use pipedeck_core::{
    Error,
    api::{LoginRequest, Me, SetupRequest, SetupState, SignupRequest, UpdateMe, UserState},
    model::{AccessRole, Level, Reference},
};
use subtle::ConstantTimeEq;

use super::{
    Address, ApiError, COOKIE, Caller, Input, Record, Reply, Shared, ViaLocalhost, changes, empty, forwarded, json, ok,
};
use crate::{
    App,
    access::{self, password_problem},
    db::{Lock, Tx},
    store::{
        accounts::{self, Identity, new_user},
        history::{NewAudit, NewEvent, add_audit, add_event},
        settings,
    },
};

/// Pedidos de conta à espera. Acima disso, um admin precisa olhar a lista antes de ela crescer.
const MAX_PENDING: i64 = 50;

pub(super) fn cookie(headers: &HeaderMap) -> Option<String> {
    CookieJar::from_headers(headers).get(COOKIE).map(|c| c.value().to_owned()).filter(|v| !v.is_empty())
}

fn set_cookie(response: &mut Response, value: &str, hours: i64, local: bool) -> Result<(), ApiError> {
    // `Secure` fica de fora só em localhost, onde não há HTTPS e ninguém lê a rede.
    let secure = if local { "" } else { "; Secure" };
    let cookie = format!("{COOKIE}={value}; Path=/; HttpOnly; SameSite=Strict; Max-Age={}{secure}", hours * 3600);
    let value = HeaderValue::from_str(&cookie).map_err(|_| Error::internal("A sessão não vale."))?;
    response.headers_mut().append(header::SET_COOKIE, value);
    Ok(())
}

/// Abre a sessão na transação de quem chama. Devolve o token e as horas que ele vale.
async fn open(tx: &mut Tx, user: &str) -> Result<(String, i64), ApiError> {
    let hours = i64::from(settings::load(tx).await?.session_hours);
    let token = access::new_token();
    let expires = Utc::now() + TimeDelta::hours(hours);
    accounts::open_session(tx, &access::token_hash(&token), user, expires.timestamp_millis()).await?;
    Ok((token, hours))
}

fn signed_in(me: &Me, session: (String, i64), local: bool) -> Reply {
    let mut response = ok(me)?;
    set_cookie(&mut response, &session.0, session.1, local)?;
    Ok(response)
}

/// A mesma resposta para usuário que não existe, senha errada e conta à espera. Quem pede uma conta escolhe a senha dela:
/// se a espera tivesse uma resposta própria, pedir e entrar diria quais usuários já existem.
fn not_let_in() -> ApiError {
    ApiError::new(StatusCode::UNAUTHORIZED, "O usuário ou a senha não conferem, ou a conta ainda espera a aprovação.")
        .with_fix("Se você pediu uma conta, avise um admin da plataforma.")
}

fn too_many(wait: std::time::Duration) -> ApiError {
    let seconds = wait.as_secs() + 1;
    ApiError::new(StatusCode::TOO_MANY_REQUESTS, format!("Muitas tentativas. Espere {seconds} s e tente de novo."))
}

pub(super) fn clean_login(login: &str) -> Result<String, String> {
    let login = login.trim().to_lowercase();
    let valid =
        (3..=64).contains(&login.len()) && login.bytes().all(|b| b.is_ascii_alphanumeric() || b"._@+-".contains(&b));
    if valid { Ok(login) } else { Err("Use de 3 a 64 letras sem acento, números ou . _ @ + -".into()) }
}

pub(super) fn clean_name(name: &str) -> Result<String, String> {
    let name = name.trim();
    let valid = (1..=80).contains(&name.chars().count()) && !name.chars().any(char::is_control);
    if valid { Ok(name.to_owned()) } else { Err("Escreva um nome com até 80 letras.".into()) }
}

/// Confere nome, usuário e senha de uma conta nova, com todos os problemas de uma vez.
pub(super) fn new_account(name: &str, login: &str, password: &str) -> Result<(String, String), ApiError> {
    let mut problems = Vec::new();
    let mut keep = |field: &str, value: Result<String, String>| {
        value.unwrap_or_else(|problem| {
            problems.push((field.to_owned(), problem));
            String::new()
        })
    };
    let name = keep("name", clean_name(name));
    let login = keep("login", clean_login(login));
    if let Some(problem) = password_problem(password, &login) {
        problems.push(("password".into(), problem.into()));
    }
    if problems.is_empty() { Ok((name, login)) } else { Err(ApiError::fields(problems)) }
}

pub(super) async fn setup_state(State(app): State<Shared>) -> Reply {
    let mut connection = app.db.read().acquire().await?;
    let needed = accounts::count(&mut connection).await? == 0;
    let open = settings::load(&mut connection).await?.signup_open;
    ok(&SetupState {
        needed,
        code_required: needed && !app.options.local(),
        signup_open: !needed && open,
        version: crate::VERSION.into(),
    })
}

pub(super) async fn setup(
    State(app): State<Shared>,
    Address(address): Address,
    ViaLocalhost(local): ViaLocalhost,
    headers: HeaderMap,
    Input(input): Input<SetupRequest>,
) -> Reply {
    if app.options.local() {
        // Sem o código, a primeira conta é de quem chegar antes. Atrás de um proxy, pode ser qualquer pessoa.
        if forwarded(&headers) {
            return Err(ApiError::forbidden("Este pedido passou por um proxy que o Pipedeck não conhece.")
                .with_fix("Ponha a rede do proxy em PIPEDECK_TRUSTED_PROXIES, ou abra direto por http://localhost."));
        }
    } else {
        // O espaço separa esta conta da de uma pessoa.
        let attempt = app.limiter.begin(address, " setup").map_err(too_many)?;
        let given = input.code.unwrap_or_default().trim().to_uppercase();
        if !bool::from(given.as_bytes().ct_eq(app.vault.setup_code().as_bytes())) {
            return Err(ApiError::fields([("code".to_owned(), "O código não confere.".to_owned())])
                .with_fix("Copie o código do log do servidor.")
                .status(StatusCode::FORBIDDEN));
        }
        attempt.succeeded();
    }
    let (name, login) = new_account(&input.name, &input.login, &input.password)?;
    let me = create_first(&app, &name, &login, &input.password, &address.to_string())
        .await?
        .ok_or_else(|| ApiError::conflict("A primeira conta já existe.").with_fix("Entre com ela."))?;
    let mut tx = app.db.begin().await?;
    let session = open(&mut tx, &me.id).await?;
    tx.commit().await?;
    signed_in(&me, session, local)
}

/// Cria o primeiro admin, se ninguém criou antes.
pub(crate) async fn create_first(
    app: &App,
    name: &str,
    login: &str,
    password: &str,
    address: &str,
) -> Result<Option<Me>, ApiError> {
    let hash = app.passwords.hash(password).await?;
    let mut tx = app.db.begin().await?;
    app.db.serialize(&mut tx, Lock::Accounts).await?;
    if accounts::count(&mut tx).await? > 0 {
        return Ok(None);
    }
    let user = new_user(login, name, AccessRole::Admin, UserState::Active, "", Utc::now());
    accounts::insert(&mut tx, &user, &hash).await?;
    let entry = NewAudit {
        actor: login.into(),
        token: None,
        address: address.into(),
        action: "user.setup",
        message: format!("{name} criou a primeira conta."),
        target: Some(Reference { id: user.id.clone(), name: name.into() }),
        changes: Vec::new(),
    };
    add_audit(&mut tx, &entry).await?;
    tx.commit().await?;
    Ok(Some(Me { id: user.id, login: user.login, name: user.name, role: user.role }))
}

pub(super) async fn login(
    State(app): State<Shared>,
    Address(address): Address,
    ViaLocalhost(local): ViaLocalhost,
    Input(input): Input<LoginRequest>,
) -> Reply {
    let login = input.login.trim().to_lowercase();
    let attempt = app.limiter.begin(address, &login).map_err(too_many)?;
    let account = accounts::by_login(&mut *app.db.read().acquire().await?, &login).await?;
    // Uma senha enorme custaria tempo de CPU sem poder estar certa.
    let password = if input.password.len() > 512 { "" } else { &input.password };
    let right = app.passwords.verify(password, account.as_ref().map(|a| a.password.as_str())).await?;
    // Uma conta à espera conta como erro também no limite de tentativas: a espera separaria os casos.
    let Some(account) = account.filter(|a| right && a.user.state != UserState::Pending) else {
        tracing::info!(%address, "uma entrada foi recusada");
        return Err(not_let_in());
    };
    attempt.succeeded();
    // Só quem sabe a senha de uma conta que já entrou descobre que ela está bloqueada.
    if account.user.state == UserState::Blocked {
        return Err(ApiError::forbidden("A sua conta está bloqueada.").with_fix("Fale com um admin da plataforma."));
    }
    let mut tx = app.db.begin().await?;
    app.db.serialize(&mut tx, Lock::Accounts).await?;
    // A senha pode ter mudado enquanto esta era conferida. A troca já fechou as sessões, e esta não pode nascer depois.
    let now = accounts::by_id(&mut tx, &account.user.id).await?;
    if now.is_none_or(|a| a.password != account.password || a.user.state != UserState::Active) {
        return Err(not_let_in());
    }
    let user = account.user;
    let session = open(&mut tx, &user.id).await?;
    let who =
        Identity { id: user.id.clone(), login: user.login.clone(), name: user.name, role: user.role, token: None };
    let caller = Caller { who, address };
    let record = Record { action: "session.open", did: "entrou".into(), target: None, changes: Vec::new() };
    caller.audit(&mut tx, record).await?;
    tx.commit().await?;
    let me = Me { id: user.id, login: user.login, name: caller.who.name, role: user.role };
    signed_in(&me, session, local)
}

/// Recebe um pedido de conta. A resposta é a mesma quando o usuário já existe: senão, a rota diria quem tem conta.
pub(super) async fn signup(
    State(app): State<Shared>,
    Address(address): Address,
    Input(input): Input<SignupRequest>,
) -> Reply {
    {
        let mut connection = app.db.read().acquire().await?;
        let open = settings::load(&mut connection).await?.signup_open;
        if !open || accounts::count(&mut connection).await? == 0 {
            return Err(
                ApiError::forbidden("Esta plataforma não aceita pedidos de conta.").with_fix("Fale com um admin.")
            );
        }
    }
    let (name, login) = new_account(&input.name, &input.login, &input.password)?;
    let note: String = input.note.trim().chars().take(500).collect();
    // Todo pedido conta como tentativa, mesmo o que dá certo.
    drop(app.limiter.begin(address, " signup").map_err(too_many)?);
    let hash = app.passwords.hash(&input.password).await?;
    let mut tx = app.db.begin().await?;
    app.db.serialize(&mut tx, Lock::Accounts).await?;
    if accounts::count_pending(&mut tx).await? >= MAX_PENDING {
        return Err(ApiError::new(StatusCode::TOO_MANY_REQUESTS, "Há pedidos demais à espera.")
            .with_fix("Peça a um admin para olhar a lista de pedidos."));
    }
    let taken = accounts::by_login(&mut tx, &login).await?.is_some();
    let user = new_user(&login, &name, AccessRole::Viewer, UserState::Pending, &note, Utc::now());
    let message = if taken {
        format!("Alguém pediu uma conta com o usuário {login}, que já existe.")
    } else {
        accounts::insert(&mut tx, &user, &hash).await?;
        let event = NewEvent::new(Level::Info, format!("{name} pediu uma conta."));
        add_event(&mut tx, &event).await?;
        format!("{name} pediu uma conta.")
    };
    let entry = NewAudit {
        actor: login,
        token: None,
        address: address.to_string(),
        action: "user.signup",
        message,
        target: (!taken).then_some(Reference { id: user.id, name }),
        changes: Vec::new(),
    };
    add_audit(&mut tx, &entry).await?;
    tx.commit().await?;
    empty(StatusCode::ACCEPTED)
}

pub(super) async fn logout(State(app): State<Shared>, ViaLocalhost(local): ViaLocalhost, headers: HeaderMap) -> Reply {
    if let Some(token) = cookie(&headers) {
        accounts::close_session(&mut *app.db.write().acquire().await?, &access::token_hash(&token)).await?;
    }
    let mut response = StatusCode::NO_CONTENT.into_response();
    set_cookie(&mut response, "", 0, local)?;
    Ok(response)
}

fn describe(who: &Identity) -> Me {
    let name = who.token.clone().unwrap_or_else(|| who.name.clone());
    Me { id: who.id.clone(), login: who.login.clone(), name, role: who.role }
}

pub(super) async fn me(caller: Caller) -> Reply {
    ok(&describe(&caller.who))
}

pub(super) async fn update_me(
    State(app): State<Shared>,
    ViaLocalhost(local): ViaLocalhost,
    caller: Caller,
    Input(input): Input<UpdateMe>,
) -> Reply {
    let name = match input.name.as_deref() {
        None => caller.who.name.clone(),
        Some(name) => clean_name(name).map_err(|problem| ApiError::field("name", problem))?,
    };
    let mut hash = None;
    if let Some(new) = input.new_password.as_deref().filter(|p| !p.is_empty()) {
        if let Some(problem) = password_problem(new, &caller.who.login) {
            return Err(ApiError::field("new_password", problem));
        }
        // Uma sessão esquecida aberta não pode trocar a senha nem testar senhas sem limite.
        let attempt = app.limiter.begin(caller.address, &caller.who.login).map_err(too_many)?;
        let account = accounts::by_id(&mut *app.db.read().acquire().await?, &caller.who.id).await?;
        let given = input.current_password.as_deref().filter(|p| p.len() <= 512).unwrap_or_default();
        if !app.passwords.verify(given, account.as_ref().map(|a| a.password.as_str())).await? {
            return Err(ApiError::field("current_password", "A senha atual não confere."));
        }
        attempt.succeeded();
        hash = Some(app.passwords.hash(new).await?);
    }
    let mut tx = app.db.begin().await?;
    app.db.serialize(&mut tx, Lock::Accounts).await?;
    let mut account = accounts::by_id(&mut tx, &caller.who.id)
        .await?
        .filter(|a| a.user.state == UserState::Active)
        .ok_or_else(|| ApiError::new(StatusCode::UNAUTHORIZED, "Entre para continuar."))?;
    let before = account.user.clone();
    account.user.name = name;
    let mut diff = changes(&before, &account.user);
    if hash.is_some() {
        diff.push(super::admin::secret_change("password"));
    }
    accounts::update(&mut tx, &account.user, hash.as_deref().unwrap_or(&account.password)).await?;
    let mut session = None;
    if hash.is_some() {
        // As outras sessões caem: quem roubou a senha antiga sai.
        accounts::close_sessions(&mut tx, &account.user.id).await?;
        session = Some(open(&mut tx, &account.user.id).await?);
    }
    let target = Reference { id: account.user.id.clone(), name: account.user.name.clone() };
    let record =
        Record { action: "user.self", did: "mudou a própria conta".into(), target: Some(&target), changes: diff };
    caller.audit(&mut tx, record).await?;
    tx.commit().await?;
    let user = account.user;
    let me = Me { id: user.id, login: user.login, name: user.name, role: user.role };
    match session {
        Some(session) => signed_in(&me, session, local),
        None => json(StatusCode::OK, &me),
    }
}
