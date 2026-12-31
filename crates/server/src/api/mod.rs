//! A API HTTP. As rotas e os perfis são os de `docs/api.md`.
//!
//! Todo pedido passa por dois lugares. [`envelope`] cuida do que vale para qualquer resposta: número do pedido,
//! cabeçalhos, endereço, medida e formato do erro. [`guard`] cuida de cada rota: quem pode, o tamanho do corpo e o
//! prazo. Nenhum outro lugar confere perfil.

mod admin;
mod connectors;
mod overview;
mod pipelines;
mod session;
mod stream;
mod ui;

use std::{
    collections::{BTreeMap, HashMap},
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{
    Router,
    body::Body,
    extract::{ConnectInfo, FromRequest, FromRequestParts, MatchedPath, Request, State},
    handler::Handler,
    http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header, request::Parts},
    middleware::{Next, from_fn_with_state},
    response::{IntoResponse, Response},
    routing::{MethodFilter, on},
};
use futures::FutureExt;
use pipedeck_core::{
    Error, ErrorKind,
    api::{Change, ErrorBody},
    model::{AccessRole, Reference},
};
use serde::{Serialize, de::DeserializeOwned};
use tracing::Instrument;

use crate::{
    App, access,
    db::Tx,
    store::{
        accounts::{self, Identity},
        history::{NewAudit, NewEvent, add_audit, add_event},
    },
};

pub use stream::Hub;

/// Cria o admin de `PIPEDECK_ADMIN_LOGIN`. Se alguém já criou uma conta, não muda nada.
pub(crate) async fn create_admin(app: &App, login: &str, password: &str) -> pipedeck_core::Result<()> {
    let problem = |e: ApiError| {
        let fields: Vec<String> = e.body.fields.into_iter().map(|(field, text)| format!("{field}: {text}")).collect();
        let detail = if fields.is_empty() { e.body.message } else { fields.join(" ") };
        Error::invalid(format!("Não foi possível criar a conta de PIPEDECK_ADMIN_LOGIN. {detail}"))
    };
    let (name, login) = session::new_account(login, login, password).map_err(problem)?;
    if session::create_first(app, &name, &login, password, "local").await.map_err(problem)?.is_some() {
        tracing::info!("a conta de PIPEDECK_ADMIN_LOGIN foi criada");
    }
    Ok(())
}

pub(crate) type Shared = Arc<App>;
pub(crate) type Reply = Result<Response, ApiError>;
pub(crate) type Query = axum::extract::Query<HashMap<String, String>>;

const CSRF: &str = "x-pipedeck";
const FORWARDED_FOR: &str = "x-forwarded-for";
const REQUEST_ID: HeaderName = HeaderName::from_static("x-request-id");
const COOKIE: &str = "pipedeck";
/// O corpo de um pedido sem login.
const SMALL_BODY: usize = 16 << 10;
const BODY: usize = 4 << 20;
const BODY_TIME: Duration = Duration::from_secs(30);
const QUICK: Duration = Duration::from_secs(30);
/// Rotas que falam com o sistema da pessoa.
const SLOW: Duration = Duration::from_secs(60);

// ---------------------------------------------------------------- erro

/// Um erro com status. O corpo sai no [`envelope`], que põe o número do pedido.
#[derive(Debug)]
pub struct ApiError {
    pub status: StatusCode,
    pub body: Box<ErrorBody>,
}

impl ApiError {
    pub fn new(status: StatusCode, message: impl Into<String>) -> Self {
        let body = ErrorBody { message: message.into(), fix: None, fields: BTreeMap::new(), request_id: None };
        Self { status, body: Box::new(body) }
    }
    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, message)
    }
    pub fn forbidden(message: impl Into<String>) -> Self {
        Self::new(StatusCode::FORBIDDEN, message)
    }
    /// Um erro 400 que aponta os campos do formulário.
    pub fn fields(fields: impl IntoIterator<Item = (String, String)>) -> Self {
        let mut error = Self::new(StatusCode::BAD_REQUEST, "Confira os campos marcados.");
        for (field, problem) in fields {
            // O primeiro problema de um campo é o que a pessoa resolve antes.
            error.body.fields.entry(field).or_insert(problem);
        }
        if let [message] = error.body.fields.values().collect::<Vec<_>>()[..] {
            error.body.message.clone_from(message);
        }
        error
    }
    pub fn field(name: &str, problem: impl Into<String>) -> Self {
        Self::fields([(name.to_owned(), problem.into())])
    }
    #[must_use]
    pub fn with_fix(mut self, fix: impl Into<String>) -> Self {
        self.body.fix = Some(fix.into());
        self
    }
    /// Um erro do sistema da pessoa. Uma senha recusada lá não é um 401 aqui: a tela pediria o login do Pipedeck.
    pub fn upstream(e: Error) -> Self {
        let status = match e.kind {
            ErrorKind::Invalid => StatusCode::BAD_REQUEST,
            ErrorKind::Internal => StatusCode::INTERNAL_SERVER_ERROR,
            _ => StatusCode::BAD_GATEWAY,
        };
        Self::from(e).status(status)
    }
    fn status(mut self, status: StatusCode) -> Self {
        self.status = status;
        self
    }
}

impl From<Error> for ApiError {
    fn from(e: Error) -> Self {
        let status = match e.kind {
            ErrorKind::Invalid | ErrorKind::Data => StatusCode::BAD_REQUEST,
            ErrorKind::NotFound => StatusCode::NOT_FOUND,
            ErrorKind::Denied => StatusCode::FORBIDDEN,
            ErrorKind::Fenced | ErrorKind::PositionLost => StatusCode::CONFLICT,
            ErrorKind::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
            ErrorKind::Internal => StatusCode::INTERNAL_SERVER_ERROR,
        };
        let mut error = Self::new(status, e.message);
        error.body.fix = e.fix;
        error
    }
}

impl From<sqlx::Error> for ApiError {
    fn from(e: sqlx::Error) -> Self {
        crate::db::db_error(e).into()
    }
}

#[derive(Clone)]
struct Failure(Box<ErrorBody>);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut response = self.status.into_response();
        response.extensions_mut().insert(Failure(self.body));
        response
    }
}

// ---------------------------------------------------------------- respostas e pedidos

pub(crate) fn json<T: Serialize>(status: StatusCode, value: &T) -> Reply {
    let body = serde_json::to_vec(value)
        .map_err(|_| ApiError::from(Error::internal("Não foi possível montar a resposta.")))?;
    let mut response = (status, body).into_response();
    response.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json; charset=utf-8"));
    Ok(response)
}

pub(crate) fn ok<T: Serialize>(value: &T) -> Reply {
    json(StatusCode::OK, value)
}

pub(crate) fn empty(status: StatusCode) -> Reply {
    Ok(status.into_response())
}

/// O corpo em JSON. O erro diz o lugar, e não o valor: ele pode ser uma senha.
pub(crate) struct Input<T>(pub T);

impl<T: DeserializeOwned, S: Send + Sync> FromRequest<S> for Input<T> {
    type Rejection = ApiError;

    async fn from_request(request: Request, _state: &S) -> Result<Self, ApiError> {
        let body = axum::body::to_bytes(request.into_body(), BODY)
            .await
            .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "O corpo do pedido não chegou inteiro."))?;
        if body.is_empty() {
            return Err(ApiError::new(StatusCode::BAD_REQUEST, "O corpo do pedido está vazio."));
        }
        serde_json::from_slice(&body).map(Input).map_err(|e| {
            ApiError::new(
                StatusCode::BAD_REQUEST,
                format!("O corpo do pedido não vale. Confira a linha {}, coluna {}.", e.line(), e.column()),
            )
            .with_fix("Os tipos de cada rota estão em docs/api.md.")
        })
    }
}

/// O endereço de quem pede, já sem os proxies conhecidos.
#[derive(Clone, Copy)]
pub(crate) struct Address(pub IpAddr);

/// Como o navegador chamou o servidor.
#[derive(Clone, Copy)]
pub(crate) struct ViaLocalhost(pub bool);

impl<S: Send + Sync> FromRequestParts<S> for Address {
    type Rejection = ApiError;
    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, ApiError> {
        parts.extensions.get().copied().ok_or_else(|| Error::internal("O endereço do pedido se perdeu.").into())
    }
}

impl<S: Send + Sync> FromRequestParts<S> for ViaLocalhost {
    type Rejection = ApiError;
    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, ApiError> {
        // Na dúvida, o cookie sai com Secure.
        Ok(parts.extensions.get().copied().unwrap_or(Self(false)))
    }
}

/// Quem faz o pedido. Só existe em uma rota que passou por [`guard`].
#[derive(Clone)]
pub(crate) struct Caller {
    pub who: Identity,
    pub address: IpAddr,
}

impl<S: Send + Sync> FromRequestParts<S> for Caller {
    type Rejection = ApiError;
    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, ApiError> {
        parts.extensions.get().cloned().ok_or_else(|| ApiError::new(StatusCode::UNAUTHORIZED, "Entre para continuar."))
    }
}

/// O que uma mudança deixa na auditoria e na atividade.
pub(crate) struct Record<'a> {
    pub action: &'static str,
    /// O que a pessoa fez, sem o nome dela: "iniciou o pipeline Pedidos".
    pub did: String,
    pub target: Option<&'a Reference>,
    pub changes: Vec<Change>,
}

impl Caller {
    /// O nome que aparece na atividade.
    pub fn name(&self) -> &str {
        self.who.token.as_deref().unwrap_or(&self.who.name)
    }

    pub async fn audit(&self, tx: &mut Tx, record: Record<'_>) -> Result<String, ApiError> {
        let who = match &self.who.token {
            Some(token) => format!("O token {token}"),
            None => self.who.name.clone(),
        };
        let message = format!("{who} {}.", record.did);
        let entry = NewAudit {
            actor: if self.who.login.is_empty() { self.who.name.clone() } else { self.who.login.clone() },
            token: self.who.token.clone(),
            address: self.address.to_string(),
            action: record.action,
            message: message.clone(),
            target: record.target.cloned(),
            changes: record.changes,
        };
        add_audit(tx, &entry).await?;
        Ok(message)
    }

    /// Auditoria e atividade juntas, na transação da mudança.
    pub async fn record(
        &self,
        tx: &mut Tx,
        record: Record<'_>,
        event: impl FnOnce(NewEvent) -> NewEvent,
    ) -> Result<(), ApiError> {
        let message = self.audit(tx, record).await?;
        let new = event(NewEvent::new(pipedeck_core::model::Level::Info, message)).actor(self.name());
        add_event(tx, &new).await?;
        Ok(())
    }
}

/// O que mudou entre dois valores, campo por campo, para a auditoria.
pub(crate) fn changes<T: Serialize>(before: &T, after: &T) -> Vec<Change> {
    fn flat(prefix: &str, value: &serde_json::Value, out: &mut BTreeMap<String, String>) {
        match value {
            serde_json::Value::Object(map) => {
                for (key, value) in map {
                    flat(&if prefix.is_empty() { key.clone() } else { format!("{prefix}.{key}") }, value, out);
                }
            }
            serde_json::Value::Null => {}
            // Uma lista de objetos, como as etapas, entra item por item. Inteira, a mudança sumiria no meio do texto.
            serde_json::Value::Array(items) if items.iter().any(serde_json::Value::is_object) => {
                for (i, value) in items.iter().enumerate() {
                    flat(&format!("{prefix}.{}", i + 1), value, out);
                }
            }
            other => {
                let text = other.as_str().map_or_else(|| other.to_string(), str::to_owned);
                let short = if text.chars().count() > 300 {
                    text.chars().take(300).chain("…".chars()).collect()
                } else {
                    text
                };
                out.insert(prefix.to_owned(), short);
            }
        }
    }
    let (mut old, mut new) = (BTreeMap::new(), BTreeMap::new());
    flat("", &serde_json::to_value(before).unwrap_or_default(), &mut old);
    flat("", &serde_json::to_value(after).unwrap_or_default(), &mut new);
    let names: std::collections::BTreeSet<&String> = old.keys().chain(new.keys()).collect();
    names
        .into_iter()
        .filter(|name| old.get(*name) != new.get(*name))
        .map(|name| Change {
            field: name.clone(),
            before: old.get(name).cloned().unwrap_or_default(),
            after: new.get(name).cloned().unwrap_or_default(),
        })
        .collect()
}

// ---------------------------------------------------------------- rotas

/// Quem pode chamar uma rota.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Access {
    Open,
    /// Este perfil ou um maior.
    Role(AccessRole),
    /// O mesmo, mas só para uma pessoa. Um token não cria pessoas nem tokens e não muda a conta de ninguém.
    Person(AccessRole),
}

#[derive(Clone)]
struct Guard {
    app: Shared,
    access: Access,
    time: Option<Duration>,
}

/// As rotas, com a lista que o teste de permissões compara com `docs/api.md`.
struct Routes {
    app: Shared,
    router: Router<Shared>,
    table: Vec<(Method, &'static str, Access)>,
}

impl Routes {
    fn add<H, T>(self, method: Method, path: &'static str, access: Access, handler: H) -> Self
    where
        H: Handler<T, Shared>,
        T: 'static,
    {
        self.timed(method, path, access, Some(QUICK), handler)
    }

    fn timed<H, T>(
        mut self,
        method: Method,
        path: &'static str,
        access: Access,
        time: Option<Duration>,
        handler: H,
    ) -> Self
    where
        H: Handler<T, Shared>,
        T: 'static,
    {
        let filter = MethodFilter::try_from(method.clone()).unwrap_or(MethodFilter::GET);
        let layer = from_fn_with_state(Guard { app: self.app.clone(), access, time }, guard);
        self.router = self.router.route(&format!("/api/v1{path}"), on(filter, handler).layer(layer));
        self.table.push((method, path, access));
        self
    }
}

fn routes(app: &Shared) -> Routes {
    const GET: Method = Method::GET;
    const POST: Method = Method::POST;
    const PUT: Method = Method::PUT;
    const DELETE: Method = Method::DELETE;
    const VIEWER: Access = Access::Role(AccessRole::Viewer);
    const EDITOR: Access = Access::Role(AccessRole::Editor);
    const ADMIN: Access = Access::Role(AccessRole::Admin);
    const PERSON: Access = Access::Person(AccessRole::Viewer);
    const OWNER: Access = Access::Person(AccessRole::Admin);
    let slow = Some(SLOW);
    Routes { app: app.clone(), router: Router::new(), table: Vec::new() }
        .add(GET, "/setup", Access::Open, session::setup_state)
        .add(POST, "/setup", Access::Open, session::setup)
        .add(POST, "/login", Access::Open, session::login)
        .add(POST, "/signup", Access::Open, session::signup)
        .add(POST, "/logout", PERSON, session::logout)
        .add(GET, "/me", VIEWER, session::me)
        .add(PUT, "/me", PERSON, session::update_me)
        .add(GET, "/catalog", VIEWER, overview::catalog)
        .add(GET, "/overview", VIEWER, overview::overview)
        .add(GET, "/samples", VIEWER, overview::samples)
        .add(GET, "/events", VIEWER, overview::events)
        .add(GET, "/schedule", VIEWER, overview::schedule)
        .timed(GET, "/stream", VIEWER, None, stream::stream)
        .add(GET, "/connectors", VIEWER, connectors::list)
        .add(POST, "/connectors", EDITOR, connectors::create)
        .timed(POST, "/connectors/test", EDITOR, slow, connectors::test_draft)
        .add(GET, "/connectors/{id}", VIEWER, connectors::get)
        .add(PUT, "/connectors/{id}", EDITOR, connectors::update)
        .add(DELETE, "/connectors/{id}", EDITOR, connectors::delete)
        .add(POST, "/connectors/{id}/impact", EDITOR, connectors::impact)
        .timed(POST, "/connectors/{id}/test", EDITOR, slow, connectors::test_saved)
        .timed(GET, "/connectors/{id}/objects", EDITOR, slow, connectors::objects)
        .add(GET, "/pipelines", VIEWER, pipelines::list)
        .add(POST, "/pipelines", EDITOR, pipelines::create)
        .timed(POST, "/pipelines/validate", EDITOR, slow, pipelines::validate)
        .add(GET, "/pipelines/{id}", VIEWER, pipelines::get)
        .add(PUT, "/pipelines/{id}", EDITOR, pipelines::update)
        .add(DELETE, "/pipelines/{id}", EDITOR, pipelines::delete)
        .add(POST, "/pipelines/{id}/{action}", EDITOR, pipelines::act)
        .add(GET, "/pipelines/{id}/samples", VIEWER, pipelines::samples)
        .add(GET, "/pipelines/{id}/loads", VIEWER, pipelines::loads)
        .add(GET, "/pipelines/{id}/records", EDITOR, pipelines::records)
        .add(GET, "/pipelines/{id}/dead-letters", VIEWER, pipelines::dead_letters)
        .add(POST, "/pipelines/{id}/dead-letters", EDITOR, pipelines::decide)
        .add(GET, "/pipelines/{id}/verifications", VIEWER, pipelines::verifications)
        .add(GET, "/pipelines/{id}/logs", VIEWER, pipelines::logs)
        .timed(POST, "/preview", EDITOR, slow, pipelines::preview)
        .add(GET, "/users", ADMIN, admin::users)
        .add(POST, "/users", OWNER, admin::create_user)
        .add(PUT, "/users/{id}", OWNER, admin::update_user)
        .add(DELETE, "/users/{id}", OWNER, admin::delete_user)
        .add(GET, "/tokens", ADMIN, admin::tokens)
        .add(POST, "/tokens", OWNER, admin::create_token)
        .add(DELETE, "/tokens/{id}", OWNER, admin::delete_token)
        .add(GET, "/audit", ADMIN, admin::audit)
        .add(GET, "/settings", ADMIN, admin::settings)
        .add(PUT, "/settings", ADMIN, admin::save_settings)
        .add(GET, "/workers", ADMIN, admin::workers)
}

/// As rotas com o perfil de cada uma, para os testes.
pub fn table(app: &Arc<App>) -> Vec<(Method, &'static str, Access)> {
    routes(app).table
}

/// O servidor inteiro: a API, a tela, as métricas e a saúde.
pub fn router(app: &Arc<App>) -> Router {
    routes(app)
        .router
        .route("/healthz", on(MethodFilter::GET, crate::observe::healthz))
        .route("/readyz", on(MethodFilter::GET, crate::observe::readyz))
        .route("/metrics", on(MethodFilter::GET, metrics))
        .route("/api", on(MethodFilter::GET, missing))
        .route("/api/{*rest}", axum::routing::any(missing))
        .fallback(ui::serve)
        .method_not_allowed_fallback(wrong_method)
        .layer(from_fn_with_state(app.clone(), envelope))
        .layer(tower_http::compression::CompressionLayer::new())
        .with_state(app.clone())
}

async fn missing() -> ApiError {
    ApiError::new(StatusCode::NOT_FOUND, "Esta rota não existe.").with_fix("As rotas estão em docs/api.md.")
}

async fn wrong_method() -> ApiError {
    ApiError::new(StatusCode::METHOD_NOT_ALLOWED, "Esta rota não aceita este método.")
}

/// Os nomes dos pipelines estão nas métricas. Na porta da tela, só esta máquina ou quem entrou lê; para o Prometheus
/// existe a porta de `PIPEDECK_METRICS_LISTEN`.
async fn metrics(State(app): State<Shared>, Address(address): Address, headers: HeaderMap) -> Reply {
    // O endereço de um proxy desta máquina também é local, e quem está atrás dele não.
    let proxied = forwarded(&headers) || app.options.trusted_proxies.iter().any(|p| p.contains(address));
    if !address.is_loopback() || proxied {
        identify(&app, &headers, &Method::GET, AccessRole::Viewer).await?;
    }
    Ok(crate::observe::metrics_text(&app).into_response())
}

/// O pedido passou por um proxy.
fn forwarded(headers: &HeaderMap) -> bool {
    headers.contains_key(FORWARDED_FOR) || headers.contains_key(header::FORWARDED)
}

/// Acha quem está por trás do pedido e confere o perfil.
async fn identify(app: &App, headers: &HeaderMap, method: &Method, role: AccessRole) -> Result<Identity, ApiError> {
    let signed_out = || ApiError::new(StatusCode::UNAUTHORIZED, "Entre para continuar.");
    let bearer =
        headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()).and_then(|v| v.strip_prefix("Bearer "));
    let who = if let Some(token) = bearer {
        if !token.starts_with(access::TOKEN_PREFIX) {
            return Err(signed_out());
        }
        accounts::by_token(&app.db, &access::token_hash(token)).await?.ok_or_else(signed_out)?
    } else {
        let token = session::cookie(headers).ok_or_else(signed_out)?;
        let who = accounts::by_session(&app.db, &access::token_hash(&token)).await?.ok_or_else(signed_out)?;
        check_header(headers, method)?;
        who
    };
    if who.role < role {
        let needed = match role {
            AccessRole::Admin => "admin",
            _ => "editor",
        };
        return Err(ApiError::forbidden(format!("Esta ação pede o perfil {needed}."))
            .with_fix("Peça a um admin para mudar o seu perfil."));
    }
    Ok(who)
}

/// Outro site não consegue mandar este cabeçalho sem a permissão do navegador.
fn check_header(headers: &HeaderMap, method: &Method) -> Result<(), ApiError> {
    if matches!(*method, Method::GET | Method::HEAD) || headers.contains_key(CSRF) {
        return Ok(());
    }
    Err(ApiError::forbidden("Falta o cabeçalho X-Pipedeck.").with_fix("Mande X-Pipedeck: 1 em toda mudança."))
}

async fn authorize(app: &App, parts: &Parts, access: Access) -> Result<Option<Identity>, ApiError> {
    match access {
        Access::Open => check_header(&parts.headers, &parts.method).map(|()| None),
        Access::Role(role) => identify(app, &parts.headers, &parts.method, role).await.map(Some),
        Access::Person(role) => {
            let who = identify(app, &parts.headers, &parts.method, role).await?;
            if who.token.is_some() {
                return Err(ApiError::forbidden("Um token não muda pessoas nem tokens.")
                    .with_fix("Entre com usuário e senha para fazer isto."));
            }
            Ok(Some(who))
        }
    }
}

async fn guard(State(guard): State<Guard>, request: Request, next: Next) -> Response {
    let work = async {
        let (parts, body) = request.into_parts();
        let mut who = authorize(&guard.app, &parts, guard.access).await?;
        let limit = if guard.access == Access::Open { SMALL_BODY } else { BODY };
        let too_long = || ApiError::new(StatusCode::REQUEST_TIMEOUT, "O corpo do pedido não chegou a tempo.");
        let body =
            tokio::time::timeout(BODY_TIME, axum::body::to_bytes(body, limit)).await.map_err(|_| too_long())?.map_err(
                |_| ApiError::new(StatusCode::PAYLOAD_TOO_LARGE, "O corpo do pedido é grande demais ou veio cortado."),
            )?;
        if !body.is_empty() && guard.access != Access::Open {
            // O corpo pode demorar. O perfil que vale é o de agora, e não o de quando o pedido começou.
            who = authorize(&guard.app, &parts, guard.access).await?;
        }
        let mut request = Request::from_parts(parts, Body::from(body));
        if let Some(who) = who {
            let address = request.extensions().get::<Address>().map_or(IpAddr::from([0, 0, 0, 0]), |a| a.0);
            request.extensions_mut().insert(Caller { who, address });
        }
        Ok::<_, ApiError>(next.run(request).await)
    };
    let done = match guard.time {
        None => work.await,
        Some(time) => tokio::time::timeout(time, work).await.unwrap_or_else(|_| {
            Err(ApiError::new(StatusCode::GATEWAY_TIMEOUT, "O pedido passou do prazo.")
                .with_fix("Tente de novo. Se continuar, confira se o outro sistema responde."))
        }),
    };
    done.unwrap_or_else(IntoResponse::into_response)
}

const POLICY: &str = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; \
     img-src 'self' data: blob:; font-src 'self' data:; connect-src 'self'; object-src 'none'; frame-ancestors 'none'; \
     base-uri 'none'; form-action 'self'";

fn is_local_name(host: &str) -> bool {
    let name = match host.rsplit_once(':') {
        Some((name, port)) if port.chars().all(|c| c.is_ascii_digit()) && !name.is_empty() => name,
        _ => host,
    };
    let name = name.trim_matches(['[', ']']);
    name.eq_ignore_ascii_case("localhost") || name.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

/// O que vale para toda resposta.
async fn envelope(State(app): State<Shared>, mut request: Request, next: Next) -> Response {
    let began = Instant::now();
    let given = request.headers().get(&REQUEST_ID).and_then(|v| v.to_str().ok());
    let id = given
        .filter(|v| (8..=64).contains(&v.len()) && v.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'))
        .map_or_else(|| uuid::Uuid::now_v7().to_string(), str::to_owned);
    let peer = request.extensions().get::<ConnectInfo<SocketAddr>>().map(|c| c.0);
    // Quem chama pode começar o cabeçalho com bytes que não são texto. O que o proxy escreveu depois ainda vale.
    let forwarded: Vec<_> =
        request.headers().get_all(FORWARDED_FOR).iter().map(|v| String::from_utf8_lossy(v.as_bytes())).collect();
    let address = access::client_address(
        peer.unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], 0))),
        &forwarded,
        &app.options.trusted_proxies,
    );
    let host = request.headers().get(header::HOST).and_then(|v| v.to_str().ok()).unwrap_or_default();
    let local = is_local_name(host);
    // Só esta máquina alcança o servidor. Um site com o próprio nome apontado para 127.0.0.1 não pode usar o navegador
    // da pessoa para chegar aqui. Com um proxy conhecido na frente, o nome é outro mesmo.
    let foreign = app.options.local() && !local;
    let method = request.method().clone();
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map_or_else(|| "outra".to_owned(), |p| p.as_str().trim_start_matches("/api/v1").to_owned());
    request.extensions_mut().insert(Address(address));
    request.extensions_mut().insert(ViaLocalhost(local));

    let span = tracing::info_span!("request", request_id = %id, method = %method, route = %route);
    let mut response = async {
        if foreign {
            return ApiError::forbidden("Este Pipedeck só atende esta máquina.")
                .with_fix("Abra por http://localhost ou http://127.0.0.1.")
                .into_response();
        }
        std::panic::AssertUnwindSafe(next.run(request)).catch_unwind().await.unwrap_or_else(|_| {
            tracing::error!("um pedido causou um defeito");
            ApiError::from(Error::internal("Houve um defeito no servidor.")).into_response()
        })
    }
    .instrument(span.clone())
    .await;

    if let Some(Failure(mut body)) = response.extensions_mut().remove::<Failure>() {
        let status = response.status();
        if status.is_server_error() {
            span.in_scope(|| tracing::warn!(status = status.as_u16(), error = %body.message, "um pedido falhou"));
        }
        body.request_id = Some(id.clone());
        response = json(status, &*body).unwrap_or_else(|_| status.into_response());
    }
    let seconds = began.elapsed().as_secs_f64();
    crate::observe::request_done(&method, &route, response.status().as_u16(), seconds);

    let headers = response.headers_mut();
    let mut set = |name: HeaderName, value: &'static str| {
        headers.entry(name).or_insert(HeaderValue::from_static(value));
    };
    set(header::X_CONTENT_TYPE_OPTIONS, "nosniff");
    set(header::X_FRAME_OPTIONS, "DENY");
    set(header::REFERRER_POLICY, "same-origin");
    set(header::CONTENT_SECURITY_POLICY, POLICY);
    set(HeaderName::from_static("cross-origin-opener-policy"), "same-origin");
    set(HeaderName::from_static("permissions-policy"), "camera=(), geolocation=(), microphone=()");
    set(header::CACHE_CONTROL, "no-store");
    if !local {
        // O navegador só guarda isto quando a página veio por HTTPS.
        set(header::STRICT_TRANSPORT_SECURITY, "max-age=31536000");
    }
    if let Ok(value) = HeaderValue::from_str(&id) {
        headers.insert(REQUEST_ID, value);
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nome_local_nao_aceita_imitacao() {
        for host in ["localhost", "localhost:8090", "127.0.0.1:8090", "[::1]:8090", "[::1]"] {
            assert!(is_local_name(host), "{host}");
        }
        for host in ["", "localhost.evil.example", "evil.example:8090", "10.0.0.1", "127.0.0.1.evil.example"] {
            assert!(!is_local_name(host), "{host}");
        }
    }

    #[test]
    fn a_diferenca_mostra_so_o_que_mudou() {
        let step =
            |method: &str| serde_json::json!([{"kind": "dedup"}, {"kind": "mask", "config": {"method": method}}]);
        let a = serde_json::json!({"name": "a", "sync": {"mode": "batch", "schedule": null}, "keys": ["id"], "steps": step("hmac")});
        let b = serde_json::json!({"name": "a", "sync": {"mode": "batch", "schedule": "0 2 * * *"}, "keys": [], "steps": step("redact")});
        let seen: Vec<_> = changes(&a, &b).into_iter().map(|c| (c.field, c.before, c.after)).collect();
        assert_eq!(
            seen,
            vec![
                ("keys".into(), "[\"id\"]".into(), "[]".into()),
                ("steps.2.config.method".into(), "hmac".into(), "redact".into()),
                ("sync.schedule".into(), String::new(), "0 2 * * *".into())
            ]
        );
    }
}
