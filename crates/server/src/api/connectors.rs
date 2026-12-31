//! Conectores: criar, mudar, testar e olhar o que há dentro.

use std::{collections::BTreeMap, time::Instant};

use axum::{
    extract::{Path, State},
    http::StatusCode,
};
use chrono::Utc;
use pipedeck_core::{
    Config, Secret,
    api::{Change, ConnectorImpact, ForcedDelete, Objects, SaveConnector, SavedConnector, TestConnector, TestResult},
    catalog::DriverSpec,
    driver::{CheckScope, Driver, PipelineKey},
    model::{
        AccessRole, Check, CheckState, Connector, ConnectorState, ConnectorStatus, Level, LoadState, LoadTrigger,
        Reference, Role, SyncMode,
    },
};

use super::{
    ApiError, Caller, Input, Query, Record, Reply, Shared, admin::secret_change, changes, empty, json, ok,
    pipelines::left_behind, session::clean_name,
};
use crate::{
    App, checks,
    db::{Lock, Tx},
    lease, run,
    store::{
        connectors::{self as store, Saved},
        history::{self, NewEvent},
        pipelines::{self, Row},
    },
};

/// Quanto uma conversa com o sistema da pessoa pode levar. A rota tem um prazo maior, para a resposta ainda sair.
const DEADLINE: std::time::Duration = std::time::Duration::from_secs(45);
/// O contrato do `Driver` limita a lista.
const MAX_OBJECTS: usize = 5_000;

pub(super) async fn list(State(app): State<Shared>, query: Query) -> Reply {
    let role = match query.get("role").map(String::as_str) {
        None | Some("") => None,
        Some("source") => Some(Role::Source),
        Some("destination") => Some(Role::Destination),
        Some(_) => return Err(ApiError::field("role", "Use source ou destination.")),
    };
    let mut all = store::list(&mut *app.db.read().acquire().await?).await?;
    all.retain(|c| role.is_none_or(|r| c.role == r));
    ok(&all)
}

pub(super) async fn get(State(app): State<Shared>, Path(id): Path<String>) -> Reply {
    ok(&store::find(&mut *app.db.read().acquire().await?, &id).await?)
}

/// Os campos e os segredos de um conector já guardado.
type Stored<'a> = (&'a BTreeMap<String, String>, BTreeMap<String, Secret>);

/// Um campo vazio conta como ausente.
fn filled(values: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    values.iter().map(|(k, v)| (k.clone(), v.trim().to_owned())).filter(|(_, v)| !v.is_empty()).collect()
}

/// Monta a configuração de um pedido. Os segredos que não vieram saem do conector guardado, e só com o mesmo endereço:
/// senão, quem edita um conector mandaria a senha guardada para um servidor dele.
fn assemble(
    spec: &DriverSpec,
    driver: &dyn Driver,
    values: &BTreeMap<String, String>,
    given: &BTreeMap<String, String>,
    stored: Option<Stored<'_>>,
) -> Result<Config, Vec<(String, String)>> {
    let mut problems = Vec::new();
    for field in &spec.fields {
        if field.secret && values.contains_key(&field.name) {
            problems.push((field.name.clone(), format!("{} é um segredo. Mande em secrets.", field.label)));
        }
        if !field.secret && given.contains_key(&field.name) {
            problems.push((field.name.clone(), format!("{} não é um segredo. Mande em config.", field.label)));
        }
    }
    let values = filled(values);
    let mut secrets = BTreeMap::new();
    if let Some((old, kept)) = stored {
        let default = |name: &str| spec.fields.iter().find(|f| f.name == name).map_or("", |f| f.default.as_str());
        let moved = driver.address_fields().iter().any(|name| {
            let at = |map: &BTreeMap<String, String>| map.get(*name).map_or(default(name), |v| v.trim()).to_owned();
            at(old) != at(&values)
        });
        if moved {
            for name in kept.keys().filter(|name| !given.contains_key(*name)) {
                let label = spec.fields.iter().find(|f| f.name == *name).map_or(name.as_str(), |f| f.label.as_str());
                problems.push((name.clone(), format!("O endereço mudou. Digite {label} de novo.")));
            }
        } else {
            secrets = kept;
        }
    }
    for (name, value) in given {
        // Um segredo vazio apaga o que estava guardado.
        if value.is_empty() {
            secrets.remove(name);
        } else {
            secrets.insert(name.clone(), Secret::new(value.as_str()));
        }
    }
    if problems.is_empty() { Ok(Config { values, secrets }) } else { Err(problems) }
}

/// Os segredos guardados. Uma chave mestra trocada não pode impedir a pessoa de digitar todos de novo.
async fn kept_secrets(
    connection: &mut sqlx::AnyConnection,
    app: &App,
    connector: &Connector,
    given: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, Secret>, ApiError> {
    match store::secrets(connection, &app.vault, &connector.id).await {
        Err(e) if connector.secrets.iter().all(|name| given.contains_key(name)) => {
            tracing::warn!(connector = %connector.id, error = %e, "os segredos antigos não abriram; valem os novos");
            Ok(BTreeMap::new())
        }
        kept => Ok(kept?),
    }
}

fn check_role(spec: &DriverSpec, role: Role) -> Result<(), ApiError> {
    if spec.roles.contains(&role) {
        return Ok(());
    }
    let side = if role == Role::Source { "entrada" } else { "saída" };
    Err(ApiError::field("role", format!("{} não funciona como {side}.", spec.label)))
}

fn name_taken() -> ApiError {
    let mut error = ApiError::field("name", "Já existe um conector com este nome.");
    error.status = StatusCode::CONFLICT;
    error
}

/// Confere o pedido inteiro e devolve a configuração pronta.
fn accept(app: &App, input: &SaveConnector, stored: Option<Stored<'_>>) -> Result<(String, Config), ApiError> {
    let (spec, driver) = app.drivers.get(&input.kind).map_err(|e| ApiError::field("kind", e.message))?;
    check_role(spec, input.role)?;
    let mut problems = Vec::new();
    let name = clean_name(&input.name).unwrap_or_else(|problem| {
        problems.push(("name".to_owned(), problem));
        String::new()
    });
    if input.description.chars().count() > 500 {
        problems.push(("description".into(), "Use até 500 letras.".into()));
    }
    match assemble(spec, driver.as_ref(), &input.config, &input.secrets, stored) {
        Err(more) => problems.extend(more),
        Ok(config) => {
            problems.extend(driver.validate(input.role, &config));
            if problems.is_empty() {
                return Ok((name, config));
            }
        }
    }
    Err(ApiError::fields(problems))
}

pub(super) async fn create(State(app): State<Shared>, caller: Caller, Input(input): Input<SaveConnector>) -> Reply {
    let (name, config) = accept(&app, &input, None)?;
    let now = Utc::now();
    let connector = Connector {
        id: uuid::Uuid::now_v7().to_string(),
        name,
        description: input.description.trim().to_owned(),
        kind: input.kind,
        role: input.role,
        secrets: config.secrets.keys().cloned().collect(),
        config: config.values,
        status: ConnectorStatus::default(),
        pipelines: Vec::new(),
        created_at: now,
        updated_at: now,
        created_by: caller.who.name.clone(),
    };
    let mut tx = app.db.begin().await?;
    if let Saved::NameTaken = store::insert(&mut tx, &connector).await? {
        return Err(name_taken());
    }
    store::save_secrets(&mut tx, &app.vault, &connector.id, &config.secrets).await?;
    let target = Reference { id: connector.id.clone(), name: connector.name.clone() };
    let mut diff = changes(&BTreeMap::new(), &connector.config);
    diff.extend(connector.secrets.iter().map(|s| secret_change(s)));
    let did = format!("criou o conector {}", target.name);
    let record = Record { action: "connector.create", did, target: Some(&target), changes: diff };
    caller.record(&mut tx, record, |e| e.connector(&target.id, &target.name)).await?;
    tx.commit().await?;
    json(StatusCode::CREATED, &connector)
}

/// Uma troca de lugar: os objetos com o mesmo nome agora são outros, e a posição guardada não vale para eles.
#[derive(Default)]
struct Move {
    reloads: Vec<Row>,
    next_load: Vec<Row>,
    /// O endereço dos objetos mudou, mesmo que nenhum pipeline dependa dele.
    left: bool,
}

impl Move {
    fn impact(&self) -> ConnectorImpact {
        let names = |rows: &[Row]| rows.iter().map(|r| reference(&r.pipeline)).collect();
        ConnectorImpact { reloads: names(&self.reloads), next_load: names(&self.next_load) }
    }
}

fn reference(p: &pipedeck_core::model::Pipeline) -> Reference {
    Reference { id: p.id.clone(), name: p.spec.name.clone() }
}

/// As duas configurações levam cada nome à mesma tabela.
fn same_objects(app: &App, before: &Connector, after: &Connector) -> Result<bool, ApiError> {
    let (spec, driver) = app.drivers.get(&before.kind)?;
    let at = |c: &Connector| {
        checks::place(spec, driver.as_ref(), &c.config).iter().map(|v| v.to_lowercase()).collect::<Vec<_>>()
    };
    let id = |c: &Connector| driver.object_id(&Config::from_values(c.config.clone()), "x");
    Ok(at(before) == at(after) && id(before) == id(after))
}

/// O que muda para cada pipeline quando a configuração de `before` vira `after`. Um objeto também muda de lugar quando
/// o nome dele passa a levar a outra tabela, como `orders` depois de trocar o esquema do conector.
async fn moving(
    app: &App,
    tx: &mut Tx,
    before: &Connector,
    after: &BTreeMap<String, String>,
) -> Result<Move, ApiError> {
    let (spec, driver) = app.drivers.get(&before.kind)?;
    let left = checks::place(spec, driver.as_ref(), &before.config) != checks::place(spec, driver.as_ref(), after);
    let (old, new) = (Config::from_values(before.config.clone()), Config::from_values(after.clone()));
    let mut out = Move { left, ..Move::default() };
    for pipeline in &before.pipelines {
        let row = pipelines::find(&app.db, tx, &pipeline.id).await?;
        let p = &row.pipeline;
        let renamed = p.spec.streams.iter().any(|s| {
            let name = if before.role == Role::Source { &s.source } else { &s.target };
            driver.object_id(&old, name) != driver.object_id(&new, name)
        });
        // Quem nunca teve uma carga ainda vai copiar tudo.
        let Some(load) = p.status.load.as_ref().filter(|_| (left || renamed) && !row.deleting) else { continue };
        if p.spec.sync.mode == SyncMode::Continuous || load.state == LoadState::Running {
            out.reloads.push(row);
        } else {
            out.next_load.push(row);
        }
    }
    Ok(out)
}

/// Abre a carga nova de cada pipeline e conta a eles o motivo. Devolve o que ficou no lugar antigo, para a auditoria.
async fn relocate(app: &App, tx: &mut Tx, before: &Connector, moved: &Move) -> Result<Vec<Change>, ApiError> {
    let driver = app.drivers.driver(&before.kind)?;
    let old = Config::from_values(before.config.clone());
    let mut changes = Vec::new();
    for row in &moved.reloads {
        let p = &row.pipeline;
        let why = format!("O conector {} mudou de lugar.", before.name);
        pipelines::close_load(tx, &p.id, LoadState::Cancelled, None, &why).await?;
        pipelines::open_load(tx, &p.id, LoadTrigger::Person, false).await?;
        let mut events = vec![(Level::Warning, format!("{why} O pipeline vai copiar tudo de novo."))];
        // A limpeza da origem usa a configuração atual do conector, e ela não leva mais ao lugar antigo.
        if before.role == Role::Source && p.spec.sync.mode == SyncMode::Continuous && row.ran {
            for item in driver.leftovers(&old, &PipelineKey { id: p.id.clone(), slug: p.slug.clone() }) {
                events.push((
                    Level::Warning,
                    format!(
                        "{} {} pode ter ficado no endereço antigo de {}. Para apagar, rode lá: {}",
                        item.what, item.name, before.name, item.command
                    ),
                ));
                changes.push(Change {
                    field: format!("{} no endereço antigo", item.what),
                    before: item.name,
                    after: item.command,
                });
            }
        }
        for (level, text) in events {
            history::add_event(tx, &history::NewEvent::new(level, text).pipeline(&p.id, &p.spec.name)).await?;
        }
    }
    for row in &moved.next_load {
        let p = &row.pipeline;
        let scheduled = p.spec.sync.schedule.as_deref().is_some_and(|s| !s.trim().is_empty());
        let next = if scheduled {
            "A próxima carga da agenda copia tudo de novo."
        } else {
            "Este pipeline não tem agenda: peça uma carga para copiar tudo de novo."
        };
        let text = format!("O conector {} mudou de lugar. {next}", before.name);
        let event = history::NewEvent::new(Level::Warning, text).pipeline(&p.id, &p.spec.name);
        history::add_event(tx, &event).await?;
    }
    Ok(changes)
}

/// O que salvar isto faria com os pipelines. A tela pergunta antes de salvar.
pub(super) async fn impact(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Input(input): Input<SaveConnector>,
) -> Reply {
    let mut tx = app.db.snapshot().await?;
    let before = store::find(&mut tx, &id).await?;
    if input.kind != before.kind || input.role != before.role {
        return Err(ApiError::conflict("O tipo e o lado de um conector não mudam.").with_fix("Crie outro conector."));
    }
    ok(&moving(&app, &mut tx, &before, &filled(&input.config)).await?.impact())
}

pub(super) async fn update(
    State(app): State<Shared>,
    Path(id): Path<String>,
    caller: Caller,
    Input(input): Input<SaveConnector>,
) -> Reply {
    let mut tx = app.db.begin().await?;
    app.db.serialize(&mut tx, Lock::Resources).await?;
    let before = store::find(&mut tx, &id).await?;
    if input.kind != before.kind || input.role != before.role {
        return Err(ApiError::conflict("O tipo e o lado de um conector não mudam.").with_fix("Crie outro conector."));
    }
    let kept = kept_secrets(&mut tx, &app, &before, &input.secrets).await?;
    let (name, config) = accept(&app, &input, Some((&before.config, kept.clone())))?;
    let mut after = before.clone();
    after.name = name;
    after.description = input.description.trim().to_owned();
    after.secrets = config.secrets.keys().cloned().collect();
    after.config = config.values;
    let new_secrets = config.secrets != kept;
    let changed = new_secrets || after.config != before.config;
    if changed {
        after.status = ConnectorStatus::default();
    }
    after.updated_at = Utc::now();
    if let Saved::NameTaken = store::update(&mut tx, &after, changed).await? {
        return Err(name_taken());
    }
    if new_secrets {
        store::save_secrets(&mut tx, &app.vault, &id, &config.secrets).await?;
    }
    for pipeline in &before.pipelines {
        lease::hold(&app.db, &mut tx, &lease::pipeline(&pipeline.id)).await?;
    }
    if before.role == Role::Destination && !same_objects(&app, &before, &after)? {
        for pipeline in &before.pipelines {
            let row = pipelines::find(&app.db, &mut tx, &pipeline.id).await?;
            if !row.deleting
                && let Some(clash) =
                    checks::clash(&app.drivers, &mut tx, &row.pipeline.spec, Some(&pipeline.id), &after).await?
            {
                let message = format!("Neste endereço, {} dividiria uma tabela. {}", pipeline.name, clash.message);
                return Err(ApiError::conflict(message).with_fix(checks::CLASH_FIX));
            }
        }
    }
    let mut moved = moving(&app, &mut tx, &before, &after.config).await?;
    let vouched = input.same_place == Some(true) && (moved.left || moved.impact() != ConnectorImpact::default());
    if vouched {
        moved = Move::default();
    }
    if moved.left && before.role == Role::Source {
        // A limpeza que falta iria ao servidor novo, e o que ela apagaria no antigo ficaria lá.
        let mut busy = store::has_cleanup(&mut tx, &id).await?;
        for pipeline in &before.pipelines {
            busy |= pipelines::find(&app.db, &mut tx, &pipeline.id).await?.deleting;
        }
        if busy {
            return Err(ApiError::conflict("O Pipedeck ainda limpa o endereço que este conector usa agora.").with_fix(
                "Espere um pouco e salve de novo. Se o endereço novo leva ao mesmo lugar, confirme isso ao salvar.",
            ));
        }
    }
    let left_behind = relocate(&app, &mut tx, &before, &moved).await?;
    if changed {
        // Um pipeline que parou por causa deste conector tenta de novo com o que a pessoa consertou.
        for pipeline in &after.pipelines {
            crate::run::retry_failed(&mut tx, &app.db, &pipeline.id).await?;
        }
    }
    let mut diff = changes(&before.config, &after.config);
    if before.name != after.name {
        diff.extend(changes(&serde_json::json!({"name": before.name}), &serde_json::json!({"name": after.name})));
    }
    let names: std::collections::BTreeSet<&String> = kept.keys().chain(config.secrets.keys()).collect();
    diff.extend(names.into_iter().filter(|n| kept.get(*n) != config.secrets.get(*n)).map(|n| secret_change(n)));
    diff.extend(left_behind);
    let target = Reference { id: id.clone(), name: after.name.clone() };
    let mut did = format!("mudou o conector {}", target.name);
    match moved.reloads.len() {
        0 if vouched => did.push_str(" e disse que ele ainda leva ao mesmo lugar"),
        0 => {}
        1 => did.push_str(", e 1 pipeline vai copiar tudo de novo"),
        n => did.push_str(&format!(", e {n} pipelines vão copiar tudo de novo")),
    }
    let record = Record { action: "connector.update", did, target: Some(&target), changes: diff };
    caller.record(&mut tx, record, |e| e.connector(&target.id, &target.name)).await?;
    tx.commit().await?;
    ok(&SavedConnector { connector: after, impact: moved.impact() })
}

/// Com `force=true`, o conector sai mesmo que uma limpeza ainda espere por ele. A origem pode nunca mais voltar.
pub(super) async fn delete(State(app): State<Shared>, Path(id): Path<String>, query: Query, caller: Caller) -> Reply {
    let force = query.get("force").is_some_and(|v| v == "true");
    // A rota vale para o editor. O perfil desta variante só dá para conferir aqui.
    if force && caller.who.role != AccessRole::Admin {
        return Err(ApiError::forbidden("Esta ação pede o perfil admin.")
            .with_fix("Peça a um admin, ou apague sem force e espere a origem responder."));
    }
    let mut tx = app.db.begin().await?;
    app.db.serialize(&mut tx, Lock::Resources).await?;
    let connector = store::find(&mut tx, &id).await?;
    if !connector.pipelines.is_empty() {
        let names: Vec<&str> = connector.pipelines.iter().take(3).map(|p| p.name.as_str()).collect();
        return Err(ApiError::conflict(format!("Este conector está em uso por {}.", names.join(", ")))
            .with_fix("Troque o conector destes pipelines ou apague os pipelines antes."));
    }
    if !force && store::has_cleanup(&mut tx, &id).await? {
        return Err(ApiError::conflict("O Pipedeck ainda limpa esta origem.").with_fix(
            "Espere um pouco e confira se a origem responde. Se ela não volta, um admin apaga o conector à força.",
        ));
    }
    let done = if force {
        run::force_cleanups(&mut tx, &app.drivers, &connector).await?
    } else {
        ForcedDelete { leftovers: Vec::new() }
    };
    store::delete(&mut tx, &id).await?;
    let target = Reference { id, name: connector.name };
    let (action, did) = if force {
        ("connector.force_delete", format!("apagou à força o conector {}", target.name))
    } else {
        ("connector.delete", format!("apagou o conector {}", target.name))
    };
    let (changes, notices) = left_behind(&done);
    let record = Record { action, did, target: Some(&target), changes };
    caller.record(&mut tx, record, |e| e.connector(&target.id, &target.name)).await?;
    for text in notices {
        let event = NewEvent::new(Level::Warning, text).connector(&target.id, &target.name);
        history::add_event(&mut tx, &event).await?;
    }
    tx.commit().await?;
    if force { ok(&done) } else { empty(StatusCode::NO_CONTENT) }
}

/// Uma vez para falar com o sistema da pessoa. Quem abre muitas ao mesmo tempo espera.
pub(super) fn turn(app: &App) -> Result<tokio::sync::OwnedSemaphorePermit, ApiError> {
    app.slow.clone().try_acquire_owned().map_err(|_| {
        ApiError::new(StatusCode::TOO_MANY_REQUESTS, "Há consultas demais ao mesmo tempo.")
            .with_fix("Espere alguns segundos e tente de novo.")
    })
}

async fn run_test(driver: &dyn Driver, role: Role, config: &Config) -> TestResult {
    let began = Instant::now();
    let checks =
        tokio::time::timeout(DEADLINE, driver.check(role, config, &CheckScope::default())).await.unwrap_or_else(|_| {
            vec![Check::failed(
                "Resposta",
                "O sistema não respondeu a tempo.",
                "Confira o endereço, a porta e o firewall.",
            )]
        });
    TestResult {
        ok: checks.iter().all(|c| c.state != CheckState::Failed),
        checks,
        took_ms: u64::try_from(began.elapsed().as_millis()).unwrap_or(u64::MAX),
    }
}

/// Deixa na auditoria quem mandou o Pipedeck conectar, e aonde. Vem antes do teste: um teste que não termina também conta.
async fn audit_test(
    app: &App,
    caller: &Caller,
    driver: &dyn Driver,
    kind: &str,
    config: &Config,
    saved: Option<&Reference>,
) -> Result<(), ApiError> {
    let fields = driver.address_fields();
    let place: BTreeMap<&str, &str> =
        config.values.iter().map(|(k, v)| (k.as_str(), v.as_str())).filter(|(k, _)| fields.contains(k)).collect();
    let did = match saved {
        Some(connector) => format!("testou o conector {} ({kind})", connector.name),
        None => format!("testou um conector novo ({kind})"),
    };
    let changes = changes(&BTreeMap::new(), &place);
    let mut tx = app.db.begin().await?;
    caller.audit(&mut tx, Record { action: "connector.test", did, target: saved, changes }).await?;
    tx.commit().await?;
    Ok(())
}

pub(super) async fn test_draft(State(app): State<Shared>, caller: Caller, Input(input): Input<TestConnector>) -> Reply {
    let _turn = turn(&app)?;
    let (spec, driver) = app.drivers.get(&input.kind).map_err(|e| ApiError::field("kind", e.message))?;
    check_role(spec, input.role)?;
    let saved = match input.id.as_deref().filter(|id| !id.is_empty()) {
        None => None,
        Some(id) => {
            let mut connection = app.db.read().acquire().await?;
            let connector = store::find(&mut connection, id).await?;
            if connector.kind != input.kind {
                return Err(ApiError::conflict("O tipo de um conector não muda.").with_fix("Crie outro conector."));
            }
            let secrets = kept_secrets(&mut connection, &app, &connector, &input.secrets).await?;
            Some((connector, secrets))
        }
    };
    let config = assemble(
        spec,
        driver.as_ref(),
        &input.config,
        &input.secrets,
        saved.as_ref().map(|(connector, secrets)| (&connector.config, secrets.clone())),
    )
    .map_err(ApiError::fields)?;
    let problems = driver.validate(input.role, &config);
    if !problems.is_empty() {
        return Err(ApiError::fields(problems));
    }
    let target = saved.as_ref().map(|(c, _)| Reference { id: c.id.clone(), name: c.name.clone() });
    audit_test(&app, &caller, driver.as_ref(), &input.kind, &config, target.as_ref()).await?;
    ok(&run_test(driver.as_ref(), input.role, &config).await)
}

pub(super) async fn test_saved(State(app): State<Shared>, Path(id): Path<String>, caller: Caller) -> Reply {
    let _turn = turn(&app)?;
    let ready = store::ready(&mut *app.db.read().acquire().await?, &app.vault, &id).await?;
    let driver = app.drivers.driver(&ready.connector.kind)?;
    let target = Reference { id: ready.connector.id.clone(), name: ready.connector.name.clone() };
    audit_test(&app, &caller, driver.as_ref(), &ready.connector.kind, &ready.config, Some(&target)).await?;
    let result = run_test(driver.as_ref(), ready.connector.role, &ready.config).await;
    let worst = |state: CheckState| result.checks.iter().find(|c| c.state == state);
    let (state, message) = match (worst(CheckState::Failed), worst(CheckState::Warning)) {
        (Some(check), _) => (ConnectorState::Failed, check.message.clone()),
        (None, Some(check)) => (ConnectorState::Warning, check.message.clone()),
        (None, None) => (ConnectorState::Ok, String::new()),
    };
    let status = ConnectorStatus { state, message, checked_at: Some(Utc::now()), checks: result.checks.clone() };
    store::set_status(&app.db, &id, ready.revision, &status).await?;
    ok(&result)
}

pub(super) async fn objects(State(app): State<Shared>, Path(id): Path<String>) -> Reply {
    let _turn = turn(&app)?;
    let ready = store::ready(&mut *app.db.read().acquire().await?, &app.vault, &id).await?;
    let driver = app.drivers.driver(&ready.connector.kind)?;
    let mut items = tokio::time::timeout(DEADLINE, driver.discover(&ready.config))
        .await
        .unwrap_or_else(|_| Err(pipedeck_core::Error::unavailable("O sistema não respondeu a tempo.")))
        .map_err(ApiError::upstream)?;
    let truncated = items.len() >= MAX_OBJECTS;
    items.truncate(MAX_OBJECTS);
    ok(&Objects { items, truncated })
}
