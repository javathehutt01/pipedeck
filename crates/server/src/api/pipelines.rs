//! Pipelines: criar, mudar, operar e olhar o que passou.

use axum::{
    extract::{Path, State},
    http::StatusCode,
};
use chrono::Utc;
use pipedeck_core::{
    ChangeBatch, Config, Error,
    api::{
        Change, CreatePipeline, DeadLetterAction, DeadLetterDecided, DeadLetterDecision, ForcedDelete, PipelineAction,
        PreviewRequest, UpdatePipeline,
    },
    model::{
        AccessRole, Level, LoadState, LoadTrigger, Phase, Pipeline, PipelineSpec, Reference, Role, SyncMode, Want,
    },
};

use super::{
    ApiError, Caller, Input, Query, Record, Reply, Shared, changes, connectors::turn, empty, json, ok, overview::range,
};
use crate::{
    App, checks,
    db::{Lock, Tx},
    lease, run, schedule,
    store::{
        connectors::{self, Saved},
        history,
        pipelines::{self as store, NewPipeline, Row},
        settings,
    },
};

const DEADLINE: std::time::Duration = std::time::Duration::from_secs(45);

/// Quem pode ver o conteúdo dos registros. O leitor nunca vê; o editor, só se a plataforma permite.
async fn sees_records(app: &App, caller: &Caller) -> Result<bool, ApiError> {
    Ok(match caller.who.role {
        AccessRole::Admin => true,
        AccessRole::Viewer => false,
        AccessRole::Editor => settings::load(&mut *app.db.read().acquire().await?).await?.editors_see_records,
    })
}

fn no_records() -> ApiError {
    ApiError::forbidden("Nesta plataforma, só um admin vê o conteúdo dos registros.")
        .with_fix("Um admin pode mudar isto em Configurações.")
}

fn reference(p: &Pipeline) -> Reference {
    Reference { id: p.id.clone(), name: p.spec.name.clone() }
}

pub(super) async fn list(State(app): State<Shared>) -> Reply {
    let rows = store::list(&app.db).await?;
    ok(&rows.iter().map(|r| &r.pipeline).collect::<Vec<_>>())
}

pub(super) async fn get(State(app): State<Shared>, Path(id): Path<String>) -> Reply {
    ok(&store::get(&app.db, &id).await?.pipeline)
}

pub(super) async fn validate(State(app): State<Shared>, query: Query, Input(spec): Input<PipelineSpec>) -> Reply {
    let _turn = turn(&app)?;
    ok(&checks::validate(&app, &spec, query.get("id").map(String::as_str)).await?)
}

fn name_taken() -> ApiError {
    let mut error = ApiError::field("name", "Já existe um pipeline com este nome.");
    error.status = StatusCode::CONFLICT;
    error
}

/// Confere o que dá para conferir sem sair daqui, na transação que vai gravar. `before` é o pipeline que já existe.
async fn accept(app: &App, tx: &mut Tx, spec: &mut PipelineSpec, before: Option<&Pipeline>) -> Result<(), ApiError> {
    spec.name = spec.name.trim().to_owned();
    let source = connectors::find(tx, &spec.source_id).await.ok();
    let destination = connectors::find(tx, &spec.destination_id).await.ok();
    let problems = checks::problems(&app.drivers, spec, source.as_ref(), destination.as_ref());
    if !problems.is_empty() {
        return Err(ApiError::fields(problems));
    }
    let Some(destination) = destination else { return Ok(()) };
    let Some(clash) = checks::clash(&app.drivers, tx, spec, before.map(|p| p.id.as_str()), &destination).await? else {
        return Ok(());
    };
    // Uma versão anterior deixava salvar os dois ligados. Quem desliga um de cada vez precisa conseguir salvar o primeiro.
    let settles = before.is_some_and(|p| {
        let held = |i: &usize| p.spec.streams.iter().any(|s| s.target == spec.streams[*i].target);
        !spec.sync.mirror_deletes && p.spec.destination_id == spec.destination_id && clash.shared.iter().all(held)
    });
    if settles {
        return Ok(());
    }
    let field = |i: &usize| (format!("streams.{i}.target"), clash.message.clone());
    let mut error = ApiError::fields(clash.shared.iter().map(field)).with_fix(checks::CLASH_FIX);
    error.body.message.clone_from(&clash.message);
    Err(error)
}

/// Uma carga nova limpa o destino, e a tabela pode ser de outro pipeline também.
async fn alone(app: &App, tx: &mut Tx, p: &Pipeline) -> Result<(), ApiError> {
    let destination = connectors::find(tx, &p.spec.destination_id).await?;
    match checks::clash(&app.drivers, tx, &p.spec, Some(&p.id), &destination).await? {
        Some(clash) => Err(ApiError::conflict(clash.message).with_fix(checks::CLASH_FIX)),
        None => Ok(()),
    }
}

pub(super) async fn create(State(app): State<Shared>, caller: Caller, Input(input): Input<CreatePipeline>) -> Reply {
    let mut spec = input.spec;
    let mut tx = app.db.begin().await?;
    app.db.serialize(&mut tx, Lock::Resources).await?;
    accept(&app, &mut tx, &mut spec, None).await?;
    let id = uuid::Uuid::now_v7().to_string();
    let new = NewPipeline {
        id: &id,
        slug: &store::new_slug(&spec.name),
        spec: &spec,
        want: Want::Stopped,
        next_run: None,
        created_by: &caller.who.name,
    };
    if let Saved::NameTaken = store::insert(&mut tx, &new).await? {
        return Err(name_taken());
    }
    if input.start {
        run::start(&mut tx, &id, &spec).await?;
    }
    let target = Reference { id: id.clone(), name: spec.name.clone() };
    let did = if input.start { "criou e iniciou" } else { "criou" };
    let record = Record {
        action: "pipeline.create",
        did: format!("{did} o pipeline {}", spec.name),
        target: Some(&target),
        changes: changes(&serde_json::Value::Null, &serde_json::to_value(&spec).unwrap_or_default()),
    };
    caller.record(&mut tx, record, |e| e.pipeline(&target.id, &target.name)).await?;
    tx.commit().await?;
    json(StatusCode::CREATED, &store::get(&app.db, &id).await?.pipeline)
}

/// Acha o pipeline e tranca a posse dele: nenhum worker muda a situação no meio desta transação.
async fn hold(app: &App, tx: &mut Tx, id: &str) -> Result<Row, ApiError> {
    app.db.serialize(tx, Lock::Resources).await?;
    lease::hold(&app.db, tx, &lease::pipeline(id)).await?;
    Ok(store::find(&app.db, tx, id).await?)
}

/// O mesmo que [`hold`], para quem muda o pipeline: um que está sendo apagado não muda mais.
async fn take(app: &App, tx: &mut Tx, id: &str) -> Result<Row, ApiError> {
    let row = hold(app, tx, id).await?;
    if row.deleting {
        return Err(ApiError::conflict("Este pipeline está sendo apagado."));
    }
    Ok(row)
}

/// O mesmo que [`take`], para quem usa o pipeline como ele está. Um que esta versão não entende só para, muda ou some.
async fn take_known(app: &App, tx: &mut Tx, id: &str) -> Result<Row, ApiError> {
    let row = take(app, tx, id).await?;
    match row.unreadable {
        Some(e) => Err(ApiError::conflict(e.message).with_fix(e.fix.unwrap_or_default())),
        None => Ok(row),
    }
}

/// A mudança invalida a posição: a leitura começa de novo. Um objeto novo também pede isso, porque só uma carga copia o
/// que ele já tem.
///
/// Uma carga de batch em andamento recomeça com qualquer mudança no que ela lê ou grava. Metade com uma configuração e
/// metade com outra não é uma carga, e a limpeza no fim apagaria as linhas que a primeira metade gravou sem marca.
fn restarts(before: &Pipeline, after: &PipelineSpec) -> bool {
    let loading = before.status.load.as_ref().is_some_and(|l| l.state == LoadState::Running);
    let before = &before.spec;
    before.source_id != after.source_id
        || before.destination_id != after.destination_id
        || before.sync.mode != after.sync.mode
        || after.streams.iter().any(|s| !before.streams.contains(s))
        || (loading
            && after.sync.mode == SyncMode::Batch
            && (before.sync.mirror_deletes != after.sync.mirror_deletes
                || before.steps != after.steps
                || before.streams != after.streams
                || before.source_options != after.source_options
                || before.destination_options != after.destination_options))
}

pub(super) async fn update(
    State(app): State<Shared>,
    Path(id): Path<String>,
    caller: Caller,
    Input(input): Input<UpdatePipeline>,
) -> Reply {
    let mut spec = input.spec;
    let mut tx = app.db.begin().await?;
    let row = take(&app, &mut tx, &id).await?;
    // O que esta versão não entendia pode ter mudado o que a posição quer dizer.
    let relearn = row.unreadable.is_some() && row.pipeline.status.load.is_some();
    let before = row.pipeline;
    if before.revision != input.revision {
        return Err(ApiError::conflict("Outra pessoa salvou este pipeline depois que você abriu.")
            .with_fix("Abra de novo, confira o que mudou e refaça a sua mudança."));
    }
    accept(&app, &mut tx, &mut spec, Some(&before)).await?;
    let leaves_source = before.spec.source_id != spec.source_id
        || (before.spec.sync.mode == SyncMode::Continuous && spec.sync.mode == SyncMode::Batch);
    if (leaves_source || before.spec.sync.mode != spec.sync.mode) && store::has_cleanup(&mut tx, &id).await? {
        return Err(ApiError::conflict("O Pipedeck ainda limpa a origem que este pipeline usava antes.")
            .with_fix("Espere um pouco e salve de novo. Se continuar, confira se aquela origem responde."));
    }
    let now = Utc::now();
    let next_run = if before.want == Want::Running { schedule::next_run(&spec, now, false)? } else { None };
    if let Saved::NameTaken = store::update(&mut tx, &id, &spec, next_run).await? {
        return Err(name_taken());
    }
    if leaves_source {
        store::add_cleanup(&mut tx, &before, &before.spec.source_id, before.revision + 1).await?;
    }
    if relearn || restarts(&before, &spec) {
        let open = store::close_load(&mut tx, &id, LoadState::Cancelled, None, "O pipeline mudou.").await?;
        // Um contínuo que nunca começou ganha a primeira carga quando alguém iniciar. Em batch, a próxima já é inteira.
        if open || (spec.sync.mode == SyncMode::Continuous && before.status.load.is_some()) {
            store::open_load(&mut tx, &id, LoadTrigger::Person, false).await?;
        }
    }
    if before.want == Want::Running {
        run::resume(&mut tx, &id, &spec, before.status.phase == Phase::Failed).await?;
    }
    let target = Reference { id: id.clone(), name: spec.name.clone() };
    let record = Record {
        action: "pipeline.update",
        did: format!("mudou o pipeline {}", spec.name),
        target: Some(&target),
        changes: changes(&before.spec, &spec),
    };
    caller.record(&mut tx, record, |e| e.pipeline(&target.id, &target.name)).await?;
    tx.commit().await?;
    ok(&store::get(&app.db, &id).await?.pipeline)
}

pub(super) async fn delete(State(app): State<Shared>, Path(id): Path<String>, query: Query, caller: Caller) -> Reply {
    if query.get("force").is_some_and(|v| v == "true") {
        return force_delete(&app, &id, &caller).await;
    }
    let mut tx = app.db.begin().await?;
    let before = take(&app, &mut tx, &id).await?.pipeline;
    store::close_load(&mut tx, &id, LoadState::Cancelled, None, "O pipeline foi apagado.").await?;
    store::mark_deleting(&mut tx, &id).await?;
    let target = reference(&before);
    let did = format!("mandou apagar o pipeline {}", target.name);
    let record = Record { action: "pipeline.delete", did, target: Some(&target), changes: Vec::new() };
    caller.record(&mut tx, record, |e| e.pipeline(&target.id, &target.name)).await?;
    tx.commit().await?;
    empty(StatusCode::ACCEPTED)
}

/// O que ficou nas origens, para a auditoria e para os eventos.
pub(super) fn left_behind(done: &ForcedDelete) -> (Vec<Change>, Vec<String>) {
    let items = done.leftovers.iter().flat_map(|s| s.items.iter().map(move |item| (&s.connector.name, item)));
    items
        .map(|(connector, item)| {
            let change = Change {
                field: format!("{} em {connector}", item.what),
                before: item.name.clone(),
                after: item.command.clone(),
            };
            let notice = format!(
                "{} {} pode ter ficado em {connector}. Para apagar, rode lá: {}",
                item.what, item.name, item.command
            );
            (change, notice)
        })
        .unzip()
}

/// Apaga agora, mesmo que a origem não responda. O que pode ter ficado nela vai para a auditoria e para um evento, porque
/// depois disto o Pipedeck não sabe mais que aquilo existe.
async fn force_delete(app: &App, id: &str, caller: &Caller) -> Reply {
    // A rota vale para o editor. O perfil desta variante só dá para conferir aqui.
    if caller.who.role != AccessRole::Admin {
        return Err(ApiError::forbidden("Esta ação pede o perfil admin.")
            .with_fix("Peça a um admin, ou apague sem force e espere a origem responder."));
    }
    let mut tx = app.db.begin().await?;
    let row = hold(app, &mut tx, id).await?;
    let done = run::force_delete(&mut tx, &app.drivers, &row).await?;
    let target = reference(&row.pipeline);
    let (changes, notices) = left_behind(&done);
    let did = format!("apagou à força o pipeline {}", target.name);
    let record = Record { action: "pipeline.force_delete", did, target: Some(&target), changes };
    caller.record(&mut tx, record, |e| e.pipeline(&target.id, &target.name)).await?;
    for text in notices {
        let event = history::NewEvent::new(Level::Warning, text).pipeline(&target.id, &target.name);
        history::add_event(&mut tx, &event).await?;
    }
    tx.commit().await?;
    ok(&done)
}

pub(super) async fn act(
    State(app): State<Shared>,
    Path((id, action)): Path<(String, String)>,
    query: Query,
    caller: Caller,
) -> Reply {
    let action: PipelineAction = serde_json::from_value(serde_json::Value::String(action))
        .map_err(|_| ApiError::new(StatusCode::NOT_FOUND, "Esta ação não existe."))?;
    // Uma pessoa leu quantas linhas a limpeza apagaria e confirmou.
    let confirmed = query.get("confirm_sweep").is_some_and(|v| v == "true");
    let mut tx = app.db.begin().await?;
    let stops = action == PipelineAction::Stop;
    let row = if stops { take(&app, &mut tx, &id).await? } else { take_known(&app, &mut tx, &id).await? };
    let p = &row.pipeline;
    let batch = p.spec.sync.mode == SyncMode::Batch;
    let (name, did) = match action {
        PipelineAction::Start => {
            if p.want == Want::Running && p.status.phase != Phase::Failed {
                return ok(p);
            }
            alone(&app, &mut tx, p).await?;
            run::start(&mut tx, &id, &p.spec).await?;
            ("pipeline.start", "iniciou")
        }
        PipelineAction::Stop => {
            if p.want == Want::Stopped {
                return ok(p);
            }
            run::stop(&mut tx, &id, &p.spec, row.owned).await?;
            ("pipeline.stop", "parou")
        }
        PipelineAction::Run => {
            if !batch {
                return Err(ApiError::conflict("Um pipeline contínuo já segue as mudanças.")
                    .with_fix("Para copiar tudo de novo, refaça a carga."));
            }
            if p.want == Want::Stopped {
                return Err(ApiError::conflict("Este pipeline está parado.").with_fix("Inicie o pipeline antes."));
            }
            if p.status.load.as_ref().is_some_and(|l| l.state == LoadState::Running) {
                return Err(ApiError::conflict("Já há uma carga em andamento.").with_fix("Espere ela terminar."));
            }
            alone(&app, &mut tx, p).await?;
            store::open_load(&mut tx, &id, LoadTrigger::Person, confirmed).await?;
            store::retry_now(&mut tx, &id).await?;
            ("pipeline.run", "pediu uma carga para")
        }
        PipelineAction::Reload => {
            alone(&app, &mut tx, p).await?;
            store::close_load(&mut tx, &id, LoadState::Cancelled, None, "Alguém pediu para refazer a carga.").await?;
            store::open_load(&mut tx, &id, LoadTrigger::Person, confirmed).await?;
            store::retry_now(&mut tx, &id).await?;
            store::set_want(&mut tx, &id, Want::Running, schedule::next_run(&p.spec, Utc::now(), true)?).await?;
            ("pipeline.reload", "mandou refazer a carga de")
        }
        PipelineAction::Verify => {
            if let Some(problem) = checks::cannot_verify(&app.drivers, p) {
                return Err(ApiError::conflict(problem));
            }
            if !store::open_verification(&mut tx, &id, caller.name()).await? {
                return Err(ApiError::conflict("Já há uma verificação em andamento."));
            }
            ("pipeline.verify", "pediu a verificação de")
        }
    };
    let target = reference(p);
    let record =
        Record { action: name, did: format!("{did} {}", target.name), target: Some(&target), changes: Vec::new() };
    caller.record(&mut tx, record, |e| e.pipeline(&target.id, &target.name)).await?;
    tx.commit().await?;
    ok(&store::get(&app.db, &id).await?.pipeline)
}

/// Um pipeline que não existe é 404, e não uma lista vazia.
async fn exists(app: &App, id: &str) -> Result<Pipeline, ApiError> {
    Ok(store::get(&app.db, id).await?.pipeline)
}

pub(super) async fn samples(State(app): State<Shared>, Path(id): Path<String>, query: Query) -> Reply {
    let (span, bucket) = range(&query)?;
    exists(&app, &id).await?;
    ok(&history::samples(&app.db, Some(&id), span, bucket).await?)
}

pub(super) async fn loads(State(app): State<Shared>, Path(id): Path<String>) -> Reply {
    exists(&app, &id).await?;
    ok(&store::loads(&app.db, &id).await?)
}

pub(super) async fn records(State(app): State<Shared>, Path(id): Path<String>, caller: Caller) -> Reply {
    if !sees_records(&app, &caller).await? {
        return Err(no_records());
    }
    exists(&app, &id).await?;
    ok(&store::records(&app.db, &id).await?)
}

pub(super) async fn logs(State(app): State<Shared>, Path(id): Path<String>, query: Query) -> Reply {
    exists(&app, &id).await?;
    ok(&history::logs(&app.db, &id, query.get("cursor").map(String::as_str)).await?)
}

pub(super) async fn dead_letters(
    State(app): State<Shared>,
    Path(id): Path<String>,
    query: Query,
    caller: Caller,
) -> Reply {
    exists(&app, &id).await?;
    let state = query.get("state").map(String::as_str).filter(|s| !s.is_empty());
    if state.is_some_and(|s| !["waiting", "resending", "resent", "superseded", "discarded"].contains(&s)) {
        return Err(ApiError::field("state", "Este estado não existe."));
    }
    let content = sees_records(&app, &caller).await?;
    ok(&store::dead_letters(&app.db, &id, state, query.get("cursor").map(String::as_str), content).await?)
}

pub(super) async fn decide(
    State(app): State<Shared>,
    Path(id): Path<String>,
    caller: Caller,
    Input(input): Input<DeadLetterDecision>,
) -> Reply {
    let content = sees_records(&app, &caller).await?;
    if input.all == !input.ids.is_empty() {
        return Err(ApiError::field("ids", "Escolha os registros ou mande all, e não os dois."));
    }
    if input.ids.len() > 1_000 {
        return Err(ApiError::field("ids", "Escolha até 1.000 registros por vez, ou mande all."));
    }
    let mut fix = None;
    if !input.changes.is_empty() {
        let ([one], DeadLetterAction::Resend) = (&input.ids[..], input.action) else {
            return Err(ApiError::field("changes", "O conserto vale para um registro só, com o reenvio."));
        };
        if !content {
            return Err(no_records());
        }
        // A origem pode demorar, e por isso a pergunta vem antes da transação.
        let p = store::get(&app.db, &id).await?.pipeline;
        fix = Some((one, p.revision, key_columns(&app, &p, one).await?));
    }
    let mut tx = app.db.begin().await?;
    let p = take_known(&app, &mut tx, &id).await?.pipeline;
    let mut fixed = Vec::new();
    if let Some((one, revision, keys)) = fix {
        if p.revision != revision {
            return Err(ApiError::conflict("O pipeline mudou durante o conserto.").with_fix("Tente de novo."));
        }
        fixed = repair(&mut tx, &p, one, &keys, &input.changes).await?;
    }
    let state = match input.action {
        DeadLetterAction::Resend => "resending",
        DeadLetterAction::Discard => "discarded",
    };
    let which = match &input.until {
        _ if !input.all => store::Which::Ids(&input.ids),
        None => store::Which::All,
        Some(newest) => store::Which::Until(newest),
    };
    let store::Decided { chosen, along } = store::decide(&mut tx, &id, which, state, caller.name()).await?;
    if chosen == 0 && !input.all {
        return Err(ApiError::conflict("Estes registros já têm uma decisão.").with_fix("Atualize a lista."));
    }
    if chosen > 0 {
        let target = reference(&p);
        let (action, verb) = match input.action {
            DeadLetterAction::Resend => ("dead_letter.resend", "mandou reenviar"),
            DeadLetterAction::Discard => ("dead_letter.discard", "descartou"),
        };
        let noun = if chosen == 1 { "registro" } else { "registros" };
        let more = match along {
            0 => String::new(),
            1 => " e 1 mais antigo da mesma linha".to_owned(),
            n => format!(" e {n} mais antigos das mesmas linhas"),
        };
        let did = format!("{verb} {chosen} {noun}{more} de {}", target.name);
        // O nome da coluna basta. O valor de um registro não vai para a auditoria.
        let changes = fixed.iter().map(|column| super::admin::secret_change(column)).collect();
        let record = Record { action, did, target: Some(&target), changes };
        caller.record(&mut tx, record, |e| e.pipeline(&target.id, &target.name)).await?;
    }
    tx.commit().await?;
    ok(&DeadLetterDecided { page: store::dead_letters(&app.db, &id, None, None, content).await?, along })
}

/// As colunas da origem que formam a chave da linha deste registro. O registro recusado tem os nomes da origem, e as
/// chaves do pipeline têm os nomes de depois das etapas.
async fn key_columns(app: &App, p: &Pipeline, id: &str) -> Result<Vec<String>, ApiError> {
    let letter = store::dead_letter_by_id(&mut *app.db.read().acquire().await?, &p.id, id).await?;
    let Some(stream) = p.spec.streams.iter().find(|s| s.source == letter.stream) else {
        return Err(ApiError::conflict(format!("O pipeline não tem mais {}.", letter.stream)));
    };
    if !p.spec.steps.iter().any(|s| s.enabled && (s.streams.is_empty() || s.streams.contains(&stream.source))) {
        return Ok(stream.keys.clone());
    }
    let turn = turn(app)?;
    let ready = connectors::ready(&mut *app.db.read().acquire().await?, &app.vault, &p.spec.source_id).await?;
    let options = Config::from_values(p.spec.source_options.clone());
    let schema = sample(app, &ready, &options, &stream.source, 20).await?.schema();
    let (steps, source, keys, mask_key) =
        (p.spec.steps.clone(), stream.source.clone(), stream.keys.clone(), app.mask_key.clone());
    let work = move || {
        let _turn = turn;
        pipedeck_engine::source_keys(&steps, &source, &keys, &schema, &mask_key)
    };
    let done = tokio::task::spawn_blocking(work).await;
    Ok(done.map_err(|_| Error::internal("A conferência da chave causou um defeito."))??)
}

/// Troca valores de um registro recusado. A chave não muda: ela diz qual linha do destino o reenvio grava.
async fn repair(
    tx: &mut Tx,
    p: &Pipeline,
    id: &str,
    keys: &[String],
    changes: &serde_json::Map<String, serde_json::Value>,
) -> Result<Vec<String>, ApiError> {
    let letter = store::dead_letter_by_id(tx, &p.id, id).await?;
    let mut record = letter.record.unwrap_or_default();
    let row =
        record.as_object_mut().ok_or_else(|| ApiError::conflict("Este registro não tem colunas para consertar."))?;
    let mut problems = Vec::new();
    for (column, value) in changes {
        if keys.contains(column) {
            problems.push((format!("changes.{column}"), "Esta coluna é da chave e não muda.".to_owned()));
        } else if let Some(slot) = row.get_mut(column) {
            *slot = value.clone();
        } else {
            problems.push((format!("changes.{column}"), "O registro não tem esta coluna.".to_owned()));
        }
    }
    if !problems.is_empty() {
        return Err(ApiError::fields(problems));
    }
    store::fix_record(tx, id, &record).await?;
    Ok(changes.keys().cloned().collect())
}

pub(super) async fn verifications(State(app): State<Shared>, Path(id): Path<String>, caller: Caller) -> Reply {
    exists(&app, &id).await?;
    let mut list = store::verifications(&app.db, &id).await?;
    if !sees_records(&app, &caller).await? {
        // Uma chave pode ser um CPF ou um e-mail.
        for stream in list.iter_mut().flat_map(|v| &mut v.streams) {
            stream.missing_keys.clear();
            stream.extra_keys.clear();
        }
    }
    ok(&list)
}

async fn sample(
    app: &App,
    ready: &connectors::Ready,
    options: &Config,
    stream: &str,
    limit: usize,
) -> Result<ChangeBatch, ApiError> {
    let driver = app.drivers.driver(&ready.connector.kind)?;
    tokio::time::timeout(DEADLINE, driver.sample(&ready.config, options, stream, limit))
        .await
        .unwrap_or_else(|_| Err(Error::unavailable("A origem não respondeu a tempo.")))
        .map_err(ApiError::upstream)
}

pub(super) async fn preview(State(app): State<Shared>, caller: Caller, Input(input): Input<PreviewRequest>) -> Reply {
    let turn = turn(&app)?;
    let ready = connectors::ready(&mut *app.db.read().acquire().await?, &app.vault, &input.source_id).await?;
    if ready.connector.role != Role::Source {
        return Err(ApiError::field("source_id", "Escolha um conector de entrada."));
    }
    let limit = input.limit.unwrap_or(20).clamp(1, 100) as usize;
    let options = Config::from_values(input.source_options);
    let sample = sample(&app, &ready, &options, &input.stream, limit).await?;
    let key = app.mask_key.clone();
    let steps = input.steps;
    let work = move || {
        // Ninguém interrompe esta conta. A vaga acaba com ela, e não com o pedido: senão, quem desiste e tenta de novo
        // empilharia contas sem limite.
        let _turn = turn;
        pipedeck_engine::preview(&steps, sample, &key)
    };
    let mut preview =
        tokio::task::spawn_blocking(work).await.map_err(|_| Error::internal("A prévia causou um defeito."))??;
    if !sees_records(&app, &caller).await? {
        preview.records.clear();
    }
    ok(&preview)
}
