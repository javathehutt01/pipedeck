//! A conferência de um pipeline: o que falta para ele rodar e o que preocupa.
//!
//! [`problems`] só olha o pedido e roda antes de toda gravação. [`validate`] também vai aos dois lados, e por isso só
//! roda quando a pessoa pede.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use futures::{StreamExt, stream};
use pipedeck_core::{
    Config, Error, Result,
    api::ValidationReport,
    catalog::{DriverSpec, Field},
    change::RESERVED_PREFIX,
    driver::{CheckScope, Driver, validate_fields},
    model::{Check, CheckState, Connector, Pipeline, PipelineSpec, Role, Step, SyncMode},
};

use sqlx::AnyConnection;

use crate::{App, drivers::Drivers, schedule::Schedule, store};

/// Quanto cada lado pode levar para responder.
const DEADLINE: Duration = Duration::from_secs(20);
/// Quanto a leitura das colunas de todos os objetos pode levar. Com um prazo por objeto, uma origem fora do ar e muitas
/// tabelas passariam do prazo da rota, e a pessoa não veria nenhum item.
const COLUMNS: Duration = Duration::from_secs(40);
/// Linhas lidas só para saber as colunas.
const SAMPLE: usize = 20;
/// Objetos olhados ao mesmo tempo, para não abrir muitas conexões na origem.
const PARALLEL: usize = 4;

fn options_problems(
    prefix: &str,
    spec: &DriverSpec,
    fields: &[Field],
    role: Role,
    config: &Config,
) -> Vec<(String, String)> {
    let spec = DriverSpec { fields: fields.to_vec(), ..spec.clone() };
    validate_fields(&spec, role, config).into_iter().map(|(field, text)| (format!("{prefix}.{field}"), text)).collect()
}

/// O nome completo de um objeto. `orders` e `public.orders` podem ser a mesma tabela, e só o conector sabe.
fn object_id(drivers: &Drivers, connector: Option<&Connector>, name: &str) -> String {
    let known = connector.and_then(|c| Some((c, drivers.driver(&c.kind).ok()?)));
    known.map_or_else(
        || name.trim().to_owned(),
        |(c, driver)| driver.object_id(&Config::from_values(c.config.clone()), name),
    )
}

/// Os problemas do pedido, por campo, sem ir à rede.
pub fn problems(
    drivers: &Drivers,
    spec: &PipelineSpec,
    source: Option<&Connector>,
    destination: Option<&Connector>,
) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    let mut add = |field: &str, text: String| out.push((field.to_owned(), text));
    if spec.name.trim().is_empty() || spec.name.chars().count() > 80 || spec.name.chars().any(char::is_control) {
        add("name", "Escreva um nome com até 80 letras.".into());
    }
    if spec.description.chars().count() > 500 {
        add("description", "Use até 500 letras.".into());
    }
    if spec.streams.is_empty() {
        add("streams", "Escolha pelo menos um objeto da entrada.".into());
    }
    let (mut sources, mut read, mut targets) = (HashSet::new(), HashSet::new(), HashSet::new());
    for (i, s) in spec.streams.iter().enumerate() {
        sources.insert(s.source.as_str());
        let target = object_id(drivers, destination, &s.target);
        if s.source.trim().is_empty() {
            add(&format!("streams.{i}.source"), "Escolha o objeto da entrada.".into());
        } else if !read.insert(object_id(drivers, source, &s.source)) {
            add(&format!("streams.{i}.source"), format!("{} aparece duas vezes.", s.source));
        }
        if s.target.trim().is_empty() {
            add(&format!("streams.{i}.target"), "Escreva o nome no destino.".into());
        } else if [&s.target, &target]
            .iter()
            .any(|t| t.to_lowercase().split('.').any(|p| p.starts_with(RESERVED_PREFIX)))
        {
            add(&format!("streams.{i}.target"), format!("O começo {RESERVED_PREFIX} é do Pipedeck."));
        } else if !targets.insert(target) {
            add(&format!("streams.{i}.target"), format!("Dois objetos gravam em {}.", s.target));
        }
        if s.keys.iter().any(|k| k.trim().is_empty()) || s.keys.iter().collect::<HashSet<_>>().len() != s.keys.len() {
            add(&format!("streams.{i}.keys"), "A chave tem uma coluna vazia ou repetida.".into());
        }
    }
    let kinds: HashSet<String> = pipedeck_engine::steps().into_iter().map(|s| s.kind).collect();
    let mut ids = HashSet::new();
    for step in &spec.steps {
        let field = format!("steps.{}", step.id);
        if step.id.is_empty() || !ids.insert(step.id.as_str()) {
            add(&field, "Cada etapa precisa de um id só dela.".into());
        }
        if !kinds.contains(&step.kind) {
            add(&field, format!("O tipo de etapa {} não existe.", step.kind));
        }
        if let Some(name) = step.streams.iter().find(|name| !sources.contains(name.as_str())) {
            add(&field, format!("A etapa vale para {name}, que não está neste pipeline."));
        }
    }
    if spec.sync.mode == SyncMode::Batch
        && let Some(expression) = spec.sync.schedule.as_deref().filter(|e| !e.trim().is_empty())
        && let Err(e) = Schedule::parse(expression, spec.sync.timezone.as_deref())
    {
        add("sync.schedule", [Some(e.message), e.fix].into_iter().flatten().collect::<Vec<_>>().join(" "));
    }
    let sides = [
        (source, Role::Source, "source_id", "Escolha um conector de entrada."),
        (destination, Role::Destination, "destination_id", "Escolha um conector de saída."),
    ];
    for (connector, role, field, missing) in sides {
        let Some(connector) = connector.filter(|c| c.role == role) else {
            out.push((field.into(), missing.into()));
            continue;
        };
        let driver = match drivers.get(&connector.kind) {
            Ok((driver, _)) => driver,
            Err(e) => {
                out.push((field.into(), e.message));
                continue;
            }
        };
        let can = driver.capabilities;
        if role == Role::Source {
            let options = Config::from_values(spec.source_options.clone());
            out.extend(options_problems("source_options", driver, &driver.source_options, role, &options));
            let (allowed, mode) = match spec.sync.mode {
                SyncMode::Continuous => (can.continuous, "contínuo"),
                SyncMode::Batch => (can.batch, "batch"),
            };
            if !allowed {
                out.push(("sync.mode".into(), format!("{} não tem o modo {mode} como entrada.", driver.label)));
            }
        } else {
            let options = Config::from_values(spec.destination_options.clone());
            out.extend(options_problems("destination_options", driver, &driver.destination_options, role, &options));
            if spec.sync.mirror_deletes && !can.mirror_deletes {
                out.push(("sync.mirror_deletes".into(), format!("{} não sabe refletir exclusões.", driver.label)));
            } else if spec.sync.mirror_deletes && spec.streams.iter().any(|s| s.keys.is_empty()) {
                out.push(("sync.mirror_deletes".into(), "Refletir exclusões pede uma chave em cada objeto.".into()));
            }
        }
    }
    let reads = source.filter(|c| c.role == Role::Source).and_then(|c| drivers.driver(&c.kind).ok());
    if spec.sync.mirror_deletes
        && spec.sync.mode == SyncMode::Continuous
        && reads.is_some_and(|d| !d.copies(&Config::from_values(spec.source_options.clone())))
    {
        let text = "Refletir exclusões pede uma cópia do que já existe na entrada, e este pipeline só lê o que é novo.";
        out.push(("sync.mirror_deletes".into(), text.into()));
    }
    out
}

/// Por que este pipeline não pode ser verificado, ou nada.
pub fn cannot_verify(drivers: &Drivers, pipeline: &Pipeline) -> Option<String> {
    for kind in [&pipeline.source.kind, &pipeline.destination.kind] {
        match drivers.get(kind) {
            Ok((spec, _)) if !spec.capabilities.verify => {
                return Some(format!("{} não sabe listar chaves, e a verificação precisa delas.", spec.label));
            }
            Err(e) => return Some(e.message),
            Ok(_) => {}
        }
    }
    pipeline.spec.streams.iter().all(|s| s.keys.is_empty()).then(|| "Nenhum objeto deste pipeline tem chave.".into())
}

/// Os valores que dizem em que lugar os objetos de um conector moram.
pub fn place<'a>(
    spec: &'a DriverSpec,
    driver: &dyn Driver,
    config: &'a std::collections::BTreeMap<String, String>,
) -> Vec<&'a str> {
    let default = |name: &str| spec.fields.iter().find(|f| f.name == name).map_or("", |f| f.default.as_str());
    driver.place_fields().iter().map(|name| config.get(*name).map_or(default(name), |v| v.trim())).collect()
}

/// Os dois conectores chegam aos mesmos objetos.
fn same_place(spec: &DriverSpec, driver: &dyn Driver, a: &Connector, b: &Connector) -> bool {
    let at = |c: &Connector| place(spec, driver, &c.config).iter().map(|v| v.to_lowercase()).collect::<Vec<_>>();
    a.kind == b.kind && at(a) == at(b)
}

/// A conferência completa.
pub async fn validate(app: &App, spec: &PipelineSpec, id: Option<&str>) -> Result<ValidationReport> {
    let mut connection = app.db.read().acquire().await.map_err(crate::db::db_error)?;
    let source = found(store::connectors::ready(&mut connection, &app.vault, &spec.source_id).await)?;
    let destination = found(store::connectors::ready(&mut connection, &app.vault, &spec.destination_id).await)?;
    drop(connection);
    let mut checks: Vec<Check> = Vec::new();
    let problems =
        problems(&app.drivers, spec, source.as_ref().map(|r| &r.connector), destination.as_ref().map(|r| &r.connector));
    for (field, text) in problems {
        checks.push(Check::failed(label(&field), text, "Volte ao passo deste campo e corrija."));
    }
    let (Some(source), Some(destination)) = (source, destination) else {
        return Ok(ValidationReport { ok: false, checks });
    };
    let (Ok((source_spec, source_driver)), Ok((_, destination_driver))) =
        (app.drivers.get(&source.connector.kind), app.drivers.get(&destination.connector.kind))
    else {
        return Ok(ValidationReport { ok: false, checks });
    };
    if checks.is_empty() {
        checks.push(Check::ok("Pipeline preenchido", "Todos os campos valem."));
    }
    for s in spec.streams.iter().filter(|s| s.keys.is_empty()) {
        checks.push(Check::warning(
            format!("Chave de {}", s.source),
            "Sem chave, o destino só acrescenta linhas, e uma nova tentativa pode repetir algumas.",
            "Escolha uma coluna que não se repete, se existir.",
        ));
    }
    if let Some(expression) = spec.sync.schedule.as_deref().filter(|e| !e.trim().is_empty())
        && spec.sync.mode == SyncMode::Batch
        && let Ok(schedule) = Schedule::parse(expression, spec.sync.timezone.as_deref())
    {
        checks.push(Check::ok("Agenda", format!("{}.", schedule.text())));
    }
    if let Some(fix) = source_driver.expiry().filter(|_| spec.sync.mirror_deletes) {
        let text = format!(
            "O que {} já apagou pela idade não volta na cópia, e a limpeza tiraria do destino linhas que ninguém excluiu.",
            source_spec.label
        );
        checks.push(Check::warning("Refletir exclusões", text, fix));
    }
    if same_place(source_spec, source_driver.as_ref(), &source.connector, &destination.connector) {
        checks.extend(loops(&app.drivers, spec, &source.connector, &destination.connector));
    }
    checks.extend(shared_tables(app, spec, id, &destination.connector).await?);

    let scope = |objects: Vec<String>| CheckScope { mode: Some(spec.sync.mode), objects };
    let from = scope(spec.streams.iter().map(|s| s.source.clone()).collect());
    let to = scope(spec.streams.iter().map(|s| s.target.clone()).collect());
    let (reads, writes, steps) = tokio::join!(
        ask("Entrada", source_driver.check(Role::Source, &source.config, &from)),
        ask("Saída", destination_driver.check(Role::Destination, &destination.config, &to)),
        steps(spec, source_driver.as_ref(), &source.config, COLUMNS),
    );
    checks.extend(reads);
    checks.extend(writes);
    checks.extend(steps);
    Ok(ValidationReport { ok: checks.iter().all(|c| c.state != CheckState::Failed), checks })
}

/// Um conector que não existe é um item da lista. Um banco fora do ar é um erro.
fn found(ready: Result<store::connectors::Ready>) -> Result<Option<store::connectors::Ready>> {
    match ready {
        Ok(ready) => Ok(Some(ready)),
        Err(e) if e.kind == pipedeck_core::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn label(field: &str) -> &'static str {
    match field.split('.').next().unwrap_or_default() {
        "name" | "description" => "Nome",
        "source_id" => "Entrada",
        "destination_id" => "Saída",
        "streams" => "Objetos",
        "steps" => "Etapas",
        "sync" => "Modo e agenda",
        "source_options" => "Opções da entrada",
        "destination_options" => "Opções da saída",
        _ => "Pipeline",
    }
}

async fn ask(side: &str, work: impl Future<Output = Vec<Check>>) -> Vec<Check> {
    let checks = tokio::time::timeout(DEADLINE, work).await.unwrap_or_else(|_| {
        vec![Check::failed("Resposta", "O sistema não respondeu a tempo.", "Confira o endereço, a porta e o firewall.")]
    });
    checks.into_iter().map(|c| Check { name: format!("{side} · {}", c.name), ..c }).collect()
}

/// Confere as etapas com as colunas reais de cada objeto.
async fn steps(spec: &PipelineSpec, driver: &dyn Driver, config: &Config, time: Duration) -> Vec<Check> {
    let options = Config::from_values(spec.source_options.clone());
    let options = &options;
    let names: Vec<(String, Vec<String>)> = spec.streams.iter().map(|s| (s.source.clone(), s.keys.clone())).collect();
    let steps: Arc<[Step]> = spec.steps.clone().into();
    let until = tokio::time::Instant::now() + time;
    stream::iter(names)
        .map(|(source, keys)| (source, keys, steps.clone()))
        .map(|(source, keys, steps)| async move {
            let limit = until.min(tokio::time::Instant::now() + DEADLINE);
            let sample = tokio::time::timeout_at(limit, driver.sample(config, options, &source, SAMPLE))
                .await
                .unwrap_or_else(|_| Err(Error::unavailable("A origem não respondeu a tempo.")));
            match sample {
                Ok(sample) => {
                    // Planejar uma consulta grande ocupa a CPU, e esta thread atende outros pedidos.
                    let work = move || pipedeck_engine::check_steps(&steps, &source, &sample.schema(), &keys);
                    tokio::task::spawn_blocking(work).await.unwrap_or_else(|_| {
                        vec![Check::failed("Etapas", "A conferência das etapas causou um defeito.", "Veja o log.")]
                    })
                }
                Err(e) => vec![Check::failed(
                    format!("Colunas de {source}"),
                    e.message,
                    e.fix.unwrap_or_else(|| "Confira se o objeto existe e se a conta pode ler.".into()),
                )],
            }
        })
        .buffered(PARALLEL)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .flatten()
        .collect()
}

/// Origem e destino no mesmo sistema: ler o que o próprio pipeline grava nunca termina.
fn loops(drivers: &Drivers, spec: &PipelineSpec, source: &Connector, destination: &Connector) -> Vec<Check> {
    let id = |connector: &Connector, name: &str| object_id(drivers, Some(connector), name);
    let written: HashSet<String> = spec.streams.iter().map(|s| id(destination, &s.target)).collect();
    let driver = drivers.driver(&source.kind).ok();
    let reads = |name: &str| {
        let outer = id(source, name);
        written.iter().any(|inner| driver.as_ref().map_or(outer == *inner, |d| d.contains(&outer, inner)))
    };
    let same: Vec<&str> = spec.streams.iter().map(|s| s.source.as_str()).filter(|name| reads(name)).collect();
    if same.is_empty() {
        vec![Check::warning(
            "Entrada e saída no mesmo sistema",
            "Os dois conectores apontam para o mesmo lugar.",
            "Confira se é isto mesmo. Os nomes no destino precisam ser outros.",
        )]
    } else {
        vec![Check::failed(
            "Entrada e saída no mesmo sistema",
            format!("O pipeline leria o que ele mesmo grava em {}.", same.join(", ")),
            "Use outro nome no destino ou outro conector de saída.",
        )]
    }
}

/// Outro pipeline que grava em tabelas deste.
struct Rival {
    name: String,
    mirrors: bool,
    /// Os objetos deste pipeline que os dois gravam, pela posição.
    shared: Vec<usize>,
}

/// Outros pipelines que gravam nas mesmas tabelas, por este conector ou por outro com o mesmo endereço.
async fn rivals(
    drivers: &Drivers,
    connection: &mut AnyConnection,
    spec: &PipelineSpec,
    id: Option<&str>,
    destination: &Connector,
) -> Result<Vec<Rival>> {
    let Ok((driver_spec, driver)) = drivers.get(&destination.kind) else { return Ok(Vec::new()) };
    let connectors = store::connectors::list(connection).await?;
    let same: HashMap<&str, &Connector> = connectors
        .iter()
        .filter(|c| c.role == Role::Destination && same_place(driver_spec, driver.as_ref(), c, destination))
        .map(|c| (c.id.as_str(), c))
        .collect();
    let mut out = Vec::new();
    for (other, theirs) in store::pipelines::writing_to(connection, id).await? {
        // A tela pode conferir uma mudança sem dizer o id. O nome não se repete, e por isso ele identifica o pipeline.
        let itself = store::connectors::name_key(&theirs.name) == store::connectors::name_key(&spec.name);
        let Some(place) = same.get(theirs.destination_id.as_str()) else { continue };
        if itself || Some(other.as_str()) == id {
            continue;
        }
        let taken: HashSet<String> =
            theirs.streams.iter().map(|t| object_id(drivers, Some(place), &t.target)).collect();
        let mine = spec.streams.iter().map(|s| object_id(drivers, Some(destination), &s.target)).enumerate();
        let shared: Vec<usize> = mine.filter(|(_, target)| taken.contains(target)).map(|(i, _)| i).collect();
        if !shared.is_empty() {
            out.push(Rival { name: theirs.name, mirrors: theirs.sync.mirror_deletes, shared });
        }
    }
    Ok(out)
}

/// O que fazer com um [`Clash`].
pub const CLASH_FIX: &str = "Use outro nome no destino ou desligue Refletir exclusões nos dois.";

/// Dois pipelines na mesma tabela, com a limpeza ligada em um deles. Ela apagaria as linhas do outro.
pub struct Clash {
    pub message: String,
    /// Os objetos deste pipeline que os dois gravam, pela posição.
    pub shared: Vec<usize>,
}

impl Rival {
    fn text(&self, spec: &PipelineSpec) -> String {
        let shared: Vec<&str> = self.shared.iter().map(|i| spec.streams[*i].target.as_str()).collect();
        format!("O pipeline {} também grava em {}.", self.name, shared.join(", "))
    }

    fn clash(self, spec: &PipelineSpec) -> Option<Clash> {
        let message = format!("{} Refletir exclusões apagaria as linhas do outro.", self.text(spec));
        (spec.sync.mirror_deletes || self.mirrors).then_some(Clash { message, shared: self.shared })
    }
}

/// Por que este pipeline não pode dividir uma tabela com outro, ou nada. `connection` é a transação que vai gravar, já com a
/// vez dela: dois pedidos ao mesmo tempo não passam um pelo outro.
pub async fn clash(
    drivers: &Drivers,
    connection: &mut AnyConnection,
    spec: &PipelineSpec,
    id: Option<&str>,
    destination: &Connector,
) -> Result<Option<Clash>> {
    let rivals = rivals(drivers, connection, spec, id, destination).await?;
    Ok(rivals.into_iter().find_map(|rival| rival.clash(spec)))
}

async fn shared_tables(
    app: &App,
    spec: &PipelineSpec,
    id: Option<&str>,
    destination: &Connector,
) -> Result<Vec<Check>> {
    let mut connection = app.db.read().acquire().await.map_err(crate::db::db_error)?;
    let rivals = rivals(&app.drivers, &mut connection, spec, id, destination).await?;
    let check = |rival: Rival| {
        let (name, what) = ("Tabela de outro pipeline", rival.text(spec));
        match rival.clash(spec) {
            Some(clash) => Check::failed(name, clash.message, CLASH_FIX),
            None => Check::warning(name, what, "Confira se as chaves dos dois não se repetem."),
        }
    };
    Ok(rivals.into_iter().map(check).collect())
}

#[cfg(test)]
mod tests {
    use pipedeck_core::model::{StreamSpec, SyncSpec};
    use pipedeck_engine::testkit::{Fault, Memory, Point};

    use super::*;

    #[tokio::test]
    async fn uma_origem_muda_com_muitas_tabelas_responde_dentro_de_um_prazo_so() {
        let source = Memory::new("memory");
        source.faults().always(Point::Query, Fault::Hang);
        let table = |n| StreamSpec { source: format!("t{n}"), target: format!("t{n}"), keys: vec!["id".into()] };
        let spec = PipelineSpec {
            name: "Muitas".into(),
            description: String::new(),
            source_id: String::new(),
            destination_id: String::new(),
            streams: (0..40).map(table).collect(),
            steps: Vec::new(),
            sync: SyncSpec::default(),
            source_options: Default::default(),
            destination_options: Default::default(),
            limits: Default::default(),
            verify_every_hours: 0,
        };
        let began = tokio::time::Instant::now();
        let checks = steps(&spec, &source, &Config::default(), Duration::from_millis(100)).await;
        assert!(began.elapsed() < Duration::from_secs(5), "{:?}", began.elapsed());
        assert_eq!(checks.len(), 40);
        assert!(checks.iter().all(|c| c.state == CheckState::Failed));
    }
}
