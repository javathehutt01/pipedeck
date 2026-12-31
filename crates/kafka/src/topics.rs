//! Criação de tópicos e o tamanho de mensagem que cada um aceita. Tudo aqui bloqueia a thread, e precisa de uma thread
//! de `spawn_blocking`.

use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use pipedeck_core::{Error, ErrorKind, Result};
use rdkafka::{
    admin::{AdminClient, AdminOptions, NewTopic, ResourceSpecifier, TopicReplication},
    error::RDKafkaErrorCode,
};
use tokio::runtime::Handle;

use crate::{
    cluster::{QUICK, blame, insist, partitions},
    conn::{Settings, Watch},
    problem::from_code,
};

/// O limite de um tópico quando o usuário não pode ler a configuração dele.
const DEFAULT_LIMIT: usize = 1_048_588;
const LIMIT: &str = "max.message.bytes";
const CLEANUP: &str = "cleanup.policy";

/// Confere um nome antes de criar o tópico.
pub fn valid(name: &str) -> Result<()> {
    let good = |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-');
    if name.is_empty() || name.len() > 249 || name == "." || name == ".." || !name.chars().all(good) {
        return Err(Error::invalid(format!("O nome {name} não serve para um tópico."))
            .with_fix("Use até 249 letras sem acento, números, ponto, _ e -."));
    }
    Ok(())
}

/// Como criar um tópico novo.
#[derive(Debug, Clone, Copy)]
pub struct Shape {
    pub partitions: i32,
    /// Vazio: uma por servidor, até três.
    pub copies: Option<i32>,
}

/// Um tópico que precisa existir.
pub struct Wanted {
    pub name: String,
    pub shape: Shape,
    pub settings: &'static [(&'static str, &'static str)],
}

fn options(left: Duration) -> AdminOptions {
    AdminOptions::new().request_timeout(Some(left)).operation_timeout(Some(left))
}

/// Pede a criação de um tópico. Com `rehearse`, o Kafka só confere se aceitaria.
pub fn create(
    admin: &AdminClient<Watch>,
    name: &str,
    shape: Shape,
    settings: &[(&str, &str)],
    rehearse: bool,
) -> Result<()> {
    let what = format!("criar o tópico {name}");
    let watch = admin.inner().context();
    let ask = |left| admin.inner().fetch_metadata(None, left);
    let metadata = insist(QUICK, ask, |e| blame(watch, e, &what))?;
    let copies = shape.copies.unwrap_or_else(|| i32::try_from(metadata.brokers().len().clamp(1, 3)).unwrap_or(1));
    let topic = settings
        .iter()
        .fold(NewTopic::new(name, shape.partitions, TopicReplication::Fixed(copies)), |t, (k, v)| t.set(k, v));
    // Se a primeira tentativa criou o tópico e a resposta se perdeu, a segunda acha o tópico pronto.
    let ask = |left| {
        let options = options(left).validate_only(rehearse);
        Handle::current().block_on(admin.create_topics([&topic], &options))
    };
    match insist(QUICK, ask, |e| blame(watch, e, &what))?.into_iter().next() {
        Some(Err((_, RDKafkaErrorCode::TopicAlreadyExists)) | Ok(_)) => Ok(()),
        Some(Err((_, code))) => Err(from_code(code, &what)),
        None => Err(Error::unavailable(format!("O Kafka não respondeu ao {what}."))),
    }
}

/// Cria os tópicos que faltam e espera cada um ter um líder.
pub fn ensure(settings: &Settings, wanted: &[Wanted]) -> Result<()> {
    let admin: AdminClient<Watch> = settings.client(&[])?;
    let consumer = settings.consumer("saida", &[])?;
    for Wanted { name, shape, settings } in wanted {
        match partitions(&consumer, name, QUICK) {
            Ok(_) => continue,
            Err(e) if e.kind != ErrorKind::NotFound => return Err(e),
            Err(_) => create(&admin, name, *shape, settings, false)?,
        }
        let end = Instant::now() + QUICK;
        while let Err(e) = partitions(&consumer, name, QUICK) {
            if Instant::now() > end || !matches!(e.kind, ErrorKind::NotFound | ErrorKind::Unavailable) {
                return Err(e);
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    Ok(())
}

/// Uma configuração de cada tópico, na ordem de `names`. Vazia quando o usuário não pode ler.
fn read(settings: &Settings, names: &[String], key: &str) -> Result<Vec<Option<String>>> {
    let admin: AdminClient<Watch> = settings.client(&[])?;
    let wanted: Vec<_> = names.iter().map(|n| ResourceSpecifier::Topic(n)).collect();
    let ask = |left| Handle::current().block_on(admin.describe_configs(&wanted, &options(left)));
    let answer = insist(QUICK, ask, |e| blame(admin.inner().context(), e, "ler a configuração dos tópicos"))?;
    Ok(answer.into_iter().map(|found| found.ok().and_then(|c| c.get(key)?.value.clone())).collect())
}

/// Confere se o tópico de controle guarda a última mensagem para sempre. Quem cuida do Kafka pode ter criado o tópico, e o
/// padrão do Kafka apaga por tempo: a posição de um pipeline parado sumiria.
pub fn keeps_last(settings: &Settings, name: &str) -> Result<()> {
    match read(settings, &[name.to_owned()], CLEANUP)?.pop().flatten() {
        Some(policy) if policy != "compact" => Err(Error::invalid(format!(
            "O tópico {name} apaga mensagens por tempo ou por tamanho, e a posição do pipeline sumiria com elas."
        ))
        .with_fix(format!(
            "Rode kafka-configs --alter --entity-type topics --entity-name {name} --add-config cleanup.policy=compact."
        ))),
        _ => Ok(()),
    }
}

/// O maior lote que cada tópico aceita, depois da compressão.
pub fn limits(settings: &Settings, names: &[String]) -> Result<HashMap<String, usize>> {
    Ok(names
        .iter()
        .zip(read(settings, names, LIMIT)?)
        .map(|(name, found)| {
            let limit = found.and_then(|v| v.parse().ok());
            if limit.is_none() {
                tracing::warn!(topic = %name, "sem permissão para ler o limite do tópico: vale o padrão do Kafka");
            }
            (name.clone(), limit.unwrap_or(DEFAULT_LIMIT))
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nome_de_topico_e_conferido_antes() {
        for good in ["loja.pedidos", "a_b-C9"] {
            assert!(valid(good).is_ok(), "{good}");
        }
        for bad in ["", ".", "..", "ação", "a b", &"a".repeat(250)] {
            assert!(valid(bad).is_err(), "{bad}");
        }
    }
}
