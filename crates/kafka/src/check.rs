//! O teste de conexão. Cada item separa uma causa: nome, porta, TLS, senha, endereços anunciados e permissão.

use std::time::Duration;

use pipedeck_core::{
    Error, ErrorKind, Result, blocking,
    driver::CheckScope,
    model::{Check, Role},
    net,
};
use rdkafka::{
    consumer::Consumer,
    error::RDKafkaErrorCode as Code,
    producer::{BaseProducer, Producer},
};
use tokio::{net::TcpStream, time::timeout};

use crate::{
    cluster::{Bounds, OWN, QUICK, complain, partitions, read_range, topic_bounds},
    conn::{Settings, Watch},
    problem::{explain, is_denied},
    topics::{self, Shape},
};

const DNS: &str = "Nome dos servidores";
const PORT: &str = "Porta";
const TLS: &str = "TLS";
const LOGIN: &str = "Usuário e senha";
const ANSWER: &str = "Resposta do Kafka";
const ANNOUNCED: &str = "Endereços anunciados";
const READ: &str = "Leitura dos tópicos";
const TRANSACTION: &str = "Gravação com transação";
const CREATE: &str = "Criação de tópicos";
const EXISTING: &str = "Tópicos da saída";

const REACH: Duration = Duration::from_secs(5);

pub async fn run(settings: Result<Settings>, role: Role, scope: &CheckScope) -> Vec<Check> {
    let mut checks = Vec::new();
    let mut names = vec![DNS, PORT];
    if let Ok(settings) = &settings {
        names.extend(settings.tls.then_some(TLS));
        names.extend(settings.sasl.is_some().then_some(LOGIN));
    }
    names.extend([ANSWER, ANNOUNCED]);
    names.extend(match role {
        Role::Source => &[READ][..],
        Role::Destination => &[TRANSACTION, CREATE, EXISTING],
    });
    match settings {
        Err(e) => checks.push(failed(DNS, &e)),
        Ok(settings) => {
            let brokers = settings.brokers.clone();
            if reach(&brokers, &mut checks).await {
                let scope = scope.clone();
                let done = blocking("o teste de conexão", move || {
                    let mut checks = Vec::new();
                    let hosts = answer(&settings, &mut checks);
                    Ok::<_, Error>((settings, scope, hosts, checks))
                });
                match done.await {
                    Err(e) => checks.push(failed(ANSWER, &e)),
                    Ok((settings, scope, hosts, found)) => {
                        checks.extend(found);
                        if let Some(hosts) = hosts
                            && announced(&hosts, &mut checks).await
                        {
                            let rest = blocking("o teste de conexão", move || {
                                Ok::<_, Error>(match role {
                                    Role::Source => vec![read(&settings, &scope)],
                                    Role::Destination => write(&settings, &scope),
                                })
                            });
                            let last = if role == Role::Source { READ } else { TRANSACTION };
                            checks.extend(rest.await.unwrap_or_else(|e| vec![failed(last, &e)]));
                        }
                    }
                }
            }
        }
    }
    let missing: Vec<&str> = names.into_iter().filter(|n| !checks.iter().any(|c| c.name == *n)).collect();
    checks.extend(missing.into_iter().map(Check::skipped));
    checks
}

fn failed(name: &str, e: &Error) -> Check {
    Check::failed(name, e.message.clone(), e.fix.clone().unwrap_or_else(|| "Tente de novo.".into()))
}

/// Conecta em cada endereço. Um servidor basta para seguir.
async fn reach(brokers: &[(String, u16)], checks: &mut Vec<Check>) -> bool {
    let (mut unknown, mut closed, mut open) = (Vec::new(), Vec::new(), 0);
    for (host, port) in brokers {
        let found = match timeout(REACH, net::lookup(host, *port)).await {
            Ok(Ok(found)) => found,
            Ok(Err(e)) => {
                checks.push(failed(DNS, &e));
                return false;
            }
            Err(_) => Vec::new(),
        };
        if found.is_empty() {
            unknown.push(host.clone());
        } else if matches!(timeout(REACH, TcpStream::connect(&found[..])).await, Ok(Ok(_))) {
            open += 1;
        } else {
            closed.push(format!("{host}:{port}"));
        }
    }
    let fix = "Confira o endereço e o DNS da rede onde o Pipedeck roda.";
    if unknown.len() == brokers.len() {
        checks.push(Check::failed(DNS, format!("Nenhum nome foi encontrado: {}.", unknown.join(", ")), fix));
        return false;
    }
    checks.push(if unknown.is_empty() {
        Check::ok(DNS, "Todos os nomes foram encontrados.")
    } else {
        Check::warning(DNS, format!("Sem resposta para {}.", unknown.join(", ")), fix)
    });
    let fix = "Confira a porta, o firewall e se o servidor está no ar.";
    checks.push(match (open, closed.is_empty()) {
        (0, _) => Check::failed(PORT, format!("Nada atende em {}.", closed.join(", ")), fix),
        (_, true) => Check::ok(PORT, "Os servidores aceitam conexão."),
        _ => Check::warning(PORT, format!("Nada atende em {}.", closed.join(", ")), fix),
    });
    open > 0
}

/// Pergunta ao Kafka quem são os servidores dele. A primeira pergunta passa por TLS e pela senha.
fn answer(settings: &Settings, checks: &mut Vec<Check>) -> Option<Vec<(String, u16)>> {
    let asked = settings.consumer("teste", &[]).map(|consumer| {
        let mut tries = 0;
        loop {
            tries += 1;
            match consumer.fetch_metadata(None, Duration::from_secs(3)) {
                Ok(m) => {
                    let port = |p: i32| u16::try_from(p).unwrap_or(0);
                    break Ok(m.brokers().iter().map(|b| (b.host().to_owned(), port(b.port()))).collect::<Vec<_>>());
                }
                Err(e) => {
                    let error = complain(&consumer, &e, "pedir a lista de servidores");
                    let code = consumer.context().trouble();
                    // Uma senha errada continua errada. O resto pode ser só demora.
                    if tries == 5 || code.is_some_and(|c| c == Code::SSL || is_denied(c)) {
                        break Err((error, code));
                    }
                }
            }
        }
    });
    let (error, code) = match asked {
        Ok(Ok(hosts)) => {
            if settings.tls {
                checks.push(Check::ok(TLS, "A conexão é cifrada e o certificado do servidor confere."));
            }
            if settings.sasl.is_some() {
                checks.push(Check::ok(LOGIN, "O Kafka aceitou o usuário."));
            }
            checks.push(Check::ok(ANSWER, format!("O cluster tem {} servidor(es).", hosts.len())));
            return Some(hosts);
        }
        Ok(Err((error, code))) => (error, code),
        Err(error) => (error, Some(if settings.tls { Code::SSL } else { Code::Fail })),
    };
    match code {
        Some(Code::SSL) if settings.tls => checks.push(failed(TLS, &error)),
        Some(code) if is_denied(code) && settings.sasl.is_some() => {
            if settings.tls {
                checks.push(Check::ok(TLS, "A conexão é cifrada e o certificado do servidor confere."));
            }
            checks.push(failed(LOGIN, &error));
        }
        _ => checks.push(Check::failed(
            ANSWER,
            "A porta aceita conexão, mas não responde como um Kafka com esta segurança.",
            "Confira a escolha em Segurança: a porta pode pedir TLS ou usuário e senha.",
        )),
    }
    None
}

/// O Kafka diz ao cliente em que endereços atender. Um endereço interno demais é a causa mais comum de "conecta, mas
/// não lê".
async fn announced(hosts: &[(String, u16)], checks: &mut Vec<Check>) -> bool {
    let mut lost = Vec::new();
    for (host, port) in hosts {
        let found = match timeout(REACH, net::lookup(host, *port)).await {
            Ok(Ok(found)) => found,
            Ok(Err(e)) => {
                checks.push(failed(ANNOUNCED, &e));
                return false;
            }
            Err(_) => Vec::new(),
        };
        if !matches!(timeout(REACH, TcpStream::connect(&found[..])).await, Ok(Ok(_))) {
            lost.push(format!("{host}:{port}"));
        }
    }
    if lost.is_empty() {
        checks.push(Check::ok(ANNOUNCED, "O Pipedeck alcança todos os servidores."));
        return true;
    }
    checks.push(Check::failed(
        ANNOUNCED,
        format!("O Kafka manda usar {}, e o Pipedeck não alcança.", lost.join(", ")),
        "Corrija advertised.listeners no Kafka, ou libere estes endereços na rede do Pipedeck.",
    ));
    false
}

fn read(settings: &Settings, scope: &CheckScope) -> Check {
    if scope.objects.is_empty() {
        return Check::ok(READ, "A permissão de cada tópico é conferida quando você escolhe os tópicos.");
    }
    for topic in &scope.objects {
        if let Err(e) = read_one(settings, topic) {
            return failed(READ, &e);
        }
    }
    Check::ok(READ, format!("{} tópico(s) com permissão de leitura.", scope.objects.len()))
}

/// Lê de verdade a partir da última mensagem: listar um tópico e ler dele são permissões diferentes.
fn read_one(settings: &Settings, topic: &str) -> Result<()> {
    let bounds = topic_bounds(&settings.consumer("teste", &[])?, topic)?;
    let Some((partition, b)) = bounds.iter().max_by_key(|(_, b)| b.high - b.low) else { return Ok(()) };
    // Em um tópico vazio, o trecho não tem mensagem, mas a pergunta passa pela mesma permissão.
    let low = if b.low < b.high { b.high - 1 } else { b.low };
    let range = Bounds { low, high: low + 1 };
    read_range(settings, topic, &[(*partition, range)].into(), |_| Ok(false))
}

fn write(settings: &Settings, scope: &CheckScope) -> Vec<Check> {
    let mut checks = Vec::new();
    let opened =
        settings.client::<BaseProducer<Watch>>(&[("transactional.id", "pipedeck.teste")]).and_then(|producer| {
            producer.init_transactions(QUICK).map_err(|e| {
                let code = match &e {
                    rdkafka::error::KafkaError::Transaction(t) => Some(t.code()),
                    _ => None,
                };
                match producer.client().fatal_error().map(|f| f.0).or(code) {
                    Some(code) if is_denied(code) => crate::problem::from_code(code, "abrir uma transação"),
                    _ => explain(&e, "abrir uma transação"),
                }
            })
        });
    checks.push(match opened {
        Ok(()) => Check::ok(TRANSACTION, "O usuário pode gravar com transação."),
        Err(e) => failed(TRANSACTION, &e),
    });
    let rehearsal = settings.client(&[]).and_then(|admin| {
        topics::create(&admin, &format!("{OWN}teste.commits"), Shape { partitions: 1, copies: None }, &[], true)
    });
    checks.push(match rehearsal {
        Ok(()) => Check::ok(CREATE, "O usuário pode criar tópicos."),
        Err(e) => failed(CREATE, &e),
    });
    let mut missing = 0;
    let existing = settings.consumer("teste", &[]).and_then(|consumer| {
        for topic in &scope.objects {
            topics::valid(topic)?;
            match partitions(&consumer, topic, QUICK) {
                Err(e) if e.kind == ErrorKind::NotFound => missing += 1,
                found => _ = found?,
            }
        }
        Ok(scope.objects.len() - missing)
    });
    checks.push(match existing {
        Ok(found) => Check::ok(
            EXISTING,
            format!(
                "{found} já existe(m) e {missing} o Pipedeck vai criar. A permissão de gravar em um tópico que existe \
                 só aparece na primeira entrega."
            ),
        ),
        Err(e) => failed(EXISTING, &e),
    });
    checks
}

#[cfg(test)]
mod tests {
    use pipedeck_core::model::CheckState;

    use super::*;

    #[tokio::test]
    async fn o_teste_nao_conecta_no_servidor_de_metadados() {
        let bad = [("::ffff:169.254.169.254".to_owned(), 80)];
        let mut checks = Vec::new();
        assert!(!reach(&bad, &mut checks).await && !announced(&bad, &mut checks).await);
        for check in &checks {
            assert!(check.state == CheckState::Failed && check.message.contains("não pode usá-la"), "{check:?}");
        }
        // Um servidor da própria máquina vale.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("porta");
        let good = [("127.0.0.1".to_owned(), listener.local_addr().expect("endereço").port())];
        assert!(reach(&good, &mut checks).await && announced(&good, &mut checks).await);
    }
}
