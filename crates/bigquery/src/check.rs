//! O teste de conexão: identidade, conjunto de dados, consultas, leitura e uma gravação de verdade.

use bytes::Bytes;
use flate2::{Compression, write::GzEncoder};
use pipedeck_core::{
    Error, Result,
    driver::CheckScope,
    model::{Check, Role, SyncMode},
};
use serde_json::json;

use crate::{
    conn::{Client, Upload, unique_job},
    names::TableRef,
    types::Kind,
};

const IDENTITY: &str = "Conta de serviço";
const DATASET: &str = "Conjunto de dados";
const JOBS: &str = "Execução de consultas";
const READ: &str = "Leitura das tabelas";
const WRITE: &str = "Gravação em transação";

pub async fn run(client: Result<Client>, role: Role, scope: &CheckScope) -> Vec<Check> {
    let last = if role == Role::Source { READ } else { WRITE };
    let mut checks = Vec::new();
    let done = async {
        let client = client?;
        client.identify().await?;
        checks.push(Check::ok(IDENTITY, "O Google aceitou a identidade."));
        let place = client.location().await?;
        let expiry = client.about().await?.expiry().filter(|_| role == Role::Destination);
        checks.push(match expiry {
            Some((what, days)) => Check::warning(
                DATASET,
                format!(
                    "{} existe, na região {place}, mas toda {what} dele some depois de {days} dias.",
                    client.dataset
                ),
                "Tire a validade padrão do conjunto de dados, ou crie antes as tabelas de destino, sem validade.",
            ),
            None => Check::ok(DATASET, format!("{} existe, na região {place}.", client.dataset)),
        });
        client.rehearse("SELECT 1", "conferir uma consulta").await?;
        checks.push(Check::ok(JOBS, "O Pipedeck pode criar jobs no projeto."));
        if role == Role::Destination {
            checks.extend(expiries(&client, scope).await?);
        }
        checks.push(match role {
            Role::Source => read(&client, scope).await?,
            Role::Destination => write(&client).await?,
        });
        Ok::<_, Error>(())
    };
    let done = done.await;
    let names = [IDENTITY, DATASET, JOBS, last];
    let mut missing = names.into_iter().filter(|n| !checks.iter().any(|c| c.name == *n)).collect::<Vec<_>>();
    if let Err(e) = done
        && !missing.is_empty()
    {
        let fix = e.fix.clone().unwrap_or_else(|| "Tente de novo.".into());
        checks.push(Check::failed(missing.remove(0), e.message, fix));
    }
    checks.extend(missing.into_iter().map(Check::skipped));
    checks
}

/// Um aviso para cada tabela de destino que apaga linhas sozinha. A tabela que ainda não existe segue o conjunto de dados.
async fn expiries(client: &Client, scope: &CheckScope) -> Result<Vec<Check>> {
    let mut checks = Vec::new();
    for name in &scope.objects {
        let table = client.table(name)?;
        let found = client.describe(&table).await?.and_then(|meta| meta.expiry(&table));
        checks.extend(found.map(|(text, fix)| Check::warning(format!("Validade de {table}"), text, fix)));
    }
    Ok(checks)
}

async fn read(client: &Client, scope: &CheckScope) -> Result<Check> {
    if scope.objects.is_empty() {
        return Ok(Check::ok(READ, "A leitura de cada tabela é conferida quando você escolhe as tabelas."));
    }
    let (mut plain, mut filtered, mut local) = (Vec::new(), None, Vec::new());
    for name in &scope.objects {
        let table = client.table(name)?;
        let meta = client.demand(&table).await?;
        let columns = meta.columns()?;
        crate::types::schema(&columns)?;
        let timeless = columns.iter().filter(|c| c.kind() == Kind::DateTime && !c.repeated());
        local.extend(timeless.map(|c| format!("{} de {table}", c.name)));
        if let Err(e) = meta.filtered(&table, None) {
            // O contínuo pela própria coluna da partição tem o filtro.
            let Some(column) = meta.partition().filter(|_| scope.mode != Some(SyncMode::Batch)) else { return Err(e) };
            client.head(&table, 1).await?;
            filtered = Some(Check::warning(
                READ,
                format!("{table} exige um filtro pela coluna {column}."),
                format!("Use o contínuo, com {column} em Coluna que só cresce."),
            ));
            continue;
        }
        // Sem rodar, o BigQuery confere a permissão de ler e não cobra nada.
        client.rehearse(&format!("SELECT * FROM {}", table.sql()), &format!("ler a tabela {table}")).await?;
        if !meta.is_plain() {
            plain.push(table.to_string());
        }
    }
    if let Some(warning) = filtered {
        return Ok(warning);
    }
    if scope.mode == Some(SyncMode::Continuous) && !plain.is_empty() {
        return Ok(Check::warning(
            READ,
            format!("O BigQuery não avisa quando {} muda. Cada volta faz uma consulta paga.", plain.join(", ")),
            "Aumente o intervalo entre as leituras, ou use a tabela em vez da visão.",
        ));
    }
    let mut text = format!("O Pipedeck pode ler {} tabela(s).", scope.objects.len());
    if scope.mode == Some(SyncMode::Continuous) && !local.is_empty() {
        // Quem confere não sabe qual coluna o pipeline segue, e por isso isto não é um aviso.
        text += &format!(
            " Uma coluna DATETIME não diz o fuso, e o Pipedeck a lê em UTC: {}. Se ela for a coluna que só cresce e a \
             hora dela estiver à frente de UTC, cada linha entra com esse atraso. Uma coluna TIMESTAMP não tem esse limite.",
            local.join(", ")
        );
    }
    Ok(Check::ok(READ, text))
}

/// Faz com uma tabela de teste o mesmo que uma entrega faz: criar, carregar e alterar em uma transação.
async fn write(client: &Client) -> Result<Check> {
    let name = unique_job();
    let table = client.table(&format!("_pipedeck_teste_{name}"))?;
    let done = attempt(client, &table, &name).await;
    client.discard(&table).await;
    done.map(|()| Check::ok(WRITE, "O Pipedeck criou, carregou, alterou e apagou uma tabela de teste."))
}

async fn attempt(client: &Client, table: &TableRef, name: &str) -> Result<()> {
    const WHAT: &str = "gravar em uma tabela de teste";
    let schema = json!({"fields": [{"name": "n", "type": "INTEGER", "mode": "REQUIRED"}]});
    let expires = chrono::Utc::now().timestamp_millis() + 3_600_000;
    client.create(table, json!({"schema": schema, "expirationTime": expires.to_string()})).await?;
    let mut gzip = GzEncoder::new(Vec::new(), Compression::fast());
    let failed = |_| Error::internal("a compressão do teste falhou");
    std::io::Write::write_all(&mut gzip, b"{\"n\":1}\n").map_err(failed)?;
    let body = Bytes::from(gzip.finish().map_err(failed)?);
    client.load(name, &Upload { table: table.clone(), schema, body, rows: 1 }, WHAT).await?;
    let sql = format!("BEGIN TRANSACTION;\nUPDATE {} SET n = 2 WHERE n = 1;\nCOMMIT TRANSACTION;", table.sql());
    client.run(&unique_job(), &sql, &[], 0, WHAT).await.map_err(|e| e.explain(WHAT))?;
    Ok(())
}
