//! Os dois tipos de conector: PostgreSQL e Cloud SQL.

use std::sync::Arc;

use arrow::array::RecordBatch;
use async_trait::async_trait;
use pipedeck_core::{
    ChangeBatch, Config, Error, ErrorKind, Result,
    api::Leftover,
    catalog::{Capabilities, Category, DriverSpec, Field, FieldKind},
    driver::{CheckScope, Destination, DestinationPlan, Driver, PipelineKey, Source, SourcePlan},
    model::{Check, ObjectInfo, Role},
};
use tokio::sync::mpsc;

use crate::{
    check,
    conn::{Flavor, Settings, Side},
    copy::{Rows, select},
    dest::PgDestination,
    names::TableName,
    slot,
    source::{DEFAULT_READERS, INITIAL, PgSource, READERS, readable},
    tables::{self, Table},
    types::{Column, TypeCache},
    values::RowSet,
};

/// Linhas por lote na leitura de chaves.
const KEYS: usize = 65_536;
const SCHEMA: &str = "schema";

/// PostgreSQL em qualquer lugar.
#[derive(Debug, Clone, Copy, Default)]
pub struct Postgres;

/// PostgreSQL no Cloud SQL do Google.
#[derive(Debug, Clone, Copy, Default)]
pub struct CloudSqlPostgres;

fn spec(flavor: Flavor) -> DriverSpec {
    let cloud = flavor == Flavor::CloudSql;
    let modes = [
        ("disable", "Sem TLS"),
        ("prefer", "Com TLS, se o servidor aceitar"),
        ("require", "Sempre com TLS, sem conferir o servidor"),
        ("verify-full", "Sempre com TLS, e confere o servidor"),
    ];
    let host = if cloud {
        Field::text("host", "IP da instância")
            .placeholder("10.20.0.3")
            .help("Use o IP privado, na mesma rede do Pipedeck, ou libere o IP de saída dele.")
    } else {
        Field::text("host", "Endereço")
            .placeholder("banco.empresa.interna")
            .help("O nome precisa resolver na rede onde o Pipedeck roda.")
    };
    let ca =
        Field::new("ca", "Certificado da CA", FieldKind::Multiline).when("sslmode", &["verify-full"]).help(if cloud {
            "Baixe o certificado da instância no console do Google Cloud. O endereço precisa ser o nome DNS dela."
        } else {
            "Vazio usa as autoridades públicas. Um banco com CA própria, como o do Amazon RDS, precisa do certificado."
        });
    let fields = vec![
        host.required(),
        Field::number("port", "Porta").default("5432"),
        Field::text("database", "Banco").required(),
        Field::text("user", "Usuário").required(),
        Field::secret("password", "Senha").required(),
        Field::select("sslmode", "TLS", &modes).default(if cloud { "require" } else { "prefer" }),
        ca,
        Field::text(SCHEMA, "Esquema")
            .default("public")
            .only(Role::Destination)
            .help("Vale para uma tabela sem esquema no nome, e para a tabela de controle do Pipedeck."),
    ];
    let initial = [("copy", "Copiar o que já existe e seguir as mudanças"), ("skip", "Só as mudanças novas")];
    let prepare = if cloud {
        "1. Ligue a flag `cloudsql.logical_decoding` na instância. Ela reinicia o banco.\n\
         2. Ligue a flag `max_slot_wal_keep_size` com um valor que o disco suporta.\n"
    } else {
        "1. Defina `wal_level = logical` e reinicie o banco.\n\
         2. Defina `max_slot_wal_keep_size` com um valor que o disco suporta.\n"
    };
    DriverSpec {
        kind: if cloud { "cloudsql_postgres" } else { "postgres" }.into(),
        label: if cloud { "Cloud SQL para PostgreSQL" } else { "PostgreSQL" }.into(),
        category: Category::Database,
        roles: vec![Role::Source, Role::Destination],
        reads: "Copia as tabelas e depois segue cada inserção, alteração e exclusão pelo log do banco.".into(),
        writes: "Cria as tabelas e grava por chave, com dados e posição na mesma transação.".into(),
        source_guarantee:
            "Nenhuma mudança se perde, e a ordem de cada chave é a do banco. Se a cópia de uma tabela sem chave \
                           primária cai no meio, ela recomeça do início, e o destino pode receber linhas repetidas."
                .into(),
        destination_guarantee: "Cada mudança entra exatamente uma vez. Sem chave, uma alteração vira outra linha."
            .into(),
        object_name: "tabela".into(),
        object_name_plural: "tabelas".into(),
        fields,
        source_options: vec![
            Field::select(INITIAL, "Carga inicial", &initial)
                .default("copy")
                .help("Só vale no contínuo. O batch sempre copia tudo."),
            Field::number(READERS, "Leituras em paralelo")
                .default(&DEFAULT_READERS.to_string())
                .advanced()
                .help("Conexões que a cópia abre, de 1 a 16. Mais conexões copiam mais rápido e pesam mais na origem."),
        ],
        destination_options: Vec::new(),
        capabilities: Capabilities {
            cdc: true,
            continuous: true,
            batch: true,
            reads_deletes: true,
            writes_deletes: true,
            transactional: true,
            mirror_deletes: true,
            verify: true,
        },
        source_setup: format!(
            "{prepare}3. Crie o usuário:\n\n```sql\n\
             CREATE ROLE pipedeck WITH LOGIN REPLICATION PASSWORD '...';\n\
             GRANT USAGE ON SCHEMA public TO pipedeck;\n\
             GRANT SELECT ON ALL TABLES IN SCHEMA public TO pipedeck;\n```\n\n\
             4. Se o usuário não é dono das tabelas, crie a publicação antes. O nome é `pipedeck_` mais o nome curto do \
             pipeline, com `_` no lugar de `-`:\n\n```sql\n{}\n```\n\n\
             O batch só precisa do `GRANT`, e aceita uma réplica de leitura.",
            slot::publication_example("pipedeck_pedidos", "public.pedidos, public.clientes")
        ),
        destination_setup: "O usuário precisa criar tabelas no esquema:\n\n```sql\n\
             GRANT USAGE, CREATE ON SCHEMA public TO pipedeck;\n```\n\n\
             O Pipedeck guarda a posição de cada pipeline na tabela `_pipedeck_commits`. Não apague essa tabela."
            .into(),
    }
}

fn schema(config: &Config) -> &str {
    config.get_or(SCHEMA, "public")
}

async fn discover(flavor: Flavor, config: &Config) -> Result<Vec<ObjectInfo>> {
    let session = Settings::new(flavor, config)?.connect(Side::Source).await?;
    let tables = tables::discover(&session, &TypeCache::default()).await?;
    session.close().await;
    Ok(tables.iter().map(Table::info).collect())
}

async fn sample(flavor: Flavor, config: &Config, stream: &str, limit: usize) -> Result<ChangeBatch> {
    let session = Settings::new(flavor, config)?.connect(Side::Source).await?;
    let name = TableName::parse(stream, schema(config))?;
    let table = tables::find(&session, &TypeCache::default(), &[name]).await?.remove(0);
    readable(&table)?;
    let mut rows = RowSet::new(stream.into(), table.columns.iter(), table.key());
    let sql = select(&table, &table.columns, "", &[], Some(limit));
    let what = format!("ler uma amostra de {}", table.name);
    let mut stream = Rows::open(&session, &sql, &what).await?;
    while let Some(tuple) = stream.next().await? {
        rows.push_tuple(&tuple)?;
    }
    let rows = rows.finish(&format!("amostra de {}", table.name), None, Arc::from([]))?;
    session.close().await;
    Ok(rows.batch)
}

async fn scan_keys(
    flavor: Flavor,
    config: &Config,
    object: &str,
    keys: &[String],
    out: mpsc::Sender<RecordBatch>,
) -> Result<()> {
    let session = Settings::new(flavor, config)?.connect(Side::Source).await?;
    let name = TableName::parse(object, schema(config))?;
    let table = tables::find(&session, &TypeCache::default(), &[name]).await?.remove(0);
    readable(&table)?;
    let columns = keys
        .iter()
        .map(|k| {
            table.column(k).cloned().ok_or_else(|| {
                Error::invalid(format!("A tabela {} não tem a coluna {k}.", table.name))
                    .with_fix("Escolha outra chave no pipeline.")
            })
        })
        .collect::<Result<Vec<Column>>>()?;
    let what = format!("ler as chaves de {}", table.name);
    let sql = select(&table, &columns, "", &[], None);
    let mut rows = RowSet::new(object.into(), columns.iter(), &[]);
    let close = |rows: &mut RowSet| -> Result<RecordBatch> {
        let done = rows.finish("", None, Arc::from([]))?;
        if !done.rejects.is_empty() {
            // Uma chave de fora deixaria a comparação errada sem aviso.
            return Err(Error::data(format!("A tabela {} tem uma chave que o Pipedeck não consegue ler.", table.name))
                .with_fix("Procure datas infinitas ou números NaN nas colunas da chave."));
        }
        Ok(done.batch.rows)
    };
    let mut stream = Rows::open(&session, &sql, &what).await?;
    while let Some(tuple) = stream.next().await? {
        rows.push_tuple(&tuple)?;
        if rows.len() >= KEYS && out.send(close(&mut rows)?).await.is_err() {
            // Quem pediu desistiu.
            return Ok(());
        }
    }
    if !rows.is_empty() {
        _ = out.send(close(&mut rows)?).await;
    }
    Ok(())
}

async fn teardown(flavor: Flavor, config: &Config, pipeline: &PipelineKey) -> Result<()> {
    let session = Settings::new(flavor, config)?.connect(Side::Source).await?;
    let name = pipeline.snake();
    slot::drop_slot(&session, &name).await?;
    match slot::drop_publication(&session, &name).await {
        // A publicação de outro dono não segura o log. Quem criou apaga.
        Err(e) if e.kind == ErrorKind::Denied => {
            tracing::warn!(publication = %name, "a publicação é de outro dono e continua na origem");
        }
        done => done?,
    }
    session.close().await;
    Ok(())
}

/// O que fica na origem quando ninguém consegue mais limpar. O slot vem antes: é ele que segura o log.
fn leftovers(pipeline: &PipelineKey) -> Vec<Leftover> {
    let name = pipeline.snake();
    let left = |what: &str, command| Leftover { what: what.into(), name: name.clone(), command };
    vec![left("Slot de replicação", slot::drop_slot_sql(&name)), left("Publicação", slot::drop_publication_sql(&name))]
}

macro_rules! driver {
    ($driver:ty, $flavor:expr) => {
        #[async_trait]
        impl Driver for $driver {
            fn spec(&self) -> DriverSpec {
                spec($flavor)
            }
            fn address_fields(&self) -> &'static [&'static str] {
                // Com outra CA, a senha guardada iria para um servidor que a pessoa não escolheu.
                &["host", "port", "sslmode", "ca"]
            }
            fn place_fields(&self) -> &'static [&'static str] {
                &["host", "port", "database"]
            }
            fn object_id(&self, config: &Config, name: &str) -> String {
                TableName::parse(name, schema(config)).map_or_else(|_| name.trim().to_owned(), |n| n.to_string())
            }
            async fn check(&self, role: Role, config: &Config, scope: &CheckScope) -> Vec<Check> {
                check::run(Settings::new($flavor, config), role, schema(config), scope).await
            }
            async fn discover(&self, config: &Config) -> Result<Vec<ObjectInfo>> {
                discover($flavor, config).await
            }
            async fn sample(&self, config: &Config, _: &Config, stream: &str, limit: usize) -> Result<ChangeBatch> {
                sample($flavor, config, stream, limit).await
            }
            async fn source(&self, config: &Config, plan: SourcePlan) -> Result<Box<dyn Source>> {
                Ok(Box::new(PgSource::new(Settings::new($flavor, config)?.named(plan.pipeline.snake()), plan)))
            }
            async fn destination(&self, config: &Config, plan: DestinationPlan) -> Result<Box<dyn Destination>> {
                let settings = Settings::new($flavor, config)?;
                Ok(Box::new(PgDestination::new(settings, schema(config).to_owned(), plan)))
            }
            async fn scan_keys(
                &self,
                config: &Config,
                _: &Config,
                object: &str,
                keys: &[String],
                out: mpsc::Sender<RecordBatch>,
            ) -> Result<()> {
                scan_keys($flavor, config, object, keys, out).await
            }
            async fn teardown(&self, config: &Config, pipeline: &PipelineKey) -> Result<()> {
                teardown($flavor, config, pipeline).await
            }
            fn leftovers(&self, _: &Config, pipeline: &PipelineKey) -> Vec<Leftover> {
                leftovers(pipeline)
            }
        }
    };
}

driver!(Postgres, Flavor::Postgres);
driver!(CloudSqlPostgres, Flavor::CloudSql);

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> Config {
        Config::from_values([("host", "db"), ("database", "loja"), ("user", "ana")]).with_secret("password", "s3nh4")
    }

    #[test]
    fn campos_validam_sem_rede() {
        assert_eq!(Postgres.validate(Role::Source, &config()), vec![]);
        let mut wrong = config();
        wrong.values.insert("sslmode".into(), "talvez".into());
        wrong.values.remove("host");
        let problems: Vec<String> = Postgres.validate(Role::Source, &wrong).into_iter().map(|p| p.0).collect();
        assert_eq!(problems, ["host", "sslmode"]);
    }

    #[test]
    fn cada_tipo_tem_nome_e_requisitos_proprios() {
        assert_eq!(Postgres.spec().kind, "postgres");
        let cloud = CloudSqlPostgres.spec();
        assert_eq!(cloud.kind, "cloudsql_postgres");
        assert!(cloud.source_setup.contains("cloudsql.logical_decoding"));
        assert!(!Postgres.spec().source_setup.contains("cloudsql"));
    }

    #[test]
    fn a_mesma_tabela_tem_um_nome_so() {
        let id = |config: &Config, name: &str| Postgres.object_id(config, name);
        for name in ["orders", "public.orders", " public.orders ", "\"public\".\"orders\""] {
            assert_eq!(id(&config(), name), "public.orders", "{name}");
        }
        // O Postgres diferencia maiúsculas em um nome entre aspas, e o Pipedeck sempre usa aspas.
        assert_ne!(id(&config(), "Orders"), id(&config(), "orders"));
        let mut other = config();
        other.values.insert(SCHEMA.into(), "vendas".into());
        assert_eq!(id(&other, "orders"), "vendas.orders");
        assert_eq!(id(&config(), "\"sem fim"), "\"sem fim");
    }

    #[test]
    fn trocar_a_ca_pede_a_senha_de_novo() {
        assert!(Postgres.address_fields().contains(&"ca"));
        assert!(CloudSqlPostgres.address_fields().contains(&"ca"));
    }

    #[test]
    fn senha_nao_aparece_na_configuracao() {
        let settings = Settings::new(Flavor::Postgres, &config()).expect("configuração");
        assert!(!format!("{settings:?}").contains("s3nh4"));
    }

    #[test]
    fn o_que_fica_na_origem_tem_o_comando_que_apaga() {
        let key = PipelineKey { id: "x".into(), slug: "loja-a".into() };
        let found = CloudSqlPostgres.leftovers(&Config::default(), &key);
        assert_eq!(found, Postgres.leftovers(&Config::default(), &key));
        let commands: Vec<&str> = found.iter().map(|l| l.command.as_str()).collect();
        assert_eq!(
            commands,
            [
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = 'pipedeck_loja_a';",
                "DROP PUBLICATION IF EXISTS \"pipedeck_loja_a\";"
            ]
        );
        assert!(found.iter().all(|l| l.name == "pipedeck_loja_a"));
    }
}
