//! Os dois tipos de conector: MySQL e Cloud SQL.

use arrow::array::RecordBatch;
use async_trait::async_trait;
use pipedeck_core::{
    ChangeBatch, Config, Error, Result,
    catalog::{Capabilities, Category, DriverSpec, Field, FieldKind},
    driver::{CheckScope, Destination, DestinationPlan, Driver, Source, SourcePlan},
    model::{Check, ObjectInfo, Role},
};
use tokio::sync::mpsc;

use crate::{
    check,
    conn::{Flavor, Settings, Side},
    copy::{Rows, select},
    dest::MyDestination,
    names::TableName,
    source::{DEFAULT_READERS, INITIAL, MySource, READERS},
    tables,
    types::{Column, Reading, TIMES, TINYINT1, ZERO_DATES},
    values::RowSet,
};

/// Linhas por lote na leitura de chaves.
const KEYS: usize = 65_536;

/// MySQL em qualquer lugar. O modo batch também lê e grava no MariaDB.
#[derive(Debug, Clone, Copy, Default)]
pub struct MySql;

/// MySQL no Cloud SQL do Google.
#[derive(Debug, Clone, Copy, Default)]
pub struct CloudSqlMySql;

fn spec(flavor: Flavor) -> DriverSpec {
    let cloud = flavor == Flavor::CloudSql;
    let modes = [
        ("disabled", "Sem TLS"),
        ("preferred", "Com TLS, se o servidor aceitar"),
        ("required", "Sempre com TLS, sem conferir o servidor"),
        ("verify_identity", "Sempre com TLS, e confere o servidor"),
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
        Field::new("ca", "Certificado da CA", FieldKind::Multiline).when("tls", &["verify_identity"]).help(if cloud {
            "Baixe o certificado da instância no console do Google Cloud. O endereço precisa ser o nome DNS dela."
        } else {
            "Vazio usa as autoridades públicas. Um banco com CA própria, como o do Amazon RDS, precisa do certificado."
        });
    let fields = vec![
        host.required(),
        Field::number("port", "Porta").default("3306"),
        Field::text("database", "Banco").required(),
        Field::text("user", "Usuário").required(),
        Field::secret("password", "Senha").required(),
        Field::select("tls", "TLS", &modes).default(if cloud { "required" } else { "preferred" }),
        ca,
    ];
    let initial = [("copy", "Copiar o que já existe e seguir as mudanças"), ("skip", "Só as mudanças novas")];
    let prepare = if cloud {
        "1. Ligue os backups automáticos e a recuperação pontual na instância. Isso liga o binlog.\n\
         2. Ligue a flag `binlog_row_metadata` com o valor `FULL`.\n"
    } else {
        "1. Ponha estas linhas na configuração do servidor e reinicie:\n\n```ini\nserver_id = 1\nlog_bin = binlog\n\
         binlog_format = ROW\nbinlog_row_image = FULL\nbinlog_row_metadata = FULL\nbinlog_expire_logs_seconds = 604800\n```\n\n\
         2. Se puder, ligue também o GTID (`gtid_mode = ON`). Com ele, o pipeline continua \
         depois de uma troca do servidor principal.\n"
    };
    DriverSpec {
        kind: if cloud { "cloudsql_mysql" } else { "mysql" }.into(),
        label: if cloud { "Cloud SQL para MySQL" } else { "MySQL" }.into(),
        category: Category::Database,
        roles: vec![Role::Source, Role::Destination],
        reads: "Copia as tabelas e depois segue cada inserção, alteração e exclusão pelo binlog.".into(),
        writes: "Cria as tabelas e grava por chave, com dados e posição na mesma transação.".into(),
        source_guarantee:
            "Nenhuma mudança se perde, e a ordem de cada chave é a do banco. Se a cópia de uma tabela sem chave \
                           primária cai no meio, ela recomeça do início, e o destino pode receber linhas repetidas."
                .into(),
        destination_guarantee: "Cada mudança entra exatamente uma vez. Sem chave, uma alteração vira outra linha.".into(),
        object_name: "tabela".into(),
        object_name_plural: "tabelas".into(),
        fields,
        source_options: vec![
            Field::select(INITIAL, "Carga inicial", &initial)
                .default("copy")
                .help("Só vale no contínuo. O batch sempre copia tudo."),
            Field::select(TINYINT1, "TINYINT(1)", &[("boolean", "Sim ou não"), ("integer", "Número")])
                .default("boolean")
                .advanced()
                .help("O MySQL escreve BOOLEAN como TINYINT(1). Escolha número se a coluna guarda outros valores além de 0 e 1."),
            Field::select(ZERO_DATES, "Data zero", &[("reject", "Recusar a linha"), ("null", "Guardar vazio")])
                .default("reject")
                .advanced()
                .help("0000-00-00 não existe no calendário, e outros bancos não guardam."),
            Field::select(TIMES, "TIME", &[("time", "Hora do dia"), ("text", "Texto")])
                .default("time")
                .advanced()
                .help("TIME também guarda durações, de -838 h a 838 h. Escolha texto se a coluna guarda durações."),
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
             CREATE USER 'pipedeck'@'%' IDENTIFIED BY '...';\n\
             GRANT SELECT ON loja.* TO 'pipedeck'@'%';\n\
             GRANT REPLICATION SLAVE, REPLICATION CLIENT, RELOAD ON *.* TO 'pipedeck'@'%';\n```\n\n\
             Com o GTID ligado, `RELOAD` não é necessário. O batch só precisa do `SELECT`, e aceita uma réplica de leitura.\n\n\
             O contínuo não lê um MariaDB. O batch lê."
        ),
        destination_setup: "O usuário precisa criar tabelas no banco:\n\n```sql\n\
             CREATE USER 'pipedeck'@'%' IDENTIFIED BY '...';\n\
             GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, CREATE TEMPORARY TABLES ON loja.* TO 'pipedeck'@'%';\n```\n\n\
             O Pipedeck guarda a posição de cada pipeline na tabela `_pipedeck_commits`. Não apague essa tabela."
            .into(),
    }
}

async fn discover(flavor: Flavor, config: &Config) -> Result<Vec<ObjectInfo>> {
    let settings = Settings::new(flavor, config)?;
    let mut session = settings.connect(Side::Source).await?;
    let tables = tables::discover(&mut session, &settings.database).await?;
    session.close().await;
    Ok(tables.iter().map(|t| t.info(&settings.database)).collect())
}

async fn sample(flavor: Flavor, config: &Config, options: &Config, stream: &str, limit: usize) -> Result<ChangeBatch> {
    let settings = Settings::new(flavor, config)?;
    let reading = Reading::new(options);
    let mut session = settings.connect(Side::Source).await?;
    let name = TableName::parse(stream, &settings.database)?;
    let table = tables::find(&mut session, &[name], reading).await?.remove(0);
    tables::readable(&mut session, &table).await?;
    let mut rows = RowSet::new(stream.into(), table.columns.iter(), table.key(), reading);
    let columns: Vec<&Column> = table.columns.iter().collect();
    let sql = select(&table, &columns, "", false, Some(&limit.to_string()));
    let what = format!("ler uma amostra de {}", table.name);
    let mut read = Rows::open(&mut session, &sql, &what).await?;
    while read.fill(&mut rows).await? {}
    drop(read);
    session.close().await;
    Ok(rows.finish(&format!("amostra de {}", table.name), None)?.batch)
}

async fn scan_keys(
    flavor: Flavor,
    config: &Config,
    options: &Config,
    object: &str,
    keys: &[String],
    out: mpsc::Sender<RecordBatch>,
) -> Result<()> {
    let settings = Settings::new(flavor, config)?;
    // A chave precisa sair como a carga a leu, ou as duas pontas não combinam.
    let reading = Reading::new(options);
    let mut session = settings.connect(Side::Source).await?;
    let name = TableName::parse(object, &settings.database)?;
    let table = tables::find(&mut session, &[name], reading).await?.remove(0);
    let columns = keys
        .iter()
        .map(|k| {
            table.column(k).ok_or_else(|| {
                Error::invalid(format!("A tabela {} não tem a coluna {k}.", table.name))
                    .with_fix("Escolha outra chave no pipeline.")
            })
        })
        .collect::<Result<Vec<&Column>>>()?;
    let what = format!("ler as chaves de {}", table.name);
    let sql = select(&table, &columns, "", false, None);
    let mut rows = RowSet::new(object.into(), columns.iter().copied(), &[], reading);
    let close = |rows: &mut RowSet| -> Result<RecordBatch> {
        let done = rows.finish("", None)?;
        if !done.rejects.is_empty() {
            // Uma chave de fora deixaria a comparação errada sem aviso.
            return Err(Error::data(format!("A tabela {} tem uma chave que o Pipedeck não consegue ler.", table.name))
                .with_fix("Procure datas zero ou números fora do comum nas colunas da chave."));
        }
        Ok(done.batch.rows)
    };
    let mut read = Rows::open(&mut session, &sql, &what).await?;
    while read.fill(&mut rows).await? {
        if rows.len() >= KEYS && out.send(close(&mut rows)?).await.is_err() {
            // Quem pediu desistiu.
            return Ok(());
        }
    }
    drop(read);
    if !rows.is_empty() {
        _ = out.send(close(&mut rows)?).await;
    }
    session.close().await;
    Ok(())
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
                &["host", "port", "tls", "ca"]
            }
            fn place_fields(&self) -> &'static [&'static str] {
                // O banco vai no nome do objeto.
                &["host", "port"]
            }
            fn object_id(&self, config: &Config, name: &str) -> String {
                let database = config.get_or("database", "");
                TableName::parse(name, database).map_or_else(|_| name.trim().to_owned(), |n| n.to_string())
            }
            async fn check(&self, role: Role, config: &Config, scope: &CheckScope) -> Vec<Check> {
                check::run(Settings::new($flavor, config), role, scope).await
            }
            async fn discover(&self, config: &Config) -> Result<Vec<ObjectInfo>> {
                discover($flavor, config).await
            }
            async fn sample(
                &self,
                config: &Config,
                options: &Config,
                stream: &str,
                limit: usize,
            ) -> Result<ChangeBatch> {
                sample($flavor, config, options, stream, limit).await
            }
            async fn source(&self, config: &Config, plan: SourcePlan) -> Result<Box<dyn Source>> {
                Ok(Box::new(MySource::new(Settings::new($flavor, config)?, plan)))
            }
            async fn destination(&self, config: &Config, plan: DestinationPlan) -> Result<Box<dyn Destination>> {
                Ok(Box::new(MyDestination::new(Settings::new($flavor, config)?, plan)))
            }
            async fn scan_keys(
                &self,
                config: &Config,
                options: &Config,
                object: &str,
                keys: &[String],
                out: mpsc::Sender<RecordBatch>,
            ) -> Result<()> {
                scan_keys($flavor, config, options, object, keys, out).await
            }
        }
    };
}

driver!(MySql, Flavor::MySql);
driver!(CloudSqlMySql, Flavor::CloudSql);

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> Config {
        Config::from_values([("host", "db"), ("database", "loja"), ("user", "ana")]).with_secret("password", "s3nh4")
    }

    #[test]
    fn campos_validam_sem_rede() {
        assert_eq!(MySql.validate(Role::Source, &config()), vec![]);
        let mut wrong = config();
        wrong.values.insert("tls".into(), "talvez".into());
        wrong.values.remove("host");
        let problems: Vec<String> = MySql.validate(Role::Source, &wrong).into_iter().map(|p| p.0).collect();
        assert_eq!(problems, ["host", "tls"]);
    }

    #[test]
    fn cada_tipo_tem_nome_e_requisitos_proprios() {
        assert_eq!(MySql.spec().kind, "mysql");
        let cloud = CloudSqlMySql.spec();
        assert_eq!(cloud.kind, "cloudsql_mysql");
        assert!(cloud.source_setup.contains("recuperação pontual"));
        assert!(MySql.spec().source_setup.contains("log_bin"));
    }

    #[test]
    fn a_mesma_tabela_tem_um_nome_so() {
        for name in ["pedidos", "loja.pedidos", " loja.pedidos "] {
            assert_eq!(MySql.object_id(&config(), name), "loja.pedidos", "{name}");
        }
        assert_ne!(MySql.object_id(&config(), "outra.pedidos"), "loja.pedidos");
    }

    #[test]
    fn senha_nao_aparece_na_configuracao() {
        let settings = Settings::new(Flavor::MySql, &config()).expect("configuração");
        assert!(!format!("{settings:?}").contains("s3nh4"));
    }

    #[test]
    fn opcoes_do_motivo_de_recusa_existem_na_tela() {
        // Os motivos em `values` citam estes nomes.
        let labels: Vec<String> = MySql.spec().source_options.into_iter().map(|f| f.label).collect();
        for name in ["TINYINT(1)", "Data zero", "TIME"] {
            assert!(labels.iter().any(|l| l == name), "{name}");
        }
    }
}
