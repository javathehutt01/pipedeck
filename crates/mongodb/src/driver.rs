//! O tipo de conector MongoDB.

use std::{sync::Arc, time::Duration};

use arrow::array::RecordBatch;
use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt};
use mongodb::bson::{Document, RawDocumentBuf, doc};
use pipedeck_core::{
    ChangeBatch, Config, Error, Op, Result,
    catalog::{Capabilities, Category, DriverSpec, Field},
    driver::{CheckScope, Destination, DestinationPlan, Driver, Source, SourcePlan, validate_fields},
    infer::EXTRA_COLUMN,
    json::columns,
    model::{Check, ObjectInfo, Role},
};
use tokio::{sync::mpsc, time::timeout};

use crate::{
    check,
    collections::{self, Found, Kind},
    conn::{Server, Settings, uri_problem},
    dest::{DATES, MongoDestination},
    learn::{DOCUMENT, Learned, Observer, Row, SAMPLE, SHAPE, learn, whole_document},
    problem::{explain, slow, within},
    source::{DEFAULT_READERS, INITIAL, MongoSource, READERS},
};

/// Linhas por lote na leitura de chaves.
const KEYS: usize = 65_536;
/// Bytes por lote. Uma chave tirada do documento inteiro lê o documento inteiro.
const KEYS_BYTES: usize = 16 << 20;
const SCAN: Duration = Duration::from_secs(5 * 60);
/// Coleções que ganham uma amostra ao listar. As outras aparecem sem as colunas.
const SAMPLED: usize = 200;
/// O tempo total dessas amostras.
const SAMPLING: Duration = Duration::from_secs(20);

/// MongoDB em qualquer lugar, também no Atlas.
#[derive(Debug, Clone, Copy, Default)]
pub struct MongoDb;

/// Fecha as conexões. Um servidor que não responde não segura quem chama.
async fn close(server: Server) {
    _ = timeout(Duration::from_secs(2), server.client.shutdown().into_future()).await;
}

async fn info(found: Found, sample: bool) -> ObjectInfo {
    let rows = if found.kind == Kind::Plain { found.count().await.ok() } else { None };
    // Uma amostra que falha não esconde a coleção.
    let learned = if sample { learn(&found, false, 100, &[]).await.ok().flatten() } else { None };
    let note = match found.kind {
        Kind::Plain => None,
        Kind::View => Some("É uma visão, e só serve para o batch.".to_owned()),
        Kind::TimeSeries => Some("É uma série temporal, e só serve para o batch.".to_owned()),
    };
    ObjectInfo {
        columns: learned.and_then(|l| l.columns().ok()).map(|s| columns(&s)).unwrap_or_default(),
        keys: if found.kind == Kind::Plain { vec!["_id".into()] } else { Vec::new() },
        name: found.name,
        rows,
        bytes: None,
        note,
    }
}

async fn decode(learned: Arc<Learned>, stream: &str, docs: Vec<RawDocumentBuf>) -> Result<crate::learn::Decoded> {
    let (stream, rows): (Arc<str>, Vec<Row>) =
        (stream.into(), docs.into_iter().map(|doc| Row { op: Op::Insert, doc }).collect());
    let work = tokio::task::spawn_blocking(move || learned.decode(&stream, &rows, "amostra", None));
    work.await.map_err(|_| Error::internal("a leitura de um lote de documentos falhou"))?
}

async fn sample(server: &Server, options: &Config, stream: &str, limit: usize) -> Result<ChangeBatch> {
    let found = collections::find(&server.db, stream.trim()).await?;
    // As colunas são as mesmas que a carga vai escolher.
    let document = whole_document(options);
    let learned = learn(&found, document, SAMPLE, &[]).await?;
    let learned = learned.unwrap_or_else(|| Observer::new(document, found.seekable()).guess());
    let what = format!("ler uma amostra de {}", found.name);
    let find = found.coll.find(Document::new()).limit(i64::try_from(limit.max(1)).unwrap_or(i64::MAX));
    let read = async { find.await?.try_collect().await };
    let mut docs: Vec<RawDocumentBuf> = within(SCAN, &what, read).await?;
    docs.truncate(limit);
    Ok(decode(Arc::new(learned), stream, docs).await?.batch)
}

async fn scan_keys(
    server: &Server,
    options: &Config,
    object: &str,
    keys: &[String],
    out: &mpsc::Sender<RecordBatch>,
) -> Result<()> {
    let found = collections::find(&server.db, object.trim()).await?;
    let document = whole_document(options);
    let Some(learned) = learn(&found, document, SAMPLE, &[]).await? else { return Ok(()) };
    if let Some(key) = keys.iter().find(|k| !learned.has(k)) {
        return Err(Error::invalid(format!("A coleção {} não tem o campo {key}.", found.name))
            .with_fix("Escolha outra chave no pipeline."));
    }
    let learned = Arc::new(learned);
    let what = format!("ler as chaves de {}", found.name);
    let mut find = found.coll.find(Document::new());
    // Estas colunas não são um campo: elas juntam o que o documento tem.
    let gathered = |k: &String| k == EXTRA_COLUMN || (document && k == DOCUMENT);
    if !keys.iter().any(gathered) {
        let mut fields = doc! { "_id": 1 };
        fields.extend(keys.iter().map(|k| (k.clone(), 1.into())));
        find = find.projection(fields);
    }
    if found.seekable() && keys == ["_id"] {
        // Só o índice basta.
        find = find.hint(mongodb::options::Hint::Keys(doc! { "_id": 1 }));
    }
    let mut cursor = within(SCAN, &what, find.into_future()).await?;
    let (mut docs, mut bytes) = (Vec::new(), 0);
    loop {
        let more = timeout(SCAN, cursor.advance()).await.map_err(|_| slow(SCAN, &what))?;
        let more = more.map_err(|e| explain(&e, &what))?;
        if more {
            bytes += cursor.current().as_bytes().len();
            docs.push(cursor.current().to_raw_document_buf());
        }
        if docs.len() >= KEYS || bytes >= KEYS_BYTES || (!more && !docs.is_empty()) {
            bytes = 0;
            let done = decode(learned.clone(), object, std::mem::take(&mut docs)).await?;
            if !done.rejects.is_empty() {
                // Uma chave de fora deixaria a comparação errada sem aviso.
                return Err(Error::data(format!("A coleção {} tem chaves de tipos diferentes.", found.name))
                    .with_fix("Escolha uma chave que tenha o mesmo tipo em todos os documentos."));
            }
            let schema = done.batch.schema();
            let places = keys.iter().map(|k| schema.index_of(k)).collect::<Result<Vec<_>, _>>()?;
            if out.send(done.batch.rows.project(&places)?).await.is_err() {
                // Quem pediu desistiu.
                return Ok(());
            }
        }
        if !more {
            return Ok(());
        }
    }
}

#[async_trait]
impl Driver for MongoDb {
    fn spec(&self) -> DriverSpec {
        let initial = [("copy", "Copiar o que já existe e seguir as mudanças"), ("skip", "Só as mudanças novas")];
        DriverSpec {
            kind: "mongodb".into(),
            label: "MongoDB".into(),
            category: Category::Database,
            roles: vec![Role::Source, Role::Destination],
            reads: "Copia as coleções e depois segue cada inserção, alteração e exclusão.".into(),
            writes: "Cria as coleções e grava documentos por chave, com dados e posição na mesma transação.".into(),
            source_guarantee: "Toda mudança é lida em ordem, enquanto o oplog guardar a posição.".into(),
            destination_guarantee: "Em um replica set, cada registro entra exatamente uma vez.".into(),
            object_name: "coleção".into(),
            object_name_plural: "coleções".into(),
            fields: vec![
                Field::text("uri", "Endereço")
                    .required()
                    .placeholder("mongodb+srv://cluster.exemplo.net")
                    .help("Sem usuário e sem senha. Os nomes do replica set precisam resolver na rede onde o Pipedeck roda."),
                Field::text("database", "Banco").required(),
                Field::text("user", "Usuário").help("Vazio quando o servidor não pede usuário."),
                Field::secret("password", "Senha"),
                Field::text("auth_source", "Banco da autenticação")
                    .default("admin")
                    .advanced()
                    .help("O banco onde o usuário foi criado."),
            ],
            source_options: vec![
                Field::select(SHAPE, "Forma", &[("fields", "Uma coluna por campo"), ("document", "O documento inteiro")])
                    .default("fields")
                    .help(
                        "Uma coluna por campo do primeiro nível, com o tipo escolhido por uma amostra no começo da carga. \
                         Um campo novo vai para a coluna _extra. O documento inteiro fica em uma coluna só, com os tipos do MongoDB.",
                    ),
                Field::select(INITIAL, "Carga inicial", &initial)
                    .default("copy")
                    .help("Só vale no contínuo. O batch sempre copia tudo."),
                Field::number(READERS, "Leituras em paralelo")
                    .default(&DEFAULT_READERS.to_string())
                    .advanced()
                    .help("Leituras que a cópia abre, de 1 a 16. Mais leituras copiam mais rápido e pesam mais na origem."),
            ],
            destination_options: vec![
                Field::select(DATES, "Datas", &[("text", "Texto, com todas as casas"), ("date", "Tipo Date do MongoDB")])
                    .default("text")
                    .help("O tipo Date guarda só milissegundos, e o resto é cortado."),
            ],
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
            source_setup: "1. O modo contínuo precisa de um replica set. Um nó só basta: suba o servidor com `--replSet rs0` e \
                 execute `rs.initiate()`. O batch não precisa.\n\
                 2. Crie o usuário:\n\n```js\nuse admin\n\
                 db.createUser({user: \"pipedeck\", pwd: passwordPrompt(), roles: [{role: \"read\", db: \"loja\"}]})\n```\n\n\
                 3. O oplog precisa guardar mais tempo que a sua maior parada. Com o papel `clusterMonitor`, o teste de conexão confere."
                .into(),
            destination_setup: "Crie o usuário:\n\n```js\nuse admin\n\
                 db.createUser({user: \"pipedeck\", pwd: passwordPrompt(), roles: [{role: \"readWrite\", db: \"loja\"}]})\n```\n\n\
                 O Pipedeck guarda a posição de cada pipeline na coleção `_pipedeck_commits`. Não apague essa coleção."
                .into(),
        }
    }

    fn validate(&self, role: Role, config: &Config) -> Vec<(String, String)> {
        let mut problems = validate_fields(&self.spec(), role, config);
        if let Some(problem) = config.get("uri").and_then(uri_problem) {
            problems.push(("uri".into(), problem.into()));
        }
        if config.get("user").is_none() && config.secret("password").is_some() {
            problems.push(("user".into(), "Preencha Usuário, ou apague a senha.".into()));
        }
        problems
    }

    fn address_fields(&self) -> &'static [&'static str] {
        &["uri"]
    }

    fn object_id(&self, config: &Config, name: &str) -> String {
        // O endereço não leva o banco. O nome de uma coleção pode ter pontos, e o de um banco não.
        format!("{}.{}", config.get_or("database", ""), name.trim())
    }

    async fn check(&self, role: Role, config: &Config, scope: &CheckScope) -> Vec<Check> {
        check::run(Settings::new(config), role, scope).await
    }

    async fn discover(&self, config: &Config) -> Result<Vec<ObjectInfo>> {
        let server = Settings::new(config)?.connect().await?;
        let mut found = collections::discover(&server.db).await?;
        found.truncate(5_000);
        let end = tokio::time::Instant::now() + SAMPLING;
        let all = futures::stream::iter(found.into_iter().enumerate())
            .map(|(at, found)| async move {
                // Depois do prazo, a lista continua sem as colunas.
                info(found, at < SAMPLED && tokio::time::Instant::now() < end).await
            })
            .buffered(8)
            .collect()
            .await;
        close(server).await;
        Ok(all)
    }

    async fn sample(&self, config: &Config, options: &Config, stream: &str, limit: usize) -> Result<ChangeBatch> {
        let server = Settings::new(config)?.connect().await?;
        let done = sample(&server, options, stream, limit).await;
        close(server).await;
        done
    }

    async fn source(&self, config: &Config, plan: SourcePlan) -> Result<Box<dyn Source>> {
        Ok(Box::new(MongoSource::new(Settings::new(config)?, plan)))
    }

    async fn destination(&self, config: &Config, plan: DestinationPlan) -> Result<Box<dyn Destination>> {
        Ok(Box::new(MongoDestination::new(Settings::new(config)?, plan)))
    }

    async fn scan_keys(
        &self,
        config: &Config,
        options: &Config,
        object: &str,
        keys: &[String],
        out: mpsc::Sender<RecordBatch>,
    ) -> Result<()> {
        let server = Settings::new(config)?.connect().await?;
        let done = scan_keys(&server, options, object, keys, &out).await;
        close(server).await;
        done
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> Config {
        Config::from_values([("uri", "mongodb://db:27017/?replicaSet=rs0"), ("database", "loja"), ("user", "ana")])
            .with_secret("password", "s3nh4")
    }

    fn problems(config: &Config) -> Vec<String> {
        MongoDb.validate(Role::Source, config).into_iter().map(|p| p.0).collect()
    }

    #[test]
    fn campos_validam_sem_rede() {
        assert_eq!(problems(&config()), [""; 0]);
        let mut wrong = config();
        wrong.values.insert("uri".into(), "mongodb://ana:s3nh4@db".into());
        wrong.values.remove("user");
        assert_eq!(problems(&wrong), ["uri", "user"]);
        assert!(!format!("{:?}", MongoDb.validate(Role::Source, &wrong)).contains("s3nh4"));
        let open = Config::from_values([("uri", "mongodb://db"), ("database", "loja")]);
        assert_eq!(problems(&open), [""; 0], "um servidor sem usuário");
    }

    #[test]
    fn a_mesma_colecao_tem_um_nome_so() {
        assert_eq!(MongoDb.object_id(&config(), " pedidos "), "loja.pedidos");
        let mut other = config();
        other.values.insert("database".into(), "outra".into());
        assert_ne!(MongoDb.object_id(&other, "pedidos"), "loja.pedidos");
    }
}
