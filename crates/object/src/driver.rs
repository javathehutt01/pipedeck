//! Os três tipos de conector.

use std::sync::Arc;

use arrow::array::RecordBatch;
use async_trait::async_trait;
use pipedeck_core::{
    ChangeBatch, Config, Error, Result,
    catalog::{Capabilities, Category, DriverSpec, Field, FieldKind},
    driver::{CheckScope, Destination, DestinationPlan, Driver, Source, SourcePlan, Tuning, validate_fields},
    learn::Learner,
    model::{Check, ObjectInfo, Role},
};
use tokio::sync::mpsc;

use crate::{
    check,
    conn::{Flavor, Store, checked, full_path},
    dest::FileDestination,
    folder::{Folder, label, list_up_to},
    format::{Choice, FORMATS},
    keys,
    read::{Event, start},
    source::{FileSource, one_piece},
};

/// Amazon S3, e o que fala o mesmo protocolo, como MinIO e Cloudflare R2.
#[derive(Debug, Clone, Copy, Default)]
pub struct S3;

/// Google Cloud Storage.
#[derive(Debug, Clone, Copy, Default)]
pub struct Gcs;

/// Azure Blob Storage.
#[derive(Debug, Clone, Copy, Default)]
pub struct AzureBlob;

fn fields(flavor: Flavor) -> Vec<Field> {
    let prefix = Field::text("prefix", "Pasta").placeholder("loja/").help("Vazio usa o bucket inteiro.");
    let endpoint = |text: &str| {
        Field::text("endpoint", "Endereço alternativo")
            .advanced()
            .placeholder(text)
            .help("Só para um serviço compatível. Pede a credencial.")
    };
    match flavor {
        Flavor::S3 => vec![
            Field::text("bucket", "Bucket").required().placeholder("minha-loja").help("Só o nome, sem s3://."),
            Field::text("region", "Região")
                .default("us-east-1")
                .placeholder("sa-east-1")
                .help("Onde o bucket mora. O console da AWS mostra na lista de buckets."),
            prefix,
            Field::text("access_key", "Chave de acesso")
                .help("Vazio usa a identidade do ambiente, como um papel do IAM. É o jeito mais seguro."),
            Field::secret("secret_key", "Segredo da chave")
                .help("A AWS só o mostra na hora em que a chave de acesso é criada."),
            endpoint("https://minio.empresa.interna:9000"),
        ],
        Flavor::Gcs => vec![
            Field::text("bucket", "Bucket").required().placeholder("minha-loja").help("Só o nome, sem gs://."),
            prefix,
            Field { secret: true, ..Field::new("credentials", "Chave da conta de serviço", FieldKind::Multiline) }
                .placeholder("{ \"type\": \"service_account\", ... }")
                .help("O arquivo JSON inteiro. Vazio usa a identidade do ambiente. É o jeito mais seguro."),
            endpoint("https://storage.empresa.interna"),
        ],
        Flavor::Azure => vec![
            Field::text("account", "Conta de armazenamento")
                .required()
                .placeholder("minhaloja")
                .help("O nome que vem antes de .blob.core.windows.net."),
            Field::text("container", "Contêiner")
                .required()
                .help("A divisão da conta onde os arquivos ficam. Só o nome."),
            prefix.help("Vazio usa o contêiner inteiro."),
            Field::secret("key", "Chave da conta")
                .help("Vazio usa a identidade do ambiente, como uma identidade gerenciada. É o jeito mais seguro."),
            endpoint("https://conta.blob.empresa.interna"),
        ],
    }
}

fn setup(flavor: Flavor) -> (String, String) {
    let (read, write) = match flavor {
        Flavor::S3 => (
            "A identidade precisa de `s3:ListBucket` no bucket e de `s3:GetObject` nos arquivos da pasta.",
            "A identidade precisa de `s3:ListBucket` no bucket e de `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject` e \
             `s3:AbortMultipartUpload` nos arquivos da pasta.",
        ),
        Flavor::Gcs => (
            "A conta de serviço precisa do papel `Storage Object Viewer` no bucket.",
            "A conta de serviço precisa do papel `Storage Object User` no bucket.",
        ),
        Flavor::Azure => (
            "A identidade precisa do papel `Storage Blob Data Reader` no contêiner.",
            "A identidade precisa do papel `Storage Blob Data Contributor` no contêiner.",
        ),
    };
    (
        format!(
            "{read}\n\nCada pasta é uma entrada, e o Pipedeck lê os arquivos dela e das pastas de dentro. Nomes que \
             começam com `_` ou `.` não são lidos."
        ),
        format!(
            "{write}\n\nO Pipedeck guarda a posição em `_pipedeck/`, dentro da pasta. Não apague essa pasta, e tire-a das \
             regras que apagam arquivos velhos. Crie uma regra que descarta envios em partes que não terminaram."
        ),
    )
}

fn spec(flavor: Flavor) -> DriverSpec {
    let (kind, label) = match flavor {
        Flavor::S3 => ("s3", "Amazon S3"),
        Flavor::Gcs => ("gcs", "Google Cloud Storage"),
        Flavor::Azure => ("azure_blob", "Azure Blob Storage"),
    };
    let separators =
        [("comma", "Vírgula"), ("semicolon", "Ponto e vírgula"), ("tab", "Tabulação"), ("pipe", "Barra |")];
    let (source_setup, destination_setup) = setup(flavor);
    DriverSpec {
        kind: kind.into(),
        label: label.into(),
        category: Category::Files,
        roles: vec![Role::Source, Role::Destination],
        reads: "Lê pastas com Parquet, CSV e JSON Lines e procura arquivos novos. O CSV e o JSON Lines podem estar em .gz \
                ou .zst."
            .into(),
        writes: "Grava um arquivo por entrega e por tabela, em Parquet, JSON Lines ou CSV.".into(),
        source_guarantee: "Cada linha entra uma vez, na ordem da data dos arquivos e, na mesma data, do nome. Um \
                           arquivo que muda entra de novo, inteiro. Um arquivo que aparece com data mais de 2 horas \
                           antes do mais novo já lido não entra. Com mais de 5 mil arquivos nessas 2 horas, esse prazo \
                           encurta."
            .into(),
        destination_guarantee: "Cada mudança fica em um só arquivo, exatamente uma vez. O destino só acrescenta: uma \
                                alteração é uma linha nova, e uma exclusão é uma linha com a chave e `_pipedeck_op` igual \
                                a `delete`. `_pipedeck_at` tem a hora da mudança. Depois de uma queda, um arquivo não \
                                confirmado pode aparecer. Ele some quando o pipeline volta."
            .into(),
        object_name: "pasta".into(),
        object_name_plural: "pastas".into(),
        fields: fields(flavor),
        source_options: vec![
            Field::select("format", "Formato", &FORMATS)
                .default("auto")
                .help("No CSV, toda coluna entra como texto, e um campo vazio é nulo. A primeira linha tem os nomes."),
            Field::select("delimiter", "Separador do CSV", &separators).default("comma").when("format", &["auto", "csv"]),
            Field::number("interval", "Intervalo, em segundos")
                .default("60")
                .help("De quanto em quanto tempo procurar arquivos novos. Só vale no contínuo."),
            Field::number("readers", "Leituras em paralelo")
                .default("4")
                .advanced()
                .help("Arquivos abertos ao mesmo tempo, de 1 a 16."),
        ],
        destination_options: vec![
            Field::select("format", "Formato", &[("parquet", "Parquet"), ("jsonl", "JSON Lines"), ("csv", "CSV")])
                .default("parquet"),
            Field::select("compression", "Compressão", &[("zstd", "zstd"), ("gzip", "gzip"), ("none", "Nenhuma")])
                .default("zstd"),
            Field::select("partition", "Pastas por data", &[("none", "Não"), ("day", "Por dia"), ("hour", "Por hora")])
                .default("none")
                .help("Usa a hora da entrega, em UTC: date=2026-03-01/hour=14/."),
        ],
        capabilities: Capabilities {
            cdc: false,
            continuous: true,
            batch: true,
            reads_deletes: false,
            writes_deletes: true,
            transactional: true,
            mirror_deletes: false,
            verify: true,
        },
        source_setup,
        destination_setup,
    }
}

/// A pasta a partir da raiz do bucket. `loja` com `pedidos` e `loja/pedidos/` sem pasta no conector são a mesma.
fn object_id(config: &Config, name: &str) -> String {
    let full = full_path(config.get_or("prefix", ""), name.trim());
    full.map_or_else(|_| name.trim().to_owned(), |path| path.map_or_else(|| ".".into(), |p| p.to_string()))
}

/// A leitura entra nas pastas de dentro. `.` é o bucket inteiro. Os dois nomes vêm de [`object_id`].
fn contains(outer: &str, inner: &str) -> bool {
    outer == "." || inner.strip_prefix(outer).is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

async fn discover(store: &Store) -> Result<Vec<ObjectInfo>> {
    let found = store.ask("listar as pastas", store.inner.list_with_delimiter(store.root())).await?;
    let hidden = |name: &str| name.starts_with(['_', '.']);
    let info =
        |name: String| ObjectInfo { name, columns: Vec::new(), keys: Vec::new(), rows: None, bytes: None, note: None };
    let mut folders: Vec<ObjectInfo> = found
        .common_prefixes
        .iter()
        .filter_map(|p| p.filename())
        .filter(|n| !hidden(n))
        .map(|n| info(n.to_owned()))
        .collect();
    if found.objects.iter().any(|o| o.location.filename().is_some_and(|n| !hidden(n)) && o.size > 0) {
        let note = Some("Os arquivos soltos e os de todas as pastas de dentro.".to_owned());
        folders.insert(0, ObjectInfo { note, ..info(".".into()) });
    }
    folders.truncate(5000);
    Ok(folders)
}

/// Quantos arquivos a prévia olha.
const SAMPLED: usize = 200;

async fn sample(store: &Store, options: &Config, name: &str, limit: usize) -> Result<ChangeBatch> {
    let choice = Choice::new(options)?;
    let listing = list_up_to(store, name, &Folder::default(), SAMPLED).await?;
    if listing.files.is_empty() {
        return Err(Error::not_found(format!("A pasta {name} está vazia ou não existe."))
            .with_fix("Confira o nome da pasta. Nomes que começam com _ ou . não são lidos."));
    }
    let stream: Arc<str> = name.into();
    let tuning = Tuning { rows: limit.max(1), bytes: 1 << 20, ..Tuning::default() };
    let mut reason = None;
    // O primeiro pedaço com linhas basta: outro arquivo pode ter outras colunas.
    for file in listing.files {
        let mut events = start(store, file.clone(), 0, choice, tuning);
        while let Some(event) = events.recv().await {
            let Event::Piece(piece) = event? else { continue };
            reason = reason.or_else(|| piece.broken.first().map(|b| b.reason.clone()));
            let (batch, _) = one_piece(&stream, label(&file.path), piece.body, &mut Learner::default())?;
            if let Some(batch) = batch.filter(|b| !b.is_empty()) {
                let rows = batch.len().min(limit);
                let ops = batch.ops.slice(0, rows);
                return Ok(ChangeBatch { rows: batch.rows.slice(0, rows), ops, ..batch });
            }
        }
    }
    Err(Error::data(format!("Nenhuma linha da amostra serve. {}", reason.unwrap_or_default()))
        .with_fix("Confira o formato e o separador nas opções da entrada."))
}

// A pasta do conector não está em `place_fields`, porque `object_id` já a leva: dois conectores com pastas diferentes no
// mesmo bucket podem chegar aos mesmos arquivos.
macro_rules! driver {
    ($driver:ty, $flavor:expr, $address:expr, $place:expr) => {
        #[async_trait]
        impl Driver for $driver {
            fn spec(&self) -> DriverSpec {
                spec($flavor)
            }
            fn address_fields(&self) -> &'static [&'static str] {
                $address
            }
            fn place_fields(&self) -> &'static [&'static str] {
                $place
            }
            fn object_id(&self, config: &Config, name: &str) -> String {
                object_id(config, name)
            }
            fn contains(&self, outer: &str, inner: &str) -> bool {
                contains(outer, inner)
            }
            fn expiry(&self) -> Option<&'static str> {
                Some("Tire destas pastas as regras que apagam arquivos antigos, ou desligue Refletir exclusões.")
            }
            fn validate(&self, role: Role, config: &Config) -> Vec<(String, String)> {
                let mut problems = validate_fields(&self.spec(), role, config);
                if problems.is_empty()
                    && let Err((field, e)) = checked($flavor, config)
                {
                    let fix = e.fix.map(|f| format!(" {f}")).unwrap_or_default();
                    problems.push((field.into(), e.message + &fix));
                }
                problems
            }
            async fn check(&self, role: Role, config: &Config, scope: &CheckScope) -> Vec<Check> {
                check::run(Store::open($flavor, config), role, scope).await
            }
            async fn discover(&self, config: &Config) -> Result<Vec<ObjectInfo>> {
                discover(&Store::open($flavor, config)?).await
            }
            async fn sample(
                &self,
                config: &Config,
                options: &Config,
                stream: &str,
                limit: usize,
            ) -> Result<ChangeBatch> {
                sample(&Store::open($flavor, config)?, options, stream, limit).await
            }
            async fn source(&self, config: &Config, plan: SourcePlan) -> Result<Box<dyn Source>> {
                Ok(Box::new(FileSource::new(Store::open($flavor, config)?, plan)?))
            }
            async fn destination(&self, config: &Config, plan: DestinationPlan) -> Result<Box<dyn Destination>> {
                Ok(Box::new(FileDestination::new(Store::open($flavor, config)?, plan)?))
            }
            async fn scan_keys(
                &self,
                config: &Config,
                options: &Config,
                object: &str,
                keys: &[String],
                out: mpsc::Sender<RecordBatch>,
            ) -> Result<()> {
                keys::scan(&Store::open($flavor, config)?, options, object, keys, &out).await
            }
        }
    };
}

driver!(S3, Flavor::S3, &["endpoint", "region"], &["endpoint", "bucket"]);
driver!(Gcs, Flavor::Gcs, &["endpoint"], &["endpoint", "bucket"]);
driver!(AzureBlob, Flavor::Azure, &["endpoint", "account"], &["endpoint", "account", "container"]);
