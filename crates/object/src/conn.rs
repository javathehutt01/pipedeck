//! O bucket, a pasta e a identidade de cada serviço.

use std::{future::Future, sync::Arc, time::Duration};

use object_store::{
    ObjectStore, RetryConfig, aws::AmazonS3Builder, azure::MicrosoftAzureBuilder, gcp::GoogleCloudStorageBuilder,
    path::Path,
};
use pipedeck_core::{Config, Error, Result};
use reqwest::Url;
use serde::{Deserialize, Serialize};

use crate::{
    http::{self, Connector},
    problem::{explain, late},
};

const REGION: &str = "us-east-1";
/// O prazo de um pedido pequeno. O cliente já repete os que falham dentro dele.
const QUICK: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Flavor {
    S3,
    Gcs,
    Azure,
}

/// Que lugar é este, para a posição de uma leitura não valer em outro.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Place {
    /// O serviço, o bucket e a pasta. No Azure, a conta e o contêiner.
    pub name: String,
    /// O endereço alternativo. Vazio: o do próprio serviço.
    pub endpoint: String,
}

/// Um bucket e a pasta do conector dentro dele.
#[derive(Clone)]
pub struct Store {
    pub inner: Arc<dyn ObjectStore>,
    pub place: Place,
    prefix: Option<Path>,
}

/// Lê um caminho que a pessoa escreveu. `None`: a raiz.
fn path(text: &str) -> Result<Option<Path>> {
    let text = text.trim_matches('/');
    if text.is_empty() || text == "." {
        return Ok(None);
    }
    Path::parse(text).map(Some).map_err(|_| {
        Error::invalid(format!("O caminho {text} não é válido.")).with_fix("Tire barras repetidas e partes como `..`.")
    })
}

fn join(prefix: Option<&Path>, name: &str) -> Result<Option<Path>> {
    Ok(match (prefix, path(name)?) {
        (None, name) => name,
        (Some(prefix), None) => Some(prefix.clone()),
        (Some(prefix), Some(name)) => Some(prefix.parts().chain(name.parts()).collect()),
    })
}

/// O caminho de um nome a partir da raiz do bucket. `None`: a raiz.
pub fn full_path(prefix: &str, name: &str) -> Result<Option<Path>> {
    join(path(prefix)?.as_ref(), name)
}

/// Confere os campos que decidem para onde o cliente vai e com que credencial. Devolve o endereço que alguém digitou.
/// O erro vem com o nome do campo.
pub fn checked(flavor: Flavor, config: &Config) -> Result<Option<Url>, (&'static str, Error)> {
    let on = |field: &'static str| move |e: Error| (field, e);
    path(config.get_or("prefix", "")).map_err(on("prefix"))?;
    // Muita gente cola `s3://bucket/pasta` aqui.
    let (field, title) = if flavor == Flavor::Azure { ("container", "Contêiner") } else { ("bucket", "Bucket") };
    if config.get(field).is_some_and(|n| !n.chars().all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))) {
        let error = Error::invalid(format!("O campo {title} tem só o nome, sem endereço e sem barras."));
        return Err((field, error.with_fix("Se quiser só uma pasta, escreva o caminho dela no campo Pasta.")));
    }
    // A credencial do Google pode trazer o endereço dentro. Ele vale como o digitado, e passa pela mesma conferência.
    let inside = config.secret("credentials").filter(|_| flavor == Flavor::Gcs).and_then(|key| {
        let key: serde_json::Value = serde_json::from_str(key.expose()).ok()?;
        Some(key.get("gcs_base_url")?.as_str()?.to_owned())
    });
    let typed = match (config.get("endpoint"), inside) {
        (Some(text), _) => Some(http::endpoint(text).map_err(on("endpoint"))?),
        (None, Some(text)) => Some(http::endpoint(&text).map_err(on("credentials"))?),
        (None, None) => None,
    };
    // Cada serviço, o campo da credencial dele e os nomes que são dele, também em um endereço privado.
    let (field, filled, names): (_, _, &[&str]) = match flavor {
        Flavor::S3 => {
            http::label(config.get_or("region", REGION), "Região").map_err(on("region"))?;
            let half = |field, text: &str| (field, Error::invalid(text).with_fix("Ou apague os dois campos."));
            match (config.get("access_key"), config.secret("secret_key")) {
                (Some(_), None) => return Err(half("secret_key", "Preencha o segredo da chave de acesso.")),
                (None, Some(_)) => return Err(half("access_key", "Preencha a chave de acesso deste segredo.")),
                (key, _) => ("access_key", key.is_some(), &[".amazonaws.com", ".amazonaws.com.cn"]),
            }
        }
        Flavor::Gcs => ("credentials", config.secret("credentials").is_some(), &[".googleapis.com"]),
        Flavor::Azure => {
            http::label(config.get_or("account", ""), "Conta").map_err(on("account"))?;
            let names = &[".core.windows.net", ".core.usgovcloudapi.net", ".core.chinacloudapi.cn"];
            ("key", config.secret("key").is_some(), names)
        }
    };
    let own = |u: &Url| u.scheme() == "https" && u.host_str().is_some_and(|h| names.iter().any(|n| h.ends_with(n)));
    if !filled && !typed.as_ref().is_none_or(own) {
        // Sem credencial, o cliente usa a identidade da máquina, e o servidor digitado ficaria com ela.
        let error = Error::invalid("Um endereço alternativo pede a credencial dele.");
        return Err((
            field,
            error.with_fix("Preencha este campo. A identidade do ambiente só vale no próprio serviço."),
        ));
    }
    Ok(typed)
}

impl Store {
    pub fn new(inner: Arc<dyn ObjectStore>, prefix: &str) -> Result<Self> {
        Ok(Self { inner, place: Place::default(), prefix: path(prefix)? })
    }

    pub fn open(flavor: Flavor, config: &Config) -> Result<Self> {
        let typed = checked(flavor, config).map_err(|(_, e)| e)?;
        let secret = |name: &str| config.secret(name).map(|s| s.expose().to_owned());
        let endpoint = typed.as_ref().map(|u| u.as_str().trim_end_matches('/').to_owned());
        let connector = Connector::new(typed);
        let client = connector.options();
        let retry = RetryConfig { max_retries: 5, retry_timeout: Duration::from_secs(30), ..RetryConfig::default() };
        let wrong = |_| {
            // O texto do erro pode citar a credencial.
            Error::invalid("A credencial ou o endereço não são válidos.").with_fix("Confira os campos do conector.")
        };
        let inner: Arc<dyn ObjectStore> = match flavor {
            Flavor::S3 => {
                let mut builder = match (config.get("access_key"), secret("secret_key")) {
                    (Some(key), Some(secret)) => {
                        AmazonS3Builder::new().with_access_key_id(key).with_secret_access_key(secret)
                    }
                    _ => AmazonS3Builder::from_env(),
                }
                .with_bucket_name(config.require("bucket", "Bucket")?)
                .with_region(config.get_or("region", REGION));
                if let Some(endpoint) = &endpoint {
                    // Um MinIO atende com o bucket no caminho, e não no nome do servidor.
                    builder = builder.with_endpoint(endpoint.clone()).with_virtual_hosted_style_request(false);
                }
                Arc::new(
                    builder
                        .with_client_options(client)
                        .with_http_connector(connector)
                        .with_retry(retry)
                        .build()
                        .map_err(wrong)?,
                )
            }
            Flavor::Gcs => {
                let mut builder = match secret("credentials") {
                    Some(key) => GoogleCloudStorageBuilder::new().with_service_account_key(key),
                    None => GoogleCloudStorageBuilder::from_env(),
                }
                .with_bucket_name(config.require("bucket", "Bucket")?);
                if let Some(endpoint) = &endpoint {
                    builder = builder.with_base_url(endpoint);
                }
                Arc::new(
                    builder
                        .with_client_options(client)
                        .with_http_connector(connector)
                        .with_retry(retry)
                        .build()
                        .map_err(wrong)?,
                )
            }
            Flavor::Azure => {
                let mut builder = match secret("key") {
                    Some(key) => MicrosoftAzureBuilder::new().with_access_key(key),
                    None => MicrosoftAzureBuilder::from_env(),
                }
                .with_account(config.require("account", "Conta")?)
                .with_container_name(config.require("container", "Contêiner")?);
                if let Some(endpoint) = &endpoint {
                    builder = builder.with_endpoint(endpoint.clone());
                }
                Arc::new(
                    builder
                        .with_client_options(client)
                        .with_http_connector(connector)
                        .with_retry(retry)
                        .build()
                        .map_err(wrong)?,
                )
            }
        };
        let mut store = Self::new(inner, config.get_or("prefix", ""))?;
        let bucket = match flavor {
            Flavor::S3 => format!("s3://{}", config.get_or("bucket", "")),
            Flavor::Gcs => format!("gs://{}", config.get_or("bucket", "")),
            Flavor::Azure => format!("azure://{}/{}", config.get_or("account", ""), config.get_or("container", "")),
        };
        let prefix = store.prefix.as_ref().map_or("", |p| p.as_ref());
        store.place = Place { name: format!("{bucket}/{prefix}"), endpoint: endpoint.unwrap_or_default() };
        Ok(store)
    }

    pub fn root(&self) -> Option<&Path> {
        self.prefix.as_ref()
    }

    /// O caminho completo de um nome. `.` é a pasta do conector.
    pub fn at(&self, name: &str) -> Result<Option<Path>> {
        join(self.prefix.as_ref(), name)
    }

    /// Um pedido com prazo e com o erro já traduzido.
    pub async fn ask<T>(&self, what: &str, request: impl Future<Output = object_store::Result<T>>) -> Result<T> {
        match tokio::time::timeout(QUICK, request).await {
            Ok(done) => done.map_err(|e| explain(&e, what)),
            Err(_) => Err(late(what)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn caminho_junta_a_pasta_do_conector() {
        let store = |prefix: &str| Store::new(Arc::new(object_store::memory::InMemory::new()), prefix).expect("pasta");
        let at = |prefix: &str, name: &str| store(prefix).at(name).expect("caminho").map(|p| p.to_string());
        assert_eq!(at("", "a/b"), Some("a/b".into()));
        assert_eq!(at("/raiz/", "a b"), Some("raiz/a b".into()));
        assert_eq!((at("raiz", "."), at("", ".")), (Some("raiz".into()), None));
        assert!(store("").at("a/../b").is_err());
        assert!(store("").at("a//b").is_err());
    }

    #[test]
    fn o_lugar_tem_o_servico_o_bucket_a_pasta_e_o_endereco() {
        let place = |flavor, values: &[(&str, &str)]| {
            let config = Config::from_values(values.iter().copied()).with_secret("secret_key", "s");
            let config = if flavor == Flavor::S3 { config } else { Config::from_values(values.iter().copied()) };
            Store::open(flavor, &config).expect("abre").place
        };
        let s3 = place(
            Flavor::S3,
            &[("bucket", "b"), ("prefix", "/loja/"), ("endpoint", "http://minio:9000/"), ("access_key", "k")],
        );
        assert_eq!(s3, Place { name: "s3://b/loja".into(), endpoint: "http://minio:9000".into() });
        let azure = place(Flavor::Azure, &[("account", "a"), ("container", "c")]);
        assert_eq!(azure, Place { name: "azure://a/c/".into(), endpoint: String::new() });
    }

    #[test]
    fn credencial_ruim_nao_aparece_no_erro() {
        let config = Config::from_values([("bucket", "b")]).with_secret("credentials", "{s3nh4");
        let error = Store::open(Flavor::Gcs, &config).map(|_| ()).expect_err("não é JSON");
        assert!(!format!("{error:?}").contains("s3nh4"));
    }
}
