//! O cliente HTTP dos três serviços: aonde ele pode ir.
//!
//! O `object_store` segue redirecionamentos e resolve nomes sem conferir. Um endereço digitado poderia responder com um
//! desvio para o servidor de metadados da nuvem, e a resposta voltaria como o conteúdo de um arquivo.

use std::{net::SocketAddr, time::Duration};

use object_store::{
    ClientConfigKey, ClientOptions,
    client::{HttpClient, HttpConnector},
};
use pipedeck_core::{Error, Result, net};
use reqwest::{
    Url,
    dns::{Addrs, Name, Resolve, Resolving},
    redirect::Policy,
};

/// O nome do servidor de metadados do Google. Os das outras nuvens são IPs, que não passam pelo resolvedor.
const METADATA: &str = "metadata.google.internal";

/// Lê o endereço que a pessoa digitou. O texto usado é o que sai daqui: outro leitor poderia achar outro servidor nele.
pub fn endpoint(text: &str) -> Result<Url> {
    let wrong = |text: &str| Error::invalid(text).with_fix("Use algo como https://servidor:9000.");
    let url = Url::parse(text).map_err(|_| wrong("O endereço alternativo não é válido."))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(wrong("O endereço alternativo precisa começar com https:// ou http://."));
    }
    let extra = url.query().is_some() || url.fragment().is_some() || !url.username().is_empty();
    let Some(host) = url.host_str().filter(|_| !extra && url.password().is_none()) else {
        return Err(wrong("O endereço alternativo não é válido."));
    };
    net::check_literal(host)?;
    Ok(url)
}

/// Uma parte do nome do servidor, como a região. Outro caractere mudaria o servidor.
pub fn label<'a>(text: &'a str, field: &str) -> Result<&'a str> {
    if !text.is_empty() && text.chars().all(|c| c.is_ascii_alphanumeric() || c == '-') {
        return Ok(text);
    }
    Err(Error::invalid(format!("O campo {field} não é válido.")).with_fix("Use só letras, números e hífen."))
}

/// Monta o cliente no lugar do que vem com o `object_store`.
#[derive(Debug)]
pub struct Connector {
    typed: Option<Url>,
}

impl Connector {
    pub fn new(typed: Option<Url>) -> Self {
        Self { typed }
    }
    fn plain(&self) -> bool {
        self.typed.as_ref().is_some_and(|u| u.scheme() == "http")
    }
    /// O prazo do cliente vale para o corpo inteiro e cortaria um arquivo grande. Cada leitura tem o seu prazo.
    pub fn options(&self) -> ClientOptions {
        ClientOptions::new().with_timeout_disabled().with_allow_http(self.plain())
    }
}

impl HttpConnector for Connector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        // O `object_store` só liga o HTTP por conta própria para o servidor de metadados. Fora da nuvem ele não existe,
        // e a espera seria longa.
        let http = options.get_config_value(&ClientConfigKey::AllowHttp).as_deref() == Some("true");
        let wait = if http && !self.plain() { 1 } else { 10 };
        let client = reqwest::Client::builder()
            .user_agent("pipedeck")
            .connect_timeout(Duration::from_secs(wait))
            .https_only(!http)
            .redirect(Policy::none())
            .dns_resolver(Names { typed: self.typed.as_ref().and_then(|u| u.host_str()).map(str::to_owned) })
            // O tamanho de um arquivo é o que o serviço informa, sem descomprimir.
            .no_gzip()
            .no_brotli()
            .no_zstd()
            .no_deflate()
            .build()
            .map_err(|e| object_store::Error::Generic { store: "HTTP", source: Box::new(e) })?;
        Ok(HttpClient::new(client))
    }
}

/// Resolve um nome e recusa o que um conector não pode usar.
struct Names {
    typed: Option<String>,
}

impl Names {
    /// A identidade da máquina vem do servidor de metadados. Ele só vale quando ninguém digitou o nome dele.
    fn is_identity(&self, name: &str) -> bool {
        name == METADATA && self.typed.as_deref() != Some(METADATA)
    }
}

impl Resolve for Names {
    fn resolve(&self, name: Name) -> Resolving {
        let identity = self.is_identity(name.as_str());
        Box::pin(async move {
            // A porta certa entra depois.
            let found: Vec<SocketAddr> = if identity {
                tokio::net::lookup_host((name.as_str(), 0)).await?.collect()
            } else {
                net::lookup(name.as_str(), 0).await?
            };
            Ok(Box::new(found.into_iter()) as Addrs)
        })
    }
}

#[cfg(test)]
mod tests {
    use futures::TryStreamExt;
    use object_store::ObjectStoreExt;
    use pipedeck_core::{Config, driver::Driver, model::Role};
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::any};

    use super::*;
    use crate::{
        AzureBlob, Gcs, S3,
        conn::{Flavor, Store},
    };

    fn open(flavor: Flavor, values: &[(&str, &str)]) -> Result<Store> {
        let base = [("bucket", "b"), ("account", "conta"), ("container", "c"), ("access_key", "k")];
        let config = Config::from_values(base.into_iter().chain(values.iter().copied()));
        let config = config.with_secret("secret_key", "s").with_secret("key", "c2VncmVkbw==");
        let account = r#"{"private_key":"","private_key_id":"","client_email":"","disable_oauth":true}"#;
        let config = config.with_secret("credentials", account);
        Store::open(flavor, &config)
    }

    const ALL: [Flavor; 3] = [Flavor::S3, Flavor::Gcs, Flavor::Azure];

    #[test]
    fn servidor_de_metadados_nao_serve_de_endereco() {
        for flavor in ALL {
            for host in ["169.254.169.254", "0xa9fea9fe", "[::ffff:169.254.169.254]", "[fd00:ec2::254]"] {
                let error = open(flavor, &[("endpoint", &format!("http://{host}/x"))]).map(|_| ()).expect_err(host);
                assert!(error.message.contains("não pode usá-la"), "{error:?}");
            }
            for good in ["http://127.0.0.1:9000", "https://minio.interno/loja/", "http://[::1]:9000"] {
                assert!(open(flavor, &[("endpoint", good)]).is_ok(), "{good}");
            }
            for bad in ["ftp://x", "https://u@x", "https://x?a=1", "x"] {
                assert!(open(flavor, &[("endpoint", bad)]).is_err(), "{bad}");
            }
        }
        // A credencial do Google também pode trazer um endereço.
        let key = r#"{"private_key":"","private_key_id":"","client_email":"","disable_oauth":true,
            "gcs_base_url":"http://169.254.169.254"}"#;
        let config = Config::from_values([("bucket", "b")]).with_secret("credentials", key);
        assert!(Store::open(Flavor::Gcs, &config).map(|_| ()).expect_err("recusa").message.contains("não pode usá-la"));
    }

    #[test]
    fn regiao_e_conta_nao_trocam_o_servidor() {
        for bad in ["169.254.169.254/", "x.y", "a@b", "a#"] {
            assert!(open(Flavor::S3, &[("region", bad)]).is_err(), "{bad}");
            assert!(open(Flavor::Azure, &[("account", bad)]).is_err(), "{bad}");
        }
        assert!(open(Flavor::S3, &[("region", "sa-east-1")]).is_ok());
    }

    #[tokio::test]
    async fn um_nome_so_leva_ao_servidor_de_metadados_pela_identidade() {
        let names = |typed: Option<&str>| Names { typed: typed.map(str::to_owned) };
        let name = |text: &str| text.parse::<Name>().expect("nome");
        assert!(names(None).resolve(name("169.254.169.254")).await.is_err());
        assert_eq!(names(None).resolve(name("127.0.0.1")).await.expect("vale").count(), 1);
        assert!(names(None).is_identity(METADATA) && names(Some("minio")).is_identity(METADATA));
        assert!(!names(Some(METADATA)).is_identity(METADATA) && !names(None).is_identity("metadata.google.internal."));
    }

    #[tokio::test]
    async fn desvio_nao_e_seguido() {
        let (first, second) = (MockServer::start().await, MockServer::start().await);
        Mock::given(any()).respond_with(ResponseTemplate::new(200).set_body_string("segredo")).mount(&second).await;
        let away = ResponseTemplate::new(302).insert_header("location", format!("{}/token", second.uri()));
        Mock::given(any()).respond_with(away).mount(&first).await;
        for flavor in ALL {
            let store = open(flavor, &[("endpoint", &first.uri())]).expect("abre");
            assert!(store.inner.get(&store.at("a.csv").expect("nome").expect("nome")).await.is_err());
            assert!(store.inner.list(None).try_collect::<Vec<_>>().await.is_err());
        }
        assert!(first.received_requests().await.expect("registro").len() >= 6);
        assert!(second.received_requests().await.expect("registro").is_empty());
    }

    #[test]
    fn endereco_digitado_nao_recebe_a_identidade_da_maquina() {
        let drivers: [(Flavor, &dyn Driver, &str, &str); 3] = [
            (Flavor::S3, &S3, "access_key", "https://bucket.vpce-1.s3.us-east-1.vpce.amazonaws.com"),
            (Flavor::Gcs, &Gcs, "credentials", "https://storage-x.p.googleapis.com"),
            (Flavor::Azure, &AzureBlob, "key", "https://a.privatelink.blob.core.windows.net"),
        ];
        for (flavor, driver, field, own) in drivers {
            let config = |endpoint: &str| match flavor {
                Flavor::Azure => Config::from_values([("account", "a"), ("container", "c"), ("endpoint", endpoint)]),
                _ => Config::from_values([("bucket", "b"), ("endpoint", endpoint)]),
            };
            let host = own.trim_start_matches("https://");
            // O nome certo sem cifra, no começo ou no caminho não prova que o servidor é do serviço.
            for typed in [
                "https://minio.interno".to_owned(),
                format!("http://{host}"),
                format!("https://{host}.x.com"),
                format!("https://x.com/{host}"),
            ] {
                let config = config(&typed);
                assert!(Store::open(flavor, &config).is_err(), "{typed}");
                let problems = driver.validate(Role::Source, &config);
                assert_eq!(problems.iter().map(|p| p.0.as_str()).collect::<Vec<_>>(), [field], "{typed}");
                assert!(problems[0].1.contains("Preencha este campo"), "{problems:?}");
            }
            // Um endereço privado do próprio serviço continua com ela, e sem endereço também.
            for good in [own, ""] {
                assert_eq!(driver.validate(Role::Source, &config(good)), [], "{good}");
                assert!(Store::open(flavor, &config(good)).is_ok(), "{good}");
            }
        }
    }

    #[test]
    fn cada_problema_cai_no_seu_campo() {
        let config = |values: &[(&str, &str)]| Config::from_values([("bucket", "b")].iter().chain(values).copied());
        let field = |config: &Config| S3.validate(Role::Source, config).into_iter().map(|p| p.0).collect::<Vec<_>>();
        assert_eq!(field(&config(&[("access_key", "k")])), ["secret_key"]);
        assert_eq!(field(&config(&[]).with_secret("secret_key", "s")), ["access_key"]);
        assert_eq!(field(&config(&[("region", "a/b")])), ["region"]);
        assert_eq!(field(&config(&[("prefix", "a//b")])), ["prefix"]);
        assert_eq!(field(&config(&[("bucket", "s3://loja/pedidos")])), ["bucket"]);
        assert_eq!(field(&config(&[("endpoint", "http://169.254.169.254")])), ["endpoint"]);
    }
}
