//! A quais endereços um conector pode ir.
//!
//! Quem cria um conector escolhe o endereço, e o processo conecta nele de dentro da rede da empresa. O servidor de
//! metadados da nuvem entrega a credencial da máquina a quem chega até ele. Por isso ele nunca serve de banco, de
//! bucket nem de broker. Redes privadas e a própria máquina valem: os bancos moram lá.
//!
//! A regra olha o endereço já resolvido, e a conexão precisa usar o que [`allowed`] devolveu. Um nome conferido e
//! resolvido de novo pode apontar para outro lugar na segunda vez.
//!
//! A identidade da própria máquina (S3, GCS, BigQuery) usa o servidor de metadados e não passa por aqui: ninguém digitou
//! aquele endereço.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use crate::{Error, Result};

/// Servidores de metadados fora da faixa link-local: Azure, Alibaba e Oracle.
const METADATA_V4: [Ipv4Addr; 3] =
    [Ipv4Addr::new(168, 63, 129, 16), Ipv4Addr::new(100, 100, 100, 200), Ipv4Addr::new(192, 0, 0, 192)];

/// Os mesmos servidores em IPv6: AWS (instância e EKS), Google e Oracle.
const METADATA_V6: [Ipv6Addr; 4] = [
    Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254),
    Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0023),
    Ipv6Addr::new(0xfd20, 0x00ce, 0, 0, 0, 0, 0, 0x0254),
    Ipv6Addr::new(0xfd00, 0x00c1, 0, 0, 0, 0, 0xa9fe, 0xa9fe),
];

/// O IPv4 que um IPv6 carrega dentro: mapeado, compatível, NAT64 ou 6to4. A rede entrega o pacote a esse IPv4.
fn inner(ip: Ipv6Addr) -> Option<Ipv4Addr> {
    let pair = |high: u16, low: u16| {
        let ([a, b], [c, d]) = (high.to_be_bytes(), low.to_be_bytes());
        Ipv4Addr::new(a, b, c, d)
    };
    match ip.segments() {
        [0, 0, 0, 0, 0, 0 | 0xffff, high, low] | [0x0064, 0xff9b, 0, 0, 0, 0, high, low] | [0x2002, high, low, ..] => {
            Some(pair(high, low))
        }
        _ => None,
    }
}

/// Informa se o endereço é link-local ou é o servidor de metadados de uma nuvem.
pub fn is_blocked(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => ip.is_link_local() || METADATA_V4.contains(&ip),
        IpAddr::V6(ip) => {
            ip.is_unicast_link_local()
                || METADATA_V6.contains(&ip)
                || inner(ip).is_some_and(|ip| is_blocked(IpAddr::V4(ip)))
        }
    }
}

fn refused(host: &str) -> Error {
    Error::invalid(format!(
        "O endereço {host} leva à rede interna da máquina ou da nuvem, e um conector não pode usá-la."
    ))
    .with_fix("Use o endereço do servidor na sua rede. Os endereços link-local e os de metadados são recusados.")
}

/// Fica só com os endereços aos quais um conector pode ir. Conecte em um destes, e não no nome.
///
/// Um nome local costuma resolver em um link-local e em um endereço bom. Por isso o erro só sai quando não sobra nenhum.
pub fn allowed(host: &str, resolved: impl IntoIterator<Item = SocketAddr>) -> Result<Vec<SocketAddr>> {
    let mut blocked = false;
    let kept: Vec<_> = resolved
        .into_iter()
        .filter(|address| {
            let no = is_blocked(address.ip());
            blocked |= no;
            !no
        })
        .collect();
    if kept.is_empty() && blocked { Err(refused(host)) } else { Ok(kept) }
}

/// Resolve um nome e fica só com os endereços aos quais um conector pode ir. Vazio: o nome não foi encontrado.
///
/// O prazo é de quem chama.
pub async fn lookup(host: &str, port: u16) -> Result<Vec<SocketAddr>> {
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    match tokio::net::lookup_host((bare, port)).await {
        Ok(found) => allowed(host, found),
        Err(_) => Ok(Vec::new()),
    }
}

/// Acha a recusa dentro do erro de um cliente HTTP, que a embrulha como uma falha de rede. Uma recusa não passa sozinha,
/// e a pessoa precisa saber o motivo.
pub fn refusal(e: &(dyn std::error::Error + 'static)) -> Option<Error> {
    std::iter::successors(Some(e), |e| e.source()).find_map(|e| e.downcast_ref::<Error>()).cloned()
}

/// Confere um endereço escrito como IP. Um cliente HTTP não chama o resolvedor de nomes para ele.
///
/// Passe o servidor de uma URL já lida: é a leitura que troca `0xa9fea9fe` por `169.254.169.254`.
pub fn check_literal(host: &str) -> Result<()> {
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    match bare.parse() {
        Ok(ip) if is_blocked(ip) => Err(refused(host)),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn blocked(text: &str) -> bool {
        is_blocked(text.parse().expect(text))
    }

    #[test]
    fn metadados_e_link_local_sao_recusados_em_todas_as_formas() {
        for ip in [
            "169.254.169.254",
            "169.254.170.2",
            "169.254.0.1",
            "168.63.129.16",
            "100.100.100.200",
            "192.0.0.192",
            "fe80::1",
            "febf::1",
            "fd00:ec2::254",
            "fd00:ec2::23",
            "fd20:ce::254",
            "fd00:c1::a9fe:a9fe",
            "::ffff:169.254.169.254",
            "::169.254.169.254",
            "64:ff9b::169.254.169.254",
            "2002:a9fe:a9fe::1",
            "::ffff:168.63.129.16",
        ] {
            assert!(blocked(ip), "{ip}");
        }
    }

    #[test]
    fn rede_privada_loopback_e_internet_valem() {
        for ip in [
            "127.0.0.1",
            "10.0.0.5",
            "172.17.0.2",
            "192.168.1.10",
            "100.64.0.1",
            "169.253.255.255",
            "169.255.0.1",
            "8.8.8.8",
            "::1",
            "fd12:3456::1",
            "2001:4860:4860::8888",
            "::ffff:10.0.0.5",
            "64:ff9b::10.0.0.5",
        ] {
            assert!(!blocked(ip), "{ip}");
        }
    }

    #[test]
    fn um_nome_com_endereco_bom_segue_so_com_ele() {
        let at = |text: &str| text.parse::<SocketAddr>().expect(text);
        let (bad, good) = (at("[fe80::1]:5432"), at("192.168.1.10:5432"));
        assert_eq!(allowed("mac.local", [bad, good]).expect("sobra um"), [good]);
        assert_eq!(allowed("vazio", []).expect("quem chama trata"), []);
        let error = allowed("metadata.google.internal", [at("169.254.169.254:80")]).expect_err("não sobra nenhum");
        assert_eq!(error.kind, crate::ErrorKind::Invalid);
        assert!(error.message.contains("metadata.google.internal") && error.fix.is_some());
    }

    #[tokio::test]
    async fn resolver_ja_confere() {
        assert_eq!(lookup("[::1]", 80).await.expect("vale"), ["[::1]:80".parse().expect("endereço")]);
        assert!(lookup("::ffff:169.254.169.254", 80).await.is_err());
        assert!(lookup("nome invalido", 80).await.expect("não é uma recusa").is_empty());
    }

    #[test]
    fn a_recusa_aparece_dentro_de_outro_erro() {
        #[derive(Debug, thiserror::Error)]
        #[error("falha de rede")]
        struct Wrap(#[source] Box<dyn std::error::Error + Send + Sync>);
        let wrapped = Wrap(Box::new(Wrap(Box::new(refused("x")))));
        assert!(refusal(&wrapped).is_some_and(|e| e.message.contains("não pode usá-la")));
        assert!(refusal(&std::io::Error::other("rede")).is_none());
    }

    #[test]
    fn ip_escrito_no_endereco_e_conferido() {
        assert!(check_literal("169.254.169.254").is_err());
        assert!(check_literal("[::ffff:a9fe:a9fe]").is_err());
        for host in ["127.0.0.1", "[::1]", "minio.interno", "metadata.google.internal"] {
            assert!(check_literal(host).is_ok(), "{host}");
        }
    }
}
