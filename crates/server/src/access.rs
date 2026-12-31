//! Senhas, tokens, limite de tentativas e o endereço de quem pede.

use std::{
    collections::HashMap,
    net::{IpAddr, SocketAddr},
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, Instant},
};

use argon2::{Argon2, PasswordHasher, PasswordVerifier, password_hash::phc::PasswordHash};
use base64::{Engine, prelude::BASE64_URL_SAFE_NO_PAD};
use pipedeck_core::{Error, Result};
use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;

/// O começo de todo token de API, para um leitor de segredos vazados reconhecer.
pub const TOKEN_PREFIX: &str = "pdk_";

/// Um segredo novo, com 256 bits.
pub fn new_token() -> String {
    BASE64_URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>())
}

/// O hash de um token. O token já tem 256 bits ao acaso, e por isso um SHA-256 simples basta.
pub fn token_hash(token: &str) -> String {
    Sha256::digest(token.as_bytes()).iter().map(|b| format!("{b:02x}")).collect()
}

// ---------------------------------------------------------------- senhas

/// Confere e cria hashes de senha fora do runtime. Cada conta usa 19 MiB: o limite impede que muitos pedidos ao mesmo
/// tempo acabem com a memória.
#[derive(Clone)]
pub struct Passwords {
    turn: Arc<Semaphore>,
    /// O hash de uma senha que ninguém sabe. Uma conta que não existe custa o mesmo tempo que uma que existe.
    decoy: Arc<str>,
}

impl Passwords {
    pub fn new() -> Result<Self> {
        let turns = std::thread::available_parallelism().map_or(2, |n| n.get().clamp(1, 4));
        Ok(Self { turn: Arc::new(Semaphore::new(turns)), decoy: hash(&new_token())?.into() })
    }

    async fn blocking<T: Send + 'static>(&self, work: impl FnOnce() -> T + Send + 'static) -> Result<T> {
        let turn = self.turn.clone().acquire_owned().await.map_err(|_| Error::internal("O servidor está parando."))?;
        tokio::task::spawn_blocking(move || {
            // A vez acaba com o trabalho, e não com o pedido: um pedido cancelado não libera a memória antes da hora.
            let _turn = turn;
            work()
        })
        .await
        .map_err(|_| Error::internal("Falha ao conferir a senha."))
    }

    pub async fn hash(&self, password: &str) -> Result<String> {
        let password = zeroize::Zeroizing::new(password.to_owned());
        self.blocking(move || hash(&password)).await?
    }

    /// `stored` vazio: a conta não existe. A resposta é sempre falsa, no mesmo tempo.
    pub async fn verify(&self, password: &str, stored: Option<&str>) -> Result<bool> {
        let exists = stored.is_some();
        let stored = stored.unwrap_or(&self.decoy).to_owned();
        let password = zeroize::Zeroizing::new(password.to_owned());
        let right = self
            .blocking(move || {
                PasswordHash::new(&stored)
                    .is_ok_and(|h| Argon2::default().verify_password(password.as_bytes(), &h).is_ok())
            })
            .await?;
        Ok(right && exists)
    }
}

fn hash(password: &str) -> Result<String> {
    let hash: PasswordHash = Argon2::default()
        .hash_password(password.as_bytes())
        .map_err(|_| Error::internal("Não foi possível guardar a senha."))?;
    Ok(hash.to_string())
}

/// O problema de uma senha nova, ou nada.
pub fn password_problem(password: &str, login: &str) -> Option<&'static str> {
    let count = password.chars().count();
    if count < 10 {
        Some("Use pelo menos 10 letras, números ou espaços.")
    } else if password.len() > 512 {
        Some("Use uma senha mais curta.")
    } else if password.to_lowercase() == login.to_lowercase() {
        Some("A senha não pode ser igual ao usuário.")
    } else if password.chars().all(|c| password.starts_with(c)) {
        Some("Não repita uma letra só.")
    } else {
        None
    }
}

// ---------------------------------------------------------------- endereço

/// Uma faixa de endereços, como `10.0.0.0/8`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Network {
    address: IpAddr,
    prefix: u8,
}

impl std::str::FromStr for Network {
    type Err = String;

    fn from_str(text: &str) -> std::result::Result<Self, String> {
        let wrong = || format!("{text} não é um endereço nem uma faixa, como 10.0.0.0/8");
        let (address, prefix) = match text.trim().split_once('/') {
            Some((address, prefix)) => (address, Some(prefix.parse::<u8>().map_err(|_| wrong())?)),
            None => (text.trim(), None),
        };
        let address: IpAddr = address.parse().map_err(|_| wrong())?;
        let longest = if address.is_ipv4() { 32 } else { 128 };
        let prefix = prefix.unwrap_or(longest);
        if prefix > longest { Err(wrong()) } else { Ok(Self { address, prefix }) }
    }
}

impl Network {
    pub fn contains(&self, address: IpAddr) -> bool {
        match (self.address, address.to_canonical()) {
            (IpAddr::V4(a), IpAddr::V4(b)) => {
                let shift = 32 - u32::from(self.prefix);
                (u32::from(a) ^ u32::from(b)).checked_shr(shift).unwrap_or(0) == 0
            }
            (IpAddr::V6(a), IpAddr::V6(b)) => {
                let shift = 128 - u32::from(self.prefix);
                (u128::from(a) ^ u128::from(b)).checked_shr(shift).unwrap_or(0) == 0
            }
            _ => false,
        }
    }
}

/// O endereço de quem pede. O cabeçalho só vale até o último proxy conhecido: o que vem antes dele, a própria pessoa
/// pode ter escrito.
pub fn client_address(peer: SocketAddr, forwarded: &[impl AsRef<str>], proxies: &[Network]) -> IpAddr {
    let mut address = peer.ip().to_canonical();
    let hops: Vec<&str> = forwarded.iter().flat_map(|h| h.as_ref().split(',')).map(str::trim).collect();
    for hop in hops.iter().rev() {
        if !proxies.iter().any(|p| p.contains(address)) {
            break;
        }
        // O gateway do Azure põe a porta junto.
        let Ok(next) = hop.parse::<IpAddr>().or_else(|_| hop.parse::<SocketAddr>().map(|a| a.ip())) else { break };
        address = next.to_canonical();
    }
    address
}

// ---------------------------------------------------------------- tentativas

const MEMORY: Duration = Duration::from_secs(30 * 60);

struct Misses {
    count: u32,
    last: Instant,
    until: Option<Instant>,
}

/// Atrasa quem erra muitas vezes. Um erro conta em três lugares: a conta vista daquele endereço, o endereço inteiro e
/// a conta vista de qualquer lugar. A memória é deste processo.
#[derive(Default)]
pub struct Limiter(Mutex<HashMap<String, Misses>>);

/// Uma tentativa em andamento. Sem [`Attempt::succeeded`], ela conta como erro.
pub struct Attempt<'a> {
    limiter: &'a Limiter,
    keys: [String; 3],
    began: Instant,
    settled: bool,
}

/// Quantos erros passam sem espera e a maior espera de cada lugar.
const RULES: [(u32, Duration); 3] =
    [(4, Duration::from_secs(300)), (30, Duration::from_secs(300)), (50, Duration::from_secs(30))];

impl Limiter {
    /// Reserva uma tentativa. A conta sobe antes de a senha ser conferida: cem pedidos ao mesmo tempo não ganham cem
    /// tentativas. `Err` traz quanto falta esperar.
    pub fn begin(&self, address: IpAddr, account: &str) -> std::result::Result<Attempt<'_>, Duration> {
        self.begin_at(address, account, Instant::now())
    }

    fn begin_at(&self, address: IpAddr, account: &str, now: Instant) -> std::result::Result<Attempt<'_>, Duration> {
        // Quem tem um IPv6 costuma ter uma faixa /64 inteira.
        let place = match address {
            IpAddr::V6(v6) => format!("{:x}", u128::from(v6) >> 64),
            IpAddr::V4(v4) => v4.to_string(),
        };
        // Um usuário tem até 64 letras. Um texto maior não é de ninguém, e inteiro ele só encheria a memória.
        let account: String = account.to_lowercase().chars().take(64).collect();
        let keys = [format!("pair {place} {account}"), format!("from {place}"), format!("account {account}")];
        let mut all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let wait = keys.iter().filter_map(|k| all.get(k)?.until).map(|u| u.saturating_duration_since(now)).max();
        if let Some(wait) = wait.filter(|w| !w.is_zero()) {
            return Err(wait);
        }
        if all.len() > 10_000 {
            all.retain(|_, m| now.duration_since(m.last) < MEMORY);
            if all.len() > 50_000 {
                all.clear();
            }
        }
        for (key, (free, longest)) in keys.iter().zip(RULES) {
            let misses = all.entry(key.clone()).or_insert(Misses { count: 0, last: now, until: None });
            if now.duration_since(misses.last) > MEMORY {
                *misses = Misses { count: 0, last: now, until: None };
            }
            misses.count += 1;
            misses.last = now;
            if let Some(over) = misses.count.checked_sub(free + 1) {
                misses.until = Some(now + Duration::from_secs(1 << over.min(9)).min(longest));
            }
        }
        drop(all);
        Ok(Attempt { limiter: self, keys, began: now, settled: false })
    }
}

impl Attempt<'_> {
    /// A senha estava certa.
    pub fn succeeded(mut self) {
        self.settled = true;
        let mut all = self.limiter.0.lock().unwrap_or_else(PoisonError::into_inner);
        all.remove(&self.keys[0]);
        all.remove(&self.keys[2]);
        // O endereço só recupera a tentativa que acertou: quem tem uma conta não apaga os erros que fez em outra.
        if let Some(misses) = all.get_mut(&self.keys[1]) {
            // A memória pode ter vencido entre o pedido e a resposta, e a conta já voltou a zero.
            misses.count = misses.count.saturating_sub(1);
            if misses.count <= RULES[1].0 {
                misses.until = None;
            }
        }
    }

    fn failed_at(&mut self, now: Instant) {
        self.settled = true;
        // A espera conta da resposta. Em uma máquina ocupada, conferir a senha consumiria a espera inteira.
        let took = now.duration_since(self.began);
        let mut all = self.limiter.0.lock().unwrap_or_else(PoisonError::into_inner);
        for key in &self.keys {
            if let Some(misses) = all.get_mut(key).filter(|m| m.last == self.began) {
                misses.until = misses.until.map(|u| u + took);
            }
        }
    }
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        if !self.settled {
            self.failed_at(Instant::now());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(text: &str) -> IpAddr {
        text.parse().expect("endereço")
    }

    #[test]
    fn endereco_so_vale_ate_o_ultimo_proxy_conhecido() {
        let proxies = ["10.0.0.0/8".parse().expect("faixa")];
        for (want, peer, forwarded) in [
            // O primeiro valor pode ser inventado.
            ("203.0.113.9", "10.1.1.1:80", vec!["198.51.100.7, 203.0.113.9"]),
            ("203.0.113.9", "10.1.1.1:80", vec!["203.0.113.9", "10.2.2.2"]),
            // Não veio de um proxy conhecido.
            ("192.0.2.9", "192.0.2.9:80", vec!["203.0.113.9"]),
            ("10.1.1.1", "10.1.1.1:80", vec!["lixo"]),
            ("203.0.113.9", "10.1.1.1:80", vec!["lixo\u{fffd}, 203.0.113.9:4711"]),
            ("203.0.113.9", "[::ffff:10.1.1.1]:80", vec!["203.0.113.9"]),
        ] {
            assert_eq!(client_address(peer.parse().expect("par"), &forwarded, &proxies), ip(want), "{peer}");
        }
        assert_eq!(client_address("10.1.1.1:80".parse().expect("par"), &["1.2.3.4"], &[]), ip("10.1.1.1"));
    }

    #[test]
    fn um_usuario_enorme_nao_enche_a_memoria_do_limite() {
        let limiter = Limiter::default();
        drop(limiter.begin(ip("192.0.2.1"), &"x".repeat(16_000)));
        let all = limiter.0.lock().expect("trava");
        assert!(all.keys().map(String::len).sum::<usize>() < 400);
    }

    #[test]
    fn faixa_vazia_e_faixa_errada() {
        assert!("0.0.0.0/0".parse::<Network>().expect("tudo").contains(ip("8.8.8.8")));
        assert!(!"10.0.0.1".parse::<Network>().expect("um").contains(ip("10.0.0.2")));
        for wrong in ["10.0.0.0/33", "abc", "10.0.0.0/x"] {
            assert!(wrong.parse::<Network>().is_err(), "{wrong}");
        }
    }

    #[test]
    fn limite_conta_antes_de_conferir_a_senha() {
        let limiter = Limiter::default();
        let now = Instant::now();
        let mut open = Vec::new();
        for _ in 0..60 {
            open.extend(limiter.begin_at(ip("192.0.2.1"), "Maria", now));
        }
        assert_eq!(open.len(), 5);
        assert!(limiter.begin_at(ip("192.0.2.2"), "maria", now).is_ok(), "outro endereço ficou bloqueado");
        let later = now + MEMORY + Duration::from_secs(1);
        assert!(limiter.begin_at(ip("192.0.2.1"), "maria", later).is_ok(), "o erro antigo não foi esquecido");
        open.into_iter().for_each(Attempt::succeeded);
    }

    #[test]
    fn acertar_a_propria_senha_nao_apaga_erros_em_outra_conta() {
        let limiter = Limiter::default();
        let now = Instant::now();
        let mut tries = 0;
        for _ in 0..200 {
            if let Ok(own) = limiter.begin_at(ip("192.0.2.3"), "eu", now) {
                own.succeeded();
            }
            if let Ok(mut other) = limiter.begin_at(ip("192.0.2.3"), "maria", now) {
                other.failed_at(now);
                tries += 1;
            }
        }
        assert_eq!(tries, 5);
    }

    #[test]
    fn a_espera_conta_da_resposta() {
        let limiter = Limiter::default();
        let mut now = Instant::now();
        for _ in 0..5 {
            let mut attempt = limiter.begin_at(ip("192.0.2.1"), "maria", now).expect("ainda pode");
            now += Duration::from_secs(3);
            attempt.failed_at(now);
        }
        assert!(limiter.begin_at(ip("192.0.2.1"), "maria", now).is_err(), "a sexta passou sem espera");
        now += Duration::from_millis(1100);
        assert!(limiter.begin_at(ip("192.0.2.1"), "maria", now).is_ok(), "a espera não acabou");
    }

    #[tokio::test]
    async fn conta_que_nao_existe_confere_a_senha_do_mesmo_jeito() {
        let passwords = Passwords::new().expect("senhas");
        let stored = passwords.hash("uma senha bem longa").await.expect("hash");
        assert!(stored.starts_with("$argon2id$"));
        assert!(passwords.verify("uma senha bem longa", Some(&stored)).await.expect("confere"));
        assert!(!passwords.verify("outra senha longa", Some(&stored)).await.expect("confere"));
        assert!(!passwords.verify("uma senha bem longa", None).await.expect("confere"));
    }
}
