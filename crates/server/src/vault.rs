//! Os segredos guardados. Uma chave mestra de 32 bytes dá uma subchave para cada uso, e nenhuma delas vai para o banco.

use std::{collections::BTreeMap, io::Write, path::Path};

use aes_gcm::{
    Aes256Gcm, Nonce,
    aead::{Aead, KeyInit, Payload},
};
use base64::{Engine, prelude::BASE64_STANDARD};
use hmac::{Hmac, Mac};
use pipedeck_core::{Error, Result, Secret, model::Level};
use sha2::Sha256;
use zeroize::Zeroizing;

use crate::{
    db::{Db, Get, Lock, Tx, db_error},
    store::history::{NewAudit, NewEvent, add_audit, add_event},
};

const NONCE: usize = 12;

pub struct Vault {
    cipher: Aes256Gcm,
    master: Zeroizing<[u8; 32]>,
}

impl Vault {
    pub fn new(master: [u8; 32]) -> Self {
        let master = Zeroizing::new(master);
        let key = derive(&master, "secrets/v1");
        Self { cipher: Aes256Gcm::new((&*key).into()), master }
    }

    /// Lê a chave de `PIPEDECK_MASTER_KEY` ou do arquivo `master.key`. Na primeira vez, cria o arquivo.
    pub fn open(given: Option<&Secret>, dir: &Path) -> Result<Self> {
        if let Some(text) = given.filter(|s| !s.is_empty()) {
            return decode(text.expose()).map(Self::new).ok_or_else(|| {
                Error::invalid("A chave de PIPEDECK_MASTER_KEY não vale.")
                    .with_fix("Crie uma com 32 bytes em base64: openssl rand -base64 32")
            });
        }
        let path = dir.join("master.key");
        let failed = |what: &str, e: std::io::Error| {
            Error::invalid(format!("Não foi possível {what} a chave mestra em {}: {e}.", path.display()))
                .with_fix("Confira a pasta de PIPEDECK_DATA_DIR ou use PIPEDECK_MASTER_KEY.")
        };
        let use_text = |text: String| {
            let text = Zeroizing::new(text);
            close_permissions(&path)?;
            decode(&text).map(Self::new).ok_or_else(|| {
                Error::invalid(format!("O arquivo {} não tem uma chave mestra válida.", path.display()))
                    .with_fix("Restaure o arquivo da cópia de segurança. Sem ele, os segredos guardados se perdem.")
            })
        };
        match std::fs::read_to_string(&path) {
            Ok(text) => use_text(text),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                crate::db::create_private_dir(dir).map_err(|e| failed("criar a pasta de", e))?;
                let master: [u8; 32] = rand::random();
                match write_key(dir, &path, &master) {
                    Ok(()) => Ok(Self::new(master)),
                    // Outro processo na mesma pasta criou a chave primeiro. A dele é a que vale.
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                        use_text(std::fs::read_to_string(&path).map_err(|e| failed("ler", e))?)
                    }
                    Err(e) => Err(failed("gravar", e)),
                }
            }
            Err(e) => Err(failed("ler", e)),
        }
    }

    /// Uma chave estável para outro uso, em base64.
    pub fn derive(&self, purpose: &str) -> Secret {
        Secret::new(BASE64_STANDARD.encode(*derive(&self.master, purpose)))
    }

    /// O código da primeira conta. Sai da chave mestra, e por isso é o mesmo em todas as réplicas.
    pub fn setup_code(&self) -> String {
        self.code("setup-code/v1")
    }

    /// O código que aceita esta chave em um banco que tinha outra. Ele só vale para ela: a variável esquecida no lugar
    /// não aceita uma terceira chave.
    pub fn accept_code(&self) -> String {
        self.code("accept-key/v1")
    }

    fn code(&self, purpose: &str) -> String {
        const LETTERS: &[u8; 32] = b"ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
        let bytes = derive(&self.master, purpose);
        let code: String = bytes[..12].iter().map(|b| LETTERS[usize::from(b % 32)] as char).collect();
        format!("{}-{}-{}", &code[..4], &code[4..8], &code[8..])
    }

    /// Cifra os segredos de um conector. O id entra como dado autenticado: uma linha copiada para outro conector não
    /// abre.
    pub fn seal(&self, connector: &str, secrets: &BTreeMap<String, Secret>) -> Result<Vec<u8>> {
        let plain: BTreeMap<&str, &str> = secrets.iter().map(|(k, v)| (k.as_str(), v.expose())).collect();
        let plain = Zeroizing::new(
            serde_json::to_vec(&plain).map_err(|_| Error::internal("Não foi possível preparar os segredos."))?,
        );
        let nonce: [u8; NONCE] = rand::random();
        let sealed = self
            .cipher
            .encrypt(&Nonce::from(nonce), Payload { msg: &plain, aad: connector.as_bytes() })
            .map_err(|_| Error::internal("Não foi possível cifrar os segredos."))?;
        Ok([nonce.as_slice(), &sealed].concat())
    }

    pub fn unseal(&self, connector: &str, sealed: &[u8]) -> Result<BTreeMap<String, Secret>> {
        let failed = || {
            Error::invalid(
                "Não foi possível abrir os segredos deste conector. A chave mestra é outra ou o banco mudou.",
            )
            .with_fix("Volte a chave mestra antiga ou digite os segredos do conector de novo.")
        };
        let (nonce, body) = sealed.split_at_checked(NONCE).ok_or_else(failed)?;
        let nonce: [u8; NONCE] = nonce.try_into().map_err(|_| failed())?;
        let plain = self
            .cipher
            .decrypt(&Nonce::from(nonce), Payload { msg: body, aad: connector.as_bytes() })
            .map(Zeroizing::new)
            .map_err(|_| failed())?;
        let map: BTreeMap<String, String> = serde_json::from_slice(&plain).map_err(|_| failed())?;
        Ok(map.into_iter().map(|(k, v)| (k, Secret::new(v))).collect())
    }
}

/// A linha de `settings` com a impressão da chave: o HMAC de um texto fixo. Ela não ajuda a achar a chave.
const MARK: &str = "master_key";

/// Confere se a chave é a deste banco, e marca um banco que ainda não tem marca.
///
/// Com a chave errada nada falha na hora: os conectores param um a um, e a máscara `hmac` passa a gerar outros valores
/// sem avisar. Por isso o processo não sobe.
pub async fn claim(db: &Db, vault: &Vault, accepted: Option<&str>) -> Result<()> {
    let mark = vault.derive("fingerprint/v1");
    let mut tx = db.begin().await?;
    // Duas réplicas novas podem chegar juntas, cada uma com uma chave. A primeira marca e a segunda não sobe.
    db.serialize(&mut tx, Lock::Migrations).await?;
    let row = sqlx::query("SELECT value FROM settings WHERE name = $1").bind(MARK).fetch_optional(&mut *tx).await;
    let saved = row.map_err(db_error)?.map(|r| r.text("value")).transpose()?;
    let right = match &saved {
        Some(saved) => saved == mark.expose(),
        // Um banco de antes da marca. Marcar com a chave errada trancaria a certa do lado de fora.
        None => opens_something(&mut tx, vault).await?,
    };
    let code = vault.accept_code();
    let accepted = accepted.is_some_and(|given| given.trim().eq_ignore_ascii_case(&code));
    if !right && !accepted {
        return Err(Error::invalid(
            "Esta chave mestra não é a que cifrou os segredos do banco de estado. O Pipedeck não sobe com ela.",
        )
        .with_fix(format!(
            "Volte a chave antiga em PIPEDECK_MASTER_KEY ou no arquivo master.key da pasta de dados. Se ela se perdeu, \
             pare todas as réplicas e suba com PIPEDECK_ACCEPT_MASTER_KEY={code}. Você vai digitar os segredos de cada \
             conector de novo, e a máscara hmac vai gerar valores diferentes dos que já estão nos destinos."
        )));
    }
    if saved.as_deref() == Some(mark.expose()) {
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO settings (name, value) VALUES ($1, $2) ON CONFLICT (name) DO UPDATE SET value = excluded.value",
    )
    .bind(MARK)
    .bind(mark.expose())
    .execute(&mut *tx)
    .await
    .map_err(db_error)?;
    if !right {
        const WHAT: &str = "A chave mestra foi trocada por quem instala. Digite de novo os segredos de cada conector. A \
                            máscara hmac gera outros valores a partir de agora.";
        tracing::warn!("{WHAT}");
        let entry = NewAudit {
            actor: "sistema".into(),
            token: None,
            address: "local".into(),
            action: "master_key.accept",
            message: WHAT.into(),
            target: None,
            changes: Vec::new(),
        };
        add_audit(&mut tx, &entry).await?;
        add_event(&mut tx, &NewEvent::new(Level::Warning, WHAT)).await?;
    }
    tx.commit().await.map_err(db_error)
}

/// Informa se a chave abre algum segredo guardado, ou se não há nenhum. Basta um: depois de uma chave perdida, parte dos
/// conectores ainda tem o texto cifrado com a antiga.
async fn opens_something(tx: &mut Tx, vault: &Vault) -> Result<bool> {
    let rows = sqlx::query("SELECT connector_id, sealed FROM secrets").fetch_all(&mut **tx).await.map_err(db_error)?;
    for row in &rows {
        if vault.unseal(&row.text("connector_id")?, &row.bytes("sealed")?).is_ok() {
            return Ok(true);
        }
    }
    Ok(rows.is_empty())
}

/// A chave mestra já é aleatória e uniforme. Um HMAC com o nome do uso basta para separar as subchaves.
fn derive(master: &[u8; 32], purpose: &str) -> Zeroizing<[u8; 32]> {
    // O HMAC aceita chave de qualquer tamanho.
    let mut mac = <Hmac<Sha256> as hmac::KeyInit>::new_from_slice(master).expect("o HMAC aceita 32 bytes");
    mac.update(b"pipedeck/");
    mac.update(purpose.as_bytes());
    Zeroizing::new(mac.finalize().into_bytes().into())
}

fn decode(text: &str) -> Option<[u8; 32]> {
    Zeroizing::new(BASE64_STANDARD.decode(text.trim()).ok()?).as_slice().try_into().ok()
}

/// Grava em um arquivo ao lado e liga o nome final só se ele ainda não existe: uma queda no meio não deixa meia chave,
/// e dois processos não criam chaves diferentes.
fn write_key(dir: &Path, path: &Path, master: &[u8; 32]) -> std::io::Result<()> {
    // O número do processo não basta: dois contêineres com o mesmo volume costumam ter o mesmo.
    let draft = dir.join(format!("master.key.{}", uuid::Uuid::new_v4().simple()));
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(&draft)?;
    writeln!(file, "{}", BASE64_STANDARD.encode(master))?;
    file.sync_all()?;
    let linked = std::fs::hard_link(&draft, path);
    std::fs::remove_file(&draft)?;
    linked?;
    std::fs::File::open(dir)?.sync_all()
}

#[cfg(unix)]
fn close_permissions(path: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let refused = |e: std::io::Error| Error::invalid(format!("Não foi possível fechar {}: {e}.", path.display()));
    let mode = std::fs::metadata(path).map_err(refused)?.permissions().mode();
    if mode & 0o007 != 0 {
        return Err(Error::invalid(format!("Outros usuários da máquina podem ler {}.", path.display()))
            .with_fix(format!("Rode: chmod 600 {}", path.display())));
    }
    // O Kubernetes abre o volume para o grupo do pod a cada partida.
    if mode & 0o070 != 0 {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).map_err(refused)?;
    }
    Ok(())
}

#[cfg(not(unix))]
fn close_permissions(_path: &Path) -> Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secrets(value: &str) -> BTreeMap<String, Secret> {
        BTreeMap::from([("password".to_owned(), Secret::new(value))])
    }

    #[test]
    fn segredo_abre_so_no_conector_dele() {
        let vault = Vault::new([7; 32]);
        let sealed = vault.seal("a", &secrets("s3nh4")).expect("cifra");
        assert!(!sealed.windows(5).any(|w| w == b"s3nh4"));
        assert_eq!(vault.unseal("a", &sealed).expect("abre"), secrets("s3nh4"));
        assert!(vault.unseal("b", &sealed).is_err());
        assert!(Vault::new([8; 32]).unseal("a", &sealed).is_err());
    }

    #[test]
    fn segredo_mexido_ou_cortado_nao_abre() {
        let vault = Vault::new([7; 32]);
        let mut sealed = vault.seal("a", &secrets("s3nh4")).expect("cifra");
        assert!(vault.unseal("a", &sealed[..5]).is_err());
        let last = sealed.len() - 1;
        sealed[last] ^= 1;
        assert!(vault.unseal("a", &sealed).is_err());
    }

    #[test]
    fn mesmo_segredo_da_textos_cifrados_diferentes() {
        let vault = Vault::new([7; 32]);
        assert_ne!(vault.seal("a", &secrets("x")).expect("cifra"), vault.seal("a", &secrets("x")).expect("cifra"));
    }

    #[test]
    fn cria_a_chave_uma_vez_e_le_depois() {
        let dir = tempfile::tempdir().expect("pasta");
        let sealed = Vault::open(None, dir.path()).expect("cria").seal("a", &secrets("x")).expect("cifra");
        assert!(Vault::open(None, dir.path()).expect("lê").unseal("a", &sealed).is_ok());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let path = dir.path().join("master.key");
            assert_eq!(std::fs::metadata(&path).expect("arquivo").permissions().mode() & 0o777, 0o600);
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).expect("abre");
            assert!(Vault::open(None, dir.path()).is_err());
        }
    }

    #[test]
    fn chave_curta_e_recusada() {
        let dir = tempfile::tempdir().expect("pasta");
        assert!(Vault::open(Some(&Secret::new("YWJj")), dir.path()).is_err());
    }

    #[test]
    fn cada_uso_tem_a_sua_chave() {
        let vault = Vault::new([7; 32]);
        assert_ne!(vault.derive("a").expose(), vault.derive("b").expose());
        assert_eq!(vault.setup_code().len(), 14);
    }
}
