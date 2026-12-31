//! Configuração de um conector, com os segredos à parte.

use std::{collections::BTreeMap, fmt};

use zeroize::Zeroizing;

/// Um valor que não aparece em log, erro, `Debug` nem JSON. Por isso ele não implementa `Serialize` nem `Display`.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Secret(Zeroizing<String>);

impl Secret {
    pub fn new(value: impl Into<String>) -> Self {
        Self(Zeroizing::new(value.into()))
    }
    /// O único caminho até o valor. Use na hora de falar com o outro lado e não guarde o resultado.
    pub fn expose(&self) -> &str {
        &self.0
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(***)")
    }
}

/// Os campos de um conector ou as opções de um pipeline, como a pessoa preencheu.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Config {
    pub values: BTreeMap<String, String>,
    pub secrets: BTreeMap<String, Secret>,
}

impl Config {
    pub fn from_values<K: Into<String>, V: Into<String>>(values: impl IntoIterator<Item = (K, V)>) -> Self {
        Self { values: values.into_iter().map(|(k, v)| (k.into(), v.into())).collect(), secrets: BTreeMap::new() }
    }
    #[must_use]
    pub fn with_secret(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.secrets.insert(name.into(), Secret::new(value));
        self
    }
    /// O valor de um campo, sem espaços nas pontas. Um campo vazio conta como ausente.
    pub fn get(&self, name: &str) -> Option<&str> {
        self.values.get(name).map(|v| v.trim()).filter(|v| !v.is_empty())
    }
    pub fn get_or<'a>(&'a self, name: &str, default: &'a str) -> &'a str {
        self.get(name).unwrap_or(default)
    }
    pub fn secret(&self, name: &str) -> Option<&Secret> {
        self.secrets.get(name).filter(|s| !s.is_empty())
    }
    pub fn require(&self, name: &str, label: &str) -> crate::Result<&str> {
        self.get(name).ok_or_else(|| crate::Error::invalid(format!("Preencha o campo {label}.")))
    }
    pub fn flag(&self, name: &str) -> bool {
        self.get(name) == Some("true")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn segredo_nao_aparece_no_debug() {
        let config = Config::from_values([("host", "db")]).with_secret("password", "s3nh4");
        assert!(!format!("{config:?}").contains("s3nh4"));
        assert_eq!(config.secret("password").map(Secret::expose), Some("s3nh4"));
    }

    #[test]
    fn campo_vazio_conta_como_ausente() {
        let config = Config::from_values([("host", "  ")]);
        assert_eq!(config.get("host"), None);
    }
}
