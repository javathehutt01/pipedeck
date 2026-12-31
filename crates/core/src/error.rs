//! O erro que chega à tela: o que houve, em português, e o que a pessoa pode fazer.

use serde::{Deserialize, Serialize};
use ts_rs::TS;

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// O tipo do erro decide a reação do supervisor. A mensagem é só para gente.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum ErrorKind {
    /// A configuração está errada. Tentar de novo não resolve.
    Invalid,
    /// O objeto pedido não existe, e o outro lado confirmou isso.
    NotFound,
    /// O outro lado recusou a credencial ou a permissão.
    Denied,
    /// Rede, prazo ou serviço fora do ar. Nunca significa "não existe". Vale tentar de novo.
    Unavailable,
    /// Outro worker assumiu o pipeline. Quem recebe este erro para sem gravar mais nada.
    Fenced,
    /// Um dado que o destino ou o tipo não aceita.
    Data,
    /// A origem não tem mais o ponto de onde a leitura parou. Só uma carga nova resolve.
    PositionLost,
    /// Defeito nosso. O supervisor tenta de novo com espera e mostra o erro.
    Internal,
}

/// `message` e `fix` vão para a tela, para o log e para a API: nunca ponha neles um segredo nem o valor de um registro.
#[derive(Debug, Clone, thiserror::Error, Serialize, Deserialize)]
#[error("{message}")]
pub struct Error {
    pub kind: ErrorKind,
    pub message: String,
    /// O próximo passo da pessoa, em uma frase.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fix: Option<String>,
}

impl Error {
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self { kind, message: message.into(), fix: None }
    }
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Invalid, message)
    }
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::NotFound, message)
    }
    pub fn denied(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Denied, message)
    }
    pub fn unavailable(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Unavailable, message)
    }
    pub fn fenced(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Fenced, message)
    }
    pub fn data(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Data, message)
    }
    pub fn position_lost(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::PositionLost, message)
    }
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Internal, message)
    }

    #[must_use]
    pub fn with_fix(mut self, fix: impl Into<String>) -> Self {
        self.fix = Some(fix.into());
        self
    }

    /// Informa se o supervisor deve tentar de novo sozinho.
    pub fn retryable(&self) -> bool {
        matches!(self.kind, ErrorKind::Unavailable | ErrorKind::Internal)
    }
}

impl From<arrow::error::ArrowError> for Error {
    fn from(e: arrow::error::ArrowError) -> Self {
        // O texto do Arrow pode citar um valor da linha. Só o nome do erro sai daqui.
        let text = format!("{e:?}");
        let kind: String = text.chars().take_while(char::is_ascii_alphanumeric).collect();
        Self::internal(format!("Falha ao montar um lote de dados ({kind})."))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn o_erro_do_arrow_nao_leva_o_valor() {
        let error = Error::from(arrow::error::ArrowError::CastError("não converte 529.982.247-25".into()));
        assert_eq!(error.message, "Falha ao montar um lote de dados (CastError).");
    }
}
