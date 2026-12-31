//! Erros do BigQuery em português. O texto original não sai daqui: ele pode citar o valor de uma linha.

use pipedeck_core::{Error, ErrorKind};
use serde::Deserialize;

/// Uma resposta do BigQuery que diz não.
pub struct Refusal {
    pub status: u16,
    /// O motivo da API, como `notFound`. Vazio quando a resposta não veio do BigQuery.
    pub reason: String,
    text: String,
}

pub enum Failure {
    Refused(Refusal),
    Error(Error),
}

impl From<Error> for Failure {
    fn from(e: Error) -> Self {
        Self::Error(e)
    }
}

/// O erro dentro de um job.
#[derive(Deserialize, Default)]
#[serde(default)]
pub struct JobError {
    reason: String,
    message: String,
}

impl From<JobError> for Refusal {
    fn from(e: JobError) -> Self {
        Self { status: 0, reason: e.reason, text: e.message }
    }
}

impl Refusal {
    pub fn read(status: u16, body: &[u8]) -> Self {
        #[derive(Deserialize, Default)]
        #[serde(default)]
        struct Body {
            error: Inner,
        }
        #[derive(Deserialize, Default)]
        #[serde(default)]
        struct Inner {
            message: String,
            errors: Vec<JobError>,
        }
        let Body { error } = serde_json::from_slice(body).unwrap_or_default();
        let reason = error.errors.into_iter().next().map(|e| e.reason).unwrap_or_default();
        Self { status, reason, text: error.message }
    }

    /// O mesmo pedido pode dar certo daqui a pouco.
    pub fn passing(&self) -> bool {
        matches!(
            self.reason.as_str(),
            "backendError"
                | "internalError"
                | "jobBackendError"
                | "jobInternalError"
                | "rateLimitExceeded"
                | "jobRateLimitExceeded"
                | "tableUnavailable"
        ) || matches!(self.status, 408 | 429 | 500..)
            // Só o próprio BigQuery pode dizer que algo não existe. Um 404 sem motivo é de um proxy no caminho.
            || (self.status == 404 && self.reason.is_empty())
    }

    /// Outra transação mexe na mesma tabela. O BigQuery desfez a nossa.
    pub fn conflict(&self) -> bool {
        self.text.contains("concurrent update")
    }

    /// Um aviso que o nosso próprio script levantou.
    pub fn raised(&self, sign: &str) -> bool {
        self.text.contains(sign)
    }

    pub fn missing(&self) -> bool {
        self.reason == "notFound"
    }
    pub fn duplicate(&self) -> bool {
        self.status == 409 || self.reason == "duplicate"
    }

    /// A permissão que falta, como `bigquery.tables.getData`. Ela é um nome fixo do Google, e não um dado.
    fn permission(&self) -> Option<&str> {
        let start = self.text.find("bigquery.")?;
        let rest = &self.text[start..];
        let end = rest.find(|c: char| !c.is_ascii_alphabetic() && c != '.').unwrap_or(rest.len());
        Some(rest[..end].trim_end_matches('.')).filter(|p| p.matches('.').count() == 2)
    }

    pub fn explain(&self, what: &str) -> Error {
        let build = |kind, text: String, fix: &str| Error::new(kind, text).with_fix(fix);
        let reason = self.reason.as_str();
        if self.conflict() {
            return build(
                ErrorKind::Unavailable,
                format!("Outro processo altera as mesmas tabelas do BigQuery ao {what}."),
                "O Pipedeck tenta de novo sozinho. Se acontecer sempre, separe os horários.",
            );
        }
        match (reason, self.status) {
            ("billingNotEnabled", _) => build(
                ErrorKind::Denied,
                "O projeto não tem faturamento ativo, e sem ele o BigQuery não aceita gravação.".into(),
                "Ative o faturamento do projeto no Google Cloud.",
            ),
            ("quotaExceeded", _) => build(
                ErrorKind::Unavailable,
                format!("O projeto chegou a uma cota do BigQuery ao {what}."),
                "Veja as cotas do projeto no Google Cloud. O Pipedeck tenta de novo sozinho.",
            ),
            _ if self.passing() || self.status >= 500 => silent(what),
            ("stopped", _) => build(
                ErrorKind::Unavailable,
                format!("O job foi cancelado ao {what}."),
                "O Pipedeck tenta de novo sozinho.",
            ),
            ("notFound", _) => build(
                ErrorKind::NotFound,
                format!("O BigQuery respondeu que o projeto, o conjunto de dados ou a tabela não existe, ao {what}."),
                "Confira os nomes no conector e no pipeline.",
            ),
            ("accessDenied" | "authError" | "forbidden" | "required", _) | (_, 401 | 403) => {
                let permission = self.permission().map(|p| format!(" Falta a permissão {p}.")).unwrap_or_default();
                build(
                    ErrorKind::Denied,
                    format!("O BigQuery recusou o acesso ao {what}.{permission}"),
                    "Confira a conta de serviço e os papéis dela no projeto e no conjunto de dados.",
                )
            }
            ("responseTooLarge", _) => build(
                ErrorKind::Invalid,
                format!("O resultado passa de 10 GB comprimidos, que é o limite do BigQuery, ao {what}."),
                "Crie visões que dividem a tabela, e use cada visão como uma entrada.",
            ),
            ("resourcesExceeded", _) => build(
                ErrorKind::Invalid,
                format!("A consulta passou dos recursos do BigQuery ao {what}."),
                "Crie uma visão só com as colunas e as linhas de que você precisa, e use a visão como entrada.",
            ),
            _ => build(
                ErrorKind::Invalid,
                format!(
                    "O BigQuery recusou o pedido ao {what}. Motivo: {}.",
                    if reason.chars().all(|c| c.is_ascii_alphanumeric()) && !reason.is_empty() {
                        reason
                    } else {
                        "outro"
                    }
                ),
                "Abra o histórico de jobs do projeto no console do BigQuery para ver o texto completo.",
            ),
        }
    }
}

impl Failure {
    pub fn explain(self, what: &str) -> Error {
        match self {
            Self::Refused(r) => r.explain(what),
            Self::Error(e) => e,
        }
    }
}

pub fn silent(what: &str) -> Error {
    Error::unavailable(format!("O BigQuery não respondeu ao {what}."))
        .with_fix("Confira a rede. O Pipedeck tenta de novo sozinho.")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn said(status: u16, reason: &str, message: &str) -> Refusal {
        let body = serde_json::json!({"error": {"message": message, "errors": [{"reason": reason}]}});
        Refusal::read(status, body.to_string().as_bytes())
    }

    #[test]
    fn so_o_bigquery_diz_que_nao_existe() {
        assert_eq!(said(404, "notFound", "Not found").explain("ler").kind, ErrorKind::NotFound);
        let proxy = Refusal::read(404, b"<html>404</html>");
        assert!(proxy.passing());
        assert_eq!(proxy.explain("ler").kind, ErrorKind::Unavailable);
        assert_eq!(said(503, "backendError", "").explain("ler").kind, ErrorKind::Unavailable);
    }

    #[test]
    fn valor_da_linha_nao_sai_no_erro() {
        let error = said(400, "invalidQuery", "Bad int64 value: 529.982.247-25").explain("gravar");
        assert_eq!(error.kind, ErrorKind::Invalid);
        assert!(!format!("{error:?}").contains("529"));
    }

    #[test]
    fn permissao_que_falta_aparece() {
        let text =
            "Access Denied: Table p:d.t: User does not have permission bigquery.tables.getData, or it may not exist.";
        let error = said(403, "accessDenied", text).explain("ler a tabela");
        assert_eq!(error.kind, ErrorKind::Denied);
        assert!(error.message.ends_with("Falta a permissão bigquery.tables.getData."), "{}", error.message);
    }
}
