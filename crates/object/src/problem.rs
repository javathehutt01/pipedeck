//! Erros do armazenamento em português, sem o texto original: ele pode trazer um endereço assinado.

use object_store::Error as StoreError;
use pipedeck_core::{Error, ErrorKind, net};

/// Traduz um erro. `what` completa a frase "ao ...".
pub fn explain(e: &StoreError, what: &str) -> Error {
    let build = |kind, text: String, fix: &str| Error::new(kind, text).with_fix(fix);
    match e {
        StoreError::NotFound { .. } => build(
            ErrorKind::NotFound,
            format!("O serviço respondeu que o bucket ou o arquivo não existe, ao {what}."),
            "Confira o nome do bucket e a região.",
        ),
        StoreError::PermissionDenied { .. } | StoreError::Unauthenticated { .. } => build(
            ErrorKind::Denied,
            format!("O serviço recusou o acesso ao {what}."),
            "Confira a credencial e a permissão dela neste bucket.",
        ),
        StoreError::InvalidPath { .. } => build(
            ErrorKind::Invalid,
            format!("Há um nome de arquivo que o Pipedeck não consegue usar, ao {what}."),
            "Procure nomes com duas barras seguidas ou com partes como `..`.",
        ),
        StoreError::NotImplemented { .. } | StoreError::NotSupported { .. } => build(
            ErrorKind::Invalid,
            format!("O serviço não aceita um pedido de que o Pipedeck precisa, ao {what}."),
            "Use um serviço com gravação condicional, como S3, GCS, Azure ou um MinIO atual.",
        ),
        StoreError::Precondition { .. } | StoreError::AlreadyExists { .. } => {
            build(ErrorKind::Unavailable, format!("O arquivo mudou ao {what}."), "O Pipedeck tenta de novo sozinho.")
        }
        e => net::refusal(e).unwrap_or_else(|| generic(&e.to_string(), what)),
    }
}

/// O serviço só explica alguns casos no corpo da resposta. O texto serve para reconhecer, e não para mostrar.
fn generic(text: &str, what: &str) -> Error {
    let has = |words: &[&str]| words.iter().any(|w| text.contains(w));
    if has(&["AuthorizationHeaderMalformed", "PermanentRedirect", "IllegalLocationConstraint"]) {
        return Error::invalid("O bucket fica em outra região.").with_fix("Corrija a região no conector.");
    }
    // A identidade existe, e o servidor dela teve um problema passageiro.
    let busy = has(&["status code: 5", "status code: 429"]);
    if !busy && has(&["169.254.169.254", "169.254.170.2", "metadata.google.internal"]) {
        return Error::denied("Não há credencial no formulário nem identidade no ambiente do Pipedeck.")
            .with_fix("Preencha a credencial, ou dê uma identidade ao serviço onde o Pipedeck roda.");
    }
    Error::unavailable(format!("O serviço não respondeu ao {what}."))
        .with_fix("Confira a rede e o endereço. O Pipedeck tenta de novo sozinho.")
}

pub fn late(what: &str) -> Error {
    Error::unavailable(format!("O serviço demorou demais ao {what}.")).with_fix("O Pipedeck tenta de novo sozinho.")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn so_uma_resposta_do_servico_diz_que_nao_existe() {
        let generic = |text: &str| StoreError::Generic { store: "S3", source: text.to_owned().into() };
        let kind = |e: StoreError| explain(&e, "ler").kind;
        assert_eq!(kind(generic("dns error")), ErrorKind::Unavailable);
        assert_eq!(kind(generic("<Code>PermanentRedirect</Code>")), ErrorKind::Invalid);
        assert_eq!(kind(generic("http://169.254.169.254/latest timed out")), ErrorKind::Denied);
        let answered = |code: &str| {
            let text = format!("GET http://169.254.169.254/token - Server returned non-2xx status code: {code}: ");
            kind(generic(&text))
        };
        assert_eq!(answered("404 Not Found"), ErrorKind::Denied);
        assert_eq!(answered("503 Service Unavailable"), ErrorKind::Unavailable);
        assert_eq!(answered("429 Too Many Requests"), ErrorKind::Unavailable);
        assert_eq!(kind(StoreError::NotFound { path: "x".into(), source: "404".into() }), ErrorKind::NotFound);
        let refused = net::check_literal("169.254.169.254").expect_err("recusa");
        assert_eq!(kind(StoreError::Generic { store: "S3", source: Box::new(refused) }), ErrorKind::Invalid);
        let signed = explain(&generic("https://b/x?X-Amz-Signature=segredo"), "ler");
        assert!(!format!("{signed:?}").contains("segredo"));
    }
}
