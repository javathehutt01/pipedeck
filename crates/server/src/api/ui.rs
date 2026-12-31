//! A tela, que vai dentro do binário.

use axum::{
    http::{HeaderValue, Method, StatusCode, Uri, header},
    response::{Html, IntoResponse, Response},
};
use rust_embed::RustEmbed;

use super::ApiError;

#[derive(RustEmbed)]
#[folder = "../../web/dist"]
#[allow_missing = true]
struct Files;

const WITHOUT_UI: &str = "<!doctype html><html lang=\"pt-BR\"><meta charset=\"utf-8\"><title>Pipedeck</title>\
<body style=\"font-family:system-ui;max-width:40rem;margin:4rem auto;padding:0 1rem;line-height:1.5\">\
<h1>O Pipedeck está em execução</h1>\
<p>Este binário foi montado sem a tela. A API responde em <code>/api/v1</code>.</p>\
<p>Para ter a tela, rode <code>make ui</code> e monte o programa de novo.</p></body></html>";

/// Um caminho sem arquivo é uma rota da tela, e quem a resolve é o `index.html`.
pub(super) async fn serve(method: Method, uri: Uri) -> Response {
    if !matches!(method, Method::GET | Method::HEAD) {
        return ApiError::new(StatusCode::METHOD_NOT_ALLOWED, "Este endereço só aceita leitura.").into_response();
    }
    let path = uri.path().trim_start_matches('/');
    if let Some(file) = Files::get(path).filter(|_| !path.is_empty() && path != "index.html") {
        let hashed = path.starts_with("assets/");
        return with_file(
            path,
            file,
            if hashed { "public, max-age=31536000, immutable" } else { "public, max-age=3600" },
        );
    }
    // Um pedaço de uma versão antiga da tela. O HTML no lugar dele daria um erro sem sentido no navegador.
    if path.starts_with("assets/") {
        return ApiError::new(StatusCode::NOT_FOUND, "Este arquivo não existe mais.")
            .with_fix("Recarregue a página.")
            .into_response();
    }
    match Files::get("index.html") {
        Some(file) => with_file("index.html", file, "no-cache"),
        None => Html(WITHOUT_UI).into_response(),
    }
}

fn with_file(path: &str, file: rust_embed::EmbeddedFile, cache: &'static str) -> Response {
    let mut response = file.data.into_owned().into_response();
    let kind = match path.rsplit_once('.').map(|(_, extension)| extension) {
        Some("js") => "text/javascript; charset=utf-8",
        _ => file.metadata.mimetype(),
    };
    let headers = response.headers_mut();
    if let Ok(kind) =
        HeaderValue::from_str(&if kind == "text/html" { format!("{kind}; charset=utf-8") } else { kind.to_owned() })
    {
        headers.insert(header::CONTENT_TYPE, kind);
    }
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static(cache));
    response
}
