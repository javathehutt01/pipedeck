//! Contratos do Pipedeck.
//!
//! Tudo o que duas partes do sistema trocam entre si mora aqui: o modelo que a API e a tela usam, os lotes que
//! atravessam um pipeline, e os traits que um conector implementa. Este crate não faz entrada e saída.

// Ninguém chama este crate. Ele só faz todos os outros compilarem as dependências com as mesmas opções.
use workspace_hack as _;

pub mod api;
pub mod blocking;
pub mod catalog;
pub mod change;
pub mod compact;
pub mod config;
pub mod driver;
pub mod error;
pub mod infer;
pub mod json;
pub mod learn;
pub mod live;
pub mod model;
pub mod net;
pub mod state;
pub mod text;

pub use blocking::blocking;
pub use change::{ChangeBatch, Commit, Op, Position};
pub use config::{Config, Secret};
pub use error::{Error, ErrorKind, Result};
