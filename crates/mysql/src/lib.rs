//! Conector MySQL e Cloud SQL para MySQL.
//!
//! | Parte | Onde |
//! |---|---|
//! | endereço, TLS e sessão | `conn` |
//! | tipos e valores | `types`, `values`, `charset`, `json`, `encode` |
//! | cópia em paralelo por faixas da chave | `copy` |
//! | binlog: linhas, comandos em texto e montagem dos passos | `image`, `sql`, `gtid`, `follow` |
//! | gravação com a posição na mesma transação | `dest` |
//! | teste de conexão e catálogo | `check`, `driver` |

mod charset;
mod check;
mod conn;
mod copy;
mod dest;
mod driver;
mod encode;
mod follow;
mod gtid;
mod image;
mod json;
mod names;
mod position;
mod problem;
mod server;
mod source;
mod sql;
mod tables;
mod types;
mod values;

pub use driver::{CloudSqlMySql, MySql};
