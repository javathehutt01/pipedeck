//! Conector MongoDB.
//!
//! | Parte | Onde |
//! |---|---|
//! | endereço, senha e o que o servidor é | `conn` |
//! | valores do BSON em colunas e em JSON | `values` |
//! | as colunas de uma coleção sem esquema | `learn` |
//! | cópia em paralelo por faixas de `_id` | `copy` |
//! | change stream: eventos e montagem dos passos | `follow` |
//! | valores das colunas em BSON | `encode` |
//! | gravação com a posição na mesma transação | `dest` |
//! | teste de conexão e catálogo | `check`, `driver` |

mod check;
mod collections;
mod conn;
mod copy;
mod dest;
mod driver;
mod encode;
mod follow;
mod learn;
mod position;
mod problem;
mod source;
mod values;

pub use driver::MongoDb;
