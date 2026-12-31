//! Conector PostgreSQL e Cloud SQL para PostgreSQL.
//!
//! | Parte | Onde |
//! |---|---|
//! | endereço, TLS e sessão | `conn` |
//! | tipos e valores | `types`, `values`, `encode` |
//! | cópia em paralelo no mesmo snapshot | `copy` |
//! | idade das linhas e partições que entram e saem | `ages`, `partitions` |
//! | slot, replicação e montagem dos passos | `slot`, `wire`, `pgoutput`, `follow` |
//! | gravação com a posição na mesma transação | `dest` |

mod ages;
mod check;
mod conn;
mod copy;
mod dest;
mod driver;
mod encode;
mod follow;
mod names;
mod notice;
mod partitions;
mod pgoutput;
mod position;
mod problem;
mod slot;
mod source;
mod tables;
mod time;
mod types;
mod values;
mod wire;

pub use driver::{CloudSqlPostgres, Postgres};
