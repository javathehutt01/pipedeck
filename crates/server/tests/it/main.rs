//! Testes do servidor com o banco de estado de verdade.
//!
//! Sem variável, cada teste usa um SQLite só dele. Com `PIPEDECK_TEST_STATE=postgres://...`, os mesmos testes criam um
//! esquema por teste naquele Postgres.

#![allow(clippy::unwrap_used)]

mod access;
mod accounts;
mod connectors;
mod engine;
mod lab;
mod load;
mod master_key;
mod observe;
mod pipelines;
mod recovery;
mod restore;
mod secrets;
mod state;
mod supervisor;
