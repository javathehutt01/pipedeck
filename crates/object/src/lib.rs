//! Arquivos no Amazon S3, no Google Cloud Storage e no Azure Blob Storage.
//!
//! O código é um só, sobre o `object_store`. Só [`conn`] sabe em qual serviço está.
//!
//! | Parte | Onde |
//! |---|---|
//! | endereço e identidade | `conn` |
//! | aonde o cliente HTTP pode ir | `http` |
//! | formato pelo nome do arquivo | `format` |
//! | um arquivo em linhas, a partir de uma linha | `read`, `parquet_file`, `columns` |
//! | quais arquivos faltam ler | `folder` |
//! | leitura do lote e do contínuo | `source` |
//! | linhas em um arquivo | `encode` |
//! | gravação com a posição em um arquivo à parte | `dest`, `control` |

mod check;
mod columns;
mod conn;
mod control;
mod dest;
mod driver;
mod encode;
mod folder;
mod format;
mod http;
mod keys;
mod parquet_file;
mod problem;
mod read;
mod source;
#[cfg(test)]
mod tests;

pub use driver::{AzureBlob, Gcs, S3};
