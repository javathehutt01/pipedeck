//! BigQuery como origem e como destino, pela API REST.
//!
//! * A leitura é uma consulta. O BigQuery guarda o resultado por 24 horas, e a posição é a linha dentro dele. No modo
//!   contínuo, uma coluna de cursor diz o que é novo, e uma janela relida acha o que chegou atrasado.
//! * A gravação passa por uma tabela de apoio. Um job de carga leva as linhas até ela, e uma transação só leva as linhas
//!   às tabelas e grava a posição.

mod check;
mod conn;
mod control;
mod dest;
mod driver;
mod encode;
mod fold;
mod names;
mod position;
mod problem;
mod source;
mod sql;
mod types;

#[cfg(test)]
mod tests;

pub use driver::BigQuery;
