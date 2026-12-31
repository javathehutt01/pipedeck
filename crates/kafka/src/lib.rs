//! Conector Apache Kafka.
//!
//! | Parte | Onde |
//! |---|---|
//! | endereço, TLS, senha e o que o cliente avisa | `conn` |
//! | tópicos, partições, limites e leitura de um trecho | `cluster` |
//! | mensagem em linhas, nos três formatos | `decode` |
//! | leitura do lote e do contínuo | `source`, `position` |
//! | chaves de um tópico, para a verificação | `keys` |
//! | criação e limites dos tópicos | `topics` |
//! | gravação com a posição na mesma transação | `dest`, `encode`, `commits` |

mod check;
mod cluster;
mod commits;
mod conn;
mod decode;
mod dest;
mod driver;
mod encode;
mod keys;
mod position;
mod problem;
mod source;
mod topics;

pub use driver::Kafka;
