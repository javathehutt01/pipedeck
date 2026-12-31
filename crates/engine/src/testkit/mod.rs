//! Conectores e estado em memória, com falhas provocadas, para os testes do motor e de quem usa o motor.
//!
//! ```
//! use pipedeck_engine::testkit::{Memory, MemoryState, Point};
//! use serde_json::json;
//!
//! let source = Memory::new("memory");
//! source.create_table("orders", Memory::schema(&[("id", "int"), ("status", "text")]), &["id"]);
//! source.insert("orders", [json!({"id": 1, "status": "pago"})]);
//!
//! let destination = Memory::new("memory");
//! destination.faults().fail_once(Point::AfterWrite, 1); // grava e cai antes de responder
//! let state = MemoryState::new();
//! ```
//!
//! Um [`Memory`] serve de origem, de destino ou dos dois. Clonar não copia os dados: os clones olham o mesmo sistema.

mod destination;
mod driver;
mod faults;
mod source;
mod state;
mod steps;
mod world;

pub use driver::Memory;
pub use faults::{Fault, Faults, Point};
pub use state::{MemoryState, StoredRejection};
pub use steps::Steps;
