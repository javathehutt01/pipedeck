use pipedeck_core::{ChangeBatch, Result, Secret, model::Step};

use crate::steps::Program;

/// As etapas de um objeto, para medir ou testar sem um pipeline em volta.
pub struct Steps(Program);

impl Steps {
    pub fn new(stream: &str, keys: &[&str], steps: &[Step], mask_key: &Secret) -> Result<Self> {
        let keys: Vec<String> = keys.iter().map(|k| (*k).to_owned()).collect();
        Program::new(stream, &keys, steps, mask_key, true).map(Self)
    }

    /// As linhas que seguem para o destino.
    pub fn apply(&self, batch: ChangeBatch) -> Result<ChangeBatch> {
        self.0.apply(batch).map(|done| done.batch)
    }
}
