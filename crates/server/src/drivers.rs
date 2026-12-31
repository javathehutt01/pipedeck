//! Os tipos de conector que este programa conhece.

use std::sync::Arc;

use pipedeck_core::{Error, Result, catalog::DriverSpec, driver::Driver};

#[derive(Clone, Default)]
pub struct Drivers(Vec<(DriverSpec, Arc<dyn Driver>)>);

impl Drivers {
    /// Acrescenta um tipo. A tela mostra os tipos nesta ordem.
    #[must_use]
    pub fn with(mut self, driver: impl Driver) -> Self {
        self.0.push((driver.spec(), Arc::new(driver)));
        self
    }

    pub fn get(&self, kind: &str) -> Result<(&DriverSpec, &Arc<dyn Driver>)> {
        self.0.iter().find(|(spec, _)| spec.kind == kind).map(|(spec, driver)| (spec, driver)).ok_or_else(|| {
            Error::invalid(format!("Este Pipedeck não conhece o tipo de conector {kind}."))
                .with_fix("Escolha um tipo do catálogo ou atualize o Pipedeck.")
        })
    }

    pub fn driver(&self, kind: &str) -> Result<Arc<dyn Driver>> {
        self.get(kind).map(|(_, driver)| driver.clone())
    }

    pub fn specs(&self) -> Vec<DriverSpec> {
        self.0.iter().map(|(spec, _)| spec.clone()).collect()
    }
}
