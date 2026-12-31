//! O arquivo de controle de um pipeline: o dono, a última entrega e o que ainda não foi confirmado.
//!
//! Toda gravação dele exige a versão que este worker leu por último. Quando dois workers tentam, só um consegue, e o
//! outro descobre na hora.

use std::time::Duration;

use bytes::Bytes;
use object_store::{Error as StoreError, ObjectStoreExt, PutMode, PutOptions, PutPayload, UpdateVersion, path::Path};
use pipedeck_core::{Commit, Error, ErrorKind, Result, driver::PipelineKey};
use serde::{Deserialize, Serialize};

use crate::conn::Store;

const WHAT: &str = "gravar o arquivo de controle";

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Control {
    pub epoch: i64,
    /// Quantas vezes alguém assumiu. Entra no nome dos arquivos: o supervisor tenta de novo com o mesmo `epoch`, e a
    /// tentativa nova não pode usar o nome de um arquivo que a anterior abandonou.
    #[serde(default)]
    pub tries: u64,
    pub commit: Option<Commit>,
    /// Os arquivos da entrega em andamento. Ela só vale quando esta lista fica vazia de novo.
    #[serde(default)]
    pub pending: Vec<String>,
    /// Arquivos de entregas que caíram, com a hora da queda. Um envio lento do worker velho ainda pode chegar depois que
    /// o arquivo foi apagado, e por isso eles são apagados mais de uma vez.
    #[serde(default)]
    pub abandoned: Vec<Abandoned>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Abandoned {
    pub path: String,
    /// Milissegundos desde 1970.
    pub at: i64,
}

pub struct ControlFile {
    store: Store,
    pub path: Path,
    version: Option<UpdateVersion>,
    pub now: Control,
}

impl ControlFile {
    pub async fn open(store: &Store, pipeline: &PipelineKey) -> Result<Self> {
        let path = store
            .at(&format!("_pipedeck/{}/commit.json", pipeline.slug))?
            .ok_or_else(|| Error::internal("o arquivo de controle ficou sem nome"))?;
        let mut file = Self { store: store.clone(), path, version: None, now: Control::default() };
        file.load().await?;
        Ok(file)
    }

    async fn load(&mut self) -> Result<()> {
        let get = async {
            let got = self.store.inner.get(&self.path).await?;
            let version = UpdateVersion { e_tag: got.meta.e_tag.clone(), version: got.meta.version.clone() };
            Ok::<_, StoreError>((version, got.bytes().await?))
        };
        match self.store.ask("ler o arquivo de controle", get).await {
            Ok((version, text)) => {
                self.now = serde_json::from_slice(&text).map_err(|_| {
                    Error::invalid(format!("O arquivo de controle {} não é do Pipedeck.", self.path))
                        .with_fix("Tire esse arquivo do lugar, ou use outra pasta no conector.")
                })?;
                self.version = Some(version);
                Ok(())
            }
            Err(e) if e.kind == ErrorKind::NotFound => {
                (self.version, self.now) = (None, Control::default());
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    /// O arquivo não existe.
    pub fn is_missing(&self) -> bool {
        self.version.is_none()
    }

    /// Troca o conteúdo, se ninguém o trocou desde a última leitura. `false`: outro trocou, e `now` tem o que ele gravou.
    pub async fn swap(&mut self, new: Control) -> Result<bool> {
        let text =
            serde_json::to_vec(&new).map_err(|e| Error::internal(format!("não foi possível gravar a posição: {e}")))?;
        let text = Bytes::from(text);
        let before = self.now.clone();
        for wait in [200, 1000, 3000, 0] {
            let mode = self.version.clone().map_or(PutMode::Create, PutMode::Update);
            let put = self.store.inner.put_opts(&self.path, PutPayload::from(text.clone()), PutOptions::from(mode));
            let error = match self.store.ask(WHAT, put).await {
                Ok(done) => {
                    self.version = Some(UpdateVersion { e_tag: done.e_tag, version: done.version });
                    self.now = new;
                    return Ok(true);
                }
                Err(e) if matches!(e.kind, ErrorKind::Invalid | ErrorKind::Denied) => return Err(e),
                Err(e) => e,
            };
            // Um prazo que vence não diz se a gravação chegou, e a repetição de um pedido que chegou também é recusada.
            // Só o conteúdo responde.
            self.load().await?;
            if self.now == new {
                return Ok(true);
            }
            if self.now != before {
                return Ok(false);
            }
            if wait == 0 {
                return Err(error);
            }
            tokio::time::sleep(Duration::from_millis(wait)).await;
        }
        Err(Error::unavailable("O serviço não aceitou gravar o arquivo de controle."))
    }
}
