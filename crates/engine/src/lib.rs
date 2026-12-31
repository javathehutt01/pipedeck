//! O motor: lê da entrada, aplica as etapas, grava na saída e confirma a posição.
//!
//! O motor não conhece banco nenhum. Ele fala com [`Driver`] e com [`StateStore`], e conta o que faz em [`RunReport`].

#![cfg_attr(test, allow(clippy::unwrap_used))]

mod catalog;
mod dedup;
mod keys;
mod preview;
mod run;
mod steps;
#[cfg(any(test, feature = "testkit"))]
pub mod testkit;
#[cfg(test)]
mod tests;
mod verify;

use std::{collections::VecDeque, sync::Arc};

use chrono::{DateTime, Utc};
use pipedeck_core::{
    ChangeBatch, Config, Error, Result, Secret,
    api::Preview,
    catalog::{FunctionSpec, StepSpec, Template},
    change::Totals,
    driver::{Driver, PipelineKey},
    model::{Check, Lag, Limits, Parts, Phase, PipelineSpec, RecordPair, Step, StreamStatus, StreamVerification},
    state::StateStore,
};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

/// Tudo o que uma execução precisa. O supervisor monta e chama [`run`].
pub struct RunRequest {
    pub pipeline: PipelineKey,
    pub spec: PipelineSpec,
    /// Número da posse deste worker.
    pub epoch: i64,
    /// Número da carga.
    pub load: i64,
    /// Começa a carga do zero: ignora a posição gravada e mantém as contas e a sequência.
    pub fresh: bool,
    /// Uma pessoa confirmou a limpeza que apagaria mais da metade de uma tabela.
    pub confirm_sweep: bool,
    /// Outra configuração já gravou parte desta carga. A limpeza espera a próxima.
    pub mixed: bool,
    pub source: Arc<dyn Driver>,
    pub source_config: Config,
    pub destination: Arc<dyn Driver>,
    pub destination_config: Config,
    pub state: Arc<dyn StateStore>,
    /// Chave do método `hmac` da etapa de máscara. A mesma chave dá o mesmo código em todos os pipelines.
    pub mask_key: Secret,
    /// Muda sem reiniciar o pipeline.
    pub limits: watch::Receiver<Limits>,
}

/// A situação da execução agora. O supervisor lê quando quer; o motor nunca espera por ele.
#[derive(Debug, Clone, Default)]
pub struct RunReport {
    /// `Starting`, `Copying` ou `Running`.
    pub phase: Phase,
    pub message: String,
    pub parts: Parts,
    /// Desde o início do pipeline.
    pub totals: Totals,
    /// Só desta carga.
    pub load_totals: Totals,
    pub lag: Lag,
    pub streams: Vec<StreamStatus>,
    /// Os últimos registros, do mais novo para o mais antigo. Até 50.
    pub recent: Arc<VecDeque<RecordPair>>,
    pub last_delivery_at: Option<DateTime<Utc>>,
    /// A limpeza desta carga em um contínuo. Vazio: ela não foi pedida, ou ainda não foi decidida, e nesse caso a fase
    /// continua `Copying`.
    pub sweep: Option<Cleaned>,
}

/// Como terminou a limpeza do destino depois de uma carga.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cleaned {
    /// Quantas linhas saíram. Vazio: a limpeza não rodou.
    pub removed: Option<u64>,
    /// Por que ela não rodou, ou a ressalva de uma que rodou.
    pub message: String,
    /// Ela não rodou, e a confirmação de uma pessoa resolve.
    #[serde(default)]
    pub can_confirm: bool,
}

#[derive(Debug, Clone)]
pub enum RunEnd {
    /// O batch leu tudo e entregou tudo.
    Finished { sweep: Option<Cleaned> },
    /// Alguém pediu para parar. O que foi lido e não entregue volta a ser lido na próxima vez.
    Cancelled,
}

/// Executa o pipeline até ele terminar, alguém cancelar ou algo falhar.
pub async fn run(request: RunRequest, report: watch::Sender<RunReport>, cancel: CancellationToken) -> Result<RunEnd> {
    run::run(request, report, cancel).await
}

/// Aplica as etapas a uma amostra, sem gravar nada.
pub fn preview(steps: &[Step], sample: ChangeBatch, mask_key: &Secret) -> Result<Preview> {
    preview::preview(steps, sample, mask_key)
}

/// Confere as etapas contra as colunas reais de um objeto, sem dados. `keys` são as colunas da chave depois das etapas.
pub fn check_steps(steps: &[Step], stream: &str, schema: &arrow::datatypes::SchemaRef, keys: &[String]) -> Vec<Check> {
    preview::check_steps(steps, stream, schema, keys)
}

/// As colunas da origem que formam a chave. `keys` são as colunas da chave depois das etapas, e `schema` é o da origem.
/// Sem como saber, é um erro: quem chama não pode adivinhar qual linha um registro grava.
pub fn source_keys(
    steps: &[Step],
    stream: &str,
    keys: &[String],
    schema: &arrow::datatypes::SchemaRef,
    mask_key: &Secret,
) -> Result<Vec<String>> {
    let roots = steps::Program::new(stream, keys, steps, mask_key, true)?.roots_for(schema)?;
    if roots.is_empty() && !keys.is_empty() {
        return Err(Error::invalid(format!("Não deu para saber de quais colunas de {stream} a chave vem."))
            .with_fix("Confira a chave e as etapas do pipeline."));
    }
    Ok(roots)
}

/// O que [`verify`] compara.
pub struct VerifyRequest {
    pub spec: PipelineSpec,
    pub source: Arc<dyn Driver>,
    pub source_config: Config,
    pub destination: Arc<dyn Driver>,
    pub destination_config: Config,
    /// A mesma de [`RunRequest::mask_key`]: a máscara pode mudar a chave.
    pub mask_key: Secret,
}

/// Compara as chaves dos dois lados com memória limitada.
pub async fn verify(request: VerifyRequest, cancel: CancellationToken) -> Result<Vec<StreamVerification>> {
    verify::verify(request, cancel).await
}

/// As etapas, na ordem em que a tela mostra.
pub fn steps() -> Vec<StepSpec> {
    catalog::steps()
}

pub fn templates() -> Vec<Template> {
    catalog::templates()
}

/// As funções que a tela sugere nas expressões.
pub fn functions() -> Vec<FunctionSpec> {
    steps::functions::specs()
}
