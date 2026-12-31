//! O que a pessoa cadastra e o que o Pipedeck sabe de cada coisa. A API devolve estes tipos, e a tela usa os mesmos
//! nomes: `cargo test -p pipedeck-core` escreve o TypeScript deles em `web/src/lib/api-types.ts`.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use ts_rs::TS;

pub use crate::change::{Op, Totals};
use crate::error::ErrorKind;

/// O lado de um conector. Um conector tem um lado só, para a pessoa saber o que entra e o que sai.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// Entrada: de onde os dados vêm.
    Source,
    /// Saída: para onde os dados vão.
    Destination,
}

/// O que uma conta pode fazer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum AccessRole {
    /// Vê tudo, menos o conteúdo dos registros.
    Viewer,
    /// Cria e opera conectores e pipelines.
    Editor,
    /// Também cuida de pessoas, tokens, auditoria e configurações.
    Admin,
}

// ---------------------------------------------------------------- conectores

/// Um conector criado: um sistema da pessoa, com endereço, credencial e lado.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct Connector {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub description: String,
    /// O tipo, como `postgres`. É o `kind` de um `DriverSpec`.
    pub kind: String,
    pub role: Role,
    /// Os campos sem segredo.
    pub config: BTreeMap<String, String>,
    /// Os nomes dos campos secretos que têm valor guardado. O valor nunca sai do servidor.
    pub secrets: Vec<String>,
    pub status: ConnectorStatus,
    /// Os pipelines que usam este conector.
    pub pipelines: Vec<Reference>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub created_by: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct Reference {
    pub id: String,
    pub name: String,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum ConnectorState {
    /// Ninguém testou desde a última mudança.
    #[default]
    Untested,
    Ok,
    /// Funciona, com uma ressalva que a pessoa precisa ler.
    Warning,
    Failed,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, TS)]
pub struct ConnectorStatus {
    pub state: ConnectorState,
    #[serde(default)]
    pub message: String,
    pub checked_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub checks: Vec<Check>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum CheckState {
    Ok,
    Warning,
    Failed,
    /// Não rodou, porque um item anterior falhou.
    Skipped,
}

/// Um item do teste de conexão ou da conferência de um pipeline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct Check {
    /// O que foi conferido, como "Endereço responde".
    pub name: String,
    pub state: CheckState,
    #[serde(default)]
    pub message: String,
    /// Como resolver. Pode ter um comando SQL, em uma linha separada.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub fix: Option<String>,
}

impl Check {
    pub fn ok(name: impl Into<String>, message: impl Into<String>) -> Self {
        Self { name: name.into(), state: CheckState::Ok, message: message.into(), fix: None }
    }
    pub fn warning(name: impl Into<String>, message: impl Into<String>, fix: impl Into<String>) -> Self {
        Self { name: name.into(), state: CheckState::Warning, message: message.into(), fix: Some(fix.into()) }
    }
    pub fn failed(name: impl Into<String>, message: impl Into<String>, fix: impl Into<String>) -> Self {
        Self { name: name.into(), state: CheckState::Failed, message: message.into(), fix: Some(fix.into()) }
    }
    pub fn skipped(name: impl Into<String>) -> Self {
        Self { name: name.into(), state: CheckState::Skipped, message: String::new(), fix: None }
    }
}

/// Uma tabela, coleção, tópico ou pasta que a origem oferece.
#[derive(Debug, Clone, Default, Serialize, Deserialize, TS)]
pub struct ObjectInfo {
    pub name: String,
    pub columns: Vec<ColumnInfo>,
    /// As colunas da chave, na ordem. Vazio quando não há chave.
    pub keys: Vec<String>,
    /// Estimativa. Vazio quando a origem não informa de graça.
    #[ts(type = "number | null")]
    pub rows: Option<u64>,
    #[ts(type = "number | null")]
    pub bytes: Option<u64>,
    /// Uma ressalva sobre este objeto, como a falta de chave.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub note: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct ColumnInfo {
    pub name: String,
    /// O tipo para gente ler, como `inteiro`, `texto` ou `decimal(10,2)`.
    pub label: String,
    /// O tipo na origem, como `varchar(20)`.
    #[serde(default)]
    pub native: String,
    pub nullable: bool,
}

// ---------------------------------------------------------------- pipelines

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum SyncMode {
    /// Copia o que existe e depois segue cada mudança, sem parar.
    #[default]
    Continuous,
    /// Copia tudo, para e espera a próxima carga.
    Batch,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(default)]
pub struct SyncSpec {
    pub mode: SyncMode,
    /// Expressão cron de cinco campos. Só vale em `batch`. Vazio: a carga só roda quando alguém pede.
    pub schedule: Option<String>,
    /// Fuso do agendamento, como `America/Sao_Paulo`. Vazio é UTC.
    pub timezone: Option<String>,
    /// A primeira carga também espera o horário.
    pub wait_first: bool,
    /// Depois de uma carga completa, apaga do destino as linhas que ela não trouxe.
    pub mirror_deletes: bool,
}

/// Um objeto que atravessa o pipeline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct StreamSpec {
    /// Nome na origem.
    pub source: String,
    /// Nome no destino.
    pub target: String,
    /// Colunas da chave depois das etapas. Vazio: o destino só acrescenta linhas, e uma nova tentativa pode repetir.
    #[serde(default)]
    pub keys: Vec<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum OnError {
    /// Manda o registro para a fila de erros e segue.
    #[default]
    Reject,
    /// Para o pipeline no primeiro erro.
    Stop,
}

/// Uma etapa da transformação.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, TS)]
pub struct Step {
    /// Identifica a etapa dentro do pipeline, para a prévia e para os erros.
    pub id: String,
    /// O tipo, como `mask`. É o `kind` de um `StepSpec`.
    pub kind: String,
    /// Os objetos em que ela vale, pelo nome na origem. Vazio: todos.
    #[serde(default)]
    pub streams: Vec<String>,
    #[serde(default)]
    pub on_error: OnError,
    #[serde(default = "yes")]
    pub enabled: bool,
    #[ts(type = "Record<string, unknown>")]
    pub config: serde_json::Value,
}

fn yes() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(default)]
pub struct Limits {
    /// Bytes por segundo lidos da origem. Zero: sem limite.
    #[ts(type = "number")]
    pub read_bytes_per_second: u64,
    #[ts(type = "number")]
    pub write_bytes_per_second: u64,
    /// Registros à espera na fila de erros antes de o pipeline parar.
    #[ts(type = "number")]
    pub max_dead_letters: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Self { read_bytes_per_second: 0, write_bytes_per_second: 0, max_dead_letters: 10_000 }
    }
}

/// O que a pessoa pediu.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, TS)]
pub struct PipelineSpec {
    pub name: String,
    #[serde(default)]
    pub description: String,
    pub source_id: String,
    pub destination_id: String,
    pub streams: Vec<StreamSpec>,
    #[serde(default)]
    pub steps: Vec<Step>,
    #[serde(default)]
    pub sync: SyncSpec,
    #[serde(default)]
    pub source_options: BTreeMap<String, String>,
    #[serde(default)]
    pub destination_options: BTreeMap<String, String>,
    #[serde(default)]
    pub limits: Limits,
    /// De quanto em quanto tempo comparar origem e destino. Zero: só quando alguém pede.
    #[serde(default)]
    pub verify_every_hours: u32,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum Want {
    Running,
    #[default]
    Stopped,
}

/// A situação de um pipeline, na ordem em que ela costuma acontecer.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    /// Parado a pedido. A posição fica guardada.
    #[default]
    Stopped,
    /// Espera um worker com vaga.
    Queued,
    Starting,
    /// Faz a cópia inicial ou uma carga.
    Copying,
    /// Segue as mudanças.
    Running,
    /// Em `batch`, espera a próxima carga.
    Idle,
    /// Uma falha passageira. O Pipedeck tenta de novo sozinho.
    Retrying,
    /// Parou e precisa de uma pessoa.
    Failed,
    Stopping,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum PartState {
    #[default]
    Stopped,
    Starting,
    Running,
    /// Pronta e sem trabalho agora.
    Idle,
    Failed,
}

/// A situação de uma das três partes: entrada, transformação ou saída.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct Part {
    pub state: PartState,
    #[serde(default)]
    pub message: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct Parts {
    pub source: Part,
    pub transform: Part,
    pub destination: Part,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize, TS)]
pub struct Rates {
    /// Registros por segundo.
    pub read: f64,
    pub delivered: f64,
    pub read_bytes: f64,
    pub written_bytes: f64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize, TS)]
pub struct Lag {
    /// Registros na origem que ainda não chegaram ao destino, quando ela informa.
    #[ts(type = "number | null")]
    pub rows: Option<u64>,
    #[ts(type = "number | null")]
    pub bytes: Option<u64>,
    /// Idade da mudança mais antiga que ainda não chegou.
    pub seconds: Option<f64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum LoadTrigger {
    /// A primeira carga.
    #[default]
    Start,
    Schedule,
    Person,
}

/// Uma leitura completa da origem.
#[derive(Debug, Clone, Default, Serialize, Deserialize, TS)]
pub struct Load {
    /// Número da carga, que só cresce.
    #[ts(type = "number")]
    pub number: i64,
    pub trigger: LoadTrigger,
    pub started_at: Option<DateTime<Utc>>,
    pub ended_at: Option<DateTime<Utc>>,
    pub state: LoadState,
    #[ts(type = "number")]
    pub read: u64,
    #[ts(type = "number")]
    pub delivered: u64,
    #[ts(type = "number")]
    pub rejected: u64,
    /// Linhas que a limpeza do destino apagou. Vazio quando ela não rodou.
    #[ts(type = "number | null")]
    pub removed: Option<u64>,
    /// Por que a carga falhou ou por que a limpeza não rodou.
    #[serde(default)]
    pub message: String,
    /// A limpeza não rodou, e a confirmação de uma pessoa resolve. Falso quando confirmar não mudaria nada.
    #[serde(default)]
    pub can_confirm: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum LoadState {
    #[default]
    Running,
    Done,
    Failed,
    /// Alguém parou ou recomeçou antes do fim.
    Cancelled,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, TS)]
pub struct StreamStatus {
    pub name: String,
    pub target: String,
    /// A cópia deste objeto terminou.
    pub copied: bool,
    #[ts(type = "number")]
    pub read: u64,
    #[ts(type = "number")]
    pub delivered: u64,
    #[ts(type = "number")]
    pub rejected: u64,
    /// Estimativa do total a copiar.
    #[ts(type = "number | null")]
    pub expected: Option<u64>,
}

/// O que se sabe de um pipeline agora.
#[derive(Debug, Clone, Default, Serialize, Deserialize, TS)]
#[serde(default)]
pub struct PipelineStatus {
    pub phase: Phase,
    /// O que está acontecendo ou o que falhou, em uma frase.
    pub message: String,
    pub error: Option<ErrorKind>,
    pub fix: Option<String>,
    pub since: Option<DateTime<Utc>>,
    pub updated_at: Option<DateTime<Utc>>,
    /// Primeira entrega.
    pub first_delivery_at: Option<DateTime<Utc>>,
    pub last_delivery_at: Option<DateTime<Utc>>,
    /// Quando o supervisor tenta de novo.
    pub retry_at: Option<DateTime<Utc>>,
    pub attempts: u32,
    /// O worker que executa o pipeline.
    pub worker: Option<String>,
    pub parts: Parts,
    pub totals: Totals,
    pub rates: Rates,
    pub lag: Lag,
    pub load: Option<Load>,
    pub streams: Vec<StreamStatus>,
    /// Registros na fila de erros à espera de uma decisão.
    #[ts(type = "number")]
    pub dead_letters: u64,
    pub next_run: Option<DateTime<Utc>>,
    pub last_verification: Option<VerificationSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct Pipeline {
    pub id: String,
    /// Nome curto e único. Batiza o slot do Postgres e a transação do Kafka, e não muda.
    pub slug: String,
    pub spec: PipelineSpec,
    pub want: Want,
    /// Alguém mandou apagar, e a origem ainda não está limpa.
    pub deleting: bool,
    /// Sobe a cada mudança da especificação.
    #[ts(type = "number")]
    pub revision: i64,
    pub source: ConnectorBrief,
    pub destination: ConnectorBrief,
    pub status: PipelineStatus,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub created_by: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct ConnectorBrief {
    pub id: String,
    pub name: String,
    pub kind: String,
}

// ---------------------------------------------------------------- operação

/// Uma medida de um pipeline, ou da soma de todos.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, TS)]
pub struct Sample {
    #[ts(type = "string")]
    pub at: DateTime<Utc>,
    /// Registros por segundo na janela que termina em `at`.
    pub read: f64,
    pub delivered: f64,
    pub rejected: f64,
    pub read_bytes: f64,
    pub written_bytes: f64,
    pub lag_seconds: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum DeadLetterState {
    Waiting,
    /// A pessoa pediu o reenvio, e ele ainda não aconteceu.
    Resending,
    Resent,
    /// A mesma chave recebeu um valor mais novo. Reenviar gravaria um dado velho por cima.
    Superseded,
    Discarded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum RejectedBy {
    Source,
    Transform,
    Destination,
}

/// Um registro que o Pipedeck não conseguiu entregar.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct DeadLetter {
    pub id: String,
    pub stream: String,
    pub op: Op,
    /// O registro como saiu da origem. Vazio para quem não pode ver o conteúdo.
    #[ts(type = "Record<string, unknown> | null")]
    pub record: Option<serde_json::Value>,
    pub reason: String,
    pub rejected_by: RejectedBy,
    /// A etapa que recusou, quando foi uma etapa.
    pub step_id: Option<String>,
    pub state: DeadLetterState,
    pub origin: String,
    pub at: DateTime<Utc>,
    pub decided_at: Option<DateTime<Utc>>,
    pub decided_by: Option<String>,
}

/// Um registro recente, antes e depois das etapas.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct RecordPair {
    pub stream: String,
    pub op: Op,
    #[ts(type = "Record<string, unknown>")]
    pub before: serde_json::Value,
    /// Vazio quando o registro não seguiu.
    #[ts(type = "Record<string, unknown> | null")]
    pub after: Option<serde_json::Value>,
    pub outcome: Outcome,
    /// Por que não seguiu.
    #[serde(default)]
    pub reason: String,
    pub at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Delivered,
    Filtered,
    Duplicated,
    Rejected,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum VerificationState {
    Running,
    /// As chaves são as mesmas.
    Match,
    Mismatch,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct VerificationSummary {
    pub id: String,
    pub state: VerificationState,
    #[ts(type = "number")]
    pub missing: u64,
    #[ts(type = "number")]
    pub extra: u64,
    pub at: DateTime<Utc>,
}

/// A comparação das chaves da origem com as do destino.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct Verification {
    pub id: String,
    pub state: VerificationState,
    pub started_at: DateTime<Utc>,
    pub ended_at: Option<DateTime<Utc>>,
    pub started_by: String,
    pub streams: Vec<StreamVerification>,
    #[serde(default)]
    pub message: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, TS)]
pub struct StreamVerification {
    pub stream: String,
    pub target: String,
    #[ts(type = "number")]
    pub source_rows: u64,
    #[ts(type = "number")]
    pub destination_rows: u64,
    #[ts(type = "number")]
    pub missing: u64,
    #[ts(type = "number")]
    pub extra: u64,
    /// Até 20 chaves que faltam no destino. Vazio para quem não pode ver o conteúdo.
    pub missing_keys: Vec<String>,
    pub extra_keys: Vec<String>,
    /// Por que este objeto não foi comparado, como a falta de chave.
    #[serde(default)]
    pub skipped: Option<String>,
    /// Uma ressalva sobre o resultado, como as linhas que uma etapa tira de propósito. Elas não contam em `missing`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub note: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum Level {
    Info,
    Success,
    Warning,
    Error,
}

/// Uma linha da atividade: o que aconteceu, com quem e quando.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct Event {
    #[ts(type = "number")]
    pub id: i64,
    pub at: DateTime<Utc>,
    pub level: Level,
    /// Uma frase completa, como "Ana iniciou o pipeline.".
    pub message: String,
    pub pipeline: Option<Reference>,
    pub connector: Option<Reference>,
    /// Quem pediu. Vazio quando foi o próprio Pipedeck.
    pub actor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct LogLine {
    pub at: DateTime<Utc>,
    pub level: Level,
    pub message: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum WorkerState {
    Online,
    /// Termina o que tem e não aceita mais nada.
    Draining,
    /// Parou de dar sinal. Os pipelines dele vão para outro.
    Lost,
}

/// Um processo que executa pipelines.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct Worker {
    pub id: String,
    pub name: String,
    pub version: String,
    pub state: WorkerState,
    pub started_at: DateTime<Utc>,
    pub heartbeat_at: DateTime<Utc>,
    pub cpu_percent: f64,
    #[ts(type = "number")]
    pub memory_bytes: u64,
    pub cores: u32,
    pub capacity: u32,
    pub pipelines: Vec<Reference>,
}
