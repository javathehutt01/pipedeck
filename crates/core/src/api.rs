//! Pedidos e respostas da API que não são um recurso de [`crate::model`]. As rotas estão em `docs/api.md`.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use ts_rs::TS;

use crate::model::{
    AccessRole, Check, Connector, DeadLetter, Event, Lag, Level, ObjectInfo, Phase, PipelineSpec, Rates, RecordPair,
    Reference, Role, Step, Want,
};

/// O corpo de todo erro da API.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct ErrorBody {
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub fix: Option<String>,
    /// Erros por campo do formulário, pelo nome do campo.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[ts(optional, as = "Option<BTreeMap<String, String>>")]
    pub fields: BTreeMap<String, String>,
    /// Procure este número no log do servidor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub request_id: Option<String>,
}

/// Uma página de uma lista longa.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct Page<T> {
    pub items: Vec<T>,
    /// Envie de volta em `?cursor=` para ler a próxima. Vazio: acabou.
    pub next: Option<String>,
}

// ---------------------------------------------------------------- acesso

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct SetupState {
    /// Ninguém criou a primeira conta ainda.
    pub needed: bool,
    /// O servidor pede o código que ele escreveu no log.
    pub code_required: bool,
    /// Qualquer pessoa pode pedir uma conta.
    pub signup_open: bool,
    pub version: String,
}

#[derive(Debug, Clone, Deserialize, Serialize, TS)]
pub struct SetupRequest {
    pub name: String,
    pub login: String,
    pub password: String,
    #[serde(default)]
    pub code: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, TS)]
pub struct LoginRequest {
    pub login: String,
    pub password: String,
}

#[derive(Debug, Clone, Deserialize, Serialize, TS)]
pub struct SignupRequest {
    pub name: String,
    pub login: String,
    pub password: String,
    /// Por que a pessoa precisa de acesso. O admin lê isto antes de aprovar.
    #[serde(default)]
    pub note: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct Me {
    pub id: String,
    pub login: String,
    pub name: String,
    pub role: AccessRole,
}

#[derive(Debug, Clone, Deserialize, Serialize, TS)]
pub struct UpdateMe {
    pub name: Option<String>,
    pub current_password: Option<String>,
    pub new_password: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum UserState {
    Active,
    /// Pediu uma conta e espera um admin.
    Pending,
    /// Um admin tirou o acesso. A conta fica por causa do histórico.
    Blocked,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct User {
    pub id: String,
    pub login: String,
    pub name: String,
    pub role: AccessRole,
    pub state: UserState,
    #[serde(default)]
    pub note: String,
    pub created_at: DateTime<Utc>,
    pub last_seen_at: Option<DateTime<Utc>>,
    /// Quantos tokens que ainda valem esta pessoa criou.
    #[serde(default)]
    pub tokens: u32,
}

#[derive(Debug, Clone, Deserialize, Serialize, TS)]
pub struct CreateUser {
    pub name: String,
    pub login: String,
    pub password: String,
    pub role: AccessRole,
}

/// Muda uma conta. Para aprovar um pedido, mande `state: "active"` e o perfil.
#[derive(Debug, Clone, Default, Deserialize, Serialize, TS)]
pub struct UpdateUser {
    pub name: Option<String>,
    pub role: Option<AccessRole>,
    pub state: Option<UserState>,
    pub password: Option<String>,
    /// Só conta ao bloquear ou ao baixar o perfil. Sem ele, os tokens que a pessoa criou caem junto.
    #[serde(default)]
    pub revoke_tokens: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct Token {
    pub id: String,
    pub name: String,
    pub role: AccessRole,
    /// O começo do token, para reconhecer qual é.
    pub prefix: String,
    pub created_by: String,
    pub created_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
    pub last_used_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Deserialize, Serialize, TS)]
pub struct CreateToken {
    pub name: String,
    pub role: AccessRole,
    /// Vazio: não vence.
    pub expires_in_days: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct CreatedToken {
    pub token: Token,
    /// Aparece só nesta resposta.
    pub secret: String,
}

/// Uma ação de uma pessoa ou de um token, com o antes e o depois.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct AuditEntry {
    #[ts(type = "number")]
    pub id: i64,
    pub at: DateTime<Utc>,
    pub actor: String,
    /// Quando a ação veio de um token, o nome dele.
    pub token: Option<String>,
    /// Como `pipeline.start` ou `user.update`.
    pub action: String,
    /// A frase para a tela, como "Ana iniciou o pipeline Pedidos.".
    pub message: String,
    pub target: Option<Reference>,
    pub changes: Vec<Change>,
    pub address: String,
}

/// Um campo que mudou. O valor de um segredo nunca aparece: vai "alterado".
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct Change {
    pub field: String,
    pub before: String,
    pub after: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct Settings {
    pub signup_open: bool,
    pub session_hours: u32,
    /// Dias de histórico de vazão, atividade e log.
    pub retention_days: u32,
    /// Dias de auditoria.
    #[serde(default = "audit_days")]
    pub audit_days: u32,
    /// Editores veem o conteúdo dos registros.
    pub editors_see_records: bool,
}

/// Um ano e um mês: cobre uma revisão anual com folga.
fn audit_days() -> u32 {
    400
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            signup_open: true,
            session_hours: 12,
            retention_days: 30,
            audit_days: audit_days(),
            editors_see_records: true,
        }
    }
}

/// Muda as configurações. O que não vem fica como está: outro admin pode ter mudado aquilo agora mesmo.
#[derive(Debug, Clone, Default, Deserialize, Serialize, TS)]
pub struct UpdateSettings {
    pub signup_open: Option<bool>,
    pub session_hours: Option<u32>,
    pub retention_days: Option<u32>,
    pub audit_days: Option<u32>,
    pub editors_see_records: Option<bool>,
}

impl UpdateSettings {
    pub fn over(self, saved: &Settings) -> Settings {
        Settings {
            signup_open: self.signup_open.unwrap_or(saved.signup_open),
            session_hours: self.session_hours.unwrap_or(saved.session_hours),
            retention_days: self.retention_days.unwrap_or(saved.retention_days),
            audit_days: self.audit_days.unwrap_or(saved.audit_days),
            editors_see_records: self.editors_see_records.unwrap_or(saved.editors_see_records),
        }
    }
}

// ---------------------------------------------------------------- conectores

#[derive(Debug, Clone, Deserialize, Serialize, TS)]
pub struct SaveConnector {
    pub name: String,
    #[serde(default)]
    pub description: String,
    pub kind: String,
    pub role: Role,
    #[serde(default)]
    pub config: BTreeMap<String, String>,
    /// Só os segredos que mudaram. Quem não vem aqui fica como está, a menos que o endereço mude.
    #[serde(default)]
    pub secrets: BTreeMap<String, String>,
    /// A pessoa afirma que o endereço novo leva aos mesmos objetos. Sem isto, trocar de lugar copia tudo de novo.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub same_place: Option<bool>,
}

/// O que mudar o lugar de um conector faz com os pipelines que o usam.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct ConnectorImpact {
    /// Copiam tudo de novo assim que a mudança vale. Um pipeline parado copia quando alguém o iniciar.
    pub reloads: Vec<Reference>,
    /// Estão entre duas cargas em batch. A próxima já é inteira, e até ela o lugar novo não tem os dados.
    pub next_load: Vec<Reference>,
}

/// O conector depois de salvo.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct SavedConnector {
    #[serde(flatten)]
    pub connector: Connector,
    #[serde(flatten)]
    pub impact: ConnectorImpact,
}

/// Testa um conector antes de salvar. Com `id`, os segredos que faltam vêm do conector guardado, e só se o endereço
/// for o mesmo.
#[derive(Debug, Clone, Deserialize, Serialize, TS)]
pub struct TestConnector {
    pub id: Option<String>,
    pub kind: String,
    pub role: Role,
    #[serde(default)]
    pub config: BTreeMap<String, String>,
    #[serde(default)]
    pub secrets: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct TestResult {
    pub ok: bool,
    pub checks: Vec<Check>,
    #[ts(type = "number")]
    pub took_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct Objects {
    pub items: Vec<ObjectInfo>,
    /// A lista passou do limite e tem só o começo.
    pub truncated: bool,
}

// ---------------------------------------------------------------- pipelines

#[derive(Debug, Clone, Deserialize, Serialize, TS)]
pub struct CreatePipeline {
    pub spec: PipelineSpec,
    /// Já começa a rodar.
    #[serde(default)]
    pub start: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize, TS)]
pub struct UpdatePipeline {
    pub spec: PipelineSpec,
    /// A revisão que a pessoa abriu. Se outra pessoa salvou no meio, a API responde 409.
    #[ts(type = "number")]
    pub revision: i64,
}

/// O que falta ou o que preocupa em um pipeline que ainda não foi salvo.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct ValidationReport {
    /// Nenhum item `failed`.
    pub ok: bool,
    pub checks: Vec<Check>,
}

/// Algo que um pipeline criou na origem e que o Pipedeck não apagou.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
pub struct Leftover {
    /// O que é, como "Slot de replicação".
    pub what: String,
    /// O nome na origem, como `pipedeck_pedidos_a1b2c3`.
    pub name: String,
    /// O comando que apaga, para a pessoa rodar na origem.
    pub command: String,
}

/// O que pode ter ficado em uma origem.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct SourceLeftovers {
    pub connector: Reference,
    pub items: Vec<Leftover>,
}

/// A resposta de `DELETE /pipelines/{id}?force=true`: o pipeline sumiu, e isto pode ter ficado para trás.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct ForcedDelete {
    /// Vazio: nada ficou.
    pub leftovers: Vec<SourceLeftovers>,
}

/// O que se pode pedir a um pipeline, em `POST /pipelines/{id}/{action}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum PipelineAction {
    Start,
    /// Para e guarda a posição.
    Stop,
    /// Em `batch`, começa uma carga agora.
    Run,
    /// Copia tudo da origem de novo.
    Reload,
    Verify,
}

#[derive(Debug, Clone, Deserialize, Serialize, TS)]
pub struct PreviewRequest {
    pub source_id: String,
    pub stream: String,
    #[serde(default)]
    pub source_options: BTreeMap<String, String>,
    pub steps: Vec<Step>,
    /// Até 100.
    #[serde(default)]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, TS)]
pub struct Preview {
    pub records: Vec<RecordPair>,
    pub columns_before: Vec<crate::model::ColumnInfo>,
    pub columns_after: Vec<crate::model::ColumnInfo>,
    /// Quantos registros da amostra cada etapa mudou, tirou ou recusou.
    pub steps: Vec<StepReport>,
    #[ts(type = "number")]
    pub took_micros: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, TS)]
pub struct StepReport {
    pub step_id: String,
    #[ts(type = "number")]
    pub entered: u64,
    #[ts(type = "number")]
    pub changed: u64,
    #[ts(type = "number")]
    pub filtered: u64,
    #[ts(type = "number")]
    pub duplicated: u64,
    #[ts(type = "number")]
    pub rejected: u64,
    /// A configuração da etapa não é válida, e a prévia parou nela.
    pub error: Option<String>,
}

/// O que fazer com registros da fila de erros.
#[derive(Debug, Clone, Deserialize, Serialize, TS)]
pub struct DeadLetterDecision {
    pub action: DeadLetterAction,
    /// Vazio com `all: true` vale para todos os que esperam.
    #[serde(default)]
    pub ids: Vec<String>,
    #[serde(default)]
    pub all: bool,
    /// Com `all: true`, o id mais novo que a pessoa viu. O que chegou depois espera outra decisão.
    #[serde(default)]
    pub until: Option<String>,
    /// Conserto de um registro só: coluna e valor novo. As colunas da chave não mudam.
    #[serde(default)]
    #[ts(type = "Record<string, unknown>")]
    pub changes: serde_json::Map<String, serde_json::Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum DeadLetterAction {
    Resend,
    Discard,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct DeadLetterPage {
    pub items: Vec<DeadLetter>,
    pub next: Option<String>,
    #[ts(type = "number")]
    pub waiting: u64,
    /// Os motivos mais comuns, do maior para o menor.
    pub reasons: Vec<ReasonCount>,
}

/// A fila de erros depois de uma decisão.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct DeadLetterDecided {
    #[serde(flatten)]
    pub page: DeadLetterPage,
    /// Os mais antigos da mesma linha que foram junto no reenvio, porque só eles têm o valor de uma coluna.
    #[ts(type = "number")]
    pub along: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct ReasonCount {
    pub reason: String,
    #[ts(type = "number")]
    pub count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct SchedulePreview {
    /// A expressão em português, como "Todo dia às 02:00".
    pub text: String,
    pub next: Vec<DateTime<Utc>>,
}

// ---------------------------------------------------------------- visão geral

/// A primeira tela, em uma leitura só.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct Overview {
    pub pipelines: PipelineCounts,
    pub sources: ConnectorCounts,
    pub destinations: ConnectorCounts,
    pub rates: Rates,
    #[ts(type = "number")]
    pub delivered_today: u64,
    #[ts(type = "number")]
    pub dead_letters: u64,
    pub workers_online: u32,
    /// O que pede uma ação, do mais grave para o menos.
    pub attention: Vec<Attention>,
    pub recent: Vec<Event>,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, TS)]
pub struct PipelineCounts {
    pub total: u32,
    pub running: u32,
    pub idle: u32,
    pub stopped: u32,
    pub failed: u32,
    pub starting: u32,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, TS)]
pub struct ConnectorCounts {
    pub total: u32,
    pub failing: u32,
    pub unused: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct Attention {
    pub level: Level,
    pub title: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub fix: Option<String>,
    /// Aonde ir para resolver, como `/pipelines/{id}/errors`.
    pub link: String,
}

/// O que chega por `GET /stream` (SSE), no evento `status`. A tela atualiza a lista sem perguntar de novo.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct LiveStatus {
    pub id: String,
    #[ts(type = "number")]
    pub revision: i64,
    pub want: Want,
    pub phase: Phase,
    pub message: String,
    pub rates: Rates,
    pub lag: Lag,
    #[ts(type = "number")]
    pub delivered: u64,
    #[ts(type = "number")]
    pub dead_letters: u64,
}
