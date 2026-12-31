// Gerado por crates/core/tests/typescript.rs. Não mude à mão.

export type ErrorKind = "invalid" | "not_found" | "denied" | "unavailable" | "fenced" | "data" | "position_lost" | "internal";

export type Op = "insert" | "update" | "delete";

export type Totals = { read: number, delivered: number, filtered: number, duplicated: number, rejected: number, 
/**
 * Registros da fila de erros que a pessoa reenviou e o destino aceitou. Eles já contam em `rejected`.
 */
resent: number, read_bytes: number, written_bytes: number, };

export type Role = "source" | "destination";

export type AccessRole = "viewer" | "editor" | "admin";

export type Connector = { id: string, name: string, description: string, 
/**
 * O tipo, como `postgres`. É o `kind` de um `DriverSpec`.
 */
kind: string, role: Role, 
/**
 * Os campos sem segredo.
 */
config: { [key in string]: string }, 
/**
 * Os nomes dos campos secretos que têm valor guardado. O valor nunca sai do servidor.
 */
secrets: Array<string>, status: ConnectorStatus, 
/**
 * Os pipelines que usam este conector.
 */
pipelines: Array<Reference>, created_at: string, updated_at: string, created_by: string, };

export type Reference = { id: string, name: string, };

export type ConnectorState = "untested" | "ok" | "warning" | "failed";

export type ConnectorStatus = { state: ConnectorState, message: string, checked_at: string | null, checks: Array<Check>, };

export type CheckState = "ok" | "warning" | "failed" | "skipped";

export type Check = { 
/**
 * O que foi conferido, como "Endereço responde".
 */
name: string, state: CheckState, message: string, 
/**
 * Como resolver. Pode ter um comando SQL, em uma linha separada.
 */
fix?: string, };

export type ObjectInfo = { name: string, columns: Array<ColumnInfo>, 
/**
 * As colunas da chave, na ordem. Vazio quando não há chave.
 */
keys: Array<string>, 
/**
 * Estimativa. Vazio quando a origem não informa de graça.
 */
rows: number | null, bytes: number | null, 
/**
 * Uma ressalva sobre este objeto, como a falta de chave.
 */
note?: string, };

export type ColumnInfo = { name: string, 
/**
 * O tipo para gente ler, como `inteiro`, `texto` ou `decimal(10,2)`.
 */
label: string, 
/**
 * O tipo na origem, como `varchar(20)`.
 */
native: string, nullable: boolean, };

export type SyncMode = "continuous" | "batch";

export type SyncSpec = { mode: SyncMode, 
/**
 * Expressão cron de cinco campos. Só vale em `batch`. Vazio: a carga só roda quando alguém pede.
 */
schedule: string | null, 
/**
 * Fuso do agendamento, como `America/Sao_Paulo`. Vazio é UTC.
 */
timezone: string | null, 
/**
 * A primeira carga também espera o horário.
 */
wait_first: boolean, 
/**
 * Depois de uma carga completa, apaga do destino as linhas que ela não trouxe.
 */
mirror_deletes: boolean, };

export type StreamSpec = { 
/**
 * Nome na origem.
 */
source: string, 
/**
 * Nome no destino.
 */
target: string, 
/**
 * Colunas da chave depois das etapas. Vazio: o destino só acrescenta linhas, e uma nova tentativa pode repetir.
 */
keys: Array<string>, };

export type OnError = "reject" | "stop";

export type Step = { 
/**
 * Identifica a etapa dentro do pipeline, para a prévia e para os erros.
 */
id: string, 
/**
 * O tipo, como `mask`. É o `kind` de um `StepSpec`.
 */
kind: string, 
/**
 * Os objetos em que ela vale, pelo nome na origem. Vazio: todos.
 */
streams: Array<string>, on_error: OnError, enabled: boolean, config: Record<string, unknown>, };

export type Limits = { 
/**
 * Bytes por segundo lidos da origem. Zero: sem limite.
 */
read_bytes_per_second: number, write_bytes_per_second: number, 
/**
 * Registros à espera na fila de erros antes de o pipeline parar.
 */
max_dead_letters: number, };

export type PipelineSpec = { name: string, description: string, source_id: string, destination_id: string, streams: Array<StreamSpec>, steps: Array<Step>, sync: SyncSpec, source_options: { [key in string]: string }, destination_options: { [key in string]: string }, limits: Limits, 
/**
 * De quanto em quanto tempo comparar origem e destino. Zero: só quando alguém pede.
 */
verify_every_hours: number, };

export type Want = "running" | "stopped";

export type Phase = "stopped" | "queued" | "starting" | "copying" | "running" | "idle" | "retrying" | "failed" | "stopping";

export type PartState = "stopped" | "starting" | "running" | "idle" | "failed";

export type Part = { state: PartState, message: string, };

export type Parts = { source: Part, transform: Part, destination: Part, };

export type Rates = { 
/**
 * Registros por segundo.
 */
read: number, delivered: number, read_bytes: number, written_bytes: number, };

export type Lag = { 
/**
 * Registros na origem que ainda não chegaram ao destino, quando ela informa.
 */
rows: number | null, bytes: number | null, 
/**
 * Idade da mudança mais antiga que ainda não chegou.
 */
seconds: number | null, };

export type LoadTrigger = "start" | "schedule" | "person";

export type Load = { 
/**
 * Número da carga, que só cresce.
 */
number: number, trigger: LoadTrigger, started_at: string | null, ended_at: string | null, state: LoadState, read: number, delivered: number, rejected: number, 
/**
 * Linhas que a limpeza do destino apagou. Vazio quando ela não rodou.
 */
removed: number | null, 
/**
 * Por que a carga falhou ou por que a limpeza não rodou.
 */
message: string, 
/**
 * A limpeza não rodou, e a confirmação de uma pessoa resolve. Falso quando confirmar não mudaria nada.
 */
can_confirm: boolean, };

export type LoadState = "running" | "done" | "failed" | "cancelled";

export type StreamStatus = { name: string, target: string, 
/**
 * A cópia deste objeto terminou.
 */
copied: boolean, read: number, delivered: number, rejected: number, 
/**
 * Estimativa do total a copiar.
 */
expected: number | null, };

export type PipelineStatus = { phase: Phase, 
/**
 * O que está acontecendo ou o que falhou, em uma frase.
 */
message: string, error: ErrorKind | null, fix: string | null, since: string | null, updated_at: string | null, 
/**
 * Primeira entrega.
 */
first_delivery_at: string | null, last_delivery_at: string | null, 
/**
 * Quando o supervisor tenta de novo.
 */
retry_at: string | null, attempts: number, 
/**
 * O worker que executa o pipeline.
 */
worker: string | null, parts: Parts, totals: Totals, rates: Rates, lag: Lag, load: Load | null, streams: Array<StreamStatus>, 
/**
 * Registros na fila de erros à espera de uma decisão.
 */
dead_letters: number, next_run: string | null, last_verification: VerificationSummary | null, };

export type Pipeline = { id: string, 
/**
 * Nome curto e único. Batiza o slot do Postgres e a transação do Kafka, e não muda.
 */
slug: string, spec: PipelineSpec, want: Want, 
/**
 * Alguém mandou apagar, e a origem ainda não está limpa.
 */
deleting: boolean, 
/**
 * Sobe a cada mudança da especificação.
 */
revision: number, source: ConnectorBrief, destination: ConnectorBrief, status: PipelineStatus, created_at: string, updated_at: string, created_by: string, };

export type ConnectorBrief = { id: string, name: string, kind: string, };

export type Sample = { at: string, 
/**
 * Registros por segundo na janela que termina em `at`.
 */
read: number, delivered: number, rejected: number, read_bytes: number, written_bytes: number, lag_seconds: number | null, };

export type DeadLetterState = "waiting" | "resending" | "resent" | "superseded" | "discarded";

export type RejectedBy = "source" | "transform" | "destination";

export type DeadLetter = { id: string, stream: string, op: Op, 
/**
 * O registro como saiu da origem. Vazio para quem não pode ver o conteúdo.
 */
record: Record<string, unknown> | null, reason: string, rejected_by: RejectedBy, 
/**
 * A etapa que recusou, quando foi uma etapa.
 */
step_id: string | null, state: DeadLetterState, origin: string, at: string, decided_at: string | null, decided_by: string | null, };

export type RecordPair = { stream: string, op: Op, before: Record<string, unknown>, 
/**
 * Vazio quando o registro não seguiu.
 */
after: Record<string, unknown> | null, outcome: Outcome, 
/**
 * Por que não seguiu.
 */
reason: string, at: string, };

export type Outcome = "delivered" | "filtered" | "duplicated" | "rejected";

export type VerificationState = "running" | "match" | "mismatch" | "failed";

export type VerificationSummary = { id: string, state: VerificationState, missing: number, extra: number, at: string, };

export type Verification = { id: string, state: VerificationState, started_at: string, ended_at: string | null, started_by: string, streams: Array<StreamVerification>, message: string, };

export type StreamVerification = { stream: string, target: string, source_rows: number, destination_rows: number, missing: number, extra: number, 
/**
 * Até 20 chaves que faltam no destino. Vazio para quem não pode ver o conteúdo.
 */
missing_keys: Array<string>, extra_keys: Array<string>, 
/**
 * Por que este objeto não foi comparado, como a falta de chave.
 */
skipped: string | null, 
/**
 * Uma ressalva sobre o resultado, como as linhas que uma etapa tira de propósito. Elas não contam em `missing`.
 */
note?: string, };

export type Level = "info" | "success" | "warning" | "error";

export type Event = { id: number, at: string, level: Level, 
/**
 * Uma frase completa, como "Ana iniciou o pipeline.".
 */
message: string, pipeline: Reference | null, connector: Reference | null, 
/**
 * Quem pediu. Vazio quando foi o próprio Pipedeck.
 */
actor: string | null, };

export type LogLine = { at: string, level: Level, message: string, };

export type WorkerState = "online" | "draining" | "lost";

export type Worker = { id: string, name: string, version: string, state: WorkerState, started_at: string, heartbeat_at: string, cpu_percent: number, memory_bytes: number, cores: number, capacity: number, pipelines: Array<Reference>, };

export type FieldKind = "text" | "number" | "password" | "multiline" | "select" | "toggle";

export type Choice = { value: string, label: string, help?: string, };

export type Field = { name: string, label: string, kind: FieldKind, required: boolean, 
/**
 * O valor é cifrado e nunca volta para a tela.
 */
secret: boolean, default: string, choices: Array<Choice>, help: string, placeholder: string, 
/**
 * O campo só aparece quando outro campo tem um destes valores.
 */
when?: When, 
/**
 * Vai para a parte "Avançado" do formulário, fechada por padrão.
 */
advanced: boolean, 
/**
 * O lado em que o campo vale. Vazio: os dois.
 */
role?: Role, };

export type When = { field: string, values: Array<string>, };

export type Category = "database" | "streaming" | "files" | "warehouse";

export type DriverSpec = { kind: string, label: string, category: Category, roles: Array<Role>, 
/**
 * Uma frase sobre o que ele lê e uma sobre o que ele grava.
 */
reads: string, writes: string, 
/**
 * O que a leitura e a gravação garantem, sem exagero.
 */
source_guarantee: string, destination_guarantee: string, 
/**
 * Como chamar o que atravessa: `tabela`, `coleção`, `tópico`, `pasta`.
 */
object_name: string, object_name_plural: string, fields: Array<Field>, 
/**
 * Opções que cada pipeline escolhe.
 */
source_options: Array<Field>, destination_options: Array<Field>, capabilities: Capabilities, 
/**
 * O que preparar no sistema antes de conectar, em Markdown curto.
 */
source_setup: string, destination_setup: string, };

export type Capabilities = { 
/**
 * Segue cada mudança pelo log do sistema.
 */
cdc: boolean, 
/**
 * Aceita o modo contínuo, por log ou por consulta repetida.
 */
continuous: boolean, batch: boolean, 
/**
 * A leitura traz exclusões.
 */
reads_deletes: boolean, writes_deletes: boolean, 
/**
 * Grava dados e posição na mesma transação.
 */
transactional: boolean, 
/**
 * Sabe apagar o que uma carga não trouxe.
 */
mirror_deletes: boolean, 
/**
 * Sabe listar chaves para a verificação.
 */
verify: boolean, };

export type ParamKind = "columns" | "pairs" | "rules" | "expression" | "sql" | "text" | "number" | "select" | "toggle" | "duration";

export type Param = { name: string, label: string, kind: ParamKind, required: boolean, default: unknown, choices: Array<Choice>, help: string, placeholder: string, 
/**
 * O parâmetro só vale quando outro tem um destes valores. A tela o esconde e não o envia nos outros casos.
 */
when?: When, };

export type StepGroup = "clean" | "shape" | "protect" | "check";

export type StepSpec = { kind: string, label: string, summary: string, group: StepGroup, params: Array<Param>, 
/**
 * Um antes e depois curto, para o catálogo.
 */
example_before: string, example_after: string, note: string, };

export type Template = { id: string, name: string, summary: string, 
/**
 * Partes de nomes de coluna que a receita procura. `"$columns"` na configuração vira as colunas achadas.
 */
hints: Array<string>, steps: Array<TemplateStep>, };

export type TemplateStep = { kind: string, config: Record<string, unknown>, };

export type FunctionSpec = { name: string, signature: string, summary: string, example: string, };

export type Catalog = { drivers: Array<DriverSpec>, steps: Array<StepSpec>, templates: Array<Template>, functions: Array<FunctionSpec>, };

export type Leftover = { 
/**
 * O que é, como "Slot de replicação".
 */
what: string, 
/**
 * O nome na origem, como `pipedeck_pedidos_a1b2c3`.
 */
name: string, 
/**
 * O comando que apaga, para a pessoa rodar na origem.
 */
command: string, };

export type SourceLeftovers = { connector: Reference, items: Array<Leftover>, };

export type ForcedDelete = { 
/**
 * Vazio: nada ficou.
 */
leftovers: Array<SourceLeftovers>, };

export type ErrorBody = { message: string, fix?: string, 
/**
 * Erros por campo do formulário, pelo nome do campo.
 */
fields?: { [key in string]: string }, 
/**
 * Procure este número no log do servidor.
 */
request_id?: string, };

export type Page<T> = { items: Array<T>, 
/**
 * Envie de volta em `?cursor=` para ler a próxima. Vazio: acabou.
 */
next: string | null, };

export type SetupState = { 
/**
 * Ninguém criou a primeira conta ainda.
 */
needed: boolean, 
/**
 * O servidor pede o código que ele escreveu no log.
 */
code_required: boolean, 
/**
 * Qualquer pessoa pode pedir uma conta.
 */
signup_open: boolean, version: string, };

export type SetupRequest = { name: string, login: string, password: string, code: string | null, };

export type LoginRequest = { login: string, password: string, };

export type SignupRequest = { name: string, login: string, password: string, 
/**
 * Por que a pessoa precisa de acesso. O admin lê isto antes de aprovar.
 */
note: string, };

export type Me = { id: string, login: string, name: string, role: AccessRole, };

export type UpdateMe = { name: string | null, current_password: string | null, new_password: string | null, };

export type UserState = "active" | "pending" | "blocked";

export type User = { id: string, login: string, name: string, role: AccessRole, state: UserState, note: string, created_at: string, last_seen_at: string | null, 
/**
 * Quantos tokens que ainda valem esta pessoa criou.
 */
tokens: number, };

export type CreateUser = { name: string, login: string, password: string, role: AccessRole, };

export type UpdateUser = { name: string | null, role: AccessRole | null, state: UserState | null, password: string | null, 
/**
 * Só conta ao bloquear ou ao baixar o perfil. Sem ele, os tokens que a pessoa criou caem junto.
 */
revoke_tokens: boolean | null, };

export type UpdateSettings = { signup_open: boolean | null, session_hours: number | null, retention_days: number | null, audit_days: number | null, editors_see_records: boolean | null, };

export type Token = { id: string, name: string, role: AccessRole, 
/**
 * O começo do token, para reconhecer qual é.
 */
prefix: string, created_by: string, created_at: string, expires_at: string | null, last_used_at: string | null, };

export type CreateToken = { name: string, role: AccessRole, 
/**
 * Vazio: não vence.
 */
expires_in_days: number | null, };

export type CreatedToken = { token: Token, 
/**
 * Aparece só nesta resposta.
 */
secret: string, };

export type AuditEntry = { id: number, at: string, actor: string, 
/**
 * Quando a ação veio de um token, o nome dele.
 */
token: string | null, 
/**
 * Como `pipeline.start` ou `user.update`.
 */
action: string, 
/**
 * A frase para a tela, como "Ana iniciou o pipeline Pedidos.".
 */
message: string, target: Reference | null, changes: Array<Change>, address: string, };

export type Change = { field: string, before: string, after: string, };

export type Settings = { signup_open: boolean, session_hours: number, 
/**
 * Dias de histórico de vazão, atividade e log.
 */
retention_days: number, 
/**
 * Dias de auditoria.
 */
audit_days: number, 
/**
 * Editores veem o conteúdo dos registros.
 */
editors_see_records: boolean, };

export type SaveConnector = { name: string, description: string, kind: string, role: Role, config: { [key in string]: string }, 
/**
 * Só os segredos que mudaram. Quem não vem aqui fica como está, a menos que o endereço mude.
 */
secrets: { [key in string]: string }, 
/**
 * A pessoa afirma que o endereço novo leva aos mesmos objetos. Sem isto, trocar de lugar copia tudo de novo.
 */
same_place?: boolean, };

export type ConnectorImpact = { 
/**
 * Copiam tudo de novo assim que a mudança vale. Um pipeline parado copia quando alguém o iniciar.
 */
reloads: Array<Reference>, 
/**
 * Estão entre duas cargas em batch. A próxima já é inteira, e até ela o lugar novo não tem os dados.
 */
next_load: Array<Reference>, };

export type SavedConnector = { id: string, name: string, description: string, 
/**
 * O tipo, como `postgres`. É o `kind` de um `DriverSpec`.
 */
kind: string, role: Role, 
/**
 * Os campos sem segredo.
 */
config: { [key in string]: string }, 
/**
 * Os nomes dos campos secretos que têm valor guardado. O valor nunca sai do servidor.
 */
secrets: Array<string>, status: ConnectorStatus, 
/**
 * Os pipelines que usam este conector.
 */
pipelines: Array<Reference>, created_at: string, updated_at: string, created_by: string, 
/**
 * Copiam tudo de novo assim que a mudança vale. Um pipeline parado copia quando alguém o iniciar.
 */
reloads: Array<Reference>, 
/**
 * Estão entre duas cargas em batch. A próxima já é inteira, e até ela o lugar novo não tem os dados.
 */
next_load: Array<Reference>, };

export type TestConnector = { id: string | null, kind: string, role: Role, config: { [key in string]: string }, secrets: { [key in string]: string }, };

export type TestResult = { ok: boolean, checks: Array<Check>, took_ms: number, };

export type Objects = { items: Array<ObjectInfo>, 
/**
 * A lista passou do limite e tem só o começo.
 */
truncated: boolean, };

export type CreatePipeline = { spec: PipelineSpec, 
/**
 * Já começa a rodar.
 */
start: boolean, };

export type UpdatePipeline = { spec: PipelineSpec, 
/**
 * A revisão que a pessoa abriu. Se outra pessoa salvou no meio, a API responde 409.
 */
revision: number, };

export type ValidationReport = { 
/**
 * Nenhum item `failed`.
 */
ok: boolean, checks: Array<Check>, };

export type PipelineAction = "start" | "stop" | "run" | "reload" | "verify";

export type PreviewRequest = { source_id: string, stream: string, source_options: { [key in string]: string }, steps: Array<Step>, 
/**
 * Até 100.
 */
limit: number | null, };

export type Preview = { records: Array<RecordPair>, columns_before: Array<ColumnInfo>, columns_after: Array<ColumnInfo>, 
/**
 * Quantos registros da amostra cada etapa mudou, tirou ou recusou.
 */
steps: Array<StepReport>, took_micros: number, };

export type StepReport = { step_id: string, entered: number, changed: number, filtered: number, duplicated: number, rejected: number, 
/**
 * A configuração da etapa não é válida, e a prévia parou nela.
 */
error: string | null, };

export type DeadLetterDecision = { action: DeadLetterAction, 
/**
 * Vazio com `all: true` vale para todos os que esperam.
 */
ids: Array<string>, all: boolean, 
/**
 * Com `all: true`, o id mais novo que a pessoa viu. O que chegou depois espera outra decisão.
 */
until: string | null, 
/**
 * Conserto de um registro só: coluna e valor novo. As colunas da chave não mudam.
 */
changes: Record<string, unknown>, };

export type DeadLetterAction = "resend" | "discard";

export type DeadLetterPage = { items: Array<DeadLetter>, next: string | null, waiting: number, 
/**
 * Os motivos mais comuns, do maior para o menor.
 */
reasons: Array<ReasonCount>, };

export type DeadLetterDecided = { 
/**
 * Os mais antigos da mesma linha que foram junto no reenvio, porque só eles têm o valor de uma coluna.
 */
along: number, items: Array<DeadLetter>, next: string | null, waiting: number, 
/**
 * Os motivos mais comuns, do maior para o menor.
 */
reasons: Array<ReasonCount>, };

export type ReasonCount = { reason: string, count: number, };

export type SchedulePreview = { 
/**
 * A expressão em português, como "Todo dia às 02:00".
 */
text: string, next: Array<string>, };

export type Overview = { pipelines: PipelineCounts, sources: ConnectorCounts, destinations: ConnectorCounts, rates: Rates, delivered_today: number, dead_letters: number, workers_online: number, 
/**
 * O que pede uma ação, do mais grave para o menos.
 */
attention: Array<Attention>, recent: Array<Event>, };

export type PipelineCounts = { total: number, running: number, idle: number, stopped: number, failed: number, starting: number, };

export type ConnectorCounts = { total: number, failing: number, unused: number, };

export type Attention = { level: Level, title: string, message: string, fix?: string, 
/**
 * Aonde ir para resolver, como `/pipelines/{id}/errors`.
 */
link: string, };

export type LiveStatus = { id: string, revision: number, want: Want, phase: Phase, message: string, rates: Rates, lag: Lag, delivered: number, dead_letters: number, };

