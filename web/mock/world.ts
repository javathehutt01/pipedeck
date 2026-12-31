// Os dados do servidor falso. Cada navegador ganha um mundo só dele, então um teste não mexe no outro.
import type {
  AuditEntry, Connector, DeadLetter, Event, Level, Load, LogLine, Me, ObjectInfo, Part, Phase, Pipeline, PipelineSpec, PipelineStatus, Sample, Settings, StreamSpec, Token, User, Verification, Worker,
} from "../src/lib/api-types.ts";

export const scenarios = ["normal", "vazio", "falha", "primeira-conta", "entrar", "editor", "leitor", "calmo", "sem-canal", "limpeza", "apagando"] as const;
export type Scenario = (typeof scenarios)[number];

type Row = Record<string, unknown>;
export interface Account extends User {
  password: string;
}

export interface World {
  scenario: Scenario;
  me: Me | null;
  setupNeeded: boolean;
  accounts: Account[];
  connectors: Connector[];
  pipelines: Pipeline[];
  events: Event[];
  letters: Record<string, DeadLetter[]>;
  loads: Record<string, Load[]>;
  verifications: Record<string, Verification[]>;
  logs: Record<string, LogLine[]>;
  audit: AuditEntry[];
  tokens: Token[];
  settings: Settings;
  workers: Worker[];
  counter: number;
}

const minute = 60_000;
const hour = 60 * minute;
export const at = (msAgo: number) => new Date(Date.now() - msAgo).toISOString();

const names = ["Ana Lima", "Bruno Costa", "Carla Nogueira", "Diego Farias", "Elisa Prado", "Fábio Reis", "Gabriela Mota", "Heitor Dias"];
const cities = ["São Paulo", "Recife", "Curitiba", "Belém", "Porto Alegre"];
const slug = (s: string) => s.normalize("NFD").replace(/\p{M}/gu, "").toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "");

interface Table extends ObjectInfo {
  row: (i: number) => Row;
}
const col = (name: string, label: string, native: string, nullable = false) => ({ name, label, native, nullable });

const orders: Table = {
  name: "public.pedidos", keys: ["id"], rows: 4_812_330, bytes: 1_932_735_283,
  columns: [col("id", "inteiro", "bigint"), col("cliente_id", "inteiro", "bigint"), col("cpf", "texto", "varchar(14)", true), col("status", "texto", "varchar(20)"), col("valor", "decimal(12,2)", "numeric(12,2)"), col("quantidade", "inteiro", "integer"), col("cidade", "texto", "text", true), col("criado_em", "data e hora", "timestamptz")],
  row: (i) => ({ id: 4_812_330 - i, cliente_id: 90_210 + i * 7, cpf: `${String(123 + i * 31).padStart(3, "0")}.${String(456 + i * 11).slice(0, 3)}.789-0${i % 10}`, status: ["pago", "aberto", "enviado", "cancelado"][i % 4], valor: Number((59.9 + i * 37.35).toFixed(2)), quantidade: (i % 4) + 1, cidade: i % 3 === 0 ? ` ${cities[i % 5]} ` : cities[i % 5], criado_em: at(i * 4 * minute) }),
};
const customers: Table = {
  name: "crm.clientes", keys: ["id"], rows: 1_204_551, bytes: 412_316_860,
  columns: [col("id", "inteiro", "bigint"), col("nome", "texto", "varchar(120)"), col("email", "texto", "varchar(160)", true), col("telefone", "texto", "varchar(20)", true), col("cidade", "texto", "varchar(80)", true), col("ativo", "sim ou não", "tinyint(1)")],
  row: (i) => ({ id: 1_204_551 - i, nome: names[i % 8], email: `${slug(names[i % 8]!).replace("-", ".")}@exemplo.com.br`, telefone: `(11) 9${8000 + i * 13}-${1000 + i * 77}`, cidade: cities[i % 5], ativo: i % 5 !== 0 }),
};
const plainTable = (name: string, rows: number, keys = ["id"], note?: string): Table => ({
  name, keys, rows, bytes: rows * 210, ...(note ? { note } : {}),
  columns: [col("id", "inteiro", "bigint"), col("descricao", "texto", "text", true), col("atualizado_em", "data e hora", "timestamptz")],
  row: (i) => ({ id: rows - i, descricao: `Item ${i + 1}`, atualizado_em: at(i * hour) }),
});
const topic = (name: string, rows: number | null): Table => ({
  name, keys: [], rows, bytes: null, note: "Um tópico não tem chave declarada.",
  columns: [col("evento_id", "texto", "json"), col("tipo", "texto", "json"), col("pagina", "texto", "json", true), col("em", "texto", "json")],
  row: (i) => ({ evento_id: `ev-${880_120 + i}`, tipo: ["visita", "clique", "compra"][i % 3], pagina: ["/", "/ofertas", "/carrinho"][i % 3], em: at(i * 900) }),
});

export const tables: Record<string, Table[]> = {
  "con-loja": [
    orders,
    { ...plainTable("public.itens_do_pedido", 14_220_984, ["pedido_id", "linha"]), columns: [col("pedido_id", "inteiro", "bigint"), col("linha", "inteiro", "smallint"), col("produto_id", "inteiro", "bigint"), col("preco", "decimal(12,2)", "numeric(12,2)")], row: (i) => ({ pedido_id: 4_812_330 - i, linha: 1, produto_id: 300 + i, preco: 19.9 + i }) },
    plainTable("public.produtos", 38_412), plainTable("public.estoque", 38_412, ["produto_id"]), plainTable("public.pagamentos", 4_790_118), plainTable("public.cupons", 912), plainTable("public.enderecos", 1_880_204), plainTable("public.avaliacoes", 602_118),
    plainTable("public.log_de_acesso", 88_102_440, [], "A tabela não tem chave primária."), plainTable("public.categorias", 84),
  ],
  "con-crm": [customers, plainTable("crm.contatos", 3_402_118), plainTable("crm.oportunidades", 88_120)],
  "con-site": [topic("site.eventos", null), topic("site.buscas", null)],
  "con-dw": [plainTable("vendas.pedidos", 4_812_201), plainTable("vendas.itens_do_pedido", 14_220_120)],
  "con-rel": [plainTable("public.clientes", 482_010), plainTable("public.estoque", 38_409, ["produto_id"])],
  "con-hist": [],
};
/** Um conector criado na tela oferece estas tabelas, para o assistente funcionar até o fim. */
export const tablesOf = (id: string): Table[] => tables[id] ?? [orders, plainTable("public.produtos", 38_412), plainTable("public.log_de_acesso", 88_102_440, [], "A tabela não tem chave primária.")];

const ok = (name: string, message: string) => ({ name, state: "ok" as const, message });
function connector(id: string, name: string, kind: string, role: Connector["role"], config: Record<string, string>, secrets: string[], more: Partial<Connector> = {}): Connector {
  return {
    id, name, kind, role, config, secrets, description: "", pipelines: [], created_at: at(41 * 24 * hour), updated_at: at(9 * 24 * hour), created_by: "Ana Lima",
    status: { state: "ok", message: "", checked_at: at(12 * minute), checks: [ok("Endereço responde", "Em 4 ms."), ok("Usuário e senha", "Aceitos."), ok("Permissão", "O usuário vê o que precisa.")] },
    ...more,
  };
}

const zero = { read: 0, delivered: 0, read_bytes: 0, written_bytes: 0 };
const part = (state: Part["state"], message = ""): Part => ({ state, message });

export function emptyStatus(streams: StreamSpec[], phase: Phase = "stopped"): PipelineStatus {
  const state = phase === "stopped" ? "stopped" : "starting";
  return {
    phase, message: "", error: null, fix: null, since: at(0), updated_at: at(0), first_delivery_at: null, last_delivery_at: null, retry_at: null, attempts: 0, worker: phase === "stopped" ? null : "worker-1",
    parts: { source: part(state), transform: part(state), destination: part(state) },
    totals: { read: 0, delivered: 0, filtered: 0, duplicated: 0, rejected: 0, resent: 0, read_bytes: 0, written_bytes: 0 },
    rates: zero, lag: { rows: null, bytes: null, seconds: null }, load: null,
    streams: streams.map((s) => ({ name: s.source, target: s.target, copied: false, read: 0, delivered: 0, rejected: 0, expected: null })),
    dead_letters: 0, next_run: null, last_verification: null,
  };
}

function pipeline(world: World, id: string, spec: Partial<PipelineSpec> & Pick<PipelineSpec, "name" | "source_id" | "destination_id" | "streams">, status: Partial<PipelineStatus>, want: Pipeline["want"] = "running"): Pipeline {
  const full: PipelineSpec = {
    description: "", steps: [], sync: { mode: "continuous", schedule: null, timezone: null, wait_first: false, mirror_deletes: false }, source_options: {}, destination_options: {},
    limits: { read_bytes_per_second: 0, write_bytes_per_second: 0, max_dead_letters: 10_000 }, verify_every_hours: 24, ...spec,
  };
  const brief = (cid: string) => {
    const c = world.connectors.find((x) => x.id === cid)!;
    c.pipelines.push({ id, name: full.name });
    return { id: c.id, name: c.name, kind: c.kind };
  };
  return { id, slug: slug(full.name).slice(0, 40), spec: full, want, deleting: false, revision: 3, source: brief(full.source_id), destination: brief(full.destination_id), status: { ...emptyStatus(full.streams), ...status }, created_at: at(38 * 24 * hour), updated_at: at(3 * 24 * hour), created_by: "Ana Lima" };
}

function accounts(): Account[] {
  const person = (id: string, name: string, login: string, role: User["role"], more: Partial<Account> = {}): Account => ({ id, name, login, role, state: "active", note: "", password: "uma senha comprida", tokens: 0, created_at: at(60 * 24 * hour), last_seen_at: at(2 * hour), ...more });
  return [
    person("u-ana", "Ana Lima", "ana", "admin", { last_seen_at: at(20_000) }),
    person("u-bruno", "Bruno Costa", "bruno", "editor"),
    person("u-carla", "Carla Nogueira", "carla", "viewer", { last_seen_at: at(3 * 24 * hour) }),
    person("u-diego", "Diego Farias", "diego", "editor", { state: "blocked", last_seen_at: at(40 * 24 * hour) }),
    person("u-elisa", "Elisa Prado", "elisa", "viewer", { state: "pending", note: "Sou do time de finanças e preciso acompanhar a carga de pagamentos.", created_at: at(3 * hour), last_seen_at: null }),
  ];
}

const step = (id: string, kind: string, config: Row, streams: string[] = []): PipelineSpec["steps"][number] => ({ id, kind, config, streams, on_error: "reject", enabled: true });
const same = (source: string, target: string, keys: string[]): StreamSpec => ({ source, target, keys });

export function createWorld(scenario: Scenario): World {
  const list = accounts();
  const signed = scenario === "primeira-conta" || scenario === "entrar" ? null : list.find((a) => a.role === (scenario === "editor" ? "editor" : scenario === "leitor" ? "viewer" : "admin"))!;
  const world: World = {
    scenario, setupNeeded: scenario === "primeira-conta", accounts: scenario === "primeira-conta" ? [] : scenario === "vazio" ? [list[0]!] : list,
    me: signed && { id: signed.id, login: signed.login, name: signed.name, role: signed.role },
    connectors: [], pipelines: [], events: [], letters: {}, loads: {}, verifications: {}, logs: {}, audit: [], tokens: [], workers: [],
    settings: { signup_open: true, session_hours: 12, retention_days: 30, audit_days: 400, editors_see_records: true }, counter: 1000,
  };
  const worker = (id: string, more: Partial<Worker>): Worker => ({ id, name: id, version: "2.0.0", state: "online", started_at: at(6 * 24 * hour), heartbeat_at: at(1_000), cpu_percent: 34, memory_bytes: 238_026_752, cores: 4, capacity: 8, pipelines: [], ...more });
  world.workers = [worker("worker-1", {})];
  if (scenario === "vazio" || scenario === "primeira-conta") return world;

  world.connectors = [
    connector("con-loja", "Loja, produção", "postgres", "source", { host: "db-loja.interno", port: "5432", database: "loja", user: "pipedeck", sslmode: "verify-full" }, ["password"], { description: "Réplica de leitura do banco da loja" }),
    connector("con-crm", "CRM", "mysql", "source", { host: "crm-mysql.interno", port: "3306", database: "crm", user: "pipedeck", tls: "required" }, ["password"]),
    connector("con-site", "Eventos do site", "kafka", "source", { brokers: "kafka-1.interno:9092,kafka-2.interno:9092", security: "sasl_tls", user: "pipedeck" }, ["password"]),
    connector("con-dw", "Data warehouse", "bigquery", "destination", { project: "loja-analytics", dataset: "vendas" }, ["credentials"], scenario === "calmo" ? {} : {
      status: { state: "warning", message: "Funciona, mas falta uma permissão para criar tabelas.", checked_at: at(8 * minute), checks: [ok("Projeto e conjunto de dados", "Encontrados."), ok("Leitura", "Permitida."), { name: "Criar tabelas", state: "warning", message: "A conta de serviço não pode criar tabelas.", fix: "Dê o papel Editor de dados à conta de serviço.\ngcloud projects add-iam-policy-binding loja-analytics --member=serviceAccount:pipedeck@loja-analytics.iam.gserviceaccount.com --role=roles/bigquery.dataEditor" }] },
    }),
    connector("con-rel", "Banco de relatórios", "postgres", "destination", { host: "relatorios.interno", port: "5432", database: "relatorios", user: "pipedeck_w", sslmode: "require" }, ["password"]),
    connector("con-hist", "Arquivo histórico", "s3", "destination", { bucket: "loja-historico", region: "sa-east-1", prefix: "pedidos/" }, []),
  ];

  const calm = scenario === "calmo";
  const run = { source: part("running", "Lendo o log do banco"), transform: part("running"), destination: part("running", "Gravando em lotes") };
  const totals = (read: number, filtered = 0, duplicated = 0, rejected = 0, resent = 0) => ({ read, delivered: read - filtered - duplicated - rejected, filtered, duplicated, rejected, resent, read_bytes: read * 412, written_bytes: read * 268 });
  const waiting = calm ? 0 : 37;
  world.pipelines = [
    pipeline(world, "pip-pedidos", {
      name: "Pedidos para o warehouse", description: "Alimenta o painel de vendas. Quem usa é o time comercial.", source_id: "con-loja", destination_id: "con-dw",
      streams: [same("public.pedidos", "pedidos", ["id"]), same("public.itens_do_pedido", "itens_do_pedido", ["pedido_id", "linha"])],
      steps: [step("mascara", "mask", { columns: ["cpf"], method: "hmac" }, ["public.pedidos"]), step("limpa", "normalize", { columns: { cidade: "trim" } }, ["public.pedidos"]), step("total", "compute", { column: "total", expression: "valor * quantidade" }, ["public.pedidos"]), step("regra", "validate", { rules: [{ column: "valor", rule: "range", value: "0..1000000" }] }, ["public.pedidos"])],
    }, {
      phase: "running", message: "", since: at(6 * 24 * hour), updated_at: at(1_000), first_delivery_at: at(38 * 24 * hour), last_delivery_at: at(1_000), worker: "worker-1", parts: run,
      totals: totals(19_033_314, 0, 2_104, waiting + 212, 180), rates: { read: 1_284, delivered: 1_281, read_bytes: 529_008, written_bytes: 344_112 }, lag: { rows: 312, bytes: 128_544, seconds: 1.4 }, dead_letters: waiting,
      streams: [{ name: "public.pedidos", target: "pedidos", copied: true, read: 4_812_330, delivered: 4_812_081, rejected: waiting + 212, expected: 4_800_000 }, { name: "public.itens_do_pedido", target: "itens_do_pedido", copied: true, read: 14_220_984, delivered: 14_218_880, rejected: 0, expected: 14_200_000 }],
      last_verification: { id: "ver-1", state: "match", missing: 0, extra: 0, at: at(7 * hour) },
    }),
    pipeline(world, "pip-clientes", {
      name: "Clientes do CRM", source_id: "con-crm", destination_id: "con-rel", streams: [same("crm.clientes", "clientes", ["id"]), same("crm.contatos", "contatos", ["id"])],
      steps: [step("protege", "mask", { columns: ["email", "telefone"], method: "partial", keep_last: 4 })],
    }, {
      phase: "copying", message: "Copiando o que já existe. Já foram 482 mil de cerca de 1,2 milhão em crm.clientes.", since: at(9 * minute), updated_at: at(1_000), first_delivery_at: at(9 * minute), last_delivery_at: at(1_000), worker: "worker-1",
      parts: { source: part("running", "Copiando crm.clientes"), transform: part("running"), destination: part("running", "Gravando em lotes") }, totals: totals(482_010), rates: { read: 18_420, delivered: 18_420, read_bytes: 6_299_640, written_bytes: 4_936_560 },
      streams: [{ name: "crm.clientes", target: "clientes", copied: false, read: 482_010, delivered: 482_010, rejected: 0, expected: 1_204_551 }, { name: "crm.contatos", target: "contatos", copied: false, read: 0, delivered: 0, rejected: 0, expected: 3_402_118 }],
      load: { number: 1, trigger: "start", started_at: at(9 * minute), ended_at: null, state: "running", read: 482_010, delivered: 482_010, rejected: 0, removed: null, message: "", can_confirm: false },
    }),
    pipeline(world, "pip-estoque", {
      name: "Estoque de todo dia", source_id: "con-loja", destination_id: "con-rel", streams: [same("public.estoque", "estoque", ["produto_id"])],
      sync: { mode: "batch", schedule: "0 2 * * *", timezone: "America/Sao_Paulo", wait_first: false, mirror_deletes: true },
    }, {
      phase: "idle", message: "A carga 38 terminou bem.", since: at(5 * hour), updated_at: at(5 * hour), first_delivery_at: at(38 * 24 * hour), last_delivery_at: at(5 * hour), parts: { source: part("idle"), transform: part("idle"), destination: part("idle") },
      totals: totals(1_459_656), next_run: new Date(Date.now() + 9 * hour).toISOString(), streams: [{ name: "public.estoque", target: "estoque", copied: true, read: 38_412, delivered: 38_412, rejected: 0, expected: 38_412 }],
      last_verification: calm ? null : { id: "ver-2", state: "mismatch", missing: 3, extra: 0, at: at(2 * hour) },
    }),
    pipeline(world, "pip-eventos", { name: "Eventos do site", source_id: "con-site", destination_id: "con-dw", streams: [same("site.eventos", "eventos_do_site", [])], source_options: { format: "json" }, steps: [step("so-compra", "filter", { expression: "tipo <> 'visita'", emit_delete: false })] }, calm ? {
      phase: "running", updated_at: at(1_000), worker: "worker-1", parts: run, totals: totals(8_120_442, 5_413_628), rates: { read: 320, delivered: 104, read_bytes: 90_000, written_bytes: 31_000 }, lag: { rows: 40, bytes: null, seconds: 0.6 },
    } : {
      phase: "failed", message: "O BigQuery recusou a gravação. A conta de serviço não pode criar a tabela eventos_do_site.", error: "denied", fix: "Dê o papel Editor de dados à conta de serviço e tente de novo.\ngcloud projects add-iam-policy-binding loja-analytics --member=serviceAccount:pipedeck@loja-analytics.iam.gserviceaccount.com --role=roles/bigquery.dataEditor",
      since: at(26 * minute), updated_at: at(26 * minute), last_delivery_at: at(26 * minute), first_delivery_at: at(20 * 24 * hour), attempts: 1, parts: { source: part("stopped"), transform: part("stopped"), destination: part("failed", "Sem permissão para criar a tabela") }, totals: totals(8_120_442, 5_413_628),
      streams: [{ name: "site.eventos", target: "eventos_do_site", copied: true, read: 8_120_442, delivered: 2_706_814, rejected: 0, expected: null }],
    }),
    pipeline(world, "pip-pagamentos", { name: "Histórico de pagamentos", source_id: "con-loja", destination_id: "con-hist", streams: [same("public.pagamentos", "pagamentos", ["id"])], verify_every_hours: 0 }, { phase: "stopped", message: "Bruno Costa parou o pipeline.", since: at(2 * 24 * hour), totals: totals(4_790_118), last_delivery_at: at(2 * 24 * hour), streams: [{ name: "public.pagamentos", target: "pagamentos", copied: true, read: 4_790_118, delivered: 4_790_118, rejected: 0, expected: 4_790_000 }] }, "stopped"),
  ];

  const ref = (id: string) => ({ id, name: world.pipelines.find((p) => p.id === id)!.spec.name });
  const event = (msAgo: number, level: Level, message: string, id: string | null, actor: string | null = null): Event => ({ id: world.counter++, at: at(msAgo), level, message, pipeline: id ? ref(id) : null, connector: null, actor });
  world.events = [
    ...(calm ? [] : [event(26 * minute, "error", "O pipeline parou. O BigQuery recusou a gravação por falta de permissão.", "pip-eventos")]),
    event(9 * minute, "info", "Bruno Costa iniciou o pipeline.", "pip-clientes", "Bruno Costa"),
    event(8 * minute + 40_000, "info", "A carga 1 começou.", "pip-clientes"),
    ...(calm ? [] : [event(41 * minute, "warning", "12 registros foram para a fila de erros. O valor está fora do intervalo.", "pip-pedidos"), event(2 * hour, "warning", "A verificação achou 3 registros que faltam na saída.", "pip-estoque")]),
    event(5 * hour, "success", "A carga 38 terminou. 38.412 registros entregues.", "pip-estoque"),
    event(7 * hour, "success", "A verificação terminou. Os dois lados têm as mesmas chaves.", "pip-pedidos"),
    event(29 * hour, "success", "A carga 37 terminou. 38.401 registros entregues.", "pip-estoque"),
    event(2 * 24 * hour, "info", "Bruno Costa parou o pipeline.", "pip-pagamentos", "Bruno Costa"),
    ...Array.from({ length: 34 }, (_, i) => event((3 + i) * 24 * hour, "success", `A carga ${36 - i} terminou. 38.${String(400 - i * 7).padStart(3, "0")} registros entregues.`, "pip-estoque")),
  ].toSorted((a, b) => b.at.localeCompare(a.at)).map((e, i, all) => ({ ...e, id: all.length - i }));

  const reasons: [string, DeadLetter["rejected_by"], string | null, (r: Row, i: number) => Row][] = [
    ["A coluna valor está fora do intervalo de 0 a 1.000.000.", "transform", "regra", (r, i) => ({ ...r, valor: -(i + 1) * 10.5 })],
    ["O destino não aceita vazio na coluna status.", "destination", null, (r) => ({ ...r, status: null })],
    ["A data em criado_em não existe.", "source", null, (r) => ({ ...r, criado_em: "0000-00-00 00:00:00" })],
  ];
  const letter = (i: number, state: DeadLetter["state"]): DeadLetter => {
    const [reason, by, stepId, spoil] = reasons[i % 6 < 3 ? 0 : i % 6 < 5 ? 1 : 2]!;
    return { id: `dl-${state}-${i}`, stream: "public.pedidos", op: i % 4 === 3 ? "update" : "insert", record: spoil(orders.row(i * 3), i), reason, rejected_by: by, step_id: stepId, state, origin: `0/1A${(0x3f2c10 + i * 64).toString(16).toUpperCase()}`, at: at((41 + i * 3) * minute), decided_at: state === "waiting" ? null : at(20 * minute), decided_by: state === "waiting" || state === "superseded" ? null : "Bruno Costa" };
  };
  world.letters["pip-pedidos"] = [...Array.from({ length: waiting }, (_, i) => letter(i, "waiting")), ...Array.from({ length: 8 }, (_, i) => letter(i + 40, "resent")), ...Array.from({ length: 2 }, (_, i) => letter(i + 50, "discarded")), letter(55, "superseded")];

  const load = (number: number, msAgo: number, state: Load["state"], more: Partial<Load> = {}): Load => ({ number, trigger: "schedule", started_at: at(msAgo), ended_at: at(msAgo - 74_000), state, read: 38_412, delivered: 38_412, rejected: 0, removed: 3, message: "", can_confirm: false, ...more });
  world.loads["pip-estoque"] = [load(38, 5 * hour, "done"), load(37, 29 * hour, "done", { read: 38_401, delivered: 38_401 }), load(36, 53 * hour, "failed", { read: 12_000, delivered: 12_000, removed: null, message: "O Banco de relatórios saiu do ar no meio da carga. A carga 37 cobriu a falta." }), load(35, 60 * hour, "done", { trigger: "person", rejected: 2, delivered: 38_396, read: 38_398, removed: null, message: "A carga teve recusados (2), e por isso nada foi apagado do destino." }), ...Array.from({ length: 9 }, (_, i) => load(34 - i, (77 + i * 24) * hour, "done"))];
  const stock = world.pipelines[2]!;
  if (scenario === "apagando") world.connectors.push(connector("con-antiga", "Loja antiga", "postgres", "source", { host: "db-antigo.interno", port: "5432", database: "loja", user: "pipedeck" }, ["password"]));
  if (scenario === "apagando") Object.assign(world.pipelines.find((p) => p.id === "pip-pagamentos")!, { deleting: true, status: { ...emptyStatus([], "stopping"), message: "A entrada não responde. O Pipedeck tenta de novo em 30 s." } });
  if (scenario === "limpeza") Object.assign(world.loads[stock.id]![0]!, { removed: null, can_confirm: true, message: "A limpeza apagaria 21.004 de 38.409 linhas de public.estoque. Nada foi apagado." });
  stock.status.load = world.loads[stock.id]![0]!;
  world.loads["pip-clientes"] = [world.pipelines[1]!.status.load!];
  world.loads["pip-pedidos"] = [load(1, 38 * 24 * hour, "done", { trigger: "start", read: 18_200_410, delivered: 18_200_410, removed: null })];
  if (scenario === "limpeza") {
    const orders = world.pipelines[0]!;
    orders.spec.sync.mirror_deletes = true;
    orders.status.load = load(2, 3 * hour, "done", { trigger: "person", read: 2_104_330, delivered: 2_104_330, removed: null, can_confirm: true, message: "A limpeza apagaria 2.707.751 de 4.812.081 linhas de public.pedidos. Nada foi apagado." });
    world.loads[orders.id]!.unshift(orders.status.load);
  }

  const verification = (id: string, msAgo: number, state: Verification["state"], streams: Verification["streams"], by = ""): Verification => ({ id, state, started_at: at(msAgo), ended_at: at(msAgo - 95_000), started_by: by, streams, message: "" });
  const equal = (stream: string, target: string, rows: number) => ({ stream, target, source_rows: rows, destination_rows: rows, missing: 0, extra: 0, missing_keys: [], extra_keys: [], skipped: null });
  world.verifications["pip-pedidos"] = [0, 1, 2].map((d) => verification(`ver-1${d}`, (7 + d * 24) * hour, "match", [equal("public.pedidos", "pedidos", 4_811_020 - d * 5_210), equal("public.itens_do_pedido", "itens_do_pedido", 14_217_004 - d * 14_002)], d === 2 ? "Bruno Costa" : ""));
  if (!calm) world.verifications["pip-estoque"] = [verification("ver-2", 2 * hour, "mismatch", [{ ...equal("public.estoque", "estoque", 38_412), destination_rows: 38_409, missing: 3, missing_keys: ["produto_id = 38410", "produto_id = 38411", "produto_id = 38412"] }], "Ana Lima"), verification("ver-3", 26 * hour, "match", [equal("public.estoque", "estoque", 38_401)])];
  if (!calm) world.verifications["pip-eventos"] = [{ ...verification("ver-4", 30 * hour, "failed", [{ ...equal("site.eventos", "eventos_do_site", 0), skipped: "O Kafka não lista chaves." }]), message: "Nenhum objeto pôde ser comparado. O Kafka não lista chaves." }];

  const line = (msAgo: number, level: Level, message: string): LogLine => ({ at: at(msAgo), level, message });
  world.logs["pip-pedidos"] = Array.from({ length: 24 }, (_, i) => line(i * 5_000, i === 9 ? "warning" : "info", i === 9 ? "12 registros recusados pela etapa regra" : `Entrega ${90_412 - i} confirmada com ${6_400 + ((i * 137) % 900)} registros em ${38 + ((i * 7) % 30)} ms`));
  world.logs["pip-eventos"] = [line(26 * minute, "error", "O BigQuery respondeu acesso negado ao criar a tabela eventos_do_site"), line(26 * minute + 800, "info", "Abrindo a saída"), line(26 * minute + 1_200, "info", "Continuando da posição gravada")];

  const entry = (msAgo: number, actor: string, action: string, message: string, changes: AuditEntry["changes"] = [], more: Partial<AuditEntry> = {}): AuditEntry => ({ id: world.counter++, at: at(msAgo), actor, token: null, action, message, target: null, changes, address: "10.20.4.18", ...more });
  world.audit = [
    entry(9 * minute, "bruno", "pipeline.start", "Bruno Costa iniciou o pipeline Clientes do CRM."),
    entry(14 * minute, "bruno", "pipeline.create", "Bruno Costa criou o pipeline Clientes do CRM."),
    entry(5 * hour, "ana", "pipeline.update", "Ana Lima mudou o pipeline Estoque de todo dia.", [{ field: "sync.schedule", before: "0 3 * * *", after: "0 2 * * *" }, { field: "sync.mirror_deletes", before: "não", after: "sim" }]),
    entry(9 * hour, "ana", "pipeline.run", "O token Airflow iniciou uma carga do pipeline Estoque de todo dia.", [], { token: "Airflow", address: "10.20.9.2" }),
    entry(2 * 24 * hour, "bruno", "pipeline.stop", "Bruno Costa parou o pipeline Histórico de pagamentos."),
    entry(3 * 24 * hour, "ana", "user.update", "Ana Lima mudou o perfil de Bruno Costa.", [{ field: "role", before: "viewer", after: "editor" }]),
    entry(9 * 24 * hour, "ana", "connector.update", "Ana Lima mudou o conector Loja, produção.", [{ field: "host", before: "db-loja-1.interno", after: "db-loja.interno" }, { field: "password", before: "guardada", after: "trocada" }]),
    entry(12 * 24 * hour, "ana", "settings.update", "Ana Lima mudou as configurações.", [{ field: "retention_days", before: "14", after: "30" }]),
    ...Array.from({ length: 30 }, (_, i) => entry((13 + i) * 24 * hour, i % 2 ? "ana" : "bruno", "session.create", `${i % 2 ? "Ana Lima" : "Bruno Costa"} entrou no Pipedeck.`)),
  ];
  world.tokens = [
    { id: "tok-1", name: "Airflow", role: "editor", prefix: "pdk_7Hq2", created_by: "Ana Lima", created_at: at(30 * 24 * hour), expires_at: new Date(Date.now() + 60 * 24 * hour).toISOString(), last_used_at: at(9 * hour) },
    { id: "tok-2", name: "Painel da TV", role: "viewer", prefix: "pdk_m4Tz", created_by: "Bruno Costa", created_at: at(90 * 24 * hour), expires_at: null, last_used_at: at(40_000) },
  ];
  world.workers = [
    worker("worker-1", { pipelines: ["pip-pedidos", "pip-clientes"].map(ref), cpu_percent: 58, memory_bytes: 412_316_860 }),
    worker("worker-2", { cpu_percent: 3, memory_bytes: 96_468_992, started_at: at(2 * hour) }),
    ...(calm ? [] : [worker("worker-antigo", { state: "lost" as const, heartbeat_at: at(4 * hour), version: "1.9.4", capacity: 4, cores: 2 })]),
  ];
  return world;
}

const spans: Record<string, number> = { "15m": 15 * minute, "1h": hour, "6h": 6 * hour, "24h": 24 * hour, "7d": 7 * 24 * hour, "30d": 30 * 24 * hour };

/** samples inventa uma curva que parece um dia de loja. A mesma hora dá sempre o mesmo valor. */
export function samples(pipelines: Pipeline[], range: string): Sample[] {
  const span = spans[range] ?? hour;
  const step = span / 120;
  const end = Math.floor(Date.now() / step) * step;
  return Array.from({ length: 121 }, (_, i) => {
    const t = end - (120 - i) * step;
    const wave = 0.75 + 0.2 * Math.sin(t / (2.1 * hour)) + 0.08 * Math.sin(t / 170_000) + 0.05 * Math.sin(t / 41_000);
    const sum: Sample = { at: new Date(t).toISOString(), read: 0, delivered: 0, rejected: 0, read_bytes: 0, written_bytes: 0, lag_seconds: null };
    for (const p of pipelines) {
      const r = p.status.rates;
      const began = p.status.first_delivery_at ? Date.parse(p.status.first_delivery_at) : Number.POSITIVE_INFINITY;
      if (t < began || r.read === 0) continue;
      sum.read += r.read * wave;
      sum.delivered += r.delivered * wave * (0.97 + 0.03 * Math.sin(t / 23_000));
      sum.read_bytes += r.read_bytes * wave;
      sum.written_bytes += r.written_bytes * wave;
      if (p.status.dead_letters > 0 && i % 37 === 9) sum.rejected += 0.2;
      if (p.status.lag.seconds !== null) sum.lag_seconds = Math.max(sum.lag_seconds ?? 0, p.status.lag.seconds * (0.7 + wave * 0.6));
    }
    return sum;
  });
}
