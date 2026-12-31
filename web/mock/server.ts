// O servidor falso: todas as rotas de docs/api.md, em memória. Não vai para o pacote final.
import { randomUUID } from "node:crypto";
import type { IncomingMessage, ServerResponse } from "node:http";
import type {
  AccessRole, Attention, Check, Connector, ConnectorImpact, CreatePipeline, CreateToken, CreateUser, DeadLetterDecided, DeadLetterDecision, DeadLetterPage, ErrorBody, Event, ForcedDelete, LiveStatus, Me, Overview, Pipeline, PipelineSpec, PreviewRequest,
  SaveConnector, SavedConnector, SetupRequest, SignupRequest, TestConnector, TestResult, UpdateMe, UpdatePipeline, UpdateUser, User,
} from "../src/lib/api-types.ts";
import { catalog } from "./catalog.ts";
import { preview } from "./engine.ts";
import { type Account, at, createWorld, emptyStatus, samples, type Scenario, scenarios, tablesOf, type World } from "./world.ts";

function without<T extends object, K extends keyof T>(value: T, key: K): Omit<T, K> {
  const copy = { ...value };
  delete copy[key];
  return copy;
}

const worlds = new Map<string, World>();
const cookie = "pipedeck_mock";

class Fail extends Error {
  readonly status: number;
  readonly body: ErrorBody;
  constructor(status: number, message: string, more: Partial<ErrorBody> = {}) {
    super(message);
    this.status = status;
    this.body = { message, ...more };
  }
}

const isScenario = (v: string | null): v is Scenario => scenarios.includes(v as Scenario);

/** worldOf acha o mundo do navegador pelo cookie. `?cenario=` no endereço da página começa um novo. */
function worldOf(req: IncomingMessage, res: ServerResponse, wanted: string | null): World {
  const id = new RegExp(`${cookie}=([\\w-]+)`).exec(req.headers.cookie ?? "")?.[1];
  const known = id ? worlds.get(id) : undefined;
  if (known && !wanted) return known;
  const fresh = randomUUID();
  const world = createWorld(isScenario(wanted) ? wanted : "normal");
  worlds.set(fresh, world);
  if (worlds.size > 500) worlds.delete(worlds.keys().next().value!);
  res.setHeader("Set-Cookie", `${cookie}=${fresh}; Path=/; SameSite=Lax`);
  return world;
}

/** openPage cria o mundo quando alguém abre uma página, antes do primeiro pedido à API. */
export function openPage(req: IncomingMessage, res: ServerResponse) {
  worldOf(req, res, new URL(req.url ?? "/", "http://mock").searchParams.get("cenario"));
}

async function readBody(req: IncomingMessage): Promise<unknown> {
  const parts: Buffer[] = [];
  for await (const p of req) parts.push(p as Buffer);
  const text = Buffer.concat(parts).toString();
  return text ? JSON.parse(text) : {};
}

const rank: Record<AccessRole, number> = { viewer: 0, editor: 1, admin: 2 };

export async function handle(req: IncomingMessage, res: ServerResponse) {
  const url = new URL(req.url ?? "/", "http://mock");
  const w = worldOf(req, res, url.searchParams.get("cenario"));
  const path = url.pathname.replace(/^\/api\/v1/, "");
  const send = (status: number, body?: unknown) => {
    res.statusCode = status;
    res.setHeader("Cache-Control", "no-store");
    if (body === undefined) return res.end();
    res.setHeader("Content-Type", "application/json");
    res.end(JSON.stringify(body));
  };
  try {
    if (path === "/stream") return stream(w, req, res);
    const body = req.method === "GET" || req.method === "DELETE" ? {} : await readBody(req);
    if (req.method !== "GET" && req.headers["x-pipedeck"] !== "1") throw new Fail(403, "Falta o cabeçalho X-Pipedeck.");
    const session = ["/me", "/setup", "/login", "/logout"].includes(path);
    if (w.scenario === "falha" && !session) throw new Fail(503, "O banco de estado não respondeu.", { fix: "Confira se o Postgres do Pipedeck está no ar e tente de novo.", request_id: "req-7f3a91c2" });
    const result = route(w, req.method ?? "GET", path, url.searchParams, body);
    if (result === undefined) return send(204);
    if (result instanceof Reply) return send(result.status, result.body);
    // Um pouco de demora deixa os estados de espera à vista.
    setTimeout(() => send(200, result), path === "/preview" || path.endsWith("/test") || path.endsWith("/validate") ? 250 : 15);
  } catch (error) {
    if (error instanceof Fail) return send(error.status, error.body);
    console.error(error);
    send(500, { message: "O servidor falso quebrou." } satisfies ErrorBody);
  }
}

class Reply {
  readonly status: number;
  readonly body?: unknown;
  constructor(status: number, body?: unknown) {
    this.status = status;
    this.body = body;
  }
}

function live(w: World): LiveStatus[] {
  return w.pipelines.map((p) => ({ id: p.id, revision: p.revision, want: p.want, phase: p.status.phase, message: p.status.message, rates: p.status.rates, lag: p.status.lag, delivered: p.status.totals.delivered, dead_letters: p.status.dead_letters }));
}

/** tick faz o mundo andar: contas sobem, a cópia avança e quem estava iniciando passa a rodar. */
function tick(w: World) {
  for (const p of w.pipelines) {
    const s = p.status;
    if (s.phase === "starting" && Date.now() - Date.parse(s.since ?? at(0)) > 2_500) {
      const batch = p.spec.sync.mode === "batch";
      s.phase = "copying";
      s.message = "Copiando o que já existe na entrada.";
      s.first_delivery_at ??= at(0);
      s.rates = { read: 9_200, delivered: 9_200, read_bytes: 3_790_400, written_bytes: 2_465_600 };
      s.parts = { source: { state: "running", message: batch ? "Lendo a carga" : "Copiando" }, transform: { state: "running", message: "" }, destination: { state: "running", message: "Gravando em lotes" } };
    }
    if (s.phase !== "running" && s.phase !== "copying") continue;
    const jitter = 0.97 + Math.random() * 0.06;
    const n = Math.round(s.rates.delivered * 2);
    s.totals = { ...s.totals, read: s.totals.read + n, delivered: s.totals.delivered + n, read_bytes: s.totals.read_bytes + n * 412, written_bytes: s.totals.written_bytes + n * 268 };
    s.rates = { ...s.rates, read: Math.round(s.rates.read * jitter), delivered: Math.round(s.rates.delivered * jitter) };
    const copying = s.streams.find((x) => !x.copied) ?? s.streams[0];
    if (copying) {
      copying.read += n;
      copying.delivered += n;
    }
    s.updated_at = at(0);
  }
}

function stream(w: World, req: IncomingMessage, res: ServerResponse) {
  if (!w.me) {
    res.statusCode = 401;
    return res.end();
  }
  if (w.scenario === "sem-canal" || w.scenario === "falha") {
    res.statusCode = 503;
    return res.end();
  }
  res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-store" });
  let seen = w.events[0]?.id ?? 0;
  let known = w.pipelines.map((p) => p.id);
  const write = (event: string, data: unknown) => res.write(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
  write("status", live(w));
  const timer = setInterval(() => {
    tick(w);
    write("status", live(w));
    const gone = known.filter((id) => !w.pipelines.some((p) => p.id === id));
    if (gone.length > 0) write("gone", gone);
    known = w.pipelines.map((p) => p.id);
    for (const e of w.events.filter((x) => x.id > seen).toReversed()) write("event", e);
    seen = Math.max(seen, w.events[0]?.id ?? 0);
  }, 2_000);
  req.on("close", () => clearInterval(timer));
}

function say(w: World, level: Event["level"], message: string, p?: Pipeline, c?: Connector) {
  w.events.unshift({ id: ++w.counter + 100_000, at: at(0), level, message, pipeline: p ? { id: p.id, name: p.spec.name } : null, connector: c ? { id: c.id, name: c.name } : null, actor: w.me?.name ?? null });
}
function note(w: World, action: string, message: string, changes: { field: string; before: string; after: string }[] = []) {
  w.audit.unshift({ id: ++w.counter, at: at(0), actor: w.me?.login ?? "", token: null, action, message, target: null, changes, address: "127.0.0.1" });
}

function page<T>(items: T[], q: URLSearchParams, size = 20) {
  const start = Number(q.get("cursor") ?? 0) || 0;
  return { items: items.slice(start, start + size), next: start + size < items.length ? String(start + size) : null };
}

const open = (account: Account): User => without(account, "password");
const find = <T extends { id: string }>(list: T[], id: string, what: string): T => list.find((x) => x.id === id) ?? (() => { throw new Fail(404, `Este ${what} não existe.`); })();

function checkPassword(password: string, field: string) {
  if (password.length < 10) throw new Fail(400, "A senha é curta.", { fields: { [field]: "Use pelo menos 10 letras, números ou espaços." } });
}

function route(w: World, method: string, path: string, q: URLSearchParams, body: unknown): unknown {
  const key = `${method} ${path}`;
  switch (key) {
    case "GET /setup": return { needed: w.setupNeeded, code_required: w.setupNeeded, signup_open: w.settings.signup_open, version: "2.0.0" };
    case "POST /setup": {
      const b = body as SetupRequest;
      if (!w.setupNeeded) throw new Fail(409, "A primeira conta já existe.");
      if (b.code !== "corti-2026") throw new Fail(400, "O código não confere.", { fields: { code: "O código não confere. Procure por código de instalação no log." } });
      checkPassword(b.password, "password");
      const user: Account = { id: "u-1", name: b.name, login: b.login, role: "admin", state: "active", note: "", created_at: at(0), last_seen_at: at(0), tokens: 0, password: b.password };
      w.accounts = [user];
      w.setupNeeded = false;
      w.me = { id: user.id, login: user.login, name: user.name, role: "admin" };
      return w.me;
    }
    case "POST /login": {
      const b = body as { login: string; password: string };
      const u = w.accounts.find((a) => a.login === b.login && a.password === b.password && a.state === "active");
      if (!u) throw new Fail(401, "O usuário ou a senha não confere.", { fix: "Se o seu pedido de conta é novo, espere a aprovação." });
      w.me = { id: u.id, login: u.login, name: u.name, role: u.role };
      return w.me;
    }
    case "POST /signup": {
      const b = body as SignupRequest;
      checkPassword(b.password, "password");
      if (w.accounts.some((a) => a.login === b.login)) throw new Fail(400, "Este usuário já existe.", { fields: { login: "Este usuário já existe. Escolha outro." } });
      w.accounts.push({ id: `u-${++w.counter}`, ...b, role: "viewer", state: "pending", created_at: at(0), last_seen_at: null, tokens: 0 });
      return new Reply(202);
    }
  }
  const me = w.me;
  if (!me) throw new Fail(401, "Entre para continuar.");
  const need = (role: AccessRole) => {
    if (rank[me.role] < rank[role]) throw new Fail(403, "O seu perfil não permite esta ação.", { fix: "Peça a uma pessoa com o perfil Admin." });
  };
  const part = path.split("/").slice(1);
  switch (key) {
    case "POST /logout": w.me = null; return undefined;
    case "GET /me": return me;
    case "PUT /me": {
      const b = body as UpdateMe;
      const account = find(w.accounts, me.id, "perfil");
      if (b.new_password !== null) {
        if (b.current_password !== account.password) throw new Fail(400, "A senha atual não confere.", { fields: { current_password: "A senha atual não confere." } });
        checkPassword(b.new_password, "new_password");
        account.password = b.new_password;
      }
      if (b.name) account.name = b.name;
      w.me = { ...me, name: account.name } satisfies Me;
      return w.me;
    }
    case "GET /catalog": return catalog;
    case "GET /overview": return overview(w, me);
    case "GET /samples": return samples(w.pipelines, q.get("range") ?? "1h");
    case "GET /events": return page(w.events.filter((e) => (!q.get("pipeline") || e.pipeline?.id === q.get("pipeline")) && (!q.get("connector") || e.connector?.id === q.get("connector")) && (!q.get("level") || e.level === q.get("level"))), q);
    case "GET /schedule": return schedule(q.get("cron") ?? "");
    case "POST /preview": {
      need("editor");
      const b = body as PreviewRequest;
      return preview(b.source_id, b.stream, b.steps, b.limit ?? 20);
    }
    case "GET /users": need("admin"); return w.accounts.map((a) => ({ ...open(a), tokens: tokensOf(w, a).length }));
    case "POST /users": {
      need("admin");
      const b = body as CreateUser;
      if (w.accounts.some((a) => a.login === b.login)) throw new Fail(400, "Este usuário já existe.", { fields: { login: "Este usuário já existe. Escolha outro." } });
      checkPassword(b.password, "password");
      const u: Account = { id: `u-${++w.counter}`, ...b, state: "active", note: "", created_at: at(0), last_seen_at: null, tokens: 0 };
      w.accounts.push(u);
      note(w, "user.create", `${me.name} criou a conta de ${u.name}.`);
      return new Reply(201, open(u));
    }
    case "GET /tokens": need("admin"); return w.tokens;
    case "POST /tokens": {
      need("admin");
      const b = body as CreateToken;
      const secret = `pdk_${randomUUID().replaceAll("-", "")}`;
      const token = { id: `tok-${++w.counter}`, name: b.name, role: b.role, prefix: secret.slice(0, 8), created_by: me.name, created_at: at(0), expires_at: b.expires_in_days ? at(-b.expires_in_days * 86_400_000) : null, last_used_at: null };
      w.tokens.push(token);
      note(w, "token.create", `${me.name} criou o token ${b.name}.`);
      return new Reply(201, { token, secret });
    }
    case "GET /audit": need("admin"); return page(w.audit.filter((e) => (!q.get("actor") || e.actor === q.get("actor")) && (!q.get("action") || e.action.startsWith(q.get("action")!))), q);
    case "GET /settings": need("admin"); return w.settings;
    case "PUT /settings": need("admin"); w.settings = { ...w.settings, ...(body as Partial<World["settings"]>) }; return w.settings;
    case "GET /workers": need("admin"); return w.workers.map((x) => (x.state === "online" ? { ...x, heartbeat_at: at(1_000) } : x));
  }
  if (part[0] === "users" && part[1]) return users(w, me, method, part[1], q, body as UpdateUser, need);
  if (part[0] === "tokens" && part[1] && method === "DELETE") {
    need("admin");
    w.tokens = w.tokens.filter((t) => t.id !== part[1]);
    return undefined;
  }
  if (part[0] === "connectors") return connectors(w, me, method, part, q, body, need);
  if (part[0] === "pipelines") return pipelines(w, me, method, part, q, body, need);
  throw new Fail(404, "Esta rota não existe.");
}

type Need = (role: AccessRole) => void;

const tokensOf = (w: World, u: User) => w.tokens.filter((t) => t.created_by === u.name && (!t.expires_at || Date.parse(t.expires_at) > Date.now()));

function users(w: World, me: Me, method: string, id: string, q: URLSearchParams, body: UpdateUser | undefined, need: Need) {
  need("admin");
  const u = find(w.accounts, id, "perfil");
  const revoke = () => { const gone = new Set(tokensOf(w, u)); w.tokens = w.tokens.filter((t) => !gone.has(t)); };
  if (method === "DELETE") {
    if (q.get("revoke_tokens") !== "false") revoke();
    w.accounts = w.accounts.filter((a) => a.id !== id);
    return undefined;
  }
  const { revoke_tokens, ...b } = body!;
  if ((b.state === "blocked" || (b.role && rank[b.role] < rank[u.role])) && revoke_tokens !== false) revoke();
  if (b.password !== null) checkPassword(b.password, "password");
  if (b.role && b.role !== u.role) note(w, "user.update", `${me.name} mudou o perfil de ${u.name}.`, [{ field: "role", before: u.role, after: b.role }]);
  Object.assign(u, Object.fromEntries(Object.entries(b).filter(([, v]) => v !== null)));
  return open(u);
}

function testResult(b: Pick<TestConnector, "config">): TestResult {
  const host = b.config.host ?? b.config.brokers ?? b.config.bucket ?? "";
  if (/errad|falha/.test(host)) return { ok: false, took_ms: 5_003, checks: [{ name: "Endereço responde", state: "failed", message: `Nada respondeu em ${host}.`, fix: "Confira o endereço e a porta. Se houver um firewall, libere o endereço do Pipedeck." }, { name: "Usuário e senha", state: "skipped", message: "Depende do item acima." }, { name: "Permissão", state: "skipped", message: "Depende do item acima." }] };
  return { ok: true, took_ms: 84, checks: [{ name: "Endereço responde", state: "ok", message: "Em 4 ms." }, { name: "Usuário e senha", state: "ok", message: "Aceitos." }, { name: "Permissão", state: "ok", message: "O usuário vê o que precisa." }] };
}

function connectors(w: World, me: Me, method: string, part: string[], q: URLSearchParams, body: unknown, need: Need) {
  const [, id, action] = part;
  if (!id) {
    if (method === "GET") return w.connectors.filter((c) => !q.get("role") || c.role === q.get("role"));
    need("editor");
    const b = body as SaveConnector;
    if (w.connectors.some((c) => c.name === b.name)) throw new Fail(400, "Este nome já existe.", { fields: { name: "Outro conector já usa este nome." } });
    const t = testResult(b);
    const c: Connector = { id: `con-${++w.counter}`, name: b.name, description: b.description, kind: b.kind, role: b.role, config: b.config, secrets: Object.keys(b.secrets), status: { state: t.ok ? "ok" : "failed", message: t.ok ? "" : "O endereço não respondeu.", checked_at: at(0), checks: t.checks }, pipelines: [], created_at: at(0), updated_at: at(0), created_by: me.name };
    w.connectors.push(c);
    say(w, "info", `${me.name} criou o conector.`, undefined, c);
    note(w, "connector.create", `${me.name} criou o conector ${c.name}.`);
    return new Reply(201, c);
  }
  if (id === "test") {
    need("editor");
    return testResult(body as TestConnector);
  }
  const c = find(w.connectors, id, "conector");
  if (action === "test") {
    need("editor");
    const t = testResult(c);
    if (c.status.state !== "warning") c.status = { ...c.status, state: t.ok ? "ok" : "failed", checks: t.checks };
    c.status.checked_at = at(0);
    return t;
  }
  if (action === "objects") {
    need("editor");
    return { items: tablesOf(id).map((t) => without(t, "row")), truncated: false };
  }
  if (method === "GET") return c;
  need("editor");
  if (method === "DELETE") {
    if (c.pipelines.length) throw new Fail(409, "Um pipeline usa este conector.", { fix: "Apague o pipeline primeiro." });
    const forced = q.get("force") === "true";
    if (forced) need("admin");
    else if (w.scenario === "apagando") throw new Fail(409, "Uma limpeza ainda espera por este conector.", { fix: "Espere a entrada responder. Se ela não volta mais, um admin pode apagar sem esperar." });
    w.connectors = w.connectors.filter((x) => x.id !== id);
    note(w, "connector.delete", `${me.name} apagou o conector ${c.name}.`);
    if (forced) return { leftovers: [{ connector: { id, name: c.name }, items: [{ what: "Slot de replicação", name: "pipedeck_antigo_a1b2c3", command: "SELECT pg_drop_replication_slot('pipedeck_antigo_a1b2c3');" }] }] } satisfies ForcedDelete;
    return undefined;
  }
  const b = body as SaveConnector;
  if (b.config.host !== c.config.host && c.secrets.includes("password") && !b.secrets.password) throw new Fail(400, "O endereço mudou.", { fields: { password: "O endereço mudou. Digite a senha de novo." } });
  const moved = !b.same_place && ["host", "port", "database", "schema"].some((k) => (b.config[k] ?? "") !== (c.config[k] ?? ""));
  const users = moved ? w.pipelines.filter((p) => p.status.totals.read > 0 && [p.source.id, p.destination.id].includes(id)) : [];
  const [batch, others] = [true, false].map((idle) => users.filter((p) => (p.status.phase === "idle") === idle).map((p) => ({ id: p.id, name: p.spec.name })));
  const impact: ConnectorImpact = { reloads: others!, next_load: batch! };
  if (action === "impact") return impact;
  Object.assign(c, { name: b.name, description: b.description, config: b.config, updated_at: at(0) });
  return { ...c, ...impact } satisfies SavedConnector;
}

/** clash acha outro pipeline na mesma tabela quando a limpeza de um dos dois apagaria as linhas do outro. */
function clash(w: World, s: PipelineSpec, editing: string | null): { message: string; fix: string; fields: Record<string, string> } | null {
  for (const p of w.pipelines) {
    if (p.id === editing || p.spec.destination_id !== s.destination_id || !(s.sync.mirror_deletes || p.spec.sync.mirror_deletes)) continue;
    const shared = s.streams.flatMap((x, i) => (p.spec.streams.some((y) => y.target === x.target) ? [i] : []));
    if (shared.length === 0) continue;
    const message = `O pipeline ${p.spec.name} também grava em ${shared.map((i) => s.streams[i]!.target).join(", ")}. Refletir exclusões apagaria as linhas do outro.`;
    return { message, fix: "Use outro nome no destino ou desligue Refletir exclusões nos dois.", fields: Object.fromEntries(shared.map((i) => [`streams.${i}.target`, message])) };
  }
  return null;
}

function alone(w: World, s: PipelineSpec, editing: string | null): void {
  const lost = clash(w, s, editing);
  if (lost) throw new Fail(400, lost.message, { fix: lost.fix, fields: lost.fields });
}

function validate(w: World, s: PipelineSpec, editing: string | null): { ok: boolean; checks: Check[] } {
  const source = find(w.connectors, s.source_id, "conector");
  const destination = find(w.connectors, s.destination_id, "conector");
  const targets = s.streams.map((x) => x.target);
  const rival = w.pipelines.find((p) => p.id !== editing && p.spec.destination_id === s.destination_id && p.spec.streams.some((x) => targets.includes(x.target)));
  const lost = clash(w, s, editing);
  const keyless = s.streams.filter((x) => x.keys.length === 0);
  const checks: Check[] = [
    { name: `Entrada ${source.name}`, state: "ok", message: "Responde e deixa ler o que você marcou." },
    destination.status.state === "warning" ? { ...destination.status.checks.at(-1)!, name: `Saída ${destination.name}` } : { name: `Saída ${destination.name}`, state: "ok", message: "Responde e deixa gravar." },
    { name: "Etapas", state: "ok", message: s.steps.length ? "Todas funcionam com as colunas da entrada." : "Nenhuma. Os dados passam sem mudar." },
    ...(keyless.length ? [{ name: "Chaves", state: "warning" as const, message: `${keyless.map((k) => k.source).join(", ")} só acrescenta linhas.`, fix: "Se uma coluna nunca se repete, volte à Entrada e escolha essa coluna como chave." }] : [{ name: "Chaves", state: "ok" as const, message: "Cada linha é reconhecida no destino." }]),
    lost ? { name: "Tabela de outro pipeline", state: "failed", message: lost.message, fix: lost.fix } : rival ? { name: "Tabela de outro pipeline", state: "warning", message: `O pipeline ${rival.spec.name} também grava em ${targets.filter((t) => rival.spec.streams.some((x) => x.target === t)).join(", ")}.`, fix: "Confira se as chaves dos dois não se repetem." } : { name: "Destino livre", state: "ok", message: "Nenhum outro pipeline grava nos mesmos lugares." },
  ];
  return { ok: checks.every((c) => c.state !== "failed"), checks };
}

function pipelines(w: World, me: Me, method: string, part: string[], q: URLSearchParams, body: unknown, need: Need): unknown {
  const [, id, action] = part;
  const brief = (cid: string) => { const c = find(w.connectors, cid, "conector"); return { id: c.id, name: c.name, kind: c.kind }; };
  if (!id) {
    if (method === "GET") return w.pipelines;
    need("editor");
    const { spec, start } = body as CreatePipeline;
    if (w.pipelines.some((p) => p.spec.name === spec.name)) throw new Fail(409, "Outro pipeline já usa este nome.");
    alone(w, spec, null);
    const p: Pipeline = { id: `pip-${++w.counter}`, slug: `p-${w.counter}`, spec, want: start ? "running" : "stopped", deleting: false, revision: 1, source: brief(spec.source_id), destination: brief(spec.destination_id), status: emptyStatus(spec.streams, start ? "starting" : "stopped"), created_at: at(0), updated_at: at(0), created_by: me.name };
    for (const cid of [spec.source_id, spec.destination_id]) find(w.connectors, cid, "conector").pipelines.push({ id: p.id, name: spec.name });
    w.pipelines.push(p);
    say(w, "info", `${me.name} criou o pipeline.`, p);
    note(w, "pipeline.create", `${me.name} criou o pipeline ${spec.name}.`);
    return new Reply(201, p);
  }
  if (id === "validate") {
    need("editor");
    return validate(w, body as PipelineSpec, q.get("id"));
  }
  const p = find(w.pipelines, id, "pipeline");
  const s = p.status;
  if (!action) {
    if (method === "GET") return p;
    need("editor");
    if (method === "DELETE") {
      const forced = q.get("force") === "true";
      if (forced) need("admin");
      w.pipelines = w.pipelines.filter((x) => x.id !== id);
      for (const c of w.connectors) c.pipelines = c.pipelines.filter((x) => x.id !== id);
      if (forced) return { leftovers: [{ connector: { id: p.source.id, name: p.source.name }, items: [{ what: "Slot de replicação", name: "pipedeck_pagamentos_k2m9qa", command: "SELECT pg_drop_replication_slot('pipedeck_pagamentos_k2m9qa');" }, { what: "Publicação", name: "pipedeck_pagamentos_k2m9qa", command: "DROP PUBLICATION IF EXISTS pipedeck_pagamentos_k2m9qa;" }] }] };
      return new Reply(202);
    }
    const b = body as UpdatePipeline;
    if (b.revision !== p.revision) throw new Fail(409, "Outra pessoa salvou este pipeline antes de você.");
    alone(w, b.spec, p.id);
    p.spec = b.spec;
    p.revision++;
    return p;
  }
  const viewer = me.role === "viewer" || (me.role === "editor" && !w.settings.editors_see_records);
  if (method === "GET") {
    switch (action) {
      case "samples": return samples([p], q.get("range") ?? "1h");
      case "loads": return w.loads[id] ?? [];
      case "records": {
        need("editor");
        if (viewer) throw new Fail(403, "O conteúdo dos registros está fechado para o seu perfil.");
        if (s.totals.read === 0) return [];
        return p.spec.streams.flatMap((x) => preview(p.spec.source_id, x.source, p.spec.steps, 12).records).toSorted((a, b) => b.at.localeCompare(a.at));
      }
      case "dead-letters": return letters(w, p, q, viewer);
      case "verifications": return (w.verifications[id] ?? []).map((v) => (viewer ? { ...v, streams: v.streams.map((x) => ({ ...x, missing_keys: [], extra_keys: [] })) } : v));
      case "logs": return page(w.logs[id] ?? [], q);
    }
    throw new Fail(404, "Esta rota não existe.");
  }
  need("editor");
  switch (action) {
    case "start":
    case "run":
    case "reload":
      if (s.load && q.get("confirm_sweep") === "true") Object.assign(s.load, { number: s.load.number + 1, removed: 21_004, message: "", can_confirm: false });
      p.want = "running";
      p.status = { ...s, phase: "starting", message: "Abrindo a entrada e a saída.", error: null, fix: null, since: at(0), worker: "worker-1", parts: { source: { state: "starting", message: "" }, transform: { state: "starting", message: "" }, destination: { state: "starting", message: "" } } };
      say(w, "info", `${me.name} ${action === "reload" ? "pediu uma cópia completa" : action === "run" ? "pediu uma carga" : "iniciou o pipeline"}.`, p);
      return p;
    case "stop":
      p.want = "stopped";
      p.status = { ...s, phase: "stopped", message: `${me.name} parou o pipeline.`, since: at(0), worker: null, rates: { read: 0, delivered: 0, read_bytes: 0, written_bytes: 0 }, parts: { source: { state: "stopped", message: "" }, transform: { state: "stopped", message: "" }, destination: { state: "stopped", message: "" } } };
      say(w, "info", `${me.name} parou o pipeline.`, p);
      return p;
    case "verify": {
      const v = { id: `ver-${++w.counter}`, state: "running" as const, started_at: at(0), ended_at: null, started_by: me.name, streams: [], message: "" };
      const list = (w.verifications[id] ??= []);
      list.unshift(v);
      setTimeout(() => {
        const rows = 38_412;
        Object.assign(v, { state: "match", ended_at: at(0), streams: p.spec.streams.map((x) => ({ stream: x.source, target: x.target, source_rows: rows, destination_rows: rows, missing: 0, extra: 0, missing_keys: [], extra_keys: [], skipped: null })) });
        p.status.last_verification = { id: v.id, state: "match", missing: 0, extra: 0, at: at(0) };
      }, 4_000);
      return p;
    }
    case "dead-letters": {
      const b = body as DeadLetterDecision;
      const open = (w.letters[id] ?? []).filter((d) => d.state === "waiting");
      const until = b.until ? open.findIndex((d) => d.id === b.until) : 0;
      const chosen = open.filter((d, i) => (b.all ? i >= until : b.ids.includes(d.id)));
      // No exemplo, a mudança de uma linha precisa do registro logo atrás dela, que é mais antigo.
      const older = b.action === "discard" ? [] : chosen.filter((d) => d.op === "update").flatMap((d) => open[open.indexOf(d) + 1] ?? []).filter((d) => !chosen.includes(d));
      const list = [...chosen, ...older];
      for (const d of list) {
        d.state = b.action === "resend" ? "resent" : "discarded";
        d.decided_at = at(0);
        d.decided_by = me.name;
        if (d.record) d.record = { ...d.record, ...b.changes };
      }
      s.dead_letters = (w.letters[id] ?? []).filter((d) => d.state === "waiting").length;
      if (b.action === "resend") s.totals.resent += list.length;
      say(w, "info", `${me.name} ${b.action === "resend" ? "reenviou" : "descartou"} ${list.length} ${list.length === 1 ? "registro" : "registros"} da fila de erros.`, p);
      return { ...letters(w, p, new URLSearchParams({ state: "waiting" }), viewer), along: older.length } satisfies DeadLetterDecided;
    }
  }
  throw new Fail(404, "Esta rota não existe.");
}

function letters(w: World, p: Pipeline, q: URLSearchParams, viewer: boolean): DeadLetterPage {
  const all = w.letters[p.id] ?? [];
  const waiting = all.filter((d) => d.state === "waiting");
  const counts = new Map<string, number>();
  for (const d of waiting) counts.set(d.reason, (counts.get(d.reason) ?? 0) + 1);
  const some = page(all.filter((d) => !q.get("state") || d.state === q.get("state")), q);
  return { ...some, items: viewer ? some.items.map((d) => ({ ...d, record: null })) : some.items, waiting: waiting.length, reasons: [...counts].map(([reason, count]) => ({ reason, count })).toSorted((a, b) => b.count - a.count) };
}

function overview(w: World, me: Me): Overview {
  const phase = (...list: Pipeline["status"]["phase"][]) => w.pipelines.filter((p) => list.includes(p.status.phase)).length;
  const side = (role: Connector["role"]) => { const list = w.connectors.filter((c) => c.role === role); return { total: list.length, failing: list.filter((c) => c.status.state === "failed").length, unused: list.filter((c) => c.pipelines.length === 0).length }; };
  const attention: Attention[] = [
    ...w.pipelines.filter((p) => p.status.phase === "failed").map((p): Attention => ({ level: "error", title: `${p.spec.name} parou com erro`, message: p.status.message, ...(p.status.fix ? { fix: p.status.fix.split("\n")[0]! } : {}), link: `/pipelines/${p.id}` })),
    ...w.pipelines.filter((p) => p.status.dead_letters > 0).map((p): Attention => ({ level: "warning", title: `${p.spec.name} tem ${p.status.dead_letters} registros à espera`, message: "Eles foram recusados e não chegaram ao destino. O resto dos dados segue.", link: `/pipelines/${p.id}/errors` })),
    ...w.pipelines.filter((p) => p.status.last_verification?.state === "mismatch").map((p): Attention => ({ level: "warning", title: `Faltam ${p.status.last_verification!.missing} registros na saída de ${p.spec.name}`, message: "A última verificação comparou as chaves dos dois lados.", link: `/pipelines/${p.id}/verification` })),
  ];
  const sum = (k: keyof Pipeline["status"]["rates"]) => w.pipelines.reduce((n, p) => n + p.status.rates[k], 0);
  return {
    pipelines: { total: w.pipelines.length, running: phase("running", "copying"), idle: phase("idle"), stopped: phase("stopped"), failed: phase("failed", "retrying"), starting: phase("starting", "queued") },
    sources: side("source"), destinations: side("destination"), rates: { read: sum("read"), delivered: sum("delivered"), read_bytes: sum("read_bytes"), written_bytes: sum("written_bytes") },
    delivered_today: w.pipelines.length ? 31_204_118 : 0, dead_letters: w.pipelines.reduce((n, p) => n + p.status.dead_letters, 0), workers_online: w.workers.filter((x) => x.state === "online").length,
    attention: me.role === "viewer" ? attention.map((a) => without(a, "fix")) : attention, recent: w.events.slice(0, 20),
  };
}

function schedule(cron: string) {
  const [m, h, dom, , dow] = cron.split(/\s+/);
  if (cron.split(/\s+/).length !== 5) throw new Fail(400, "A expressão precisa de cinco campos.", { fix: "Escreva minuto, hora, dia do mês, mês e dia da semana, como 0 6 * * 1-5." });
  const time = `${String(h).padStart(2, "0")}:${String(m).padStart(2, "0")}`;
  const every = m!.startsWith("*/") ? `A cada ${m!.slice(2)} minutos` : h === "*" ? "A cada hora" : dow !== "*" ? `Toda semana, no dia ${dow}, às ${time}` : dom !== "*" ? `Todo dia ${dom} do mês às ${time}` : `Todo dia às ${time}`;
  const next = new Date();
  if (/^\d+$/.test(h!)) next.setHours(Number(h), Number(m), 0, 0);
  const step = m!.startsWith("*/") ? Number(m!.slice(2)) * 60_000 : h === "*" ? 3_600_000 : 86_400_000;
  return { text: every, next: [1, 2, 3].map((i) => new Date(next.getTime() + i * step).toISOString()) };
}
