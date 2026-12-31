import type { Connector, ConnectorBrief, DriverSpec, Field, PipelineSpec, Role, StepSpec, SyncSpec } from "./api-types";
import { plural } from "./format";
import { cleanSteps, keysAfter, keysBefore } from "./steps";

/** Os fusos em que a agenda pode rodar. O do navegador vem primeiro. */
export const browserTimezone = () => Intl.DateTimeFormat().resolvedOptions().timeZone || "America/Sao_Paulo";

export function emptySpec(): PipelineSpec {
  return {
    name: "",
    description: "",
    source_id: "",
    destination_id: "",
    streams: [],
    steps: [],
    sync: { mode: "continuous", schedule: null, timezone: null, wait_first: false, mirror_deletes: false },
    source_options: {},
    destination_options: {},
    limits: { read_bytes_per_second: 0, write_bytes_per_second: 0, max_dead_letters: 10_000 },
    verify_every_hours: 0,
  };
}

/** mendSpec completa um rascunho antigo. Sem isto, um campo que não existia quebraria o assistente toda vez que ele abre. */
export function mendSpec(old: Partial<PipelineSpec> | undefined): PipelineSpec {
  const blank = emptySpec();
  const spec = { ...blank, ...old };
  return {
    ...spec,
    streams: Array.isArray(spec.streams) ? spec.streams.map((s) => ({ ...s, target: s.target ?? "", keys: s.keys ?? [] })) : [],
    steps: Array.isArray(spec.steps) ? spec.steps.map((s) => ({ ...s, streams: s.streams ?? [], config: s.config ?? {} })) : [],
    sync: { ...blank.sync, ...spec.sync },
    limits: { ...blank.limits, ...spec.limits },
    source_options: spec.source_options ?? {},
    destination_options: spec.destination_options ?? {},
  };
}

/**
 * inMode troca o modo e a sugestão de refletir exclusões. Quem lê o log de um banco começa com ela ligada: sem ela, uma
 * cópia nova deixaria no destino o que saiu da entrada, e ninguém seria avisado. No batch ela apaga a cada carga, e em
 * um tópico ou uma pasta o que venceu parece excluído. Nesses casos, quem decide é a pessoa.
 */
export const inMode = (sync: SyncSpec, mode: SyncSpec["mode"], source?: DriverSpec): SyncSpec => ({ ...sync, mode, mirror_deletes: mode === "continuous" && source?.capabilities.cdc === true });

/** withSource troca a entrada de um rascunho. O que dependia da antiga recomeça. */
export function withSource(sync: SyncSpec, id: string, source?: DriverSpec): Pick<PipelineSpec, "source_id" | "streams" | "source_options" | "sync"> {
  const mode = source && !source.capabilities.continuous ? "batch" : sync.mode;
  return { source_id: id, streams: [], source_options: {}, sync: inMode(sync, mode, source) };
}

/** appliesTo repete a regra do servidor: um campo vale quando o lado é o dele e o campo de que depende tem o valor certo. */
export function appliesTo(field: Field, role: Role, values: Record<string, string>, all: Field[]): boolean {
  if (field.role && field.role !== role) return false;
  if (!field.when) return true;
  const { field: name, values: wanted } = field.when;
  return wanted.includes(values[name] ?? all.find((f) => f.name === name)?.default ?? "");
}

/** cleanValues tira o que não vale para esta escolha. Um campo escondido não pode ir com um valor antigo. */
export function cleanValues(fields: Field[], role: Role, values: Record<string, string>): Record<string, string> {
  return Object.fromEntries(
    fields.flatMap((f): [string, string][] => {
      const v = values[f.name];
      return v !== undefined && v !== "" && appliesTo(f, role, values, fields) ? [[f.name, v]] : [];
    }),
  );
}

/** missingFields acusa os obrigatórios em branco antes de ir ao servidor. */
export function missingFields(fields: Field[], role: Role, values: Record<string, string>, stored: string[] = []): Record<string, string> {
  return Object.fromEntries(
    fields
      .filter((f) => f.required && f.default === "" && !stored.includes(f.name) && (values[f.name] ?? "").trim() === "" && appliesTo(f, role, values, fields))
      .map((f) => [f.name, `Preencha ${f.label}.`]),
  );
}

/** addressOf mostra onde o sistema está, com o que o conector tiver de mais parecido com um endereço. */
export function addressOf(connector: Connector, driver?: DriverSpec): string {
  const c = connector.config;
  const host = c.host ?? c.hosts ?? c.brokers ?? c.bootstrap_servers ?? c.uri ?? c.url;
  if (host) {
    const place = c.port && !host.includes(":") ? `${host}:${c.port}` : host;
    return c.database ? `${place}/${c.database}` : place;
  }
  const place = [c.instance, c.project, c.bucket ?? c.container, c.dataset ?? c.database, c.prefix].filter(Boolean).join("/");
  if (place) return place;
  const first = driver?.fields.find((f) => f.required && !f.secret && c[f.name]);
  return first ? (c[first.name] ?? "") : "";
}

/** targetName sugere o nome no destino: a última parte do nome, sem os sinais que um banco recusa. */
export function targetName(name: string): string {
  const last = name.replace(/\/+$/, "").split(/[./]/).findLast((part) => part !== "" && part !== "*") ?? "dados";
  return last.replace(/[^\p{L}\p{N}_-]/gu, "_");
}

/** suggestTargets dá um nome a cada objeto e não deixa dois irem para o mesmo lugar. */
export function suggestTargets(names: string[]): Map<string, string> {
  const taken = new Set<string>();
  return new Map(
    names.map((name) => {
      let target = targetName(name);
      if (taken.has(target)) target = name.replace(/[^\p{L}\p{N}_-]+/gu, "_").replace(/^_+|_+$/g, "");
      for (let n = 2; taken.has(target); n++) target = `${targetName(name)}_${n}`;
      taken.add(target);
      return [name, target];
    }),
  );
}

export const suggestName = (source?: ConnectorBrief, destination?: ConnectorBrief) => (source && destination ? `${source.name} para ${destination.name}`.slice(0, 80).trim() : "");

/** Por que este pipeline não pode refletir exclusões, ou nada. As regras são as do servidor. */
export function cannotMirror(spec: PipelineSpec, destination?: DriverSpec): string | null {
  if (destination && !destination.capabilities.mirror_deletes) return `O ${destination.label} não sabe apagar o que uma carga não trouxe.`;
  if (spec.sync.mode === "continuous" && (spec.source_options.initial_copy === "skip" || spec.source_options.start === "latest")) return "Pede uma cópia do que já existe, e este pipeline só lê o que é novo.";
  const keyless = spec.streams.filter((s) => s.keys.length === 0).length;
  if (keyless > 0) return `Pede uma chave em cada item, e ${plural(keyless, "item está sem chave", "itens estão sem chave")}.`;
  return null;
}

/** toRequest transforma o rascunho no que o servidor espera. */
export function toRequest(spec: PipelineSpec, specs: StepSpec[], source?: DriverSpec, destination?: DriverSpec): PipelineSpec {
  const steps = cleanSteps(spec.steps, specs);
  const batch = spec.sync.mode === "batch";
  const sync: SyncSpec = {
    mode: spec.sync.mode,
    schedule: batch ? spec.sync.schedule || null : null,
    timezone: batch && spec.sync.schedule ? spec.sync.timezone || browserTimezone() : null,
    wait_first: batch && !!spec.sync.schedule && spec.sync.wait_first,
    mirror_deletes: spec.sync.mirror_deletes && cannotMirror(spec, destination) === null,
  };
  return {
    ...spec,
    name: spec.name.trim(),
    description: spec.description.trim(),
    streams: spec.streams.map((s) => ({ ...s, target: s.target.trim(), keys: keysAfter(s.keys, steps, s.source) })),
    steps,
    sync,
    source_options: source ? cleanValues(source.source_options, "source", spec.source_options) : spec.source_options,
    destination_options: destination ? cleanValues(destination.destination_options, "destination", spec.destination_options) : spec.destination_options,
  };
}

/** fromSaved abre um pipeline pronto no assistente, com as chaves pelo nome da entrada. */
export const fromSaved = (spec: PipelineSpec): PipelineSpec => ({ ...spec, streams: spec.streams.map((s) => ({ ...s, keys: keysBefore(s.keys, spec.steps, s.source) })) });
