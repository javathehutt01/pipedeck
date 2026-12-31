import type { Catalog, ColumnInfo, ObjectInfo, Param, Step, StepSpec, Template } from "./api-types";
import { words } from "./format";
import { show } from "./json";

export type Rule = { column: string; rule: string; value: string };

let counter = 0;
/** newId dá um nome curto à etapa. O servidor usa o mesmo nome na prévia e nos erros. */
export function newId(taken: Step[] = []): string {
  let id = "";
  do id = `etapa-${++counter}`;
  while (taken.some((s) => s.id === id));
  return id;
}

export const isEmpty = (v: unknown): boolean =>
  v === undefined || v === null || v === "" || (Array.isArray(v) ? v.length === 0 : typeof v === "object" && v.constructor === Object && Object.keys(v).length === 0);

export function newStep(spec: StepSpec, taken: Step[]): Step {
  const config: Record<string, unknown> = {};
  for (const p of spec.params) if (!isEmpty(p.default)) config[p.name] = structuredClone(p.default);
  return { id: newId(taken), kind: spec.kind, streams: [], on_error: "reject", enabled: true, config };
}

/** paramsOf lista os parâmetros que valem com a configuração atual. É a regra de `appliesTo`, para uma etapa. */
export function paramsOf(spec: StepSpec, config: Step["config"]): Param[] {
  const valueOf = (name: string) => (isEmpty(config[name]) ? spec.params.find((p) => p.name === name)?.default : config[name]);
  return spec.params.filter((p) => !p.when || p.when.values.includes(String(valueOf(p.when.field) ?? "")));
}

/**
 * cleanSteps tira o que não vale, os campos vazios e as linhas pela metade antes de mandar para o servidor.
 * O rascunho guarda tudo, para a pessoa poder voltar atrás em uma escolha.
 */
export function cleanSteps(steps: Step[], specs: StepSpec[]): Step[] {
  return steps.map((s) => ({
    ...s,
    config: Object.fromEntries(
      Object.entries(s.config)
        .filter(([k]) => !hidden(specs.find((x) => x.kind === s.kind), s, k))
        .map(([k, v]): [string, unknown] => [k, isRules(v) ? v.filter((r) => r.column.trim() !== "" && r.rule !== "") : v])
        .filter(([, v]) => !isEmpty(v)),
    ),
  }));
}

const hidden = (spec: StepSpec | undefined, step: Step, name: string) =>
  spec !== undefined && spec.params.some((p) => p.name === name) && !paramsOf(spec, step.config).some((p) => p.name === name);

const isRules = (v: unknown): v is Rule[] => Array.isArray(v) && v.length > 0 && typeof v[0] === "object" && v[0] !== null && "rule" in v[0];

/** missing lista os parâmetros obrigatórios sem valor. */
export function missing(spec: StepSpec, step: Step): Param[] {
  const config = cleanSteps([step], [spec])[0]!.config;
  return paramsOf(spec, step.config).filter((p) => p.required && isEmpty(config[p.name]));
}

/** ruleValue lê um intervalo como a pessoa fala: "0..1000" vira "de 0 a 1.000". */
function ruleValue(value: string): string {
  const range = /^\s*(-?[\d.]*?)\s*\.\.\s*(-?\d[\d.]*)?\s*$/.exec(value);
  if (!range) return value;
  const [from, to] = [range[1], range[2]].map((n) => (n ? Number(n).toLocaleString("pt-BR", { maximumFractionDigits: 20 }) : ""));
  return from && to ? `de ${from} a ${to}` : from ? `a partir de ${from}` : `até ${to}`;
}
const labelOf = (p: Param, value: string) => p.choices.find((c) => c.value === value)?.label ?? value;
const lower = (text: string) => (/^[A-ZÀ-Ü][a-zà-ü ]/.test(text) ? text.charAt(0).toLowerCase() + text.slice(1) : text);

/** summarize conta em uma linha o que a etapa faz com a configuração atual. */
export function summarize(spec: StepSpec, step: Step): string {
  const parts = paramsOf(spec, step.config).flatMap((p): string[] => {
    const v = step.config[p.name];
    if (isEmpty(v)) return [];
    switch (p.kind) {
      case "columns": return [words(v as string[])];
      case "pairs":
        return Object.entries(v as Record<string, unknown>).map(([k, x]) => (p.choices.length ? `${k}: ${lower(labelOf(p, String(x)))}` : `${k} → ${show(x)}`));
      case "rules": return (v as Rule[]).filter((r) => r.column).map((r) => `${r.column} ${lower(labelOf(p, r.rule))}${r.value ? ` ${ruleValue(r.value)}` : ""}`);
      case "expression": case "sql": return [String(v)];
      case "select": return p.required || v !== p.default ? [lower(labelOf(p, String(v)))] : [];
      case "text": return p.required ? [String(v)] : [];
      default: return [];
    }
  });
  return parts.length ? parts.join(", ") : spec.summary;
}

/**
 * applyTemplate troca `"$columns"` pelas colunas de texto cujo nome combina com as pistas da receita.
 * Uma etapa que ficou sem coluna sai.
 */
export function applyTemplate(template: Template, columns: ColumnInfo[], keys: string[], catalog: Catalog): Step[] {
  const names = columns.filter((c) => !keys.includes(c.name) && matches(c.name, template.hints)).map((c) => c.name);
  const steps: Step[] = [];
  for (const t of template.steps) {
    const config: Record<string, unknown> = {};
    let empty = false;
    for (const [k, v] of Object.entries(t.config)) {
      const kind = catalog.steps.find((s) => s.kind === t.kind)?.params.find((p) => p.name === k)?.kind;
      if (v === "$columns") {
        empty ||= names.length === 0;
        config[k] = names;
      } else if (typeof v === "string" && v.startsWith("$columns:")) {
        empty ||= names.length === 0;
        config[k] = Object.fromEntries(names.map((n) => [n, v.slice("$columns:".length)]));
      } else if (kind === "pairs" && typeof v === "object" && v !== null && "$columns" in v) {
        empty ||= names.length === 0;
        config[k] = Object.fromEntries(names.map((n) => [n, (v as Record<string, unknown>).$columns]));
      } else config[k] = structuredClone(v);
    }
    if (!empty) steps.push({ id: newId(steps), kind: t.kind, streams: [], on_error: "reject", enabled: true, config });
  }
  return steps;
}

function matches(name: string, hints: string[]) {
  const n = name.toLowerCase();
  return hints.some((h) => n === h || n.split("_").includes(h));
}

/** columnsOf junta as colunas dos objetos em que uma etapa vale, sem repetir nome. */
export function columnsOf(objects: ObjectInfo[], streams: string[]): ColumnInfo[] {
  const seen = new Map<string, ColumnInfo>();
  for (const o of objects) if (streams.includes(o.name)) for (const c of o.columns) if (!seen.has(c.name)) seen.set(c.name, c);
  return [...seen.values()];
}

/** renames lê as trocas de nome de coluna que valem para um objeto, na ordem. */
function renames(steps: Step[], stream: string): Record<string, unknown>[] {
  return steps
    .filter((s) => s.kind === "rename" && s.enabled && (s.streams.length === 0 || s.streams.includes(stream)))
    .flatMap((s) => Object.values(s.config).filter((v): v is Record<string, unknown> => typeof v === "object" && v !== null && !Array.isArray(v)));
}

/** keysAfter diz como a chave se chama no destino. Renomear uma coluna vale também para a chave. */
export const keysAfter = (keys: string[], steps: Step[], stream: string): string[] =>
  renames(steps, stream).reduce<string[]>((names, map) => names.map((n) => (typeof map[n] === "string" && map[n] !== "" ? (map[n] as string) : n)), keys);

/** keysBefore faz o caminho de volta: o nome da chave na entrada, para abrir um pipeline pronto no assistente. */
export const keysBefore = (keys: string[], steps: Step[], stream: string): string[] =>
  renames(steps, stream).reduceRight<string[]>((names, map) => names.map((n) => Object.entries(map).find(([, to]) => to === n)?.[0] ?? n), keys);
