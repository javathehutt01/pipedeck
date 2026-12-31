// Um motor de mentira, com o bastante das etapas para a prévia reagir ao que a pessoa escreve.
import { createHash } from "node:crypto";
import type { Preview, RecordPair, Step, StepReport } from "../src/lib/api-types.ts";
import { tablesOf } from "./world.ts";

type Row = Record<string, unknown>;
type Result = { row: Row } | { out: "filtered" | "rejected"; reason: string };

const text = (v: unknown) => (typeof v === "string" ? v : v === null || v === undefined ? "" : String(v));
const cleaners: Record<string, (v: string) => string> = { trim: (v) => v.trim(), lower: (v) => v.toLowerCase(), upper: (v) => v.toUpperCase(), no_accents: (v) => v.normalize("NFD").replace(/\p{M}/gu, ""), digits: (v) => v.replace(/\D/g, ""), email: (v) => v.trim().toLowerCase(), cpf: (v) => v.replace(/\D/g, "") };

class Invalid extends Error {}

/** value entende `coluna`, número, texto e uma conta de + - * /. É o que os exemplos da tela usam. */
function value(expression: string, row: Row): unknown {
  const t = expression.trim();
  const upper = /^(upper|lower)\((\w+)\)$/i.exec(t);
  if (upper) return upper[1]!.toLowerCase() === "upper" ? text(value(upper[2]!, row)).toUpperCase() : text(value(upper[2]!, row)).toLowerCase();
  const math = /^(.+?)\s*([*+/-])\s*([\w.]+)$/.exec(t);
  if (math && !/^'.*'$/.test(t)) {
    const [a, b] = [Number(value(math[1]!, row)), Number(value(math[3]!, row))];
    const r = math[2] === "*" ? a * b : math[2] === "+" ? a + b : math[2] === "-" ? a - b : a / b;
    return Number.isFinite(r) ? Math.round(r * 100) / 100 : null;
  }
  if (/^'.*'$/.test(t)) return t.slice(1, -1);
  if (/^-?\d+(\.\d+)?$/.test(t)) return Number(t);
  if (!(t in row)) throw new Invalid(`A coluna ${t} não existe aqui.`);
  return row[t];
}

function passes(expression: string, row: Row): boolean {
  return expression.split(/\s+and\s+/i).every((part) => {
    const m = /^(.+?)\s*(<>|!=|<=|>=|=|<|>)\s*(.+)$/.exec(part.trim());
    if (!m) throw new Invalid("Escreva uma condição, como status = 'pago'.");
    const [a, b] = [value(m[1]!, row), value(m[3]!, row)] as [never, never];
    return { "=": a === b, "<>": a !== b, "!=": a !== b, "<": a < b, ">": a > b, "<=": a <= b, ">=": a >= b }[m[2]!]!;
  });
}

function apply(step: Step, row: Row): Result {
  const c = step.config as Record<string, never>;
  const next = { ...row };
  const columns = (Array.isArray(c.columns) ? c.columns : []) as string[];
  const pairs = Object.entries((!Array.isArray(c.columns) && c.columns ? c.columns : {}) as Record<string, string>);
  switch (step.kind) {
    case "mask":
      for (const k of columns) if (k in next && next[k] !== null) next[k] = c.method === "redact" ? "***" : c.method === "partial" ? "*".repeat(8) + text(next[k]).slice(-Number(c.keep_last ?? 4)) : createHash("sha256").update(text(next[k])).digest("hex").slice(0, 24);
      return { row: next };
    case "normalize":
      for (const [k, how] of pairs) if (typeof next[k] === "string") next[k] = cleaners[how]?.(next[k]) ?? next[k];
      return { row: next };
    case "default":
      for (const [k, v] of pairs) if (next[k] === null || next[k] === "" || next[k] === undefined) next[k] = v;
      return { row: next };
    case "rename":
      return { row: Object.fromEntries(Object.entries(next).map(([k, v]) => [pairs.find(([from]) => from === k)?.[1] ?? k, v])) };
    case "select":
      return { row: Object.fromEntries(Object.entries(next).filter(([k]) => columns.includes(k) === (c.mode !== "drop"))) };
    case "compute":
      return { row: { ...next, [text(c.column)]: value(text(c.expression), row) } };
    case "cast":
      for (const [k, to] of pairs) if (k in next && next[k] !== null) {
        const n = Number(next[k]);
        if (/^(int|double|decimal)/.test(to) && !Number.isFinite(n)) return { out: "rejected", reason: `A coluna ${k} não é um número.` };
        next[k] = /^(int|double|decimal)/.test(to) ? n : to === "string" ? text(next[k]) : next[k];
      }
      return { row: next };
    case "filter":
      return passes(text(c.expression), row) ? { row: next } : { out: "filtered", reason: `Não atende a ${text(c.expression)}.` };
    case "validate":
      for (const r of (c.rules ?? []) as { column: string; rule: string; value: string }[]) {
        const v = row[r.column];
        const [low, high] = r.value.split("..").map(Number) as [number, number];
        const good = r.rule === "required" ? v !== null && v !== "" && v !== undefined : r.rule === "range" ? Number(v) >= low && Number(v) <= high : r.rule === "in" ? r.value.split(",").map((x) => x.trim()).includes(text(v)) : r.rule === "email" ? text(v).includes("@") : true;
        if (!good) return { out: "rejected", reason: `A coluna ${r.column} não segue a regra.` };
      }
      return { row: next };
    case "metadata":
      if (c.source !== false) next._pipedeck_source = "0/1A3F2C10";
      if (c.time !== false) next._pipedeck_ts = new Date().toISOString();
      if (c.checksum !== false) next._pipedeck_checksum = createHash("sha256").update(JSON.stringify(row)).digest("hex").slice(0, 16);
      return { row: next };
    default:
      return { row: next };
  }
}

export function preview(source: string, stream: string, steps: Step[], limit = 20): Preview {
  const table = tablesOf(source).find((t) => t.name === stream);
  const rows = table ? Array.from({ length: Math.min(limit, 20) }, (_, i) => table.row(i)) : [];
  const active = steps.filter((s) => s.enabled && (s.streams.length === 0 || s.streams.includes(stream)));
  const reports: StepReport[] = active.map((s) => ({ step_id: s.id, entered: 0, changed: 0, filtered: 0, duplicated: 0, rejected: 0, error: null }));
  const records: RecordPair[] = [];
  for (const [i, before] of rows.entries()) {
    let row: Row = before;
    let end: { out: "filtered" | "rejected"; reason: string } | null = null;
    for (const [j, step] of active.entries()) {
      const report = reports[j]!;
      if (report.error) break;
      report.entered++;
      try {
        const r = apply(step, row);
        if ("out" in r) {
          report[r.out]++;
          end = r;
          break;
        }
        if (JSON.stringify(r.row) !== JSON.stringify(row)) report.changed++;
        row = r.row;
      } catch (error) {
        report.error = error instanceof Invalid ? error.message : "A expressão não é válida.";
        break;
      }
    }
    records.push({ stream, op: "insert", before, after: end ? null : row, outcome: end?.out ?? "delivered", reason: end?.reason ?? "", at: new Date(Date.now() - i * 1_000).toISOString() });
  }
  return { records, columns_before: table?.columns ?? [], columns_after: table?.columns ?? [], steps: reports, took_micros: 380 + active.length * 210 };
}
