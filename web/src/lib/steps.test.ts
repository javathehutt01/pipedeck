import { describe, expect, test } from "vitest";
import { catalog } from "../../mock/catalog";
import type { ColumnInfo, Step } from "./api-types";
import { applyTemplate, cleanSteps, keysAfter, keysBefore, missing, newStep, summarize } from "./steps";

const spec = (kind: string) => catalog.steps.find((s) => s.kind === kind)!;
const step = (kind: string, config: Step["config"], patch: Partial<Step> = {}): Step => ({ id: "etapa-x", kind, streams: [], on_error: "reject", enabled: true, config, ...patch });
const column = (name: string): ColumnInfo => ({ name, type: "utf8", nullable: true, source_type: "text" }) as unknown as ColumnInfo;

describe("resumo de uma etapa", () => {
  test("um intervalo é lido como a pessoa fala", () => {
    const text = (value: string) => summarize(spec("validate"), step("validate", { rules: [{ column: "valor", rule: "range", value }] }));
    expect(text("0..1000000")).toBe("valor fica no intervalo de 0 a 1.000.000");
    expect(text("-1.5..2.5")).toBe("valor fica no intervalo de -1,5 a 2,5");
    expect(text("10..")).toBe("valor fica no intervalo a partir de 10");
    expect(text("..10")).toBe("valor fica no intervalo até 10");
  });

  test("um padrão com pontos não vira intervalo", () => {
    expect(summarize(spec("validate"), step("validate", { rules: [{ column: "placa", rule: "regex", value: "^A..$" }] }))).toBe("placa segue o padrão ^A..$");
  });

  test("sem configuração, a etapa conta o que faz", () => expect(summarize(spec("filter"), step("filter", {}))).toBe(spec("filter").summary));
});

test("uma etapa nova já vem com os valores de fábrica", () => {
  expect(newStep(spec("mask"), []).config).toEqual({ method: "hmac", keep_last: 4 });
  expect(newStep(spec("filter"), []).config).toEqual({ missing: "error", emit_delete: true });
});

test("um valor desligado de propósito vai para o servidor", () => {
  expect(cleanSteps([step("metadata", { source: false, time: true, checksum: "" })], catalog.steps)[0]!.config).toEqual({ source: false, time: true });
});

test("falta um valor obrigatório enquanto a linha está pela metade", () => {
  expect(missing(spec("validate"), step("validate", { rules: [{ column: "", rule: "required", value: "" }] })).map((p) => p.name)).toEqual(["rules"]);
  expect(missing(spec("validate"), step("validate", { rules: [{ column: "id", rule: "required", value: "" }] }))).toEqual([]);
});

describe("parâmetro que só vale às vezes", () => {
  const dedup = (config: Step["config"]) => step("dedup", { columns: ["id"], ignore: ["visto_em"], window: "24h", ...config });
  test("só vai ao servidor o que vale na escolha atual", () => {
    expect(cleanSteps([dedup({ mode: "key" })], catalog.steps)[0]!.config).toEqual({ mode: "key", ignore: ["visto_em"], window: "24h" });
    expect(cleanSteps([dedup({ mode: "event" })], catalog.steps)[0]!.config).toEqual({ mode: "event", columns: ["id"], window: "24h" });
    // Sem escolha, vale o valor de fábrica, que é a chave.
    expect(cleanSteps([dedup({})], catalog.steps)[0]!.config).not.toHaveProperty("columns");
  });
  test("o rascunho guarda o que a pessoa digitou", () => {
    const typed = dedup({ mode: "key" });
    cleanSteps([typed], catalog.steps);
    expect(typed.config.columns).toEqual(["id"]);
  });
  test("só é cobrado quando vale", () => {
    const names = (mode: string) => missing(spec("dedup"), step("dedup", { mode })).map((p) => p.name);
    expect(names("key")).toEqual([]);
    expect(names("event")).toEqual(["columns"]);
  });
  test("não entra no resumo", () => {
    expect(summarize(spec("dedup"), dedup({ mode: "key" }))).toBe("visto_em");
    expect(summarize(spec("dedup"), dedup({ mode: "event" }))).toBe("identificador do evento, id");
  });
});

describe("receitas", () => {
  const recipe = (id: string) => catalog.templates.find((t) => t.id === id)!;
  test("escolhe as colunas pelo nome e não mexe na chave", () => {
    const [mask] = applyTemplate(recipe("personal-data"), ["id", "cpf", "nome_mae", "valor", "email"].map(column), ["email"], catalog);
    expect(mask!.config).toEqual({ columns: ["cpf", "nome_mae"], method: "hmac" });
  });
  test("uma etapa sem coluna sai", () => {
    expect(applyTemplate(recipe("personal-data"), [column("valor")], [], catalog)).toEqual([]);
    expect(applyTemplate(recipe("cleanup"), [column("cidade")], [], catalog)[0]!.config).toEqual({ columns: { cidade: "trim" } });
  });
});

describe("chave com nome novo", () => {
  const steps = [step("rename", { columns: { id: "codigo" } }, { streams: ["pedidos"] }), step("rename", { columns: { codigo: "pedido_id" } })];
  test("segue o nome até a saída e volta", () => {
    expect(keysAfter(["id", "linha"], steps, "pedidos")).toEqual(["pedido_id", "linha"]);
    expect(keysBefore(["pedido_id", "linha"], steps, "pedidos")).toEqual(["id", "linha"]);
  });
  test("a troca de outro objeto e a desligada não valem", () => {
    expect(keysAfter(["id"], steps, "clientes")).toEqual(["id"]);
    expect(keysAfter(["id"], [{ ...steps[0]!, enabled: false }], "pedidos")).toEqual(["id"]);
  });
});
