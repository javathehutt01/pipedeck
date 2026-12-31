import { expect, test } from "vitest";
import { catalog } from "../../mock/catalog";
import type { Field } from "./api-types";
import { cleanValues, emptySpec, fromSaved, inMode, missingFields, suggestTargets, toRequest, withSource } from "./spec";

const field = (name: string, patch: Partial<Field> = {}) => ({ name, label: name, kind: "text", required: false, default: "", help: "", secret: false, ...patch }) as Field;

test("um campo escondido não vai com o valor antigo", () => {
  const fields = [field("auth", { default: "senha" }), field("chave", { required: true, when: { field: "auth", values: ["chave"] } })];
  expect(cleanValues(fields, "source", { auth: "senha", chave: "velha" })).toEqual({ auth: "senha" });
  expect(missingFields(fields, "source", {})).toEqual({});
  expect(missingFields(fields, "source", { auth: "chave" })).toEqual({ chave: "Preencha chave." });
});

test("um segredo já guardado não é pedido de novo", () => {
  const fields = [field("password", { required: true, secret: true })];
  expect(missingFields(fields, "source", {}, ["password"])).toEqual({});
});

test("dois objetos nunca vão para o mesmo lugar", () => {
  const targets = suggestTargets(["public.pedidos", "arquivo.pedidos", "vendas/2026/*", "pedidos"]);
  expect(targets.get("public.pedidos")).toBe("pedidos");
  expect(targets.get("arquivo.pedidos")).toBe("arquivo_pedidos");
  expect(targets.get("vendas/2026/*")).toBe("2026");
  expect(new Set(targets.values()).size).toBe(4);
});

test("em tempo real a agenda não vai no pedido", () => {
  const spec = { ...emptySpec(), name: " Pedidos ", sync: { mode: "continuous" as const, schedule: "0 2 * * *", timezone: "UTC", wait_first: true, mirror_deletes: true } };
  expect(toRequest(spec, catalog.steps)).toMatchObject({ name: "Pedidos", sync: { mode: "continuous", schedule: null, timezone: null, wait_first: false, mirror_deletes: true } });
});

test("refletir exclusões só vai no pedido quando o servidor aceita", () => {
  const driver = (kind: string) => catalog.drivers.find((d) => d.kind === kind)!;
  const stream = { source: "public.pedidos", target: "pedidos", keys: ["id"], cursor: null };
  const base = { ...emptySpec(), streams: [stream] as ReturnType<typeof emptySpec>["streams"] };
  const spec = { ...base, sync: { ...base.sync, mirror_deletes: true } };
  const sent = (s: typeof spec, kind = "postgres") => toRequest(s, catalog.steps, driver("postgres"), driver(kind)).sync.mirror_deletes;
  expect(sent(spec)).toBe(true);
  expect(sent({ ...spec, streams: [{ ...stream, keys: [] }] as typeof spec.streams })).toBe(false);
  expect(sent({ ...spec, source_options: { initial_copy: "skip" } })).toBe(false);
  // No batch, a carga sempre lê tudo.
  expect(sent({ ...spec, sync: { ...spec.sync, mode: "batch" as never }, source_options: { initial_copy: "skip" } })).toBe(true);
  expect(sent(spec, "s3")).toBe(false);
});

test("refletir exclusões só começa ligada em quem lê o log de um banco", () => {
  const driver = (kind: string) => catalog.drivers.find((d) => d.kind === kind)!;
  const { sync } = emptySpec();
  expect(withSource(sync, "a", driver("postgres")).sync.mirror_deletes).toBe(true);
  expect(withSource({ ...sync, mirror_deletes: true }, "b", driver("kafka")).sync.mirror_deletes).toBe(false);
  expect(inMode({ ...sync, mirror_deletes: true }, "batch", driver("postgres")).mirror_deletes).toBe(false);
});

test("abrir e salvar um pipeline sem mexer não muda a chave", () => {
  const saved = { ...emptySpec(), streams: [{ ...emptySpec().streams[0], source: "public.pedidos", target: "pedidos", keys: ["codigo"] }], steps: [{ id: "a", kind: "rename", streams: [], on_error: "reject" as const, enabled: true, config: { columns: { id: "codigo" } } }] } as ReturnType<typeof emptySpec>;
  expect(fromSaved(saved).streams[0]!.keys).toEqual(["id"]);
  expect(toRequest(fromSaved(saved), catalog.steps, catalog.drivers[0], catalog.drivers[0]).streams[0]!.keys).toEqual(["codigo"]);
});
