import { expect, test } from "vitest";
import { catalog } from "../../mock/catalog";
import { createWorld } from "../../mock/world";
import type { Connector } from "./api-types";
import { fieldLabel, fieldValue, relevant } from "./audit";

const connectors = createWorld("normal").connectors as unknown as Connector[];

test("o campo aparece com o nome que a tela usa", () => {
  expect(fieldLabel("sync.mode")).toBe("Modo");
  expect(fieldLabel("steps.2.config.method", catalog)).toBe("Etapa 2, método");
  expect(fieldLabel("streams.1.target")).toBe("Tabela 1, no destino");
  expect(fieldLabel("host", catalog)).toBe("Endereço");
  expect(fieldLabel("campo_novo", catalog)).toBe("campo_novo");
});

test("o valor aparece como a pessoa o conhece", () => {
  expect(fieldValue("source_id", "con-loja", catalog, connectors)).toBe("Loja, produção");
  expect(fieldValue("source_id", "apagado", catalog, connectors)).toBe("apagado");
  expect(fieldValue("steps.1.kind", "mask", catalog)).toBe("Mascarar dado pessoal");
  expect(fieldValue("streams.1.keys", '["id","loja"]')).toBe("id, loja");
  expect(fieldValue("steps.1.config.columns", '["id","lo…')).toBe('["id","lo…');
  expect(fieldValue("role", "viewer")).toBe("Leitor");
  // O banco da pessoa se chama batch. Ele não é um modo.
  expect(fieldValue("database", "batch", catalog)).toBe("batch");
});

test("a criação mostra só o que alguém escolheu, e a mudança mostra tudo", () => {
  const change = (field: string, before: string, after: string) => ({ field, before, after });
  expect(relevant([change("name", "", "Loja"), change("description", "", ""), change("limits.read_bytes_per_second", "", "0"), change("steps.1.id", "", "etapa-1")]).map((c) => c.field)).toEqual(["name"]);
  expect(relevant([change("name", "Loja", "Loja 2"), change("sync.mirror_deletes", "true", "false")])).toHaveLength(2);
});
