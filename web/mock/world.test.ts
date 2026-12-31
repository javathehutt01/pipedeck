import { describe, expect, it } from "vitest";
import type { Field } from "../src/lib/api-types";
import { catalog } from "./catalog";
import { createWorld } from "./world";

const driver = (kind: string) => catalog.drivers.find((d) => d.kind === kind)!;

/** Um exemplo com um campo que não existe provaria uma tela que ninguém vê. */
function strange(values: Record<string, string>, fields: Field[]): string[] {
  return Object.entries(values).flatMap(([name, value]) => {
    const field = fields.find((f) => f.name === name);
    if (!field) return [`${name} não existe`];
    return field.choices.length > 0 && !field.choices.some((c) => c.value === value) ? [`${name} não aceita ${value}`] : [];
  });
}

describe("os exemplos só usam o que o programa tem", () => {
  for (const scenario of ["normal", "calmo", "apagando", "limpeza"] as const) {
    const world = createWorld(scenario);
    it.each(world.connectors.map((c) => [c.name, c] as const))(`${scenario}: conector %s`, (_, c) => {
      const { fields, roles } = driver(c.kind);
      expect(strange(c.config, fields.filter((f) => !f.secret))).toEqual([]);
      expect(c.secrets.filter((name) => !fields.some((f) => f.secret && f.name === name))).toEqual([]);
      expect(roles).toContain(c.role);
    });
    it.each(world.pipelines.map((p) => [p.spec.name, p] as const))(`${scenario}: pipeline %s`, (_, p) => {
      const [source, destination] = [driver(p.source.kind), driver(p.destination.kind)];
      expect(strange(p.spec.source_options, source.source_options)).toEqual([]);
      expect(strange(p.spec.destination_options, destination.destination_options)).toEqual([]);
      for (const s of p.spec.steps) {
        const step = catalog.steps.find((x) => x.kind === s.kind);
        expect(Object.keys(s.config).filter((name) => !step?.params.some((x) => x.name === name)), s.kind).toEqual([]);
      }
      if (p.spec.sync.mirror_deletes) expect(destination.capabilities.mirror_deletes).toBe(true);
    });
  }
});
