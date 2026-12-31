import type { Catalog } from "../src/lib/api-types.ts";
import data from "./catalog.json" with { type: "json" };

/** O catálogo do programa de verdade. `make types` escreve o arquivo, e um teste do programa falha quando ele fica para trás. */
export const catalog = data as unknown as Catalog;
