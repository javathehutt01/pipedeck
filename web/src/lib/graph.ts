import type { Connector, Pipeline } from "./api-types";

export const node = { height: 76, gap: 16 };

export interface Graph {
  sources: Connector[];
  pipelines: Pipeline[];
  destinations: Connector[];
  height: number;
  /** O meio de cada peça na vertical, por coluna. */
  y: Record<"source" | "pipeline" | "destination", Map<string, number>>;
}

function column(ids: string[], height: number): Map<string, number> {
  const total = ids.length * (node.height + node.gap) - node.gap;
  const top = (height - total) / 2;
  return new Map(ids.map((id, i) => [id, top + i * (node.height + node.gap) + node.height / 2]));
}

/**
 * layout põe perto quem está ligado. Os pipelines ficam juntos por entrada, e cada saída fica na altura média dos
 * pipelines que chegam nela. Assim as linhas se cruzam menos. Um conector sem uso vai para o fim.
 */
export function layout(connectors: Connector[], all: Pipeline[]): Graph {
  const byName = <T extends { name: string }>(a: T, b: T) => a.name.localeCompare(b.name);
  const used = (c: Connector) => all.some((p) => p.source.id === c.id || p.destination.id === c.id);
  const usedFirst = (a: Connector, b: Connector) => Number(used(b)) - Number(used(a));
  const sources = connectors.filter((c) => c.role === "source").toSorted((a, b) => usedFirst(a, b) || byName(a, b));
  const sourceAt = new Map(sources.map((c, i) => [c.id, i]));
  const pipelines = all.toSorted((a, b) => (sourceAt.get(a.source.id) ?? 0) - (sourceAt.get(b.source.id) ?? 0) || byName(a.destination, b.destination) || byName(a.spec, b.spec));
  const mean = (c: Connector) => {
    const rows = pipelines.flatMap((p, i) => (p.destination.id === c.id ? [i] : []));
    return rows.reduce((a, b) => a + b, 0) / Math.max(1, rows.length);
  };
  const destinations = connectors.filter((c) => c.role === "destination").toSorted((a, b) => usedFirst(a, b) || mean(a) - mean(b) || byName(a, b));
  const rows = Math.max(sources.length, pipelines.length, destinations.length, 1);
  const height = rows * (node.height + node.gap) - node.gap;
  const ids = (list: { id: string }[]) => list.map((x) => x.id);
  return { sources, pipelines, destinations, height, y: { source: column(ids(sources), height), pipeline: column(ids(pipelines), height), destination: column(ids(destinations), height) } };
}
