import { expect, test } from "vitest";
import { createWorld } from "../../mock/world";
import type { Connector, Pipeline } from "./api-types";
import { layout, node } from "./graph";

const world = createWorld("normal");
const graph = layout(world.connectors as unknown as Connector[], world.pipelines as unknown as Pipeline[]);

test("cada peça tem um lugar e nenhuma fica por cima da outra", () => {
  for (const places of Object.values(graph.y)) {
    const list = [...places.values()].toSorted((a, b) => a - b);
    list.slice(1).forEach((y, i) => expect(y - list[i]!).toBeGreaterThanOrEqual(node.height));
    expect(list[0]!).toBeGreaterThanOrEqual(node.height / 2);
    expect(list.at(-1)!).toBeLessThanOrEqual(graph.height - node.height / 2);
  }
});

test("os pipelines da mesma entrada ficam juntos", () => {
  const order = graph.pipelines.map((p) => p.source.id);
  expect(order.filter((id, i) => id !== order[i - 1])).toHaveLength(new Set(order).size);
});

test("um mapa vazio não quebra", () => expect(layout([], []).height).toBe(node.height));
