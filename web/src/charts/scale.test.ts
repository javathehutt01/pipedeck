import { expect, test } from "vitest";
import { axisRate, axisTimeSpan, byteTicks, niceTicks, segments, timeTicks } from "./scale";

const tops = [0.3, 1, 1.7, 3.2, 47, 1_284, 18_420, 2_600_000];
test.each(tops)("o eixo até %s cobre o maior valor e não repete rótulo", (max) => {
  for (const [ticks, text] of [[niceTicks(max), axisRate], [timeTicks(max), axisTimeSpan]] as const) {
    expect(ticks.at(-1)!).toBeGreaterThanOrEqual(max);
    const labels = ticks.map((t) => text(t, ticks));
    expect(new Set(labels).size).toBe(labels.length);
  }
});

test("um eixo sem dado ainda tem duas marcas", () => {
  expect(niceTicks(0)).toEqual([0, 1]);
  expect(byteTicks(0)).toEqual([0, 1024]);
});

test("os bytes sobem em potências de 1024", () => expect(byteTicks(3 * 1024 ** 2).every((t) => t % 1024 ** 2 === 0)).toBe(true));

test("um buraco nas medidas corta a linha", () => {
  const at = [0, 10, 20, 90, 100].map((at) => ({ at, values: [1] }));
  expect(segments(at, 0).map((s) => s.length)).toEqual([3, 2]);
  expect(segments([{ at: 0, values: [null] }], 0)).toEqual([]);
});
