import { readFileSync } from "node:fs";
import { describe, expect, test } from "vitest";

const css = readFileSync("src/styles/tokens.css", "utf8");
const block = (selector: string) => css.slice(css.indexOf(selector)).match(/\{([\s\S]*?)\n\}/)![1]!;
const read = (text: string) => Object.fromEntries([...text.matchAll(/--([\w-]+):\s*([^;]+);/g)].map((m) => [m[1]!, m[2]!.trim()]));
const base = read(block(":root {"));
const themes = { claro: { ...base, ...read(block('[data-theme="light"] {')) }, escuro: { ...base, ...read(block('[data-theme="dark"] {')) } };

function color(theme: Record<string, string>, name: string): string {
  const value = theme[name]!;
  const other = /^var\(--([\w-]+)\)$/.exec(value);
  return other ? color(theme, other[1]!) : value;
}
function light(hex: string) {
  const [r, g, b] = [1, 3, 5].map((i) => Number.parseInt(hex.slice(i, i + 2), 16) / 255).map((c) => (c <= 0.04045 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4)) as [number, number, number];
  return 0.2126 * r + 0.7152 * g + 0.0722 * b;
}
function contrast(a: string, b: string) {
  const [high, low] = [light(a), light(b)].toSorted((x, y) => y - x) as [number, number];
  return (high + 0.05) / (low + 0.05);
}

const places = ["source", "transform", "destination"];
const text: [string, string][] = [
  ...["paper", "mist", "sky", "hover-bg", "chosen", "neutral-bg"].flatMap((bg): [string, string][] => [["ink", bg], ["ink-2", bg]]),
  ["link", "paper"], ["link", "mist"], ["on-primary", "primary"], ["on-primary", "primary-hover"], ["ok-text", "ok-bg"], ["warn-text", "warn-bg"], ["bad-text", "bad-bg"], ["bad-text", "paper"], ["on-bad", "bad"], ["on-warn", "warn"],
  ["menu-text", "menu"], ["menu-text-2", "menu"], ["menu-text-2", "menu-raised"], ["menu-current-text", "menu-current"], ["menu-button-text", "menu-button"],
  ...places.flatMap((r): [string, string][] => [[`${r}-text`, `${r}-bg`], [`${r}-text`, "paper"], ["ink", `${r}-bg`], ["on-solid", `${r}-solid`]]),
];
const marks: [string, string][] = [["outline", "paper"], ["ok", "paper"], ["bad", "paper"], ["chart-read", "paper"], ["chart-delivered", "paper"], ["focus", "paper"], ...places.map((r): [string, string] => [`${r}-mark`, "paper"])];

describe.each(Object.entries(themes))("tema %s", (_, theme) => {
  test.each(text)("%s se lê sobre %s", (a, b) => expect(contrast(color(theme, a), color(theme, b))).toBeGreaterThanOrEqual(4.5));
  test.each(marks)("%s se vê sobre %s", (a, b) => expect(contrast(color(theme, a), color(theme, b))).toBeGreaterThanOrEqual(3));
});
