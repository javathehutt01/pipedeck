/** niceTicks escolhe marcas redondas para o eixo: 1, 2 ou 5 vezes uma potência de dez. */
export function niceTicks(max: number): number[] {
  if (!(max > 0)) return [0, 1];
  const rough = max / 4;
  const power = 10 ** Math.floor(Math.log10(rough));
  const size = [1, 2, 5, 10].map((m) => m * power).find((x) => x >= rough) ?? rough;
  const ticks: number[] = [];
  for (let i = 0; (i - 1) * size < max; i++) ticks.push(Number((i * size).toPrecision(12)));
  return ticks;
}

/** byteTicks faz o mesmo em potências de 1024, para o eixo dizer 2 MB, e não 1,9 MB. */
export function byteTicks(max: number): number[] {
  if (!(max > 0)) return [0, 1024];
  const unit = 1024 ** Math.max(0, Math.floor(Math.log2(max) / 10));
  return niceTicks(max / unit).map((t) => t * unit);
}

const timeUnits: [number, string][] = [[86_400, "d"], [3600, "h"], [60, "min"], [1, "s"]];
const timeUnit = (top: number) => timeUnits.find(([size]) => top >= size) ?? timeUnits.at(-1)!;

/** timeTicks divide um eixo de duração em segundos, minutos, horas ou dias inteiros. */
export function timeTicks(max: number): number[] {
  const [size] = timeUnit(max);
  return niceTicks(max / size).map((t) => t * size);
}

/** decimals diz quantas casas separam uma marca da outra. Com menos, duas marcas teriam o mesmo rótulo. */
const decimals = (step: number) => Math.min(6, Math.max(0, -Math.floor(Math.log10(step) + 1e-9)));
const label = (n: number, step: number) => n.toLocaleString("pt-BR", { maximumFractionDigits: decimals(step) });

/** axisRate e axisTimeSpan escrevem todas as marcas de um eixo na mesma unidade. */
export function axisRate(n: number, ticks: number[]): string {
  const step = ticks[1]!;
  const [size, name] = ticks.at(-1)! >= 1e6 ? [1e6, " mi"] : ticks.at(-1)! >= 1e4 ? [1e3, " mil"] : [1, ""];
  return n === 0 ? "0" : `${label(n / size, step / size)}${name}/s`;
}

export function axisTimeSpan(n: number, ticks: number[]): string {
  const [size, name] = timeUnit(ticks.at(-1)!);
  return n === 0 ? "0" : `${label(n / size, ticks[1]! / size)} ${name}`;
}

export interface Point {
  at: number;
  values: (number | null)[];
}

/** segments corta a linha onde faltou medida. Um buraco é um buraco, e não uma reta. */
export function segments(points: Point[], series: number): Point[][] {
  const known = points.filter((p) => p.values[series] !== null);
  if (known.length < 2) return known.length ? [known] : [];
  const gaps = known.slice(1).map((p, i) => p.at - known[i]!.at);
  const normal = gaps.toSorted((a, b) => a - b)[Math.floor(gaps.length / 2)]!;
  const output: Point[][] = [[known[0]!]];
  known.slice(1).forEach((p, i) => {
    if (gaps[i]! > normal * 4) output.push([]);
    output.at(-1)!.push(p);
  });
  return output;
}
