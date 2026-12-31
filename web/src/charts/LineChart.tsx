import { type ReactNode, useEffect, useId, useMemo, useRef, useState } from "react";
import type { Sample } from "../lib/api-types";
import { axisTime, byteRate, dateTime } from "../lib/format";
import { Button } from "../ui/base";
import { axisRate, axisTimeSpan, byteTicks, niceTicks, type Point, segments, timeTicks } from "./scale";

export interface Series {
  name: string;
  color: "read" | "delivered";
  value: (sample: Sample) => number | null;
}

interface Props {
  title: string;
  series: Series[];
  samples?: Sample[];
  format: (n: number) => string;
  unit?: "count" | "bytes" | "time";
  /** Enquanto o período novo chega, o desenho antigo fica, mais claro. */
  stale?: boolean;
  empty?: ReactNode;
}

const axes = {
  count: { ticks: niceTicks, label: axisRate },
  bytes: { ticks: byteTicks, label: (n: number) => (n === 0 ? "0" : byteRate(n)) },
  time: { ticks: timeTicks, label: axisTimeSpan },
};
const height = 216;
const margin = { top: 14, bottom: 28, left: 64, right: 14 };

/** LineChart desenha até duas séries no mesmo eixo, com leitura por ponteiro e teclado, e uma tabela igual. */
export function LineChart({ title, series, samples = [], format, unit = "count", stale, empty }: Props) {
  const id = useId();
  const box = useRef<HTMLElement>(null);
  const svg = useRef<SVGSVGElement>(null);
  const [width, setWidth] = useState(640);
  const [picked, setPicked] = useState<number | null>(null);
  const [table, setTable] = useState(false);

  // O desenho usa a largura real. Em tela estreita, a letra do eixo continua do mesmo tamanho.
  useEffect(() => {
    if (!box.current) return;
    const observer = new ResizeObserver(([entry]) => entry && setWidth(Math.max(240, Math.round(entry.contentRect.width))));
    observer.observe(box.current);
    return () => observer.disconnect();
  }, []);

  const points = useMemo<Point[]>(() => samples.map((s) => ({ at: Date.parse(s.at), values: series.map((x) => x.value(s)) })), [samples, series]);
  const from = points[0]?.at ?? 0;
  const span = Math.max(1, (points.at(-1)?.at ?? 1) - from);
  const { ticks, x, y } = useMemo(() => {
    const max = points.reduce((m, p) => p.values.reduce<number>((a, v) => Math.max(a, v ?? 0), m), 0);
    const list = axes[unit].ticks(max);
    const top = list.at(-1)!;
    return {
      ticks: list,
      x: (at: number) => margin.left + ((at - from) / span) * (width - margin.left - margin.right),
      y: (v: number) => height - margin.bottom - (v / top) * (height - margin.top - margin.bottom),
    };
  }, [points, from, span, width, unit]);

  const hasData = points.length > 1 && points.some((p) => p.values.some((v) => v !== null));
  const locate = (clientX: number) => {
    const r = svg.current!.getBoundingClientRect();
    const at = from + ((clientX - r.left - margin.left) / (width - margin.left - margin.right)) * span;
    let best = 0;
    for (let i = 1; i < points.length; i++) if (Math.abs(points[i]!.at - at) < Math.abs(points[best]!.at - at)) best = i;
    setPicked(best);
  };
  const p = picked === null ? undefined : points[Math.min(picked, points.length - 1)];
  const marks = (width < 460 ? [0, 0.5, 1] : [0, 0.25, 0.5, 0.75, 1]).map((f) => from + f * span);
  const text = (v: number | null | undefined) => (v === null || v === undefined ? "sem medida" : format(v));

  return (
    <figure className="chart" ref={box} data-stale={stale || undefined}>
      <figcaption>
        <span className="chart-title" id={id}>{title}</span>
        {series.length > 1 && (
          <span className="legend">
            {series.map((s) => <span key={s.name}><i data-series={s.color} />{s.name}</span>)}
          </span>
        )}
        {hasData && <Button small tone="quiet" icon={table ? "monitoring" : "table"} aria-pressed={table} onClick={() => setTable(!table)}>{table ? "Ver gráfico" : "Ver tabela"}</Button>}
      </figcaption>
      {!hasData ? (
        <p className="chart-empty muted">{empty ?? "O gráfico aparece depois das primeiras medidas."}</p>
      ) : table ? (
        <div className="chart-table" tabIndex={0} role="region" aria-labelledby={id}>
          <table>
            <thead><tr><th>Hora</th>{series.map((s) => <th key={s.name} className="num">{s.name}</th>)}</tr></thead>
            <tbody>
              {points.toReversed().map((q) => (
                <tr key={q.at}><td>{dateTime(q.at)}</td>{q.values.map((v, i) => <td key={series[i]!.name} className="num">{text(v)}</td>)}</tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : (
        <div className="plot">
          <svg
            ref={svg}
            viewBox={`0 0 ${width} ${height}`}
            width={width}
            height={height}
            role="application"
            aria-roledescription="gráfico"
            aria-label={`${title}. Use as setas para ler cada ponto.`}
            tabIndex={0}
            onPointerMove={(e) => locate(e.clientX)}
            onPointerLeave={() => setPicked(null)}
            onBlur={() => setPicked(null)}
            onFocus={() => setPicked((i) => i ?? points.length - 1)}
            onKeyDown={(e) => {
              if (e.key !== "ArrowLeft" && e.key !== "ArrowRight") return;
              e.preventDefault();
              setPicked((i) => Math.min(points.length - 1, Math.max(0, (i ?? points.length) + (e.key === "ArrowLeft" ? -1 : 1))));
            }}
          >
            {ticks.map((t) => (
              <g key={t}>
                <line x1={margin.left} x2={width - margin.right} y1={y(t)} y2={y(t)} className="grid" />
                <text x={margin.left - 10} y={y(t) + 4} textAnchor="end">{axes[unit].label(t, ticks)}</text>
              </g>
            ))}
            {marks.map((t, i) => (
              <text key={t} x={x(t)} y={height - 6} textAnchor={i === 0 ? "start" : i === marks.length - 1 ? "end" : "middle"}>{axisTime(t, span)}</text>
            ))}
            {series.map((s, i) => segments(points, i).map((part, j) => {
              const line = part.map((q, k) => `${k ? "L" : "M"}${x(q.at).toFixed(1)} ${y(q.values[i]!).toFixed(1)}`).join("");
              return (
                <g key={`${s.name}${j}`} data-series={s.color}>
                  {series.length === 1 && part.length > 1 && <path className="area" d={`${line}L${x(part.at(-1)!.at).toFixed(1)} ${y(0)}L${x(part[0]!.at).toFixed(1)} ${y(0)}Z`} />}
                  <path className="line" d={line} />
                </g>
              );
            }))}
            {p && (
              <g>
                <line x1={x(p.at)} x2={x(p.at)} y1={margin.top} y2={height - margin.bottom} className="crosshair" />
                {series.map((s, i) => p.values[i] !== null && <circle key={s.name} data-series={s.color} cx={x(p.at)} cy={y(p.values[i]!)} r="5" />)}
              </g>
            )}
          </svg>
          {p && (
            <div className="readout" role="status" style={x(p.at) > width / 2 ? { right: width - x(p.at) + 12 } : { left: x(p.at) + 12 }}>
              <span className="muted">{dateTime(p.at)}</span>
              {series.map((s, i) => <span key={s.name}><i data-series={s.color} /><strong>{text(p.values[i])}</strong> {series.length > 1 && s.name.toLowerCase()}</span>)}
            </div>
          )}
        </div>
      )}
    </figure>
  );
}
