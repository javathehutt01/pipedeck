import type { ReactNode } from "react";
import type { Range } from "../lib/api";
import type { Sample } from "../lib/api-types";
import { byteRate, duration, rate } from "../lib/format";
import { LineChart, type Series } from "./LineChart";

export const ranges: { value: Range; label: string }[] = [
  { value: "15m", label: "15 min" },
  { value: "1h", label: "1 hora" },
  { value: "6h", label: "6 horas" },
  { value: "24h", label: "24 horas" },
  { value: "7d", label: "7 dias" },
  { value: "30d", label: "30 dias" },
];

const flow: Series[] = [
  { name: "Lidos", color: "read", value: (s) => s.read },
  { name: "Entregues", color: "delivered", value: (s) => s.delivered },
];
const data: Series[] = [
  { name: "Lidos", color: "read", value: (s) => s.read_bytes },
  { name: "Gravados", color: "delivered", value: (s) => s.written_bytes },
];
const lag: Series[] = [{ name: "Atraso", color: "read", value: (s) => s.lag_seconds }];
const rejected: Series[] = [{ name: "Recusados", color: "delivered", value: (s) => s.rejected }];

interface Props {
  samples?: Sample[];
  stale?: boolean;
  empty?: ReactNode;
}

export const FlowChart = (p: Props) => <LineChart title="Registros por segundo" series={flow} format={rate} {...p} />;
export const BytesChart = (p: Props) => <LineChart title="Dados por segundo" series={data} format={byteRate} unit="bytes" {...p} />;
export const LagChart = (p: Props) => <LineChart title="Atraso" series={lag} unit="time" format={(n) => (n === 0 ? "0 s" : duration(n))} empty="Nenhuma medida de atraso neste período." {...p} />;
export const RejectedChart = (p: Props) => <LineChart title="Recusados por segundo" series={rejected} format={rate} {...p} />;
