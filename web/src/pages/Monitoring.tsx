import { useState } from "react";
import { Link } from "wouter";
import { BytesChart, FlowChart, LagChart, ranges, RejectedChart } from "../charts/Throughput";
import { type Range, useOverview, usePipelines, useSamples } from "../lib/api";
import type { Pipeline } from "../lib/api-types";
import { byteRate, duration, rate } from "../lib/format";
import { groupOf, isMoving, lagText, stateOf } from "../lib/phase";
import { Card, Choices, Code, Count, Empty, Failure, Loading, PageHeader, Tag } from "../ui/base";
import { Nothing } from "../ui/PipelineList";
import { EventList } from "./pipeline/Activity";

/** Monitoring responde "está rápido o bastante?" para a plataforma inteira. */
export default function Monitoring() {
  const [range, setRange] = useState<Range>("1h");
  const overview = useOverview();
  const pipelines = usePipelines();
  const samples = useSamples(range);
  const error = overview.error ?? pipelines.error ?? samples.error;
  const lags = pipelines.data?.flatMap((p) => (isMoving(p.status.phase) && p.status.lag.seconds !== null ? [p.status.lag.seconds] : [])) ?? [];
  const o = overview.data;
  return (
    <>
      <PageHeader title="Monitoramento" text="Vazão, atraso e erros de toda a plataforma." />
      {error && (!o || !pipelines.data || !samples.data) ? (
        <Failure error={error} retry={() => { void overview.refetch(); void pipelines.refetch(); void samples.refetch(); }} />
      ) : !o || !pipelines.data ? <Loading rows={6} /> : (
        <div className="stack wide">
          <dl className="tiles">
            <div><dt>Entregues agora</dt><dd>{rate(o.rates.delivered)}</dd></div>
            <div><dt>Gravados agora</dt><dd>{byteRate(o.rates.written_bytes)}</dd></div>
            <div><dt>Maior atraso</dt><dd>{lags.length ? duration(Math.max(...lags)) : "Sem atraso"}</dd></div>
            <div><dt>Na fila de erros</dt><dd><Count n={o.dead_letters} /></dd></div>
            <div><dt>Workers ativos</dt><dd>{o.workers_online}</dd></div>
          </dl>
          <div className="toolbar"><Choices label="Período dos gráficos" value={range} change={setRange} options={ranges} /></div>
          <div className="chart-grid">
            {[FlowChart, BytesChart, LagChart, RejectedChart].map((Chart, i) => (
              <Card key={i}>{samples.isPending ? <Loading rows={4} /> : <Chart samples={samples.data} stale={samples.isPlaceholderData} />}</Card>
            ))}
          </div>
          <Speeds pipelines={pipelines.data} />
          <EventList link />
          <Card title="Levar para a sua ferramenta" text="O servidor e cada worker publicam métricas no formato do Prometheus.">
            <Code text="curl http://127.0.0.1:8090/metrics" />
            <p className="muted small">Para receber os rastros de cada entrega, inicie o Pipedeck com <code>OTEL_EXPORTER_OTLP_ENDPOINT</code>.</p>
          </Card>
        </div>
      )}
    </>
  );
}

function Speeds({ pipelines }: { pipelines: Pipeline[] }) {
  const list = pipelines.toSorted((a, b) => b.status.rates.delivered - a.status.rates.delivered);
  if (list.length === 0) return <Card title="Por pipeline"><Empty compact title="Nenhum pipeline ainda">Os números aparecem quando houver um.</Empty></Card>;
  return (
    <Card title="Por pipeline" flush>
      <table className="table">
        <thead><tr><th>Pipeline</th><th>Estado</th><th className="num">Lidos</th><th className="num">Entregues</th><th className="num">Gravados</th><th className="num">Atraso</th></tr></thead>
        <tbody>
          {list.map((p) => {
            const on = groupOf(p.status.phase) === "running";
            const r = p.status.rates;
            return (
              <tr key={p.id}>
                <td className="main-cell"><Link href={`/pipelines/${p.id}`} className="row-title break">{p.spec.name}</Link></td>
                <td data-label="Estado"><Tag state={stateOf(p)} /></td>
                <td className="num" data-label="Lidos">{on ? rate(r.read) : <Nothing />}</td>
                <td className="num" data-label="Entregues">{on ? rate(r.delivered) : <Nothing />}</td>
                <td className="num" data-label="Gravados">{on ? byteRate(r.written_bytes) : <Nothing />}</td>
                <td className="num" data-label="Atraso">{(on && lagText(p.status.lag)) || <Nothing />}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </Card>
  );
}
