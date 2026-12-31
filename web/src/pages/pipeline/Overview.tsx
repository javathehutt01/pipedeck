import { useState } from "react";
import { FlowChart, LagChart, ranges } from "../../charts/Throughput";
import { type Range, useCatalog, useLoads, useSamples } from "../../lib/api";
import type { Load, Pipeline, StreamStatus } from "../../lib/api-types";
import { bytes, capital, dateTime, duration, formatNumber, percent, plural } from "../../lib/format";
import { groupOf, isMoving, lagText, loadStates } from "../../lib/phase";
import { Ago, Button, Card, Choices, Count, Failure, Loading, Progress, Tag } from "../../ui/base";
import { Nothing } from "../../ui/PipelineList";

export function OverviewTab({ p }: { p: Pipeline }) {
  const [range, setRange] = useState<Range>("1h");
  const samples = useSamples(range, p.id);
  const batch = p.spec.sync.mode === "batch";
  const { status: s } = p;
  const lag = lagText(s.lag);
  return (
    <div className="stack wide">
      <Totals p={p} />
      <Card title="Vazão e atraso" actions={<Choices label="Período" value={range} change={setRange} options={ranges} />}>
        {isMoving(s.phase) && lag && !batch && <p className="muted">A mudança mais antiga ainda sem entrega espera há <strong>{lag}</strong>.</p>}
        {samples.error && !samples.data ? <Failure error={samples.error} retry={() => void samples.refetch()} /> : !samples.data ? <Loading rows={4} /> : (
          <div className="charts">
            <FlowChart samples={samples.data} stale={samples.isPlaceholderData} />
            {!batch && <LagChart samples={samples.data} stale={samples.isPlaceholderData} />}
          </div>
        )}
      </Card>
      <Streams p={p} />
      <Loads id={p.id} />
    </div>
  );
}

/** Totals mostra a conta que sempre fecha: tudo o que foi lido teve um fim. */
function Totals({ p }: { p: Pipeline }) {
  const t = p.status.totals;
  const ends: [string, number, string][] = [
    ["Entregues", t.delivered, "Chegaram ao destino"],
    ["Filtrados", t.filtered, "Uma etapa tirou"],
    ["Duplicados", t.duplicated, "Iguais ao anterior"],
    ["Recusados", t.rejected, "Foram para a fila de erros"],
  ];
  // Os lidos que ainda estão no caminho não têm fim. A tela diz isso em vez de parecer que sumiram.
  const onTheWay = t.read - t.delivered - t.filtered - t.duplicated - t.rejected;
  return (
    <Card title="Para onde foi cada registro" text={`${bytes(t.read_bytes)} lidos e ${bytes(t.written_bytes)} gravados desde o começo.`}>
      <dl className="totals">
        <div className="total-read"><dt>Lidos</dt><dd>{formatNumber(t.read)}</dd></div>
        <span className="equals" aria-hidden="true">=</span>
        {ends.map(([name, n, text], i) => (
          <div key={name} data-zero={n === 0 || undefined}>
            <dt>{i > 0 && <span className="plus" aria-hidden="true">+</span>}{name}</dt>
            <dd>{formatNumber(n)}</dd>
            <dd className="small muted">{text}</dd>
          </div>
        ))}
      </dl>
      {onTheWay > 0 && <p className="muted small">Mais {plural(onTheWay, "registro está", "registros estão")} no caminho agora.</p>}
      {t.resent > 0 && <p className="muted small">{plural(t.resent, "recusado foi reenviado e chegou", "recusados foram reenviados e chegaram")} ao destino.</p>}
    </Card>
  );
}

function Streams({ p }: { p: Pipeline }) {
  const driver = useCatalog().data?.drivers.find((d) => d.kind === p.source.kind);
  const [all, setAll] = useState(false);
  const many = capital(driver?.object_name_plural ?? "itens");
  const list = p.status.streams;
  if (list.length === 0) return null;
  const shown = all ? list : list.slice(0, 10);
  return (
    <Card title={many} flush>
      <table className="table">
        <thead><tr><th>Na entrada</th><th>Na saída</th><th>Cópia inicial</th><th className="num">Lidos</th><th className="num">Entregues</th><th className="num">Recusados</th></tr></thead>
        <tbody>
          {shown.map((s) => (
            <tr key={s.name}>
              <td className="main-cell"><code className="break strong">{s.name}</code></td>
              <td data-label="Na saída"><code className="break">{s.target}</code></td>
              <td data-label="Cópia inicial"><Copy s={s} working={groupOf(p.status.phase) === "running"} /></td>
              <td className="num" data-label="Lidos"><Count n={s.read} /></td>
              <td className="num" data-label="Entregues"><Count n={s.delivered} /></td>
              <td className="num" data-label="Recusados"><Count n={s.rejected} /></td>
            </tr>
          ))}
        </tbody>
      </table>
      {list.length > shown.length && <div className="more"><Button onClick={() => setAll(true)}>Mostrar mais {list.length - shown.length}</Button></div>}
    </Card>
  );
}

function Copy({ s, working }: { s: StreamStatus; working: boolean }) {
  if (s.copied) return <Tag state={{ label: "Terminou", tone: "ok", icon: "check" }} />;
  if (s.read === 0) return <span className="muted">Não começou</span>;
  if (s.expected === null) return <span className="muted">{working ? "Copiando" : "Pela metade"}</span>;
  // O total é uma estimativa da origem. Passar dele não é terminar.
  const part = Math.min(s.read, s.expected * 0.99);
  return (
    <span className="copying">
      <Progress part={part} whole={s.expected} label={`Cópia de ${s.name}`} />
      <span className="small muted">{percent(part, s.expected)} de cerca de <Count n={s.expected} /></span>
    </span>
  );
}

const triggers: Record<Load["trigger"], string> = { start: "Ao iniciar", schedule: "Pelo horário", person: "A pedido" };

function Loads({ id }: { id: string }) {
  const loads = useLoads(id);
  const [all, setAll] = useState(false);
  if (loads.error && !loads.data) return <Card title="Cargas"><Failure error={loads.error} retry={() => void loads.refetch()} /></Card>;
  if (!loads.data) return <Card title="Cargas"><Loading rows={3} /></Card>;
  if (loads.data.length === 0) return null;
  const shown = all ? loads.data : loads.data.slice(0, 6);
  return (
    <Card title="Cargas" text="Cada carga é uma leitura completa da entrada." flush>
      <table className="table">
        <thead><tr><th>Carga</th><th>Resultado</th><th>Começou</th><th className="num">Duração</th><th className="num">Entregues</th><th className="num">Recusados</th><th className="num">Apagados</th></tr></thead>
        <tbody>{shown.map((l) => <LoadRow key={l.number} l={l} />)}</tbody>
      </table>
      {loads.data.length > shown.length && <div className="more"><Button onClick={() => setAll(true)}>Mostrar mais {loads.data.length - shown.length}</Button></div>}
    </Card>
  );
}

function LoadRow({ l }: { l: Load }) {
  const end = l.ended_at ? Date.parse(l.ended_at) : Date.now();
  return (
    <tr>
      <td className="main-cell"><strong>Carga {l.number}</strong> <span className="muted small">{triggers[l.trigger]}</span>{l.message && <p className="small muted break">{l.message}</p>}</td>
      <td data-label="Resultado"><Tag state={loadStates[l.state]} /></td>
      <td data-label="Começou">{l.started_at ? <span title={dateTime(l.started_at)}><Ago at={l.started_at} /></span> : "Na fila"}</td>
      <td className="num" data-label="Duração">{l.started_at ? duration((end - Date.parse(l.started_at)) / 1000) : <Nothing />}</td>
      <td className="num" data-label="Entregues"><Count n={l.delivered} /></td>
      <td className="num" data-label="Recusados"><Count n={l.rejected} /></td>
      <td className="num" data-label="Apagados">{l.removed === null ? <Nothing /> : <Count n={l.removed} />}</td>
    </tr>
  );
}
