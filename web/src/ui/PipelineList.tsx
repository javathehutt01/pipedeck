import { Link, useLocation } from "wouter";
import type { Pipeline } from "../lib/api-types";
import { formatNumber, rate } from "../lib/format";
import { groupOf, isMoving, lagText, phaseSentence, stateOf } from "../lib/phase";
import { Count, Tag, Until } from "./base";
import { Flow } from "./Flow";

/** PipelineList desenha cada pipeline como o caminho dele. No celular, cada linha vira um cartão. */
export function PipelineList({ pipelines }: { pipelines: Pipeline[] }) {
  const [, go] = useLocation();
  return (
    <table className="table pipelines">
      <thead>
        <tr>
          <th>Pipeline</th>
          <th>Estado</th>
          <th className="num">Vazão</th>
          <th className="num">Atraso</th>
          <th className="num">Fila de erros</th>
        </tr>
      </thead>
      <tbody>
        {pipelines.map((p) => {
          const lag = lagText(p.status.lag);
          const active = isMoving(p.status.phase);
          return (
            <tr key={p.id} className="clickable" onClick={(e) => !(e.target as HTMLElement).closest("a, button") && !window.getSelection()?.toString() && go(`/pipelines/${p.id}`)}>
              <td className="main-cell">
                <Link href={`/pipelines/${p.id}`} className="row-title break">{p.spec.name}</Link>
                <Flow size="row" source={{ connector: p.source }} transform={{ count: p.spec.steps.filter((s) => s.enabled).length }} destination={{ connector: p.destination }} />
                {groupOf(p.status.phase) === "failed" && <p className="row-problem break">{phaseSentence(p)}</p>}
              </td>
              <td data-label="Estado">
                <Tag state={stateOf(p)} />
                {p.status.phase === "idle" && p.status.next_run && <span className="small muted next-run">Próxima <Until at={p.status.next_run} /></span>}
              </td>
              <td className="num" data-label="Vazão">{active ? <span title={`${formatNumber(p.status.rates.delivered)} registros por segundo`}>{rate(p.status.rates.delivered)}</span> : <Nothing />}</td>
              <td className="num" data-label="Atraso">{active && lag ? lag : <Nothing />}</td>
              <td className="num" data-label="Fila de erros">{p.status.dead_letters > 0 ? <Link href={`/pipelines/${p.id}/errors`} className="strong"><Count n={p.status.dead_letters} /></Link> : "0"}</td>
            </tr>
          );
        })}
      </tbody>
    </table>
  );
}

export const Nothing = () => <span className="muted nothing"><span aria-hidden="true">–</span><span className="sr-only">sem valor</span></span>;
