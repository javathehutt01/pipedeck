import { useMemo, useState } from "react";
import { BrandLogo, useDriver } from "../art/BrandLogo";
import { useAccess, useConnectors, usePipelines } from "../lib/api";
import type { Connector, Pipeline } from "../lib/api-types";
import { rate } from "../lib/format";
import { type Graph, layout } from "../lib/graph";
import { groupOf, isMoving, stateOf } from "../lib/phase";
import { Card, Empty, Failure, LinkButton, Loading, PageHeader, Tag } from "../ui/base";
import { Flow, FlowBox, PlaceName } from "../ui/Flow";

/** FlowMap mostra todos os caminhos de uma vez, em três colunas. No celular, vira uma lista por entrada. */
export default function FlowMap() {
  const connectors = useConnectors();
  const pipelines = usePipelines();
  const { canEdit } = useAccess();
  const error = connectors.error ?? pipelines.error;
  const graph = useMemo(() => connectors.data && pipelines.data && layout(connectors.data, pipelines.data), [connectors.data, pipelines.data]);
  return (
    <>
      <PageHeader title="Mapa" text={<>Todos os caminhos dos seus dados. <span className="map-hint">Passe o mouse em uma peça para acender o que passa por ela.</span></>} />
      {error && !graph ? <Failure error={error} retry={() => { void connectors.refetch(); void pipelines.refetch(); }} /> : !graph ? <Loading rows={6} /> : graph.pipelines.length === 0 ? (
        <Empty pose="search" title="Ainda não há caminhos" actions={canEdit && <LinkButton to="/pipelines/new" tone="primary" icon="plus">Criar pipeline</LinkButton>}>O mapa aparece quando um pipeline liga uma entrada a uma saída.</Empty>
      ) : (
        <>
          <Columns g={graph} />
          <BySource g={graph} />
        </>
      )}
    </>
  );
}

type Side = "source" | "pipeline" | "destination";

function Columns({ g }: { g: Graph }) {
  const [lit, setLit] = useState<{ side: Side; id: string } | null>(null);
  const passes = (p: Pipeline) => !lit || (lit.side === "pipeline" ? p.id : p[lit.side].id) === lit.id;
  const active = g.pipelines.filter(passes);
  const isLit = (side: Side, id: string) => !lit || (lit.side === side && lit.id === id) || active.some((p) => (side === "pipeline" ? p.id : p[side].id) === id);
  const watch = (side: Side, id: string) => ({
    dim: !isLit(side, id),
    onMouseEnter: () => setLit({ side, id }),
    onMouseLeave: () => setLit(null),
    onFocus: () => setLit({ side, id }),
    onBlur: () => setLit(null),
  });
  const links = (from: Side, to: Side) => (
    <svg className="map-links" viewBox={`0 0 100 ${g.height}`} height={g.height} preserveAspectRatio="none" aria-hidden="true">
      {/* A linha apagada fica embaixo, para a acesa não ser cortada por ela. */}
      {g.pipelines.toSorted((a, b) => Number(passes(a)) - Number(passes(b))).map((p) => {
        const y1 = g.y[from].get(from === "pipeline" ? p.id : p[from].id)!;
        const y2 = g.y[to].get(to === "pipeline" ? p.id : p[to].id)!;
        const state = groupOf(p.status.phase) === "failed" ? "bad" : isMoving(p.status.phase) ? "on" : "off";
        return <path key={p.id} data-role={from === "pipeline" ? "destination" : "source"} className={`${state}${passes(p) ? "" : " dim"}`} d={`M0 ${y1}C50 ${y1} 50 ${y2} 100 ${y2}`} />;
      })}
    </svg>
  );
  return (
    <Card className="map">
      <div className="map-grid" style={{ gridTemplateRows: `auto ${g.height}px` }}>
        <h2><PlaceName place="source">Entradas</PlaceName></h2>
        <span />
        <h2><PlaceName place="transform">Pipelines</PlaceName></h2>
        <span />
        <h2><PlaceName place="destination">Saídas</PlaceName></h2>
        <ul>{g.sources.map((c) => <li key={c.id}><End c={c} {...watch("source", c.id)} /></li>)}</ul>
        {links("source", "pipeline")}
        <ul>
          {g.pipelines.map((p) => (
            <li key={p.id}>
              <FlowBox size="map" place="transform" to={`/pipelines/${p.id}`} {...watch("pipeline", p.id)}>
                <strong className="clamp">{p.spec.name}</strong>
                <span className="map-state"><Tag state={stateOf(p)} />{isMoving(p.status.phase) && <span className="small">{rate(p.status.rates.delivered)}</span>}</span>
              </FlowBox>
            </li>
          ))}
        </ul>
        {links("pipeline", "destination")}
        <ul>{g.destinations.map((c) => <li key={c.id}><End c={c} {...watch("destination", c.id)} /></li>)}</ul>
      </div>
      <ul className="map-legend">
        <li><i className="on" />Levando dados</li>
        <li><i className="off" />Parado ou em espera</li>
        <li><i className="bad" />Com erro</li>
      </ul>
    </Card>
  );
}

function End({ c, ...rest }: { c: Connector } & Omit<Parameters<typeof FlowBox>[0], "place" | "size" | "children">) {
  const { label } = useDriver(c.kind);
  return (
    <FlowBox size="map" place={c.role} to={`/connectors/${c.id}`} {...rest}>
      <span className="with-logo">
        <BrandLogo kind={c.kind} size={36} />
        <span className="grow">
          <strong className="clamp">{c.name}</strong>
          <span className="flow-detail">{c.pipelines.length === 0 ? "Sem uso" : label}</span>
        </span>
      </span>
    </FlowBox>
  );
}

function BySource({ g }: { g: Graph }) {
  const idle = [...g.sources, ...g.destinations].filter((c) => c.pipelines.length === 0);
  return (
    <div className="map-list">
      {g.sources.filter((c) => c.pipelines.length > 0).map((c) => (
        <section key={c.id}>
          <h2 className="with-logo"><BrandLogo kind={c.kind} size={32} />{c.name}</h2>
          <ul>
            {g.pipelines.filter((p) => p.source.id === c.id).map((p) => (
              <li key={p.id} className="card">
                <p className="map-item"><LinkButton to={`/pipelines/${p.id}`} tone="quiet" small>{p.spec.name}</LinkButton><Tag state={stateOf(p)} /></p>
                <Flow size="row" source={{ connector: p.source }} transform={{ count: p.spec.steps.filter((s) => s.enabled).length }} destination={{ connector: p.destination }} />
              </li>
            ))}
          </ul>
        </section>
      ))}
      {idle.length > 0 && <section><h2>Sem uso</h2><ul>{idle.map((c) => <li key={c.id}><End c={c} /></li>)}</ul></section>}
    </div>
  );
}
