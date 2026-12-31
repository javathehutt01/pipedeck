import { Fragment, type ReactNode } from "react";
import { Link } from "wouter";
import { BrandLogo, useDriver } from "../art/BrandLogo";
import { Icon, type IconName } from "../art/Icon";
import type { ConnectorBrief, Part } from "../lib/api-types";
import { plural } from "../lib/format";
import { partStates } from "../lib/phase";
import { Tag } from "./base";

export type Place = "source" | "transform" | "destination";

export const places: Record<Place, { label: string; plural: string; icon: IconName }> = {
  source: { label: "Entrada", plural: "Entradas", icon: "source" },
  transform: { label: "Transformação", plural: "Transformações", icon: "transform" },
  destination: { label: "Saída", plural: "Saídas", icon: "destination" },
};

/** PlaceName é o rótulo de um lugar. O ícone e o nome vão sempre junto da cor. */
export function PlaceName({ place, children }: { place: Place; children?: ReactNode }) {
  return (
    <span className="place-name" data-role={place}>
      <Icon name={places[place].icon} size={16} />
      {children ?? places[place].label}
    </span>
  );
}

export interface FlowEnd {
  connector?: ConnectorBrief;
  part?: Part;
  /** Uma linha a mais embaixo do nome, como o endereço. */
  detail?: ReactNode;
  to?: string;
  /** O que dizer enquanto ninguém escolheu. */
  blank?: string;
}

export interface FlowMiddle {
  count: number;
  names?: string[];
  part?: Part;
  to?: string;
  blank?: string;
}

interface FlowProps {
  size: "row" | "full";
  source: FlowEnd;
  transform: FlowMiddle;
  destination: FlowEnd;
  /** O que passa em cada ligação, como "1.240/s". */
  links?: [ReactNode, ReactNode];
  current?: Place;
}

export const stepsText = (count: number) => (count === 0 ? "Cópia direta" : plural(count, "etapa", "etapas"));

/**
 * Flow desenha Entrada → Transformação → Saída, sempre nesta ordem e com as mesmas cores.
 * `row` cabe em uma linha de lista. `full` é o topo do pipeline e do assistente.
 */
export function Flow({ size, source, transform, destination, links, current }: FlowProps) {
  const parts: [Place, ReactNode][] = [
    ["source", <End key="s" size={size} place="source" end={source} current={current === "source"} />],
    ["transform", <Middle key="t" size={size} middle={transform} current={current === "transform"} />],
    ["destination", <End key="d" size={size} place="destination" end={destination} current={current === "destination"} />],
  ];
  return (
    <div className={`flow ${size}`}>
      {parts.map(([place, node], i) => (
        <Fragment key={place}>
          {i > 0 && (
            <span className="flow-link" aria-hidden={size === "row" || undefined}>
              {links?.[i - 1] && <span className="flow-rate">{links[i - 1]}</span>}
              <Icon name="arrow" size={size === "full" ? 24 : 16} />
            </span>
          )}
          {node}
        </Fragment>
      ))}
    </div>
  );
}

/** FlowBox é a peça de um lugar. O mapa usa a mesma, solta em cada coluna. */
export function FlowBox({ place, size, to, blank, current, children, dim, ...rest }: { place: Place; size: "row" | "full" | "map"; to?: string; blank?: boolean; current?: boolean; dim?: boolean; children: ReactNode; onMouseEnter?: () => void; onMouseLeave?: () => void; onFocus?: () => void; onBlur?: () => void }) {
  const className = `flow-box ${size}${blank ? " blank" : ""}${current ? " current" : ""}${dim ? " dim" : ""}`;
  return to ? (
    <Link href={to} className={className} data-role={place} {...rest}>{children}</Link>
  ) : (
    <div className={className} data-role={place} {...rest}>{children}</div>
  );
}

function End({ size, place, end, current }: { size: "row" | "full"; place: Place; end: FlowEnd; current: boolean }) {
  const { label } = useDriver(end.connector?.kind ?? "");
  if (size === "row") {
    return (
      <FlowBox place={place} size="row" to={end.to}>
        {end.connector && <BrandLogo kind={end.connector.kind} size={28} />}
        <span className="flow-name"><span className="sr-only">{places[place].label} </span>{end.connector?.name}</span>
      </FlowBox>
    );
  }
  return (
    <FlowBox place={place} size="full" to={end.to} blank={!end.connector} current={current}>
      <PlaceName place={place} />
      {end.connector ? (
        <span className="flow-id">
          <BrandLogo kind={end.connector.kind} size={40} />
          <span>
            <strong className="break">{end.connector.name}</strong>
            <span className="flow-detail break">{end.detail ?? label}</span>
          </span>
        </span>
      ) : (
        <span className="flow-blank">{end.blank}</span>
      )}
      {end.part && <PartLine part={end.part} />}
    </FlowBox>
  );
}

function Middle({ size, middle, current }: { size: "row" | "full"; middle: FlowMiddle; current: boolean }) {
  if (size === "row") {
    return (
      <FlowBox place="transform" size="row" to={middle.to}>
        <Icon name="transform" size={16} />
        <span className="flow-name">{stepsText(middle.count)}</span>
      </FlowBox>
    );
  }
  const shown = middle.names?.slice(0, 3) ?? [];
  return (
    <FlowBox place="transform" size="full" to={middle.to} blank={middle.blank !== undefined} current={current}>
      <PlaceName place="transform" />
      {middle.blank !== undefined ? (
        <span className="flow-blank">{middle.blank}</span>
      ) : (
        <span className="flow-steps">
          <strong>{stepsText(middle.count)}</strong>
          {middle.count === 0 && <span className="flow-detail">Os dados passam sem mudar</span>}
          {shown.map((n, i) => <span key={`${n}${i}`} className="flow-step">{n}</span>)}
          {middle.count > shown.length && shown.length > 0 && <span className="flow-detail">e mais {middle.count - shown.length}</span>}
        </span>
      )}
      {middle.part && <PartLine part={middle.part} />}
    </FlowBox>
  );
}

function PartLine({ part }: { part: Part }) {
  return (
    <span className="flow-part">
      <Tag state={partStates[part.state]} />
      {part.message && <span className="flow-message">{part.message}</span>}
    </span>
  );
}
