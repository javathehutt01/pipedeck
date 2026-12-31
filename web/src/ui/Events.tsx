import { Link } from "wouter";
import { Icon, type IconName } from "../art/Icon";
import { useConnectors, usePipelines } from "../lib/api";
import type { Event, Level } from "../lib/api-types";
import type { Tone } from "../lib/phase";
import { Ago } from "./base";

export const levels: Record<Level, { label: string; tone: Tone; icon: IconName }> = {
  info: { label: "Informação", tone: "quiet", icon: "info" },
  success: { label: "Deu certo", tone: "ok", icon: "check" },
  warning: { label: "Aviso", tone: "warn", icon: "warning" },
  error: { label: "Erro", tone: "bad", icon: "warning" },
};

/** Events é a linha do tempo. Com `link`, cada evento leva ao pipeline ou ao conector dele, se ainda existe. */
export function Events({ events, link }: { events: Event[]; link?: boolean }) {
  const lists = [usePipelines().data, useConnectors().data];
  const gone = (id: string) => lists.every((l) => l && !l.some((x) => x.id === id));
  return (
    <ol className="events">
      {events.map((e) => {
        const level = levels[e.level] ?? levels.info;
        const target = e.pipeline ? `/pipelines/${e.pipeline.id}` : e.connector ? `/connectors/${e.connector.id}` : null;
        const name = e.pipeline?.name ?? e.connector?.name;
        return (
          <li key={e.id}>
            <span className={`check-icon ${level.tone}`}><Icon name={level.icon} size={14} /></span>
            <div>
              <p><span className="sr-only">{level.label}. </span>{e.message}</p>
              <p className="small muted">
                <Ago at={e.at} />
                {link && target && (gone((e.pipeline ?? e.connector)!.id) ? <span>{name}, apagado</span> : <Link href={target}>{name}</Link>)}
              </p>
            </div>
          </li>
        );
      })}
    </ol>
  );
}
