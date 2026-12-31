import { useState } from "react";
import { useEvents, useLogs } from "../../lib/api";
import type { Level, Pipeline } from "../../lib/api-types";
import { dateTime } from "../../lib/format";
import { Card, Choices, Empty, Failure, Loading, More } from "../../ui/base";
import { Events, levels } from "../../ui/Events";

export const levelOptions: { value: Level | ""; label: string }[] = [
  { value: "", label: "Tudo" },
  { value: "error", label: "Erros" },
  { value: "warning", label: "Avisos" },
  { value: "success", label: "Deu certo" },
];

export function ActivityTab({ p }: { p: Pipeline }) {
  const [view, setView] = useState<"events" | "log">("events");
  return (
    <div className="stack">
      <div className="toolbar">
        <Choices label="O que mostrar" value={view} change={setView} options={[{ value: "events", label: "Eventos" }, { value: "log", label: "Log do motor" }]} />
      </div>
      {view === "events" ? <EventList pipeline={p.id} /> : <Log id={p.id} />}
    </div>
  );
}

export function EventList({ pipeline, link }: { pipeline?: string; link?: boolean }) {
  const [level, setLevel] = useState<Level | "">("");
  const events = useEvents({ pipeline, level });
  const list = events.data?.pages.flatMap((page) => page.items) ?? [];
  return (
    <Card title="O que aconteceu" actions={<Choices label="Tipo" value={level} change={setLevel} options={levelOptions} />}>
      {events.error && !events.data ? <Failure error={events.error} retry={() => void events.refetch()} /> : events.isPending || events.isPlaceholderData ? <Loading rows={5} /> : list.length === 0 ? <Empty compact title="Nada por aqui">{level ? "Nenhum evento deste tipo." : "Os eventos aparecem assim que algo acontecer."}</Empty> : <Events events={list} link={link} />}
      <More query={events} />
    </Card>
  );
}

function Log({ id }: { id: string }) {
  const logs = useLogs(id);
  const lines = logs.data?.pages.flatMap((page) => page.items) ?? [];
  return (
    <Card title="Log do motor" text="Cada linha é um passo da execução. Nenhum valor de registro aparece aqui.">
      {logs.error && !logs.data ? <Failure error={logs.error} retry={() => void logs.refetch()} /> : logs.isPending ? <Loading rows={5} /> : lines.length === 0 ? <Empty compact title="O log está vazio">As linhas aparecem quando o pipeline inicia.</Empty> : (
        <ol className="log" tabIndex={0} aria-label="Linhas do log">
          {lines.map((l, i) => (
            <li key={`${l.at}${i}`} data-level={l.level}>
              <time dateTime={l.at}>{dateTime(l.at)}</time>
              <span className="log-level">{(levels[l.level] ?? levels.info).label}</span>
              <span className="break">{l.message}</span>
            </li>
          ))}
        </ol>
      )}
      <More query={logs} />
    </Card>
  );
}
