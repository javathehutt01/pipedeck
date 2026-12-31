import { useState } from "react";
import { ApiError, useRecords } from "../../lib/api";
import type { Outcome, Pipeline } from "../../lib/api-types";
import { outcomes } from "../../lib/phase";
import { Ago, Button, Card, Choices, Empty, Failure, Loading, Note } from "../../ui/base";
import { opName, OutcomeTag, RecordDiff } from "../../ui/Record";

/** RecordsTab mostra os últimos registros. A lista fica parada enquanto a pessoa lê, até ela pedir os novos. */
export function RecordsTab({ p }: { p: Pipeline }) {
  const records = useRecords(p.id);
  const [frozen, setFrozen] = useState<typeof records.data>();
  const [picked, setPicked] = useState(0);
  const [filter, setFilter] = useState<Outcome | "all">("all");
  if (!frozen && records.data?.length) setFrozen(records.data);
  if (records.error instanceof ApiError && records.error.status === 403) {
    return <Note title="O conteúdo dos registros está fechado.">Um admin desligou esta visão para o perfil Editor em Configurações.</Note>;
  }
  if (records.error && !frozen) return <Failure error={records.error} retry={() => void records.refetch()} />;
  if (records.isPending) return <Loading rows={5} />;
  if (!frozen) return <Empty pose="search" title="Nenhum registro passou ainda">Quando os dados começarem a andar, os 50 últimos aparecem aqui, antes e depois das etapas.</Empty>;
  const list = frozen.filter((r) => filter === "all" || r.outcome === filter);
  const pair = list[Math.min(picked, list.length - 1)];
  const present = [...new Set(frozen.map((r) => r.outcome))];
  const fresh = records.data && records.data[0]?.at !== frozen[0]?.at;
  return (
    <div className="stack">
      {(present.length > 1 || fresh) && <div className="toolbar">
        {present.length > 1 && <Choices label="Resultado" value={filter} change={(v) => { setFilter(v); setPicked(0); }} options={[{ value: "all" as const, label: "Todos", count: frozen.length }, ...present.map((o) => ({ value: o, label: { delivered: "Entregues", filtered: "Filtrados", duplicated: "Duplicados", rejected: "Recusados" }[o], count: frozen.filter((r) => r.outcome === o).length }))]} />}
        {fresh && <Button small icon="redo" onClick={() => { setFrozen(records.data); setFilter("all"); setPicked(0); }}>Mostrar os mais novos</Button>}
      </div>}
      <div className="split list-first">
        <Card title="Os últimos registros" flush>
          <ul className="picks">
            {list.map((r, i) => (
              <li key={`${r.at}${i}`}>
                <button type="button" aria-pressed={r === pair} onClick={() => setPicked(i)}>
                  <span className="grow">
                    <code className="break strong">{r.stream}</code>
                    <span className="small muted">{opName(r.op)}, <Ago at={r.at} /></span>
                  </span>
                  <OutcomeTag pair={r} />
                </button>
              </li>
            ))}
          </ul>
        </Card>
        {pair && (
          <Card title="Antes e depois" text={`${pair.stream}. ${outcomes[pair.outcome]?.label ?? pair.outcome}.`} className="sticky">
            <RecordDiff key={`${pair.at}${picked}`} pair={pair} />
          </Card>
        )}
      </div>
    </div>
  );
}
