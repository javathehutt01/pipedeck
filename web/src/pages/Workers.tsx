import { Link } from "wouter";
import { useWorkers } from "../lib/api";
import type { Worker, WorkerState } from "../lib/api-types";
import { bytes, plural } from "../lib/format";
import type { State } from "../lib/phase";
import { Ago, Card, Empty, Facts, Failure, Loading, Note, PageHeader, Progress, Tag } from "../ui/base";

const states: Record<WorkerState, State> = {
  online: { label: "Ativo", tone: "ok", icon: "check" },
  draining: { label: "Encerrando", tone: "busy", icon: "clock" },
  lost: { label: "Sem sinal", tone: "bad", icon: "warning" },
};

export default function Workers() {
  const workers = useWorkers();
  const list = workers.data ?? [];
  const online = list.filter((w) => w.state === "online");
  const free = online.reduce((n, w) => n + w.capacity - w.pipelines.length, 0);
  return (
    <>
      <PageHeader title="Workers" text="Os processos que executam os pipelines. Se um cai, outro assume em até 15 s." />
      {workers.error && !workers.data ? <Failure error={workers.error} retry={() => void workers.refetch()} /> : workers.isPending ? <Loading rows={4} /> : list.length === 0 ? (
        <Empty pose="tense" title="Nenhum worker ativo">Sem um worker, nenhum pipeline roda. Inicie um com <code>pipedeck worker</code>.</Empty>
      ) : (
        <div className="stack">
          {online.length === 0 ? <Note tone="bad" title="Nenhum worker dá sinal.">Os pipelines estão parados até um voltar.</Note> : free === 0 && <Note tone="warn" title="Não há vaga livre."><p>Um pipeline novo vai esperar na fila. Inicie outro worker com <code>pipedeck worker</code>.</p></Note>}
          <ul className="workers">{list.map((w) => <li key={w.id}><One w={w} /></li>)}</ul>
        </div>
      )}
    </>
  );
}

function One({ w }: { w: Worker }) {
  const lost = w.state === "lost";
  return (
    <Card title={<span className="break">{w.name}</span>} actions={<Tag state={states[w.state]} />}>
      <div className="gauges">
        <div><p><span>Vagas em uso</span><strong>{w.pipelines.length} de {w.capacity}</strong></p><Progress part={w.pipelines.length} whole={w.capacity} label="Vagas em uso" /></div>
        <div><p><span>Processador</span><strong>{lost ? "sem sinal" : `${Math.round(w.cpu_percent)}% de ${plural(w.cores, "núcleo", "núcleos")}`}</strong></p><Progress part={lost ? 0 : w.cpu_percent} whole={100} label="Processador" /></div>
      </div>
      {lost && <p>Outro worker com vaga assume os pipelines dele. Se ele não voltar sozinho, confira o processo na máquina.</p>}
      <Facts items={[["Memória", !lost && bytes(w.memory_bytes)], ["Último sinal", <Ago key="h" at={w.heartbeat_at} />], ["Iniciado", <Ago key="s" at={w.started_at} />], ["Versão", w.version]]} />
      {w.pipelines.length > 0 && <div><h3>Pipelines</h3><ul className="links">{w.pipelines.map((p) => <li key={p.id}><Link href={`/pipelines/${p.id}`}>{p.name}</Link></li>)}</ul></div>}
    </Card>
  );
}
