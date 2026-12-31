import { useState } from "react";
import { useAccess, usePipelines } from "../lib/api";
import { plain } from "../lib/format";
import { type Group, groupOf } from "../lib/phase";
import { Button, Card, Choices, Empty, Failure, LinkButton, Loading, PageHeader, SearchBox } from "../ui/base";
import { PipelineList } from "../ui/PipelineList";

const filters: { value: Group | "all"; label: string }[] = [
  { value: "all", label: "Todos" },
  { value: "running", label: "Em execução" },
  { value: "idle", label: "Em espera" },
  { value: "failed", label: "Com erro" },
  { value: "stopped", label: "Parados" },
];

export default function Pipelines() {
  const pipelines = usePipelines();
  const { canEdit } = useAccess();
  const [filter, setFilter] = useState<Group | "all">("all");
  const [text, setText] = useState("");
  const all = pipelines.data ?? [];
  const wanted = plain(text);
  const found = all.filter((p) => plain(`${p.spec.name} ${p.source.name} ${p.destination.name} ${p.spec.description}`).includes(wanted));
  const list = found.filter((p) => filter === "all" || groupOf(p.status.phase) === filter).toSorted((a, b) => a.spec.name.localeCompare(b.spec.name));
  const create = canEdit && <LinkButton to="/pipelines/new" tone="primary" icon="plus">Criar pipeline</LinkButton>;
  return (
    <>
      <PageHeader title="Pipelines" text="Cada pipeline busca em uma entrada, transforma e entrega em uma saída." actions={all.length > 0 && create} />
      {pipelines.error && !pipelines.data ? (
        <Failure error={pipelines.error} retry={() => void pipelines.refetch()} />
      ) : pipelines.isPending ? (
        <Loading rows={6} />
      ) : all.length === 0 ? (
        <Empty pose="search" title="Nenhum pipeline ainda" actions={create}>{canEdit ? "Um pipeline liga uma entrada a uma saída. O assistente guia cada passo." : "Quando alguém criar um pipeline, ele aparece aqui."}</Empty>
      ) : (
        <>
          <div className="toolbar">
            <Choices label="Estado" value={filter} change={setFilter} options={filters.map((f) => ({ ...f, count: f.value === "all" ? found.length : found.filter((p) => groupOf(p.status.phase) === f.value).length }))} />
            <SearchBox label="Buscar pipeline" placeholder="Nome, entrada ou saída" value={text} change={setText} />
          </div>
          <Card flush>
            {list.length > 0 ? <PipelineList pipelines={list} /> : (
              <Empty pose="search" title="Nada combina com o filtro" actions={<Button onClick={() => { setFilter("all"); setText(""); }}>Mostrar todos</Button>}>Tente outro nome ou outro estado.</Empty>
            )}
          </Card>
        </>
      )}
    </>
  );
}
