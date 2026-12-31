import { useQueryClient } from "@tanstack/react-query";
import { type ReactNode, useState } from "react";
import { useLocation } from "wouter";
import { ApiError, request, useAccess, useCatalog, useChange, usePipeline } from "../../lib/api";
import type { ForcedDelete, Pipeline as Data, PipelineAction } from "../../lib/api-types";
import { plural, rate } from "../../lib/format";
import { useNotices } from "../../lib/notice";
import { isMoving, phaseSentence, stateOf } from "../../lib/phase";
import { Ago, Button, Failure, Fix, LinkButton, Loading, Note, PageHeader, Tabs, Tag, Until } from "../../ui/base";
import { Confirm } from "../../ui/Dialog";
import { Flow } from "../../ui/Flow";
import { Leftovers } from "../../ui/Leftovers";
import { Denied, NotFound } from "../../ui/NotFound";
import { ActivityTab } from "./Activity";
import { ConfigTab } from "./Config";
import { ErrorsTab } from "./Errors";
import { OverviewTab } from "./Overview";
import { RecordsTab } from "./Records";
import { VerificationTab } from "./Verification";

export default function Pipeline({ id, tab = "" }: { id: string; tab?: string }) {
  const pipeline = usePipeline(id);
  const { canEdit } = useAccess();
  // O pipeline já sumiu quando a resposta chega. A lista do que ficou precisa continuar na tela.
  const [left, setLeft] = useState<{ name: string; leftovers: ForcedDelete["leftovers"] }>();
  if (left) return <Leftovers {...left} back={["Pipelines", "/pipelines"]} />;
  if (pipeline.error instanceof ApiError && pipeline.error.status === 404) return <NotFound />;
  if (pipeline.error && !pipeline.data) return <Failure error={pipeline.error} retry={() => void pipeline.refetch()} />;
  if (!pipeline.data) return <Loading rows={6} />;
  const p = pipeline.data;
  const base = `/pipelines/${id}`;
  const mismatch = p.status.last_verification?.state === "mismatch";
  const tabs = [
    { key: "", to: base, label: "Visão geral" },
    ...(canEdit ? [{ key: "records", to: `${base}/records`, label: "Registros" }] : []),
    { key: "errors", to: `${base}/errors`, label: "Fila de erros", ...(p.status.dead_letters > 0 ? { count: p.status.dead_letters, tone: "warn" as const } : {}) },
    { key: "verification", to: `${base}/verification`, label: "Verificação", ...(mismatch ? { count: p.status.last_verification!.missing + p.status.last_verification!.extra, tone: "warn" as const } : {}) },
    { key: "activity", to: `${base}/activity`, label: "Atividade" },
    { key: "config", to: `${base}/config`, label: "Configuração" },
  ];
  const pages: Record<string, ReactNode> = {
    "": <OverviewTab p={p} />,
    records: canEdit ? <RecordsTab p={p} /> : <Denied role="editor" inside />,
    errors: <ErrorsTab p={p} />,
    verification: <VerificationTab p={p} />,
    activity: <ActivityTab p={p} />,
    config: <ConfigTab p={p} />,
  };
  return (
    <>
      <Top p={p} forced={(done) => setLeft({ name: p.spec.name, leftovers: done.leftovers })} />
      <Path p={p} brief={tab !== ""} />
      <Tabs label="Partes do pipeline" items={tabs} current={tab} />
      {pages[tab] ?? <NotFound />}
    </>
  );
}

function Top({ p, forced }: { p: Data; forced: (done: ForcedDelete) => void }) {
  const client = useQueryClient();
  const { canEdit, isAdmin } = useAccess();
  const [, go] = useLocation();
  const { notify } = useNotices();
  const [asking, setAsking] = useState<"reload" | "delete" | "force" | "stop" | null>(null);
  const act = useChange(async (action: PipelineAction) => {
    // A resposta já traz o estado novo. Esperar a lista deixaria o botão antigo pronto para um segundo clique.
    client.setQueryData(["pipelines", p.id], await request<Data>("POST", `/pipelines/${p.id}/${action}`));
  }, "pipelines", "overview", "loads", "events");
  const remove = useChange(() => request("DELETE", `/pipelines/${p.id}`), "pipelines", "overview", "connectors");
  const force = useChange(() => request<ForcedDelete>("DELETE", `/pipelines/${p.id}?force=true`), "overview", "connectors");
  const batch = p.spec.sync.mode === "batch";
  const { phase } = p.status;
  const on = p.want === "running";
  const failed = phase === "failed" || phase === "retrying";
  const close = () => setAsking(null);
  return (
    <>
      <PageHeader
        back={["Pipelines", "/pipelines"]}
        title={p.spec.name}
        text={<span className="status-line"><Tag state={stateOf(p)} /><span>{!failed && phaseSentence(p)}{phase === "idle" && p.status.next_run && <> A próxima começa <Until at={p.status.next_run} />.</>}</span></span>}
        actions={canEdit && !p.deleting && (
          <>
            {!on && <Button tone="primary" icon="play" busy={act.isPending} onClick={() => act.mutate("start")}>Iniciar</Button>}
            {on && phase === "failed" && <Button tone="primary" icon="redo" busy={act.isPending} onClick={() => act.mutate("start")}>Tentar de novo</Button>}
            {on && batch && phase === "idle" && <Button tone="primary" icon="play" busy={act.isPending} onClick={() => act.mutate("run")}>Rodar carga agora</Button>}
            {on && <Button icon="pause" disabled={act.isPending || phase === "stopping"} onClick={() => setAsking("stop")}>Parar</Button>}
            <LinkButton to={`/pipelines/${p.id}/edit`} icon="edit">Editar</LinkButton>
            <Button icon="redo" onClick={() => setAsking("reload")}>Copiar tudo de novo</Button>
            <Button icon="trash" onClick={() => setAsking("delete")}>Apagar</Button>
          </>
        )}
      />
      {failed && (
        <Note tone={phase === "failed" ? "bad" : "warn"} title={phaseSentence(p)}>
          {p.status.since && <p>{phase === "failed" ? "Parou" : "A falha começou"} <Ago at={p.status.since} />.</p>}
          {p.status.fix && <Fix text={p.status.fix} />}
          {p.status.retry_at && <p>O Pipedeck tenta de novo <Until at={p.status.retry_at} />. Já {p.status.attempts === 1 ? "foi 1 tentativa" : `foram ${p.status.attempts} tentativas`}.</p>}
          {phase === "failed" && <p>Nenhum registro se perdeu. Ao voltar, ele continua do ponto em que parou.</p>}
        </Note>
      )}
      {p.deleting && (
        <Note tone="warn" title="Este pipeline está sendo apagado." actions={isAdmin && <Button small onClick={() => setAsking("force")}>Apagar sem esperar</Button>}>
          <p>O Pipedeck tenta limpar {p.source.name} antes de tirar o pipeline da lista. Se a entrada não volta mais, um admin pode apagar sem esperar.</p>
        </Note>
      )}
      <Failure error={act.error} />
      <HeldSweep p={p} canEdit={canEdit} />
      <Confirm
        title={`Apagar ${p.spec.name} sem esperar?`}
        action="Apagar sem esperar"
        danger
        typed={p.spec.name}
        open={asking === "force"}
        close={close}
        run={async () => {
          const done = await force.mutateAsync(undefined);
          // Só a lista é lida de novo. Perguntar por este pipeline daria 404.
          void client.invalidateQueries({ queryKey: ["pipelines"], exact: true });
          if (done.leftovers.length > 0) return forced(done);
          notify(`O pipeline ${p.spec.name} foi apagado. Nada ficou na entrada.`);
          go("/pipelines");
        }}
      >
        <p>O pipeline some agora, com a posição e o histórico. Isso não tem volta.</p>
        <p>O que ele criou em {p.source.name} pode ficar lá. Um slot esquecido guarda o log do banco e enche o disco. A próxima tela mostra o que ficou e como limpar.</p>
      </Confirm>
      <Confirm title={`Parar ${p.spec.name}?`} action="Parar pipeline" open={asking === "stop"} close={close} run={() => act.mutateAsync("stop")}>
        <p>Ele entrega o que está no caminho e para. Ao iniciar de novo, continua do mesmo ponto.</p>
        {!batch && <p>Parado por muito tempo, um banco de entrada guarda o log à espera dele, e isso ocupa disco.</p>}
      </Confirm>
      <Confirm title="Copiar tudo de novo?" action="Copiar tudo de novo" open={asking === "reload"} close={close} run={() => act.mutateAsync("reload")}>
        <p>O pipeline esquece a posição e lê a entrada inteira outra vez.</p>
        {p.spec.streams.some((s) => s.keys.length === 0) ? <p><strong>Atenção.</strong> Há itens sem chave. As linhas deles vão se repetir no destino.</p> : <p>As linhas do destino são regravadas pela chave, sem repetir.</p>}
        {p.spec.sync.mirror_deletes && <p>No fim, o que não veio sai de {p.destination.name}. Se a cópia tiver recusados ou trouxer linhas de menos, nada é apagado.</p>}
      </Confirm>
      <Confirm
        title={`Apagar ${p.spec.name}?`}
        action="Apagar pipeline"
        danger
        typed={p.spec.name}
        open={asking === "delete"}
        close={close}
        run={async () => {
          await remove.mutateAsync(undefined);
          notify(`O pipeline ${p.spec.name} vai sumir da lista assim que a entrada estiver limpa.`);
          go("/pipelines");
        }}
      >
        <p>Somem a posição da leitura, o histórico{p.status.dead_letters > 0 && ` e ${plural(p.status.dead_letters, "registro da fila de erros", "registros da fila de erros")}`}. Isso não tem volta.</p>
        <p>Ficam os dois conectores e tudo o que já foi entregue em {p.destination.name}.</p>
      </Confirm>
    </>
  );
}

/** HeldSweep conta que a carga terminou sem apagar o que saiu da entrada, e deixa a pessoa confirmar quando é ela quem decide. */
function HeldSweep({ p, canEdit }: { p: Data; canEdit: boolean }) {
  const [asking, setAsking] = useState(false);
  // No contínuo não há carga para rodar: a limpeza vem com uma cópia nova.
  const batch = p.spec.sync.mode === "batch";
  const client = useQueryClient();
  const run = useChange(async () => {
    client.setQueryData(["pipelines", p.id], await request<Data>("POST", `/pipelines/${p.id}/${batch ? "run" : "reload"}?confirm_sweep=true`));
  }, "pipelines", "overview", "loads", "events");
  const { load, phase } = p.status;
  if (!p.spec.sync.mirror_deletes || load?.state !== "done" || load.removed !== null || !load.message) return null;
  // Sem `can_confirm`, o motor não apaga nem com a confirmação. Com recusados, o caminho é resolver a fila.
  const rejected = !load.can_confirm && load.rejected > 0;
  const ready = load.can_confirm && canEdit && p.want === "running" && phase === (batch ? "idle" : "running");
  return (
    <>
      <Note
        tone="warn"
        title={`A carga ${load.number} não apagou linhas do destino.`}
        actions={rejected ? <LinkButton small to={`/pipelines/${p.id}/errors`}>Ver a fila de erros</LinkButton> : ready && <Button small onClick={() => setAsking(true)}>Conferi, pode apagar</Button>}
      >
        <p>{load.message}</p>
        {rejected && <p>Resolva os recusados e {batch ? "rode outra carga" : "copie tudo de novo"}.</p>}
        {load.can_confirm && <p>Confira se a entrada está completa. Se essas linhas podem sair do destino, confirme.</p>}
      </Note>
      <Confirm title={batch ? "Rodar uma carga e apagar as linhas?" : "Copiar tudo de novo e apagar as linhas?"} action={batch ? "Rodar e apagar" : "Copiar e apagar"} danger open={asking} close={() => setAsking(false)} run={() => run.mutateAsync(undefined)}>
        <p>{load.message}</p>
        <p>{batch ? "A carga" : "O pipeline"} lê a entrada inteira de novo. No fim, apaga de {p.destination.name} toda linha que não veio. Isso não tem volta.</p>
      </Confirm>
    </>
  );
}

/** Path é o desenho do pipeline. No celular, fora da visão geral, ele fica em três linhas, para a aba aberta aparecer sem rolar. */
function Path({ p, brief }: { p: Data; brief: boolean }) {
  const catalog = useCatalog().data;
  const steps = p.spec.steps.filter((s) => s.enabled);
  const names = steps.map((s) => catalog?.steps.find((k) => k.kind === s.kind)?.label ?? s.kind);
  const moving = isMoving(p.status.phase);
  const base = `/pipelines/${p.id}`;
  return (
    <div className={brief ? "brief" : undefined}>
      <Flow
        size="full"
        source={{ connector: p.source, part: p.status.parts.source, to: `/connectors/${p.source.id}` }}
        transform={{ count: steps.length, names, part: p.status.parts.transform, to: `${base}/config` }}
        destination={{ connector: p.destination, part: p.status.parts.destination, to: `/connectors/${p.destination.id}` }}
        links={moving ? [rate(p.status.rates.read), rate(p.status.rates.delivered)] : undefined}
      />
    </div>
  );
}
