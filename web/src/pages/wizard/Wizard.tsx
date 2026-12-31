import { useQueryClient } from "@tanstack/react-query";
import { useEffect, useRef, useState } from "react";
import { useLocation, useSearchParams } from "wouter";
import { Icon } from "../../art/Icon";
import { ApiError, request, useAccess, useCatalog, useConnectors, usePipeline } from "../../lib/api";
import type { Catalog, Connector, Pipeline, PipelineSpec, StreamSpec, SyncSpec } from "../../lib/api-types";
import { useDraft } from "../../lib/draft";
import { useNotices } from "../../lib/notice";
import { addressOf, emptySpec, fromSaved, mendSpec, toRequest, withSource } from "../../lib/spec";
import { Button, Failure, Loading, Note, PageHeader } from "../../ui/base";
import { Confirm } from "../../ui/Dialog";
import { Flow, type Place } from "../../ui/Flow";
import { DestinationStep } from "./Destination";
import { ReviewStep } from "./Review";
import { SourceStep } from "./Source";
import { TransformStep } from "./Transform";

export interface StepProps {
  spec: PipelineSpec;
  change: (patch: Partial<PipelineSpec>) => void;
  catalog: Catalog;
  source?: Connector;
  destination?: Connector;
  /** Troca a entrada. Voltar para uma que já foi escolhida traz de volta o que a pessoa marcou nela. */
  chooseSource: (id: string) => void;
  /** O pipeline que está em edição. Os conectores dele não mudam. */
  saved?: Pipeline;
}

type StepId = Place | "review";

interface Draft {
  /** O nome do passo, e não o número. Assim um rascunho antigo não abre no passo errado quando a ordem muda. */
  at: StepId;
  spec: PipelineSpec;
}

/** A ordem é a do desenho no topo. */
const steps: { id: StepId; name: string; next: string }[] = [
  { id: "source", name: "Entrada", next: "a entrada" },
  { id: "transform", name: "Transformação", next: "a transformação" },
  { id: "destination", name: "Saída", next: "a saída" },
  { id: "review", name: "Revisar", next: "a revisão" },
];
const last = steps.length - 1;

/** Wizard cria um pipeline em quatro passos. Com `id`, ele muda um que existe. */
export default function Wizard({ id }: { id?: string }) {
  return id ? <Existing id={id} /> : <Ready />;
}

function Existing({ id }: { id: string }) {
  const pipeline = usePipeline(id);
  // A situação chega o tempo todo. O assistente guarda o pipeline como ele estava ao abrir.
  const [opened, setOpened] = useState<Pipeline>();
  if (!opened && pipeline.data) setOpened(pipeline.data);
  if (opened) return <Ready saved={opened} />;
  if (pipeline.error) return <Failure error={pipeline.error} retry={() => void pipeline.refetch()} />;
  return <Loading rows={6} />;
}

function Ready({ saved }: { saved?: Pipeline }) {
  const catalog = useCatalog();
  const connectors = useConnectors();
  const { me } = useAccess();
  const error = catalog.error ?? connectors.error;
  if (error && !(catalog.data && connectors.data)) return <Failure error={error} retry={() => { void catalog.refetch(); void connectors.refetch(); }} />;
  if (!catalog.data || !connectors.data || !me) return <Loading rows={6} />;
  return <Guide key={saved?.id} catalog={catalog.data} connectors={connectors.data} saved={saved} draftKey={`${me.id}:${saved ? `${saved.id}:${saved.revision}` : "new"}`} />;
}

/** blocker diz o que falta em um passo. `null` deixa seguir. */
function blocker(step: StepId, spec: PipelineSpec, source?: Connector, destination?: Connector): string | null {
  if (step === "source") {
    if (!source) return "Escolha a entrada para continuar.";
    if (spec.streams.length === 0) return "Marque o que copiar para continuar.";
  }
  if (step === "destination") {
    if (spec.limits.read_bytes_per_second < 0 || spec.limits.write_bytes_per_second < 0) return "Corrija o tamanho em Limites e verificação.";
    if (!destination) return "Escolha a saída para continuar.";
    if (spec.streams.some((s) => !s.target.trim())) return "Dê um nome no destino a cada item.";
    const names = spec.streams.map((s) => s.target.trim());
    const twice = names.find((n, i) => names.indexOf(n) !== i);
    if (twice) return `Dois itens vão para ${twice}. Cada um precisa de um nome.`;
  }
  return null;
}

function Guide({ catalog, connectors, saved, draftKey }: { catalog: Catalog; connectors: Connector[]; saved?: Pipeline; draftKey: string }) {
  const client = useQueryClient();
  const [, go] = useLocation();
  const [query] = useSearchParams();
  const { notify } = useNotices();
  const pick = (sync: SyncSpec, id: string) => withSource(sync, id, catalog.drivers.find((d) => d.kind === connectors.find((c) => c.id === id)?.kind));
  const start = (): Draft => {
    if (saved) return { at: "review", spec: fromSaved(saved.spec) };
    const blank = emptySpec();
    return { at: "source", spec: { ...blank, ...pick(blank.sync, query.get("source") ?? ""), destination_id: query.get("destination") ?? "" } };
  };
  const draft = useDraft<Draft>(draftKey, start, (old) => ({ ...old, spec: mendSpec(old.spec) }));
  const { at, spec } = draft.value;
  const [discarding, setDiscarding] = useState(false);
  const [busy, setBusy] = useState<"start" | "save" | null>(null);
  const [error, setError] = useState<unknown>(null);
  const heading = useRef<HTMLHeadingElement>(null);
  const moved = useRef(false);

  // Quem veio da página de um conector já escolheu esse lado, mesmo com um rascunho guardado.
  const asked = useRef(false);
  useEffect(() => {
    if (asked.current || saved) return;
    asked.current = true;
    const patch: Partial<PipelineSpec> = {};
    const [s, d] = [query.get("source"), query.get("destination")];
    if (s && s !== spec.source_id) Object.assign(patch, pick(spec.sync, s));
    if (d && d !== spec.destination_id) Object.assign(patch, { destination_id: d, destination_options: {} });
    if (Object.keys(patch).length) draft.change((old) => ({ ...old, spec: { ...old.spec, ...patch } }));
  }, [query, saved, spec, draft]);

  const source = connectors.find((c) => c.id === spec.source_id && c.role === "source");
  const destination = connectors.find((c) => c.id === spec.destination_id && c.role === "destination");
  const sourceDriver = catalog.drivers.find((d) => d.kind === source?.kind);
  const destinationDriver = catalog.drivers.find((d) => d.kind === destination?.kind);
  const change = (patch: Partial<PipelineSpec>) => draft.change((old) => ({ ...old, spec: { ...old.spec, ...patch } }));
  const left = useRef(new Map<string, { streams: StreamSpec[]; source_options: Record<string, string>; sync: SyncSpec }>());
  const chooseSource = (id: string) => {
    if (id === spec.source_id) return;
    const { streams, source_options, sync } = spec;
    if (spec.source_id) left.current.set(spec.source_id, { streams, source_options, sync });
    change({ ...pick(spec.sync, id), ...left.current.get(id) });
  };
  const goTo = (next: number) => {
    moved.current = true;
    setError(null);
    draft.change((old) => ({ ...old, at: steps[next]!.id }));
  };
  useEffect(() => {
    if (!moved.current) return;
    window.scrollTo(0, 0);
    heading.current?.focus({ preventScroll: true });
  }, [at]);

  // Um passo abre quando todos os anteriores estão completos.
  const blocked = steps.findIndex((s) => blocker(s.id, spec, source, destination) !== null);
  const firstBlocked = blocked === -1 ? last : blocked;
  const reachable = (i: number) => i <= firstBlocked;
  // Um rascunho de antes não tem `at` e volta ao primeiro passo, com tudo o que a pessoa já escolheu.
  const current = Math.min(Math.max(0, steps.findIndex((s) => s.id === at)), firstBlocked);
  const { id } = steps[current]!;
  const why = blocker(id, spec, source, destination);
  const props: StepProps = { spec, change, chooseSource, catalog, source, destination, saved };

  const send = async (start: boolean) => {
    setBusy(start ? "start" : "save");
    setError(null);
    try {
      const body = toRequest(spec, catalog.steps, sourceDriver, destinationDriver);
      const pipeline = saved
        ? await request<Pipeline>("PUT", `/pipelines/${saved.id}`, { spec: body, revision: saved.revision })
        : await request<Pipeline>("POST", "/pipelines", { spec: body, start });
      draft.drop();
      client.setQueryData(["pipelines", pipeline.id], pipeline);
      for (const key of ["pipelines", "overview", "connectors"]) void client.invalidateQueries({ queryKey: [key] });
      notify(saved ? `O pipeline ${pipeline.spec.name} foi salvo.` : start ? `O pipeline ${pipeline.spec.name} foi criado e está iniciando.` : `O pipeline ${pipeline.spec.name} foi criado, parado.`);
      go(`/pipelines/${pipeline.id}`);
    } catch (caught) {
      setError(caught);
      setBusy(null);
    }
  };
  const conflict = saved && error instanceof ApiError && error.status === 409;
  const problem = conflict ? (
    <Note tone="warn" live title="Outra pessoa salvou este pipeline enquanto você editava." actions={<Button onClick={() => { draft.drop(); void client.invalidateQueries({ queryKey: ["pipelines", saved.id] }).then(() => go(`/pipelines/${saved.id}/config`)); }}>Ver a versão atual</Button>}>
      As suas mudanças não foram salvas. Veja o que mudou e edite de novo.
    </Note>
  ) : <Failure error={error} />;
  const names = spec.steps.filter((s) => s.enabled).map((s) => catalog.steps.find((k) => k.kind === s.kind)?.label ?? s.kind);
  const wentPast = current > 1 || spec.steps.length > 0;

  return (
    <div className="wizard">
      <PageHeader
        back={saved ? [saved.spec.name, `/pipelines/${saved.id}`] : ["Pipelines", "/pipelines"]}
        title={saved ? `Editar ${saved.spec.name}` : "Criar pipeline"}
        actions={<Button tone="quiet" onClick={() => setDiscarding(true)}>{saved ? "Desfazer mudanças" : "Começar de novo"}</Button>}
      />
      <Flow
        size="full"
        current={id === "review" ? undefined : id}
        source={{ connector: source, detail: source && addressOf(source, sourceDriver), blank: "Escolha de onde os dados vêm" }}
        transform={wentPast ? { count: names.length, names } : { count: 0, blank: "O que muda no caminho" }}
        destination={{ connector: destination, detail: destination && addressOf(destination, destinationDriver), blank: "Escolha para onde os dados vão" }}
      />
      <ol className="wizard-steps" aria-label="Passos">
        {steps.map((s, i) => (
          <li key={s.id}>
            <button type="button" aria-current={i === current ? "step" : undefined} disabled={!reachable(i)} onClick={() => goTo(i)}>
              <span className="step-number">{i < current && reachable(i + 1) ? <Icon name="check" size={16} /> : i + 1}</span>
              {s.name}
            </button>
          </li>
        ))}
      </ol>
      {draft.restored && !moved.current && <Note title="Você tem um rascunho.">Ele foi guardado neste navegador. Continue de onde parou.</Note>}
      <h2 ref={heading} tabIndex={-1} className="sr-only">Passo {current + 1} de {steps.length}, {steps[current]!.name}</h2>
      {id === "source" && <SourceStep {...props} />}
      {id === "transform" && <TransformStep {...props} skip={() => { change({ steps: [] }); goTo(current + 1); }} />}
      {id === "destination" && <DestinationStep {...props} />}
      {id === "review" && <ReviewStep {...props} busy={busy} error={problem} back={() => goTo(current - 1)} send={send} />}
      {current < last && (
        <footer className="wizard-end">
          {current > 0 && <Button icon="back" onClick={() => goTo(current - 1)}>Voltar</Button>}
          <span className="grow muted" role="status">{why}</span>
          <Button tone="primary" disabled={why !== null} onClick={() => goTo(current + 1)}>Continuar para {steps[current + 1]!.next}</Button>
        </footer>
      )}
      <Confirm title={saved ? "Desfazer as mudanças?" : "Começar de novo?"} action={saved ? "Desfazer" : "Apagar o rascunho"} danger open={discarding} close={() => setDiscarding(false)} run={async () => draft.reset(saved ? start() : { at: "source", spec: emptySpec() })}>
        <p>{saved ? "O assistente volta ao que está salvo no servidor. O pipeline continua como está." : "As escolhas deste rascunho somem. Os conectores que você criou ficam."}</p>
      </Confirm>
    </div>
  );
}
