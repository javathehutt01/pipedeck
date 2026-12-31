import { useQuery } from "@tanstack/react-query";
import { type ReactNode, useEffect, useMemo } from "react";
import { ApiError, request, usePipelines, useSchedule } from "../../lib/api";
import type { ValidationReport } from "../../lib/api-types";
import { useSettled } from "../../lib/draft";
import { bytes, plural, words } from "../../lib/format";
import { cannotMirror, suggestName, toRequest } from "../../lib/spec";
import { summarize } from "../../lib/steps";
import { Button, Card, Failure, Loading, Note } from "../../ui/base";
import { Checks } from "../../ui/Checks";
import { AreaField, TextField } from "../../ui/form";
import { Unfinished, unfinished } from "../../ui/Steps";
import type { StepProps } from "./Wizard";

/** ReviewStep diz em frases o que vai acontecer e confere tudo no servidor antes de criar. */
export function ReviewStep({ spec, change, catalog, source, destination, saved, busy, error, back, send }: Omit<StepProps, "chooseSource"> & { busy: "start" | "save" | null; error: ReactNode; back: () => void; send: (start: boolean) => void }) {
  const names = usePipelines().data?.filter((p) => p.id !== saved?.id).map((p) => p.spec.name) ?? [];
  const sourceDriver = catalog.drivers.find((d) => d.kind === source?.kind);
  const destinationDriver = catalog.drivers.find((d) => d.kind === destination?.kind);
  const suggestion = suggestName(source, destination);
  useEffect(() => {
    if (spec.name === "" && suggestion) change({ name: suggestion });
    // Só na chegada. Quem apagou o nome para escrever outro não quer a sugestão de volta.
    // oxlint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const lacking = unfinished(spec.steps, catalog);
  const taken = names.includes(spec.name.trim());
  // O nome e a descrição não mudam a conferência, e ela vai até os dois sistemas.
  const body = useMemo(() => JSON.stringify({ ...toRequest(spec, catalog.steps, sourceDriver, destinationDriver), name: suggestion || "conferência", description: "" }), [spec, catalog, sourceDriver, destinationDriver, suggestion]);
  const settled = useSettled(body, 400);
  const report = useQuery({
    queryKey: ["validate", saved?.id, settled],
    enabled: lacking.length === 0,
    queryFn: ({ signal }) => request<ValidationReport>("POST", `/pipelines/validate${saved ? `?id=${saved.id}` : ""}`, JSON.parse(settled), { signal }),
    staleTime: 0,
    gcTime: 0,
    retry: false,
  });
  const why = lacking.length > 0 ? "Complete a transformação para continuar." : !spec.name.trim() ? "Dê um nome ao pipeline." : taken ? "Escolha outro nome." : report.isFetching ? "Conferindo os dois sistemas." : !report.data?.ok ? "Resolva o que a conferência apontou." : null;
  const unreachable = report.error instanceof ApiError;
  return (
    <>
    <div className="split">
      <div className="stack">
        <Card title="Como chamar este pipeline?">
          <div className="fields">
            <TextField label="Nome" required value={spec.name} change={(name) => change({ name })} error={taken ? "Outro pipeline já usa este nome." : spec.name.trim() ? undefined : "Dê um nome ao pipeline."} />
            <AreaField label="Descrição" optional rows={2} value={spec.description} change={(description) => change({ description })} help="Para que serve e quem usa os dados." />
          </div>
        </Card>
        <Card title={saved ? "O que ele vai fazer" : "O que vai acontecer"}>
          <Summary {...{ spec, catalog, source, destination }} />
        </Card>
      </div>
      <div className="stack">
        <Card title="Conferência" text="O Pipedeck confere os dois sistemas antes de começar." actions={report.data && <Button small icon="redo" busy={report.isFetching} onClick={() => void report.refetch()}>Conferir de novo</Button>}>
          <Unfinished names={lacking} />
          {report.isLoading && <Loading rows={4} label="Conferindo" />}
          {unreachable && <Failure error={report.error} retry={() => void report.refetch()} />}
          {report.data && !report.data.ok && <Note tone="bad" title="Ainda não dá para iniciar.">Resolva o que falhou e confira de novo.</Note>}
          {report.data && <Checks checks={report.data.checks} />}
        </Card>
      </div>
    </div>
      {error}
      <footer className="wizard-end">
        <Button icon="back" onClick={back}>Voltar</Button>
        <span className="grow muted" role="status">{why}</span>
        {saved ? (
          <Button tone="primary" busy={busy !== null} disabled={why !== null} onClick={() => send(false)}>Salvar pipeline</Button>
        ) : (
          <>
            <Button busy={busy === "save"} disabled={why !== null || busy !== null} onClick={() => send(false)}>Criar parado</Button>
            <Button tone="primary" icon="play" busy={busy === "start"} disabled={why !== null || busy !== null} onClick={() => send(true)}>Criar e iniciar</Button>
          </>
        )}
      </footer>
    </>
  );
}

export function Summary({ spec, catalog, source, destination }: Omit<StepProps, "change" | "chooseSource">) {
  const driver = catalog.drivers.find((d) => d.kind === source?.kind);
  const target = catalog.drivers.find((d) => d.kind === destination?.kind);
  const batch = spec.sync.mode === "batch";
  const schedule = useSchedule(batch ? (spec.sync.schedule ?? "") : "", spec.sync.timezone ?? "").data;
  const steps = spec.steps.filter((s) => s.enabled);
  const keyless = spec.streams.filter((s) => s.keys.length === 0);
  const few = spec.streams.length <= 4;
  return (
    <div className="summary">
      <section data-role="source">
        <h3>Entrada</h3>
        <p>Lê {few ? words(spec.streams.map((s) => s.source)) : plural(spec.streams.length, driver?.object_name ?? "item", driver?.object_name_plural ?? "itens")} de <strong>{source?.name}</strong>.</p>
        <p>{batch ? (spec.sync.schedule ? `Faz uma carga completa por vez. ${schedule?.text ?? "Segue o horário marcado"}.` : "Faz uma carga completa quando alguém pedir.") : "Copia o que já existe e depois segue as mudanças, sem parar."}</p>
        {batch && spec.sync.schedule && <p>{spec.sync.wait_first ? "A primeira carga também espera o horário." : "A primeira carga começa assim que ele iniciar."}</p>}
        {spec.limits.read_bytes_per_second > 0 && <p>Lê no máximo {bytes(spec.limits.read_bytes_per_second)} por segundo.</p>}
      </section>
      <section data-role="transform">
        <h3>Transformação</h3>
        {steps.length === 0 ? <p>Copia sem mudar nada.</p> : (
          <ol>{steps.map((s) => {
            const known = catalog.steps.find((k) => k.kind === s.kind);
            return <li key={s.id}><strong>{known?.label ?? s.kind}</strong>{known && <span className="muted break"> {summarize(known, s)}</span>}</li>;
          })}</ol>
        )}
      </section>
      <section data-role="destination">
        <h3>Saída</h3>
        <p>Grava em <strong>{destination?.name}</strong>{few && <>, em {words(spec.streams.map((s) => s.target))}</>}.</p>
        {keyless.length > 0 && <p>{keyless.length === spec.streams.length ? "Só acrescenta linhas, porque a entrada não tem chave." : `Em ${words(keyless.map((s) => s.target))}, só acrescenta linhas, por falta de chave.`} Uma nova tentativa pode repetir algumas.</p>}
        {spec.sync.mirror_deletes && cannotMirror(spec, target) === null && <p>{batch ? "Depois de cada carga, apaga o que não veio." : "Quando você copiar tudo de novo, apaga o que não veio."}</p>}
        {keyless.length === 0 && target?.destination_guarantee && <p className="muted">{target.destination_guarantee}</p>}
      </section>
    </div>
  );
}
