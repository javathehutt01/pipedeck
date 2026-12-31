import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { useMemo, useState } from "react";
import { request } from "../lib/api";
import type { Preview as PreviewResult, PreviewRequest, Step, StepSpec } from "../lib/api-types";
import { useSettled } from "../lib/draft";
import { formatNumber, plural } from "../lib/format";
import { outcomes } from "../lib/phase";
import { cleanSteps } from "../lib/steps";
import { Empty, Failure, IconButton, Loading, Tag } from "./base";
import { SelectField } from "./form";
import { opName, RecordDiff } from "./Record";

/** usePreview espera a pessoa parar de digitar. Um pedido novo cancela o anterior. */
export function usePreview(source: string, stream: string, options: Record<string, string>, steps: Step[], specs: StepSpec[]) {
  const input = useMemo<PreviewRequest>(() => ({ source_id: source, stream, source_options: options, steps: cleanSteps(steps, specs), limit: 20 }), [source, stream, options, steps, specs]);
  const settled = useSettled(JSON.stringify(input));
  return useQuery({
    queryKey: ["preview", settled],
    enabled: source !== "" && stream !== "",
    queryFn: ({ signal }) => request<PreviewResult>("POST", "/preview", JSON.parse(settled), { signal, exact: true }),
    placeholderData: keepPreviousData,
    staleTime: 60_000,
    gcTime: 60_000,
    retry: false,
  });
}

/** Na prévia nada foi entregue. */
const goes = { ...outcomes.delivered, label: "Segue para a saída" };

interface Props {
  preview: ReturnType<typeof usePreview>;
  streams: string[];
  stream: string;
  setStream: (name: string) => void;
}

/** Preview mostra um registro real por vez, antes e depois das etapas. Nada é gravado. */
export function Preview({ preview, streams, stream, setStream }: Props) {
  const [index, setIndex] = useState(0);
  const records = preview.data?.records ?? [];
  const at = Math.min(index, Math.max(0, records.length - 1));
  const pair = records[at];
  const lost = records.filter((r) => r.outcome !== "delivered").length;
  return (
    <section className="preview card" aria-label="Prévia">
      <header>
        <div className="grow">
          <h2>Prévia</h2>
          <p className="muted">{preview.isPlaceholderData ? "Atualizando com o que você mudou." : "Registros reais da entrada. Nada é gravado."}</p>
        </div>
        {preview.isFetching && <span className="spinner" role="status" aria-label="Atualizando a prévia" />}
      </header>
      {streams.length > 1 && <SelectField label="De onde vêm os registros" value={stream} change={(v) => { setStream(v); setIndex(0); }} choices={streams.map((s) => ({ value: s, label: s }))} />}
      {preview.error && <Failure error={preview.error} retry={() => void preview.refetch()} />}
      {preview.isPending && !preview.error && <Loading rows={5} label="Buscando registros" />}
      {!preview.error && preview.data && records.length === 0 && <Empty compact title="Não há registros para mostrar">A entrada está vazia. As etapas valem para o que chegar depois.</Empty>}
      {!preview.error && pair && (
        <>
          <div className="pager">
            <IconButton icon="back" label="Registro anterior" disabled={at === 0} onClick={() => setIndex(at - 1)} />
            <span className="grow"><span className="nowrap">Registro {at + 1} de {records.length}</span> <span className="muted small nowrap">{opName(pair.op)}</span></span>
            <Tag state={pair.outcome === "delivered" ? goes : outcomes[pair.outcome]} />
            <IconButton icon="chevron" label="Próximo registro" disabled={at === records.length - 1} onClick={() => setIndex(at + 1)} />
          </div>
          <RecordDiff pair={pair} />
          <p className="muted small">
            {lost === 0 ? `Todos os ${plural(records.length, "registro", "registros")} da amostra seguem para a saída.` : `${plural(records.length - lost, "registro segue", "registros seguem")} para a saída e ${plural(lost, "não segue", "não seguem")}.`}{" "}
            {preview.data!.steps.length > 0 && preview.data!.took_micros > 0 && `As etapas levaram ${formatNumber(Math.max(1, preview.data!.took_micros / 1000))} ms.`}
          </p>
        </>
      )}
    </section>
  );
}
