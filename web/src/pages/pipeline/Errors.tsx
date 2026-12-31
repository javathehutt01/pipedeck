import { type FormEvent, useState } from "react";
import { fieldErrors, request, useAccess, useCatalog, useChange, useDeadLetters } from "../../lib/api";
import type { DeadLetter, DeadLetterDecided, DeadLetterDecision, DeadLetterState, Pipeline } from "../../lib/api-types";
import { formatNumber, plural } from "../../lib/format";
import { editText, parseEdited, same } from "../../lib/json";
import { useNotices } from "../../lib/notice";
import type { State } from "../../lib/phase";
import { keysBefore } from "../../lib/steps";
import { Ago, Button, Card, Choices, Count, Empty, Failure, Loading, More, Note, Tag } from "../../ui/base";
import { Confirm, Dialog } from "../../ui/Dialog";
import { Control } from "../../ui/form";
import { opName, Value } from "../../ui/Record";

const states: Record<DeadLetterState, State> = {
  waiting: { label: "À espera", tone: "warn", icon: "clock" },
  resending: { label: "Reenviando", tone: "busy", icon: "redo" },
  resent: { label: "Reenviado", tone: "ok", icon: "check" },
  superseded: { label: "Superado", tone: "quiet", icon: "check" },
  discarded: { label: "Descartado", tone: "quiet", icon: "trash" },
};

/** ErrorsTab deixa a pessoa consertar, reenviar ou descartar o que foi recusado. */
export function ErrorsTab({ p }: { p: Pipeline }) {
  const { canEdit } = useAccess();
  const { notify } = useNotices();
  const [state, setState] = useState<DeadLetterState | "all">("waiting");
  const letters = useDeadLetters(p.id, state === "all" ? "" : state);
  const [picked, setPicked] = useState<Set<string>>(new Set());
  const [fixing, setFixing] = useState<DeadLetter | null>(null);
  const [asking, setAsking] = useState<{ action: "resend" | "discard"; all: boolean; count: number; until: string | null } | null>(null);
  const decide = useChange((d: DeadLetterDecision) => request<DeadLetterDecided>("POST", `/pipelines/${p.id}/dead-letters`, d), "dead-letters", "pipelines", "overview");

  if (letters.error && !letters.data) return <Failure error={letters.error} retry={() => void letters.refetch()} />;
  if (!letters.data) return <Loading rows={5} />;
  const items = letters.data.pages.flatMap((page) => page.items);
  const { waiting, reasons } = letters.data.pages[0]!;
  const open = items.filter((d) => d.state === "waiting");
  const chosen = open.filter((d) => picked.has(d.id));
  const count = asking?.count ?? 0;
  // O que a pessoa vê neste instante. Quem chegar com o diálogo aberto espera a sua vez.
  const ask = (action: "resend" | "discard", all: boolean) => setAsking({ action, all, count: all ? waiting : chosen.length, until: open[0]?.id ?? null });
  const most = reasons[0]?.count ?? 1;
  const done = (action: "resend" | "discard", n: number, along: number) => {
    setPicked(new Set());
    const also = along > 0 ? ` ${plural(along, "registro mais antigo da mesma linha foi junto", "registros mais antigos das mesmas linhas foram junto")}.` : "";
    notify(action === "resend" ? `${plural(n, "registro voltou", "registros voltaram")} para o caminho.${also}` : `${plural(n, "registro foi descartado", "registros foram descartados")}.`);
  };

  return (
    <div className="stack">
      {waiting > 0 && reasons.length > 0 && (
        <Card title={plural(waiting, "registro espera uma decisão", "registros esperam uma decisão")} text="Registros recusados com o mesmo motivo costumam ter a mesma causa." actions={canEdit && (
          <>
            <Button icon="redo" onClick={() => ask("resend", true)}>{waiting === 1 ? "Reenviar o registro" : `Reenviar os ${formatNumber(waiting)}`}</Button>
            <Button icon="trash" onClick={() => ask("discard", true)}>{waiting === 1 ? "Descartar o registro" : `Descartar os ${formatNumber(waiting)}`}</Button>
          </>
        )}>
          <ul className="reasons">
            {reasons.map((r) => (
              <li key={r.reason}>
                <span className="break">{r.reason}</span>
                <span className="reason-bar" aria-hidden="true"><span style={{ transform: `scaleX(${r.count / most})` }} /></span>
                <strong className="num"><Count n={r.count} /></strong>
              </li>
            ))}
          </ul>
        </Card>
      )}
      <div className="toolbar">
        <Choices label="Situação" value={state} change={(v) => { setState(v); setPicked(new Set()); }} options={[{ value: "waiting", label: "À espera" }, { value: "resent", label: "Reenviados" }, { value: "superseded", label: "Superados" }, { value: "discarded", label: "Descartados" }, { value: "all", label: "Todos" }]} />
      </div>
      {state === "superseded" && <Note>A mesma linha chegou de novo, com um valor mais novo. Reenviar o antigo gravaria um dado velho por cima.</Note>}
      {!canEdit && !letters.isPlaceholderData && items.length > 0 && <Note>O seu perfil vê o motivo, mas não o conteúdo dos registros.</Note>}
      {letters.isPlaceholderData ? <Loading rows={5} label="Buscando registros" /> : items.length === 0 ? (
        state === "waiting" ? <Empty pose="calm" title="A fila está vazia">Nenhum registro espera uma decisão.</Empty> : <Empty compact title="Nenhum registro nesta situação">Escolha outra situação acima.</Empty>
      ) : (
        <Card flush>
          {canEdit && open.length > 0 && (
            <div className="bulk">
              <label><input type="checkbox" checked={chosen.length === open.length} ref={(e) => { if (e) e.indeterminate = chosen.length > 0 && chosen.length < open.length; }} onChange={(e) => setPicked(new Set(e.target.checked ? open.map((d) => d.id) : []))} />{chosen.length > 0 ? `${plural(chosen.length, "marcado", "marcados")}` : "Marcar os que estão na tela"}</label>
              {chosen.length > 0 && (
                <span className="actions">
                  <Button small icon="redo" onClick={() => ask("resend", false)}>Reenviar {plural(chosen.length, "registro", "registros")}</Button>
                  <Button small icon="trash" onClick={() => ask("discard", false)}>Descartar</Button>
                </span>
              )}
            </div>
          )}
          <ul className="letters">
            {items.map((d) => <Letter key={d.id} d={d} p={p} canEdit={canEdit} picked={picked.has(d.id)} pick={(on) => setPicked((old) => { const next = new Set(old); if (on) next.add(d.id); else next.delete(d.id); return next; })} fix={() => setFixing(d)} />)}
          </ul>
          <More query={letters} />
        </Card>
      )}
      <Confirm
        title={asking?.action === "discard" ? `Descartar ${plural(count, "registro", "registros")}?` : `Reenviar ${plural(count, "registro", "registros")}?`}
        action={asking?.action === "discard" ? "Descartar" : "Reenviar"}
        danger={asking?.action === "discard"}
        open={asking !== null}
        close={() => setAsking(null)}
        run={async () => {
          const { action, all, until } = asking!;
          const { along } = await decide.mutateAsync({ action, ids: all ? [] : chosen.map((d) => d.id), all, until: all ? until : null, changes: {} });
          done(action, count, along);
        }}
      >
        {asking?.action === "discard" ? <p>Eles não vão chegar ao destino. O motivo e a decisão ficam guardados no histórico.</p> : <p>Eles passam de novo pelas etapas, como estão agora. Se a causa continuar, voltam para esta fila. Um registro mais antigo da mesma linha vai junto quando só ele tem o valor de uma coluna.</p>}
      </Confirm>
      {fixing && <FixRecord d={fixing} p={p} close={() => setFixing(null)} send={async (changes) => { const { along } = await decide.mutateAsync({ action: "resend", ids: [fixing.id], all: false, until: null, changes }); done("resend", 1, along); }} />}
    </div>
  );
}

function Letter({ d, p, canEdit, picked, pick, fix }: { d: DeadLetter; p: Pipeline; canEdit: boolean; picked: boolean; pick: (on: boolean) => void; fix: () => void }) {
  const catalog = useCatalog().data;
  const [open, setOpen] = useState(false);
  const step = d.step_id ? p.spec.steps.find((s) => s.id === d.step_id) : undefined;
  const stepName = catalog?.steps.find((s) => s.kind === step?.kind)?.label;
  const by = { source: "A entrada recusou", transform: stepName ? `A etapa ${stepName} recusou` : "Uma etapa recusou", destination: "A saída recusou" }[d.rejected_by];
  return (
    <li>
      {canEdit && <input type="checkbox" aria-label={`Marcar o registro de ${d.stream}, ${d.reason}`} checked={picked} disabled={d.state !== "waiting"} onChange={(e) => pick(e.target.checked)} />}
      <div className="grow">
        <p className="strong break">{d.reason}</p>
        <p className="small muted break">{by}. {opName(d.op)} em <code>{d.stream}</code>, <Ago at={d.at} />.{d.origin && <> Posição na entrada <code>{d.origin}</code>.</>}</p>
        {d.decided_by && d.decided_at && <p className="small muted">Decisão de {d.decided_by}, <Ago at={d.decided_at} />.</p>}
        {open && d.record && (
          <table className="diff one-side rise"><thead><tr><th>Coluna</th><th>Valor na entrada</th></tr></thead>
            <tbody>{Object.entries(d.record).map(([k, v]) => <tr key={k}><th scope="row"><code className="break">{k}</code></th><td data-label="Valor"><Value value={v} /></td></tr>)}</tbody>
          </table>
        )}
      </div>
      <div className="letter-end">
        {d.state !== "waiting" && <Tag state={states[d.state]} />}
        {d.record && <Button small tone="quiet" aria-expanded={open} onClick={() => setOpen(!open)}>{open ? "Esconder registro" : "Ver registro"}</Button>}
        {canEdit && d.state === "waiting" && d.record && d.op !== "delete" && <Button small icon="edit" onClick={fix}>Consertar</Button>}
      </div>
    </li>
  );
}

/** FixRecord muda valores de um registro e reenvia. Só o que mudou vai para o servidor. */
function FixRecord({ d, p, close, send }: { d: DeadLetter; p: Pipeline; close: () => void; send: (changes: Record<string, unknown>) => Promise<void> }) {
  const record = d.record ?? {};
  const stream = p.spec.streams.find((s) => s.source === d.stream);
  const keys = stream ? keysBefore(stream.keys, p.spec.steps, stream.source) : [];
  const [texts, setTexts] = useState<Record<string, string | null>>(() => Object.fromEntries(Object.entries(record).map(([k, v]) => [k, v === null ? null : editText(v)])));
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<unknown>(null);
  const changes = Object.fromEntries(
    Object.entries(texts).flatMap(([k, text]): [string, unknown][] => {
      if (text === (record[k] === null ? null : editText(record[k]))) return [];
      const value = text === null ? null : parseEdited(text, record[k]);
      return same(value, record[k]) ? [] : [[k, value]];
    }),
  );
  const count = Object.keys(changes).length;
  const submit = async (e: FormEvent) => {
    e.preventDefault();
    setBusy(true);
    setError(null);
    try {
      await send(changes);
      close();
    } catch (problem) {
      setError(problem);
      setBusy(false);
    }
  };
  return (
    <Dialog title="Consertar o registro" open close={close} wide firm busy={busy}>
      <form className="dialog-body" onSubmit={submit}>
        <Note tone="warn" title={d.reason}>O conserto vale só para este reenvio. O registro na entrada continua como está.</Note>
        <div className="fields fix-fields">
          {Object.keys(record).map((k) => {
            const locked = keys.includes(k);
            const text = texts[k] ?? null;
            const long = typeof record[k] === "object" && record[k] !== null && !("text" in (record[k] as object));
            return (
              <Control key={k} label={<><code>{k}</code>{k in changes && <span className="change">mudou</span>}</>} help={locked ? "Faz parte da chave e não muda." : undefined} error={fieldErrors(error)[k]}>
                {(aria) => (
                  <div className="secret">
                    {long ? <textarea {...aria} className="code" rows={3} value={text ?? ""} onChange={(e) => setTexts((t) => ({ ...t, [k]: e.target.value }))} /> : <input {...aria} className="code" disabled={locked} value={text ?? ""} placeholder={text === null ? "vazio" : text === "" ? "texto vazio" : undefined} spellCheck={false} onChange={(e) => setTexts((t) => ({ ...t, [k]: e.target.value }))} />}
                    {!locked && text !== null && <Button small tone="quiet" aria-label={`Esvaziar ${k}`} onClick={() => setTexts((t) => ({ ...t, [k]: null }))}>Esvaziar</Button>}
                  </div>
                )}
              </Control>
            );
          })}
        </div>
        <Failure error={error} />
        <footer>
          <Button disabled={busy} onClick={close}>Voltar</Button>
          <Button type="submit" tone="primary" icon="redo" busy={busy}>{count === 0 ? "Reenviar sem mudar" : `Consertar e reenviar`}</Button>
        </footer>
      </form>
    </Dialog>
  );
}
