import { request, useAccess, useChange, useVerifications } from "../../lib/api";
import type { Pipeline, StreamVerification, Verification } from "../../lib/api-types";
import { formatNumber, plural } from "../../lib/format";
import { verificationStates } from "../../lib/phase";
import { Ago, Button, Card, Count, Empty, Failure, Loading, Note, Tag } from "../../ui/base";
import { Nothing } from "../../ui/PipelineList";

/** VerificationTab diz se os dois lados têm as mesmas chaves, e quais faltam ou sobram. */
export function VerificationTab({ p }: { p: Pipeline }) {
  const list = useVerifications(p.id);
  const { canEdit } = useAccess();
  const verify = useChange(() => request("POST", `/pipelines/${p.id}/verify`), "verifications", "pipelines");
  if (list.error && !list.data) return <Failure error={list.error} retry={() => void list.refetch()} />;
  if (!list.data) return <Loading rows={5} />;
  const last = list.data[0];
  const running = list.data.some((v) => v.state === "running");
  const button = canEdit && <Button icon="scale" busy={verify.isPending || running} onClick={() => verify.mutate(undefined)}>{running ? "Comparando" : "Verificar agora"}</Button>;
  if (!last) {
    return (
      <div className="stack">
        <Failure error={verify.error} />
        <Empty pose="search" title="Nenhuma verificação ainda" actions={button}>A verificação lê as chaves da entrada e da saída e diz o que falta e o que sobra. Ela não muda nada.</Empty>
      </div>
    );
  }
  return (
    <div className="stack">
      <Failure error={verify.error} />
      <Last v={last} p={p} button={button} filters={p.spec.steps.some((s) => s.enabled && (s.kind === "filter" || s.kind === "sql"))} />
      {list.data.length > 1 && (
        <Card title="Verificações anteriores" flush>
          <table className="table">
            <thead><tr><th>Quando</th><th>Resultado</th><th>Quem pediu</th><th className="num">Faltam</th><th className="num">Sobram</th></tr></thead>
            <tbody>
              {list.data.slice(1).map((v) => (
                <tr key={v.id}>
                  <td className="main-cell"><Ago at={v.started_at} /></td>
                  <td data-label="Resultado"><Tag state={verificationStates[v.state]} /></td>
                  <td data-label="Quem pediu">{v.started_by || "Pelo horário"}</td>
                  <td className="num" data-label="Faltam"><Count n={sum(v, "missing")} /></td>
                  <td className="num" data-label="Sobram"><Count n={sum(v, "extra")} /></td>
                </tr>
              ))}
            </tbody>
          </table>
        </Card>
      )}
    </div>
  );
}

const sum = (v: Verification, side: "missing" | "extra") => v.streams.reduce((n, s) => n + s[side], 0);

function Last({ v, p, button, filters }: { v: Verification; p: Pipeline; button: React.ReactNode; filters: boolean }) {
  const [missing, extra] = [sum(v, "missing"), sum(v, "extra")];
  const left = v.streams.filter((s) => s.skipped).length;
  const again = p.spec.sync.mode === "batch" ? "rode uma carga" : "copie tudo de novo";
  const different = v.streams.filter((s) => s.missing + s.extra > 0);
  return (
    <>
      <Card
        title="A última verificação"
        text={<><Ago at={v.started_at} />{v.started_by ? `, a pedido de ${v.started_by}` : ", pelo horário"}</>}
        actions={button}
        flush
      >
        <div className="card-body stack tight">
          {v.state === "running" && <Note tone="busy" live title="Comparando as chaves dos dois lados.">Você pode sair desta página. O resultado fica guardado.</Note>}
          {v.state === "match" && <Note tone="ok" title={left > 0 ? "O que deu para comparar tem as mesmas chaves dos dois lados." : "Os dois lados têm as mesmas chaves."}>{v.message}</Note>}
          {v.state === "failed" && <Note tone="bad" title="A verificação não terminou.">{v.message}</Note>}
          {v.state === "mismatch" && (
            <Note tone="warn" title={[missing > 0 && plural(missing, "registro falta na saída", "registros faltam na saída"), extra > 0 && plural(extra, "sobra na saída", "sobram na saída")].filter(Boolean).join(" e ") + "."}>
              {v.message}
              {filters && missing > 0 && <p>Este pipeline tem uma etapa que tira registros. Os que ela tirou contam como falta, e isso é esperado.</p>}
              <p>Uma mudança que chegou durante a comparação também conta. Verifique de novo. {missing > 0 && <>Se a falta continuar, {again}.</>} {extra > 0 && (p.spec.sync.mirror_deletes ? <>O que continuar sobrando sai do destino no fim da próxima leitura completa.</> : <>O que sobra fica no destino, porque este pipeline não reflete exclusões.</>)}</p>
            </Note>
          )}
        </div>
        {v.streams.length > 0 && (
          <table className="table">
            <thead><tr><th>Na entrada</th><th>Na saída</th><th className="num">Linhas na entrada</th><th className="num">Linhas na saída</th><th className="num">Faltam</th><th className="num">Sobram</th></tr></thead>
            <tbody>
              {v.streams.map((s) => (
                <tr key={s.stream}>
                  <td className="main-cell"><code className="strong break">{s.stream}</code>{s.skipped && <p className="small muted">Não comparado. {s.skipped}</p>}</td>
                  <td data-label="Na saída"><code className="break">{s.target}</code></td>
                  {s.skipped ? <><td className="num" data-label="Linhas na entrada"><Nothing /></td><td className="num" data-label="Linhas na saída"><Nothing /></td><td className="num" data-label="Faltam"><Nothing /></td><td className="num" data-label="Sobram"><Nothing /></td></> : (
                    <>
                      <td className="num" data-label="Linhas na entrada">{formatNumber(s.source_rows)}</td>
                      <td className="num" data-label="Linhas na saída">{formatNumber(s.destination_rows)}</td>
                      <td className="num" data-label="Faltam">{s.missing > 0 ? <strong>{formatNumber(s.missing)}</strong> : "0"}</td>
                      <td className="num" data-label="Sobram">{s.extra > 0 ? <strong>{formatNumber(s.extra)}</strong> : "0"}</td>
                    </>
                  )}
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </Card>
      {different.length > 0 && (
        <div className="keys-grid">
          {different.map((s) => <Keys key={s.stream} s={s} />)}
        </div>
      )}
    </>
  );
}

function Keys({ s }: { s: StreamVerification }) {
  const sides: [string, number, string[]][] = [["Faltam na saída", s.missing, s.missing_keys], ["Sobram na saída", s.extra, s.extra_keys]];
  return (
    <Card title={<code>{s.stream}</code>}>
      {sides.filter(([, n]) => n > 0).map(([name, n, keys]) => (
        <div key={name}>
          <h3>{name}</h3>
          {keys.length === 0 ? <p className="muted small">O seu perfil não vê as chaves.</p> : (
            <>
              <ul className="key-list">{keys.map((k) => <li key={k}><code className="break">{k}</code></li>)}</ul>
              {n > keys.length && <p className="muted small">e mais {formatNumber(n - keys.length)}</p>}
            </>
          )}
        </div>
      ))}
    </Card>
  );
}
