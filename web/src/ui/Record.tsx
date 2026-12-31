import { useMemo, useState } from "react";
import type { RecordPair } from "../lib/api-types";
import { same, show } from "../lib/json";
import { outcomes } from "../lib/phase";
import { Note, Tag } from "./base";
import { Toggle } from "./form";

const ops = { insert: "Inclusão", update: "Mudança", delete: "Exclusão" } as const;
export const opName = (op: keyof typeof ops) => ops[op];

type Change = "same" | "changed" | "added" | "removed";
interface Row {
  name: string;
  before: unknown;
  after: unknown;
  change: Change;
}

/** compare liga as colunas pelo nome. Uma coluna renomeada aparece como uma que saiu e outra que entrou. */
export function compare(before: Record<string, unknown>, after: Record<string, unknown> | null): Row[] {
  const names = [...new Set([...Object.keys(before), ...Object.keys(after ?? {})])];
  return names.map((name) => {
    const had = name in before;
    const has = after === null || name in after;
    const change: Change = after === null ? "same" : !had ? "added" : !has ? "removed" : same(before[name], after[name]) ? "same" : "changed";
    return { name, before: before[name], after: after?.[name], change };
  });
}

const changeNames: Record<Change, string> = { same: "", changed: "mudou", added: "nova", removed: "saiu" };

/** RecordDiff mostra um registro antes e depois, com o que mudou em destaque. */
export function RecordDiff({ pair }: { pair: RecordPair }) {
  const [onlyChanged, setOnlyChanged] = useState(false);
  const rows = useMemo(() => compare(pair.before, pair.after), [pair]);
  const changed = rows.filter((r) => r.change !== "same");
  const shown = onlyChanged && changed.length > 0 ? changed : rows;
  return (
    <div className="record">
      {pair.outcome !== "delivered" && (
        <Note tone={pair.outcome === "rejected" ? "bad" : "quiet"} title={pair.outcome === "rejected" ? "Este registro foi recusado." : "Este registro não segue para a saída."}>
          {pair.reason}
        </Note>
      )}
      {pair.after !== null && changed.length > 0 && changed.length < rows.length && <Toggle label="Mostrar só o que mudou" checked={onlyChanged} change={setOnlyChanged} />}
      <table className={`diff${pair.after === null ? " one-side" : ""}`}>
        <thead>
          <tr>
            <th>Coluna</th>
            <th>Antes</th>
            {pair.after !== null && <th>Depois</th>}
          </tr>
        </thead>
        <tbody>
          {shown.map((r) => (
            <tr key={r.name} data-change={r.change}>
              <th scope="row">
                <code className="break">{r.name}</code>
                {r.change !== "same" && <span className="change">{changeNames[r.change]}</span>}
              </th>
              <td data-label="Antes">{r.change === "added" ? <span className="muted">não existia</span> : <Value value={r.before} />}</td>
              {pair.after !== null && <td data-label="Depois">{r.change === "removed" ? <span className="muted">não segue</span> : <Value value={r.after} />}</td>}
            </tr>
          ))}
        </tbody>
      </table>
      {pair.after !== null && changed.length === 0 && <p className="muted small">Nenhuma etapa mudou este registro.</p>}
    </div>
  );
}

export function Value({ value }: { value: unknown }) {
  const special = value === null || value === undefined || value === "";
  return special ? <em className="muted">{show(value)}</em> : <code className="value">{show(value)}</code>;
}

export const OutcomeTag = ({ pair }: { pair: RecordPair }) => <Tag state={outcomes[pair.outcome]} />;
