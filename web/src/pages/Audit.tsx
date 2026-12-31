import { useState } from "react";
import { Icon } from "../art/Icon";
import { useAudit, useCatalog, useConnectors, useUsers } from "../lib/api";
import type { AuditEntry } from "../lib/api-types";
import { fieldLabel, fieldValue, relevant } from "../lib/audit";
import { dateTime, plural } from "../lib/format";
import { Ago, Card, Empty, Failure, Loading, More, PageHeader } from "../ui/base";
import { SelectField } from "../ui/form";

/** O servidor filtra pelo começo do nome da ação. */
const actions = [
  { value: "", label: "Todas" },
  { value: "pipeline", label: "Pipelines" },
  { value: "connector", label: "Conectores" },
  { value: "user", label: "Pessoas" },
  { value: "token", label: "Tokens" },
  { value: "settings", label: "Configurações" },
  { value: "session", label: "Quem entrou e saiu" },
];

export default function Audit() {
  const [actor, setActor] = useState("");
  const [action, setAction] = useState("");
  const audit = useAudit(actor, action);
  const users = useUsers().data ?? [];
  const list = audit.data?.pages.flatMap((p) => p.items) ?? [];
  return (
    <>
      <PageHeader title="Auditoria" text="Quem fez o quê, com o antes e o depois. Ninguém muda este registro. Ele some depois do prazo em Configurações." />
      <div className="toolbar inline-fields">
        <SelectField label="Pessoa" value={actor} change={setActor} choices={[{ value: "", label: "Todas" }, ...users.map((u) => ({ value: u.login, label: u.name }))]} />
        <SelectField label="Ação" value={action} change={setAction} choices={actions} />
      </div>
      {audit.error && !audit.data ? <Failure error={audit.error} retry={() => void audit.refetch()} /> : !audit.data || audit.isPlaceholderData ? <Loading rows={6} /> : (
        <Card flush>
          {list.length === 0 ? <Empty pose="search" title="Nada combina com o filtro">Escolha outra pessoa ou outra ação.</Empty> : <ol className="audit">{list.map((e) => <Entry key={e.id} e={e} />)}</ol>}
          <More query={audit} />
        </Card>
      )}
    </>
  );
}

function Entry({ e }: { e: AuditEntry }) {
  const catalog = useCatalog().data;
  const connectors = useConnectors().data;
  const changes = relevant(e.changes);
  const created = changes.every((c) => c.before === "");
  const show = (field: string, value: string) => value ? <span className="break">{fieldValue(field, value, catalog, connectors)}</span> : <em className="muted">vazio</em>;
  return (
    <li>
      <div className="grow">
        <p className="strong break">{e.message}</p>
        <p className="muted small">{dateTime(e.at)}, <Ago at={e.at} />.{e.token && <> Pelo token {e.token}.</>} Endereço <code>{e.address}</code></p>
        {changes.length > 0 && (
          <details className="columns">
            <summary><Icon name="chevron" size={16} /> {created ? "Ver como ficou" : `Ver ${plural(changes.length, "mudança", "mudanças")}`}</summary>
            <table className="diff changes">
              <thead><tr><th>Campo</th>{!created && <th>Antes</th>}<th>{created ? "Valor" : "Depois"}</th></tr></thead>
              <tbody>
                {changes.map((c) => (
                  <tr key={c.field} data-change={created ? undefined : "changed"}>
                    <th scope="row">{fieldLabel(c.field, catalog)}</th>
                    {!created && <td data-label="Antes">{show(c.field, c.before)}</td>}
                    <td data-label={created ? "Valor" : "Depois"}>{show(c.field, c.after)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </details>
        )}
      </div>
    </li>
  );
}
