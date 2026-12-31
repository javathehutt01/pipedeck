import { useState } from "react";
import { BrandLogo } from "../../art/BrandLogo";
import { Icon } from "../../art/Icon";
import { useConnectorsOf } from "../../lib/api";
import type { Catalog, Connector, DriverSpec, Role } from "../../lib/api-types";
import { plain } from "../../lib/format";
import { connectorStates } from "../../lib/phase";
import { addressOf } from "../../lib/spec";
import { Button, Card, Note, SearchBox, Tag } from "../../ui/base";
import { DriverGrid } from "../../ui/Catalog";
import { ConnectorForm } from "../../ui/ConnectorForm";

/** PickConnector escolhe um conector do lado certo, ou cria um sem sair do assistente. */
export function PickConnector({ role, value, choose, catalog, locked }: { role: Role; value?: Connector; choose: (c: Connector) => void; catalog: Catalog; locked: boolean }) {
  const list = useConnectorsOf(role).data ?? [];
  const [creating, setCreating] = useState<"pick" | DriverSpec | null>(null);
  const [text, setText] = useState("");
  const side = role === "source" ? "entrada" : "saída";
  if (creating === "pick") {
    return (
      <Card title={`Criar uma ${side}`} text="Escolha o tipo do sistema." actions={<Button tone="quiet" onClick={() => setCreating(null)}>Voltar para a lista</Button>}>
        <DriverGrid drivers={catalog.drivers} role={role} actions={(d) => <Button small onClick={() => setCreating(d)}>Escolher {d.label}</Button>} />
      </Card>
    );
  }
  if (creating) {
    return (
      <section className="stack">
        <h2 className="with-logo"><BrandLogo kind={creating.kind} size={40} />Criar {side} {creating.label}</h2>
        <ConnectorForm driver={creating} role={role} cancel={() => setCreating(null)} done={(c) => { setCreating(null); choose(c); }} />
      </section>
    );
  }
  const shown = list.filter((c) => plain(`${c.name} ${c.kind} ${addressOf(c)}`).includes(plain(text)));
  return (
    <Card
      title={role === "source" ? "De onde os dados vêm?" : "Para onde os dados vão?"}
      actions={!locked && list.length > 0 && <Button icon="plus" onClick={() => setCreating("pick")}>Criar {side}</Button>}
    >
      {locked && value ? (
        <>
          <Option connector={value} catalog={catalog} />
          <Note>A {side} não muda depois que o pipeline existe, porque a posição da leitura pertence a ela. Para trocar, crie outro pipeline.</Note>
        </>
      ) : list.length === 0 ? (
        <div className="empty small-empty">
          <p>Você ainda não tem uma {side}. Crie a primeira aqui mesmo.</p>
          <Button tone="primary" icon="plus" onClick={() => setCreating("pick")}>Criar {side}</Button>
        </div>
      ) : (
        <>
          {list.length > 6 && <SearchBox label={`Buscar ${side}`} placeholder="Nome, tipo ou endereço" value={text} change={setText} />}
          <fieldset className="options" data-role={role}>
            <legend className="sr-only">{role === "source" ? "Entradas" : "Saídas"}</legend>
            {shown.map((c) => (
              <label key={c.id} className="option">
                <input type="radio" name={role} checked={value?.id === c.id} onChange={() => choose(c)} />
                <Option connector={c} catalog={catalog} />
              </label>
            ))}
          </fieldset>
        </>
      )}
    </Card>
  );
}

function Option({ connector: c, catalog }: { connector: Connector; catalog: Catalog }) {
  const driver = catalog.drivers.find((d) => d.kind === c.kind);
  return (
    <span className="with-logo grow">
      <BrandLogo kind={c.kind} size={40} />
      <span className="grow">
        <strong className="break">{c.name}</strong>
        <span className="muted small break">{driver?.label ?? c.kind}, {addressOf(c, driver)}</span>
      </span>
      {(c.status.state === "failed" || c.status.state === "warning") && <Tag state={connectorStates[c.status.state]} />}
      <span className="picked"><Icon name="check" size={18} /></span>
    </span>
  );
}
