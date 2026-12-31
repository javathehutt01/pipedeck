import { useState } from "react";
import { Link, useLocation, useSearchParams } from "wouter";
import { BrandLogo, useDriver } from "../art/BrandLogo";
import { useAccess, useCatalog, useConnectors, useConnectorsOf } from "../lib/api";
import type { Connector, DriverSpec, Role } from "../lib/api-types";
import { plain } from "../lib/format";
import { connectorStates } from "../lib/phase";
import { addressOf } from "../lib/spec";
import { Ago, Card, Empty, Failure, LinkButton, Loading, PageHeader, SearchBox, Tabs, Tag } from "../ui/base";
import { DriverGrid } from "../ui/Catalog";
import { PlaceName } from "../ui/Flow";

type Tab = "source" | "destination" | "catalog";

export default function Connectors() {
  const [query] = useSearchParams();
  const { canEdit } = useAccess();
  const connectors = useConnectors();
  const catalog = useCatalog();
  const wanted = query.get("tab");
  const tab: Tab = wanted === "destination" || wanted === "catalog" ? wanted : "source";
  const count = (role: Role) => connectors.data?.filter((c) => c.role === role).length;
  const role = tab === "destination" ? "destination" : "source";
  return (
    <>
      <PageHeader
        title="Conectores"
        text="Os seus sistemas, já configurados. Cada um é uma entrada ou uma saída."
        actions={canEdit && tab !== "catalog" && !!count(role) && <LinkButton to={`/connectors/new?role=${role}`} tone="primary" icon="plus">{role === "source" ? "Criar entrada" : "Criar saída"}</LinkButton>}
      />
      <Tabs
        label="Conectores"
        current={tab}
        items={[
          { key: "source", to: "/connectors", label: "Entradas", count: count("source") },
          { key: "destination", to: "/connectors?tab=destination", label: "Saídas", count: count("destination") },
          { key: "catalog", to: "/connectors?tab=catalog", label: "Catálogo", count: catalog.data?.drivers.length },
        ]}
      />
      {tab === "catalog" ? <Catalog /> : <Mine key={role} role={role} />}
    </>
  );
}

const texts = {
  source: { title: "Nenhuma entrada ainda", text: "Uma entrada diz de onde os dados vêm. Crie uma para usar nos seus pipelines.", action: "Criar entrada" },
  destination: { title: "Nenhuma saída ainda", text: "Uma saída diz para onde os dados vão. Crie uma para usar nos seus pipelines.", action: "Criar saída" },
};

function Mine({ role }: { role: Role }) {
  const connectors = useConnectorsOf(role);
  const { canEdit } = useAccess();
  const [text, setText] = useState("");
  if (connectors.error && !connectors.data) return <Failure error={connectors.error} retry={() => void connectors.refetch()} />;
  if (!connectors.data) return <Loading rows={4} />;
  const t = texts[role];
  if (connectors.data.length === 0) {
    return <Empty pose="search" title={t.title} actions={canEdit && <LinkButton to={`/connectors/new?role=${role}`} tone="primary" icon="plus">{t.action}</LinkButton>}>{canEdit ? t.text : "Uma pessoa com o perfil Editor pode criar."}</Empty>;
  }
  const list = connectors.data.filter((c) => plain(`${c.name} ${c.kind} ${addressOf(c)}`).includes(plain(text))).toSorted((a, b) => a.name.localeCompare(b.name));
  return (
    <>
      {connectors.data.length > 6 && <div className="toolbar"><SearchBox label="Buscar conector" placeholder="Nome, tipo ou endereço" value={text} change={setText} /></div>}
      <Card flush>
        {list.length === 0 ? <Empty compact title="Nada combina com a busca">Tente outro nome.</Empty> : (
          <table className="table connectors">
            <thead>
              <tr>
                <th><PlaceName place={role} /></th>
                <th>Endereço</th>
                <th>Último teste</th>
                <th>Pipelines que usam</th>
              </tr>
            </thead>
            <tbody>{list.map((c) => <Row key={c.id} c={c} />)}</tbody>
          </table>
        )}
      </Card>
    </>
  );
}

function Row({ c }: { c: Connector }) {
  const [, go] = useLocation();
  const { driver, label } = useDriver(c.kind);
  return (
    <tr className="clickable" onClick={(e) => !(e.target as HTMLElement).closest("a, button") && !window.getSelection()?.toString() && go(`/connectors/${c.id}`)}>
      <td className="main-cell">
        <span className="with-logo">
          <BrandLogo kind={c.kind} size={36} />
          <span>
            <Link href={`/connectors/${c.id}`} className="row-title break">{c.name}</Link>
            <span className="muted">{label}</span>
          </span>
        </span>
      </td>
      <td data-label="Endereço"><code className="break">{addressOf(c, driver)}</code></td>
      <td data-label="Último teste">
        <Tag state={connectorStates[c.status.state]} />
        {c.status.checked_at && <span className="small muted next-run"><Ago at={c.status.checked_at} /></span>}
      </td>
      <td data-label="Pipelines que usam">
        {c.pipelines.length === 0 ? <span className="muted">Nenhum</span> : (
          <ul className="links">
            {c.pipelines.slice(0, 2).map((p) => <li key={p.id}><Link href={`/pipelines/${p.id}`} className="break">{p.name}</Link></li>)}
            {c.pipelines.length > 2 && <li className="muted">e mais {c.pipelines.length - 2}</li>}
          </ul>
        )}
      </td>
    </tr>
  );
}

function Catalog() {
  const catalog = useCatalog();
  const { canEdit } = useAccess();
  const connectors = useConnectors().data ?? [];
  if (catalog.error && !catalog.data) return <Failure error={catalog.error} retry={() => void catalog.refetch()} />;
  if (!catalog.data) return <Loading rows={6} />;
  const used = (d: DriverSpec) => connectors.filter((c) => c.kind === d.kind).length;
  return (
    <DriverGrid
      drivers={catalog.data.drivers}
      used={used}
      actions={(d) => canEdit && (
        <>
          {d.roles.includes("source") && <LinkButton small to={`/connectors/new?kind=${d.kind}&role=source`} icon="source">Usar como entrada</LinkButton>}
          {d.roles.includes("destination") && <LinkButton small to={`/connectors/new?kind=${d.kind}&role=destination`} icon="destination">Usar como saída</LinkButton>}
        </>
      )}
    />
  );
}
