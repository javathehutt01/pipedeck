import { useLocation, useSearchParams } from "wouter";
import { BrandLogo } from "../art/BrandLogo";
import { useCatalog, useConnector } from "../lib/api";
import type { Role } from "../lib/api-types";
import { plural } from "../lib/format";
import { useNotices } from "../lib/notice";
import { Choices, Failure, LinkButton, Loading, PageHeader } from "../ui/base";
import { DriverGrid } from "../ui/Catalog";
import { ConnectorForm } from "../ui/ConnectorForm";
import { PlaceName } from "../ui/Flow";

/** ConnectorEdit cria um conector, ou muda um que existe quando há `id`. */
export default function ConnectorEdit({ id }: { id?: string }) {
  return id ? <Change id={id} /> : <Create />;
}

const sides: { value: Role; label: string }[] = [
  { value: "source", label: "Entrada" },
  { value: "destination", label: "Saída" },
];

function Create() {
  const [query, setQuery] = useSearchParams();
  const [, go] = useLocation();
  const { notify } = useNotices();
  const catalog = useCatalog();
  const role: Role = query.get("role") === "destination" ? "destination" : "source";
  const list = role === "source" ? "/connectors" : "/connectors?tab=destination";
  const side = role === "source" ? "entrada" : "saída";
  if (catalog.error && !catalog.data) return <Failure error={catalog.error} retry={() => void catalog.refetch()} />;
  if (!catalog.data) return <Loading rows={6} />;
  const driver = catalog.data.drivers.find((d) => d.kind === query.get("kind") && d.roles.includes(role));
  if (!driver) {
    return (
      <>
        <PageHeader back={["Conectores", list]} title={`Criar uma ${side}`} text={role === "source" ? "De onde os dados vêm. Escolha o tipo do sistema." : "Para onde os dados vão. Escolha o tipo do sistema."} actions={<Choices label="Lado" value={role} options={sides} change={(v) => setQuery({ role: v })} />} />
        <DriverGrid drivers={catalog.data.drivers} role={role} actions={(d) => <LinkButton small to={`/connectors/new?kind=${d.kind}&role=${role}`}>Escolher {d.label}</LinkButton>} />
      </>
    );
  }
  return (
    <>
      <PageHeader back={["Escolher outro tipo", `/connectors/new?role=${role}`]} before={<BrandLogo kind={driver.kind} size={52} />} title={`${driver.label} de ${side}`} text={<><PlaceName place={role} /> {role === "source" ? driver.reads : driver.writes}</>} />
      <ConnectorForm
        key={driver.kind + role}
        driver={driver}
        role={role}
        cancel={() => go(list)}
        done={(c) => {
          notify(`O conector ${c.name} foi criado.`);
          go(`/connectors/${c.id}`);
        }}
      />
    </>
  );
}

function Change({ id }: { id: string }) {
  const [, go] = useLocation();
  const { notify } = useNotices();
  const catalog = useCatalog();
  const connector = useConnector(id);
  const error = catalog.error ?? connector.error;
  if (error && !(catalog.data && connector.data)) return <Failure error={error} retry={() => { void catalog.refetch(); void connector.refetch(); }} />;
  if (!catalog.data || !connector.data) return <Loading rows={6} />;
  const c = connector.data;
  const driver = catalog.data.drivers.find((d) => d.kind === c.kind);
  if (!driver) return <Failure error={new Error()} />;
  return (
    <>
      <PageHeader back={[c.name, `/connectors/${id}`]} before={<BrandLogo kind={c.kind} size={52} />} title={`Editar ${c.name}`} text={<><PlaceName place={c.role} /> {driver.label}</>} />
      <ConnectorForm
        driver={driver}
        role={c.role}
        saved={c}
        cancel={() => go(`/connectors/${id}`)}
        done={(now, impact) => {
          const again = impact?.reloads.length ?? 0;
          notify(`O conector ${now.name} foi salvo.${again > 0 ? ` ${plural(again, "pipeline vai", "pipelines vão")} copiar tudo de novo.` : ""}`);
          go(`/connectors/${id}`);
        }}
      />
    </>
  );
}
