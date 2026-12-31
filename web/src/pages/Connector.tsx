import { useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { useLocation } from "wouter";
import { BrandLogo, useDriver } from "../art/BrandLogo";
import { Icon } from "../art/Icon";
import { ApiError, request, useAccess, useChange, useConnector, useObjects, usePipelines } from "../lib/api";
import type { Connector as Data, ConnectorStatus, ForcedDelete, ObjectInfo, TestResult } from "../lib/api-types";
import { bytes, capital, day, plain, plural, words } from "../lib/format";
import { useNotices } from "../lib/notice";
import { connectorStates } from "../lib/phase";
import { appliesTo } from "../lib/spec";
import { Ago, Button, Card, Count, Empty, Facts, Failure, LinkButton, Loading, Note, PageHeader, SearchBox, Tag } from "../ui/base";
import { Checks } from "../ui/Checks";
import { Confirm } from "../ui/Dialog";
import { PlaceName } from "../ui/Flow";
import { Leftovers } from "../ui/Leftovers";
import { NotFound } from "../ui/NotFound";
import { Nothing, PipelineList } from "../ui/PipelineList";

export default function Connector({ id }: { id: string }) {
  const connector = useConnector(id);
  const { canEdit } = useAccess();
  const [left, setLeft] = useState<{ name: string; leftovers: ForcedDelete["leftovers"] } | null>(null);
  if (left) return <Leftovers {...left} back={["Entradas", "/connectors"]} />;
  if (connector.error instanceof ApiError && connector.error.status === 404) return <NotFound />;
  if (connector.error && !connector.data) return <Failure error={connector.error} retry={() => void connector.refetch()} />;
  if (!connector.data) return <Loading rows={6} />;
  const c = connector.data;
  return (
    <>
      <Header c={c} forced={(done) => setLeft({ name: c.name, leftovers: done.leftovers })} />
      <Used c={c} />
      <div className="split even">
        <Status c={c} />
        <Settings c={c} />
      </div>
      {canEdit && <ObjectList c={c} />}
    </>
  );
}

function Header({ c, forced }: { c: Data; forced: (done: ForcedDelete) => void }) {
  const { label } = useDriver(c.kind);
  const { canEdit, isAdmin } = useAccess();
  const client = useQueryClient();
  const [, go] = useLocation();
  const { notify } = useNotices();
  const [removing, setRemoving] = useState<"ask" | "force" | null>(null);
  const remove = useChange((force: boolean) => request<ForcedDelete | undefined>("DELETE", `/connectors/${c.id}${force ? "?force=true" : ""}`), "overview");
  const gone = () => void client.invalidateQueries({ queryKey: ["connectors"], exact: true });
  const list = c.role === "source" ? "/connectors" : "/connectors?tab=destination";
  return (
    <>
      <PageHeader
        back={[c.role === "source" ? "Entradas" : "Saídas", list]}
        before={<BrandLogo kind={c.kind} size={52} />}
        title={c.name}
        text={<><PlaceName place={c.role} /> {label}{c.description && `. ${c.description}`}</>}
        actions={canEdit && (
          <>
            {c.role === "source" && <LinkButton to={`/pipelines/new?source=${c.id}`} tone="primary" icon="plus">Criar pipeline daqui</LinkButton>}
            {c.role === "destination" && <LinkButton to={`/pipelines/new?destination=${c.id}`} tone="primary" icon="plus">Criar pipeline para cá</LinkButton>}
            <LinkButton to={`/connectors/${c.id}/edit`} icon="edit">Editar</LinkButton>
            <Button icon="trash" onClick={() => setRemoving("ask")}>Apagar</Button>
          </>
        )}
      />
      <Confirm
        title={c.pipelines.length ? "Este conector está em uso" : `Apagar ${c.name}?`}
        action={c.pipelines.length ? "Entendi" : "Apagar conector"}
        danger={c.pipelines.length === 0}
        open={removing === "ask"}
        close={() => setRemoving((now) => (now === "force" ? now : null))}
        run={async () => {
          if (c.pipelines.length) return;
          try {
            await remove.mutateAsync(false);
          } catch (error) {
            // Uma limpeza ainda espera por esta entrada. Só um admin pode desistir dela.
            if (!isAdmin || !(error instanceof ApiError) || error.status !== 409) throw error;
            return setRemoving("force");
          }
          gone();
          notify(`O conector ${c.name} foi apagado.`);
          go(list);
        }}
      >
        {c.pipelines.length ? (
          <p>Para apagar, primeiro apague {c.pipelines.length === 1 ? "o pipeline" : "os pipelines"} {words(c.pipelines.map((p) => p.name))}.</p>
        ) : (
          <p>O endereço e a senha guardados aqui somem. Os dados no {label} ficam como estão.</p>
        )}
      </Confirm>
      <Confirm
        title={`Apagar ${c.name} sem esperar?`}
        action="Apagar sem esperar"
        danger
        typed={c.name}
        open={removing === "force"}
        close={() => setRemoving(null)}
        run={async () => {
          const done = await remove.mutateAsync(true);
          gone();
          if (done?.leftovers.length) return forced(done);
          notify(`O conector ${c.name} foi apagado. Nada ficou na entrada.`);
          go(list);
        }}
      >
        <p>Um pipeline já apagado ainda precisa limpar o que criou aqui, e o Pipedeck espera esta entrada responder.</p>
        <p>Sem esperar, a senha some e essa limpeza não acontece mais. A próxima tela mostra o que ficou e como limpar.</p>
      </Confirm>
    </>
  );
}

function Status({ c }: { c: Data }) {
  const { canEdit } = useAccess();
  const test = useChange(() => request<TestResult>("POST", `/connectors/${c.id}/test`), "connectors", "overview");
  const status: ConnectorStatus = c.status;
  return (
    <Card title="Situação" actions={canEdit && <Button small icon="redo" busy={test.isPending} onClick={() => test.mutate(undefined)}>Testar agora</Button>}>
      <p className="status-line">
        <Tag state={connectorStates[status.state]} />
        {status.checked_at && <span className="muted small">Testado <Ago at={status.checked_at} /></span>}
      </p>
      {status.message && <p>{status.message}</p>}
      <Failure error={test.error} />
      {status.checks.length > 0 && <Checks checks={status.checks} />}
    </Card>
  );
}

function Settings({ c }: { c: Data }) {
  const { driver } = useDriver(c.kind);
  const fields = driver?.fields.filter((f) => appliesTo(f, c.role, c.config, driver.fields)) ?? [];
  const text = (name: string, fallback: string) => {
    const field = fields.find((f) => f.name === name);
    const value = c.config[name] ?? fallback;
    if (field?.kind === "toggle") return value === "true" ? "Sim" : "Não";
    return field?.choices.find((x) => x.value === value)?.label ?? (value && <code className="break">{value}</code>);
  };
  return (
    <Card title="Configuração">
      <Facts
        items={[
          ...fields.filter((f) => !f.secret && (c.config[f.name] !== undefined || !f.advanced)).map((f): [string, React.ReactNode] => [f.label, text(f.name, f.default)]),
          ...fields.filter((f) => f.secret && c.secrets.includes(f.name)).map((f): [string, React.ReactNode] => [f.label, <span key={f.name} className="muted">Valor cifrado</span>]),
          ["Criado", <>{day(c.created_at)} por {c.created_by}</>],
        ]}
      />
    </Card>
  );
}

function Used({ c }: { c: Data }) {
  const pipelines = usePipelines();
  const ids = new Set(c.pipelines.map((p) => p.id));
  const list = pipelines.data?.filter((p) => ids.has(p.id)) ?? [];
  if (c.pipelines.length === 0) {
    return (
      <Card title="Pipelines que usam">
        <p className="muted">Nenhum pipeline {c.role === "source" ? "busca dados aqui" : "entrega dados aqui"} ainda.</p>
      </Card>
    );
  }
  return <Card title="Pipelines que usam" flush>{pipelines.error && !pipelines.data ? <div className="card-body"><Failure error={pipelines.error} retry={() => void pipelines.refetch()} /></div> : pipelines.isPending ? <Loading rows={2} /> : <PipelineList pipelines={list} />}</Card>;
}

function ObjectList({ c }: { c: Data }) {
  const objects = useObjects(c.id);
  const { driver } = useDriver(c.kind);
  const [text, setText] = useState("");
  const [all, setAll] = useState(false);
  const many = driver?.object_name_plural ?? "objetos";
  const one = driver?.object_name ?? "objeto";
  const found = objects.data?.items.filter((o) => plain(o.name).includes(plain(text))) ?? [];
  const shown = all ? found : found.slice(0, 12);
  return (
    <Card title={`${capital(many)} ${c.role === "source" ? "que ele oferece" : "que já existem"}`} text={objects.data && plural(objects.data.items.length, one, many)} flush>
      {objects.error && !objects.data ? <div className="card-body"><Failure error={objects.error} retry={() => void objects.refetch()} /></div> : !objects.data ? <Loading rows={4} /> : objects.data.items.length === 0 ? <Empty compact title="Nada por aqui">O usuário do conector não enxerga {many} neste sistema. Confira a permissão dele.</Empty> : (
        <>
          {objects.data.items.length > 12 && <div className="card-body"><SearchBox label={`Buscar ${one}`} value={text} change={setText} /></div>}
          {objects.data.truncated && <div className="card-body"><Note tone="warn">A lista passou do limite e tem só o começo. Use a busca do sistema de origem para conferir o resto.</Note></div>}
          <table className="table">
            <thead><tr><th>Nome</th><th>Chave</th><th className="num">Linhas</th><th className="num">Tamanho</th></tr></thead>
            <tbody>{shown.map((o) => <ObjectRow key={o.name} o={o} />)}</tbody>
          </table>
          {found.length > shown.length && <div className="more"><Button onClick={() => setAll(true)}>Mostrar mais {found.length - shown.length}</Button></div>}
        </>
      )}
    </Card>
  );
}

function ObjectRow({ o }: { o: ObjectInfo }) {
  return (
    <tr>
      <td className="main-cell">
        <details className="columns">
          <summary><Icon name="chevron" size={16} /> <code className="break">{o.name}</code> <span className="muted small">{plural(o.columns.length, "coluna", "colunas")}</span></summary>
          <ul>{o.columns.map((col) => <li key={col.name}><code className="break">{col.name}</code> <span className="muted small" title={col.native}>{col.label}{!col.nullable && ", obrigatória"}</span></li>)}</ul>
        </details>
      </td>
      <td data-label="Chave">{o.keys.length ? <code className="break">{o.keys.join(", ")}</code> : <span className="muted">Sem chave</span>}</td>
      <td className="num" data-label="Linhas">{o.rows === null ? <Nothing /> : <Count n={o.rows} />}</td>
      <td className="num" data-label="Tamanho">{o.bytes === null ? <Nothing /> : bytes(o.bytes)}</td>
    </tr>
  );
}

