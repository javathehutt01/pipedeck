import { useMemo, useState } from "react";
import { Icon } from "../../art/Icon";
import { useObjects } from "../../lib/api";
import type { ObjectInfo, StreamSpec, SyncMode } from "../../lib/api-types";
import { capital, plain, plural, words } from "../../lib/format";
import { inMode, suggestTargets } from "../../lib/spec";
import { Button, Card, Choices, Count, Empty, Failure, Loading, Note, SearchBox } from "../../ui/base";
import { CatalogFields } from "../../ui/form";
import { ColumnPicker } from "../../ui/Steps";
import { PickConnector } from "./PickConnector";
import { ScheduleFields } from "./Schedule";
import type { StepProps } from "./Wizard";

/** SourceStep escolhe a entrada, o que copiar dela e quando. Cada parte aparece quando a anterior está pronta. */
export function SourceStep({ spec, change, chooseSource, catalog, source, saved }: StepProps) {
  const driver = catalog.drivers.find((d) => d.kind === source?.kind);
  return (
    <div className="stack">
      <PickConnector
        role="source"
        value={source}
        locked={saved !== undefined}
        catalog={catalog}
        choose={(c) => chooseSource(c.id)}
      />
      {source && driver && <PickObjects key={source.id} id={source.id} one={driver.object_name} many={driver.object_name_plural} streams={spec.streams} setStreams={(streams) => change({ streams })} />}
      {source && driver && spec.streams.length > 0 && <Mode spec={spec} change={change} catalog={catalog} source={source} />}
      {source && driver && spec.streams.length > 0 && driver.source_options.length > 0 && (
        <Card title="Opções da leitura">
          <div className="fields">
            <CatalogFields fields={driver.source_options} role="source" values={spec.source_options} change={(k, v) => change({ source_options: { ...spec.source_options, [k]: v } })} />
          </div>
        </Card>
      )}
    </div>
  );
}

function PickObjects({ id, one, many, streams, setStreams }: { id: string; one: string; many: string; streams: StreamSpec[]; setStreams: (s: StreamSpec[]) => void }) {
  const objects = useObjects(id);
  const [text, setText] = useState("");
  const [show, setShow] = useState<"all" | "picked">("all");
  const [limit, setLimit] = useState(50);
  const items = useMemo(() => objects.data?.items ?? [], [objects.data]);
  const picked = new Map(streams.map((s) => [s.source, s]));
  const found = items.filter((o) => plain(o.name).includes(plain(text)) && (show === "all" || picked.has(o.name)));
  const allOn = found.length > 0 && found.every((o) => picked.has(o.name));
  const keyless = streams.filter((s) => s.keys.length === 0);
  // Um item do pipeline que sumiu da origem continua na lista, para a pessoa poder tirar.
  const gone = objects.data && !objects.data.truncated ? streams.filter((s) => !items.some((o) => o.name === s.source)) : [];

  const set = (names: string[], on: boolean) => {
    if (!on) return setStreams(streams.filter((s) => !names.includes(s.source)));
    const added = names.filter((n) => !picked.has(n));
    const targets = suggestTargets([...streams.map((s) => s.source), ...added]);
    setStreams([...streams, ...added.map((n) => ({ source: n, target: targets.get(n)!, keys: items.find((o) => o.name === n)?.keys ?? [] }))]);
  };
  return (
    <Card title={`Quais ${many} copiar?`} text={streams.length > 0 ? `Você marcou ${plural(streams.length, one, many)}.` : "Marque o que este pipeline vai levar."} flush>
      {objects.error && !objects.data ? <div className="card-body"><Failure error={objects.error} retry={() => void objects.refetch()} /></div> : !objects.data ? <Loading rows={5} label={`Buscando ${many}`} /> : items.length === 0 ? (
        <Empty compact title="Nada para copiar aqui" actions={<Button icon="redo" busy={objects.isFetching} onClick={() => void objects.refetch()}>Procurar de novo</Button>}>O usuário do conector não enxerga {many} neste sistema. Confira a permissão dele.</Empty>
      ) : (
        <>
          <div className="card-body object-tools">
            <SearchBox label={`Buscar ${one}`} value={text} change={(v) => { setText(v); setLimit(50); }} />
            <Choices label="Mostrar" value={show} change={setShow} options={[{ value: "all", label: "Tudo", count: items.length }, { value: "picked", label: "Só o que marquei", count: streams.length }]} />
            <Button small tone="quiet" icon="redo" busy={objects.isFetching} onClick={() => void objects.refetch()}>Procurar de novo</Button>
          </div>
          {objects.error && <div className="card-body"><Failure error={objects.error} /></div>}
          {objects.data.truncated && <div className="card-body"><Note tone="warn">A lista passou do limite e tem só o começo.</Note></div>}
          {gone.length > 0 && <div className="card-body"><Note tone="warn" title={`A entrada não tem mais ${words(gone.map((s) => s.source))}.`} actions={<Button small onClick={() => set(gone.map((s) => s.source), false)}>Tirar da lista</Button>} /></div>}
          <table className="table objects">
            <thead>
              <tr>
                <th className="check-cell"><input type="checkbox" aria-label={text ? "Marcar tudo o que a busca achou" : "Marcar tudo"} checked={allOn} ref={(e) => { if (e) e.indeterminate = !allOn && found.some((o) => picked.has(o.name)); }} onChange={(e) => set(found.map((o) => o.name), e.target.checked)} /></th>
                <th>{capital(one)}</th>
                <th>Como cada linha é reconhecida</th>
                <th className="num">Linhas</th>
              </tr>
            </thead>
            <tbody>
              {found.slice(0, limit).map((o) => <ObjectRow key={o.name} object={o} stream={picked.get(o.name)} toggle={(on) => set([o.name], on)} setKeys={(keys) => setStreams(streams.map((s) => (s.source === o.name ? { ...s, keys } : s)))} />)}
            </tbody>
          </table>
          {found.length === 0 && <Empty compact title="Nada combina com a busca">Tente outra parte do nome.</Empty>}
          {found.length > limit && <div className="more"><Button onClick={() => setLimit(limit + 100)}>Mostrar mais</Button></div>}
          {keyless.length > 0 && (
            <div className="card-body">
              <Note tone="warn" title={keyless.length === 1 ? `${keyless[0]!.source} não tem chave.` : `${keyless.length} ${many} não têm chave.`}>
                Sem chave, o Pipedeck não sabe qual linha mudou. Ele só acrescenta linhas no destino, e uma nova tentativa pode repetir algumas. Se uma coluna nunca se repete, escolha essa coluna como chave na linha dela.
              </Note>
            </div>
          )}
        </>
      )}
    </Card>
  );
}

function ObjectRow({ object: o, stream, toggle, setKeys }: { object: ObjectInfo; stream?: StreamSpec; toggle: (on: boolean) => void; setKeys: (keys: string[]) => void }) {
  const [choosing, setChoosing] = useState(false);
  const keys = stream?.keys ?? o.keys;
  return (
    <tr aria-selected={stream ? true : undefined}>
      <td className="check-cell"><input type="checkbox" aria-label={o.name} checked={stream !== undefined} onChange={(e) => toggle(e.target.checked)} /></td>
      <td className="main-cell" onClick={() => toggle(!stream)}>
        <code className="break strong">{o.name}</code>
        <span className="muted small block">{plural(o.columns.length, "coluna", "colunas")}</span>
      </td>
      <td data-label="Chave">
        {keys.length > 0 ? (
          <span className="key-line"><Icon name="key" size={16} /><span>Pela {keys.length === 1 ? "coluna" : "combinação de"} <code className="break">{keys.join(" + ")}</code></span></span>
        ) : (
          <span className="key-line key-none"><Icon name="warning" size={16} />Sem chave</span>
        )}
        {o.note && <span className="muted small block">{o.note}</span>}
        {stream && o.columns.length > 0 && (
          <button type="button" className="link small" aria-expanded={choosing} onClick={() => setChoosing(!choosing)}>{choosing ? "Fechar" : keys.length ? "Mudar a chave" : "Escolher uma chave"}</button>
        )}
        {stream && choosing && <div className="rise"><ColumnPicker label="Chave" value={keys} columns={o.columns} change={setKeys} /></div>}
      </td>
      <td className="num" data-label="Linhas">{o.rows === null ? <span className="muted">sem estimativa</span> : <Count n={o.rows} />}</td>
    </tr>
  );
}

function Mode({ spec, change, catalog, source }: Pick<StepProps, "spec" | "change" | "catalog"> & { source: NonNullable<StepProps["source"]> }) {
  const driver = catalog.drivers.find((d) => d.kind === source.kind)!;
  const c = driver.capabilities;
  const modes: { mode: SyncMode; title: string; text: string; off: boolean }[] = [
    { mode: "continuous", title: "Contínuo", text: c.cdc ? "Copia o que já existe e depois segue cada mudança, em segundos. Lê o log do banco e quase não pesa nele." : "Copia o que já existe e depois leva o que chegar de novo.", off: !c.continuous },
    { mode: "batch", title: "Batch", text: "Copia tudo de uma vez, para e espera a hora marcada. Bom para relatórios e tabelas pequenas.", off: !c.batch },
  ];
  return (
    <Card title="Quando copiar?">
      <fieldset className="options two" data-role="source">
        <legend className="sr-only">Modo</legend>
        {modes.map((m) => (
          <label key={m.mode} className="option tall">
            <input type="radio" name="mode" checked={spec.sync.mode === m.mode} disabled={m.off} onChange={() => change({ sync: inMode(spec.sync, m.mode, driver) })} />
            <span className="grow">
              <strong>{m.title}</strong>
              <span className="muted">{m.off ? `O ${driver.label} não oferece este modo.` : m.text}</span>
            </span>
            <span className="picked"><Icon name="check" size={18} /></span>
          </label>
        ))}
      </fieldset>
      {spec.sync.mode === "continuous" && c.continuous && !c.reads_deletes && <Note tone="warn">O {driver.label} não avisa quando algo é apagado. O que sumir da entrada continua no destino.</Note>}
      {spec.sync.mode === "batch" && <ScheduleFields sync={spec.sync} change={(patch) => change({ sync: { ...spec.sync, ...patch } })} />}
    </Card>
  );
}
