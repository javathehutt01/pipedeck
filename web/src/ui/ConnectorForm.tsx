import { useQueryClient } from "@tanstack/react-query";
import { type FormEvent, useEffect, useRef, useState } from "react";
import { fieldErrors, request, signedOut, useAccess, useConnectors } from "../lib/api";
import type { Connector, ConnectorImpact, DriverSpec, Role, SaveConnector, SavedConnector, TestConnector, TestResult } from "../lib/api-types";
import { dropDraft, readDraft, writeDraft } from "../lib/draft";
import { cleanValues, missingFields } from "../lib/spec";
import { Button, Card, Failure, Note } from "./base";
import { Checks } from "./Checks";
import { CatalogFields, TextField } from "./form";
import { Markdown } from "./Markdown";
import { PlaceChange } from "./PlaceChange";

interface Props {
  driver: DriverSpec;
  role: Role;
  /** O conector que está em edição. Sem ele, é um novo. */
  saved?: Connector;
  /** O impacto só vem quando o conector já existia. */
  done: (connector: Connector, impact?: ConnectorImpact) => void;
  cancel: () => void;
}

interface Typed {
  name: string;
  description: string;
  values: Record<string, string>;
}

/** ConnectorForm cria ou muda um conector. O formulário inteiro vem do catálogo. */
export function ConnectorForm({ driver, role, saved, done, cancel }: Props) {
  const client = useQueryClient();
  const names = useConnectors().data?.map((c) => c.name) ?? [];
  const { me } = useAccess();
  const draftKey = `${me?.id}:connector:${saved?.id ?? `${driver.kind}:${role}`}`;
  const [back] = useState(() => readDraft<Typed>(draftKey));
  const [name, setName] = useState(() => back?.name ?? saved?.name ?? freeName(driver.label, names));
  const [description, setDescription] = useState(back?.description ?? saved?.description ?? "");
  // Segredo e campo comum ficam juntos no formulário e se separam só no envio.
  const [values, setValues] = useState<Record<string, string>>(back?.values ?? saved?.config ?? {});
  const [errors, setErrors] = useState<Record<string, string>>({});
  const [failure, setFailure] = useState<unknown>(null);
  const [busy, setBusy] = useState<"test" | "save" | null>(null);
  const [result, setResult] = useState<TestResult | null>(null);
  const [asking, setAsking] = useState<ConnectorImpact | null>(null);
  /** Cada mudança em um campo conta. Um teste que começou antes dela não fala do que está na tela. */
  const edits = useRef(0);
  const dirty = useRef(false);
  const [stale, setStale] = useState(false);
  const form = useRef<HTMLFormElement>(null);
  const results = useRef<HTMLDivElement>(null);

  const split = () => {
    const clean = cleanValues(driver.fields, role, values);
    const secret = new Set(driver.fields.filter((f) => f.secret).map((f) => f.name));
    const pick = (wanted: boolean) => Object.fromEntries(Object.entries(clean).filter(([k]) => secret.has(k) === wanted));
    return { config: pick(false), secrets: pick(true) };
  };
  // Se a sessão acaba no meio, o que foi digitado volta depois de entrar. Um segredo nunca fica no navegador.
  const typed = useRef<Typed>({ name, description, values });
  useEffect(() => {
    const secret = new Set(driver.fields.filter((f) => f.secret || f.kind === "password").map((f) => f.name));
    typed.current = { name, description, values: Object.fromEntries(Object.entries(values).filter(([k]) => !secret.has(k))) };
  });
  useEffect(() => {
    dropDraft(draftKey);
    const keep = () => { if (dirty.current) writeDraft(draftKey, typed.current); };
    window.addEventListener(signedOut, keep);
    return () => window.removeEventListener(signedOut, keep);
  }, [draftKey]);
  const edit = (change: () => void) => {
    edits.current++;
    dirty.current = true;
    setResult(null);
    change();
  };
  const show = (problems: Record<string, string>) => {
    setErrors(problems);
    requestAnimationFrame(() => form.current?.querySelector<HTMLElement>("[aria-invalid]")?.focus());
  };
  const check = (withName: boolean) => {
    const problems = missingFields(driver.fields, role, values, saved?.secrets);
    if (withName && !name.trim()) problems.name = "Dê um nome ao conector.";
    if (Object.keys(problems).length === 0) return true;
    show(problems);
    return false;
  };
  const run = async (kind: "test" | "save", work: () => Promise<void>) => {
    setErrors({});
    setFailure(null);
    if (!check(kind === "save")) return;
    setBusy(kind);
    try {
      await work();
    } catch (error) {
      const fields = fieldErrors(error);
      if (Object.keys(fields).length > 0) show(fields);
      setFailure(Object.keys(fields).some((f) => f === "name" || driver.fields.some((d) => d.name === f)) ? null : error);
    } finally {
      setBusy(null);
    }
  };
  const test = () => run("test", async () => {
    setResult(null);
    setStale(false);
    const before = edits.current;
    const answer = await request<TestResult>("POST", "/connectors/test", { id: saved?.id ?? null, kind: driver.kind, role, ...split() } satisfies TestConnector);
    if (edits.current !== before) return setStale(true);
    setResult(answer);
    requestAnimationFrame(() => results.current?.scrollIntoView({ block: "nearest" }));
  });
  const finish = async (connector: Connector, impact?: ConnectorImpact) => {
    await client.invalidateQueries({ queryKey: ["connectors"] });
    for (const key of [["overview"], ["pipelines"], ["objects", connector.id]]) void client.invalidateQueries({ queryKey: key });
    done(connector, impact);
  };
  /** `same` é a resposta da pessoa sobre o endereço novo. Sem ela, uma troca de lugar volta como pergunta. */
  const save = (same?: boolean) => run("save", async () => {
    const body: SaveConnector = { name: name.trim(), description: description.trim(), kind: driver.kind, role, ...split() };
    if (!saved) return finish(await request<Connector>("POST", "/connectors", body));
    if (same === undefined && saved.pipelines.length > 0) {
      const impact = await request<ConnectorImpact>("POST", `/connectors/${saved.id}/impact`, body);
      if (impact.reloads.length + impact.next_load.length > 0) return setAsking(impact);
    }
    const stored = await request<SavedConnector>("PUT", `/connectors/${saved.id}`, { ...body, ...(same ? { same_place: true } : {}) } satisfies SaveConnector);
    return finish(stored, stored);
  });
  const submit = (e: FormEvent) => {
    e.preventDefault();
    e.stopPropagation();
    void save();
  };
  const setup = role === "source" ? driver.source_setup : driver.destination_setup;
  const guarantee = role === "source" ? driver.source_guarantee : driver.destination_guarantee;
  return (
    <div className="split">
      <form ref={form} className="card fields" onSubmit={submit} noValidate>
        {back && <Note title="O que você digitou voltou.">A sessão tinha acabado. Digite de novo só as senhas e as outras credenciais.</Note>}
        <TextField label="Nome" required value={name} change={(v) => { dirty.current = true; setName(v); }} error={errors.name} help="Como as pessoas vão reconhecer este conector nas listas." />
        <CatalogFields fields={driver.fields} role={role} values={values} errors={errors} stored={saved?.secrets} change={(k, v) => edit(() => setValues((old) => ({ ...old, [k]: v })))} />
        <TextField label="Descrição" optional value={description} change={setDescription} />
        {saved && saved.pipelines.length > 0 && <Note>Os pipelines que usam este conector reiniciam quando você salvar. Se o endereço levar a outros dados, o Pipedeck pergunta antes de salvar.</Note>}
        <Failure error={failure} />
        <div ref={results} aria-live="polite">
          {stale && <Note title="Você mudou um campo durante o teste.">Teste de novo para conferir o que está na tela.</Note>}
          {result && (
            <div className="test-result">
              <Note tone={result.ok ? "ok" : "bad"} title={result.ok ? "A conexão funciona." : "A conexão ainda não funciona."}>{!result.ok && "Resolva os itens abaixo e teste de novo. Você também pode salvar assim e voltar depois."}</Note>
              <Checks checks={result.checks} />
            </div>
          )}
        </div>
        <div className="actions form-end">
          <Button type="submit" tone="primary" busy={busy === "save"} disabled={busy !== null}>{saved ? "Salvar conector" : "Criar conector"}</Button>
          <Button busy={busy === "test"} disabled={busy !== null} icon="connectors" onClick={() => void test()}>Testar conexão</Button>
          <Button tone="quiet" onClick={cancel}>Cancelar</Button>
        </div>
      </form>
      <aside className="stack">
        {setup && (
          <Card title={`Como preparar o ${driver.label}`}>
            <Markdown text={setup} />
          </Card>
        )}
        {guarantee && <Card title="O que ele garante"><p>{guarantee}</p></Card>}
      </aside>
      {asking && <PlaceChange impact={asking} role={role} close={() => setAsking(null)} answer={(same) => { setAsking(null); void save(same); }} />}
    </div>
  );
}

function freeName(label: string, taken: string[]): string {
  if (!taken.includes(label)) return label;
  let n = 2;
  while (taken.includes(`${label} ${n}`)) n++;
  return `${label} ${n}`;
}
