import { useEffect, useId, useRef, useState } from "react";
import { Icon } from "../art/Icon";
import type { Catalog, ColumnInfo, FunctionSpec, ObjectInfo, Param, Step, StepGroup, StepReport, StepSpec } from "../lib/api-types";
import { plural, words } from "../lib/format";
import { applyTemplate, columnsOf, missing, newStep, paramsOf, type Rule, summarize } from "../lib/steps";
import { Button, IconButton, Note } from "./base";
import { Dialog } from "./Dialog";
import { Control, SelectField, TextField, Toggle } from "./form";

const groups: [StepGroup, string, string][] = [
  ["clean", "Limpar", "Duplicados, espaços e campos vazios."],
  ["shape", "Dar forma", "Nomes, tipos e colunas."],
  ["protect", "Proteger", "Dados pessoais."],
  ["check", "Conferir", "Filtros, regras e metadados."],
];

interface Props {
  steps: Step[];
  change: (steps: Step[]) => void;
  catalog: Catalog;
  objects: ObjectInfo[];
  streams: string[];
  reports?: StepReport[];
}

/** Steps monta o caminho entre a entrada e a saída. A ordem importa: cada etapa recebe o que a anterior soltou. */
export function Steps({ steps, change, catalog, objects, streams, reports = [] }: Props) {
  const [opened, setOpened] = useState<string | null>(null);
  const [adding, setAdding] = useState(false);
  const list = useRef<HTMLOListElement>(null);
  const [added, setAdded] = useState<string | null>(null);
  // Quem acabou de escolher uma etapa quer preencher essa etapa, e não voltar ao botão que abre o menu.
  useEffect(() => {
    if (added) list.current?.querySelector<HTMLElement>("li:last-child .step-open")?.focus();
  }, [added]);
  const swap = (id: string, patch: Partial<Step>) => change(steps.map((s) => (s.id === id ? { ...s, ...patch } : s)));
  const move = (from: number, to: number) => {
    const next = [...steps];
    next.splice(to, 0, next.splice(from, 1)[0]!);
    change(next);
  };
  const add = (spec: StepSpec) => {
    const step = newStep(spec, steps);
    change([...steps, step]);
    setOpened(step.id);
    setAdded(step.id);
    setAdding(false);
  };
  const columns = columnsOf(objects, streams);
  const keys = objects.filter((o) => streams.includes(o.name)).flatMap((o) => o.keys);

  return (
    <div className="stack">
      {steps.length === 0 ? (
        <section className="templates">
          <h3>Comece por uma receita</h3>
          <ul>
            {catalog.templates.map((t) => {
              const built = applyTemplate(t, columns, keys, catalog);
              const usable = t.steps.length === 0 || built.length > 0;
              if (t.steps.length === 0) return null;
              return (
                <li key={t.id}>
                  <button type="button" className="pick" disabled={!usable} onClick={() => change(built)}>
                    <strong>{t.name}</strong>
                    <span>{usable ? t.summary : "Nenhuma coluna da entrada combina com esta receita."}</span>
                  </button>
                </li>
              );
            })}
          </ul>
        </section>
      ) : (
        <ol className="steps" ref={list}>
          {steps.map((step, i) => {
            const spec = catalog.steps.find((s) => s.kind === step.kind);
            const label = spec?.label ?? step.kind;
            const lacks = spec ? missing(spec, step) : [];
            const report = reports.find((r) => r.step_id === step.id);
            const open = opened === step.id;
            return (
              <li key={step.id} className={`step${step.enabled ? "" : " off"}`} data-role="transform">
                <div className="step-head">
                  <span className="step-number">{i + 1}</span>
                  <button type="button" className="step-open" aria-expanded={open} onClick={() => setOpened(open ? null : step.id)}>
                    <strong>{label}</strong>
                    <span className="muted break">{spec ? summarize(spec, step) : "Este servidor não conhece esta etapa."}</span>
                  </button>
                  <span className="step-tools">
                    <IconButton icon="up" label={`Subir ${label}`} disabled={i === 0} onClick={() => move(i, i - 1)} />
                    <IconButton icon="down" label={`Descer ${label}`} disabled={i === steps.length - 1} onClick={() => move(i, i + 1)} />
                    <IconButton icon="trash" label={`Tirar ${label}`} onClick={() => change(steps.filter((s) => s.id !== step.id))} />
                  </span>
                </div>
                {lacks.length > 0 && step.enabled && <p className="step-status warn"><Icon name="warning" size={16} />Falta preencher {words(lacks.map((p) => p.label.toLowerCase()))}.</p>}
                {report?.error && <p className="step-status bad" role="alert"><Icon name="warning" size={16} />{report.error}</p>}
                {report && !report.error && lacks.length === 0 && step.enabled && <p className="step-status muted">{reportText(report)}</p>}
                {!step.enabled && <p className="step-status muted">Desligada. Os dados passam direto.</p>}
                {open && spec && (
                  <div className="step-body fields">
                    {paramsOf(spec, step.config).map((p) => (
                      <ParamField key={p.name} param={p} value={step.config[p.name]} columns={columnsOf(objects, step.streams.length ? step.streams : streams)} functions={catalog.functions} change={(v) => swap(step.id, { config: { ...step.config, [p.name]: v } })} />
                    ))}
                    {spec.note && <p className="help">{spec.note}</p>}
                    <details className="advanced">
                      <summary><Icon name="chevron" size={16} />Onde vale e o que fazer com um erro</summary>
                      <div className="fields">
                        {streams.length > 1 && (
                          <fieldset className="control">
                            <legend>Onde esta etapa vale</legend>
                            <div className="checklist">
                              <label><input type="checkbox" checked={step.streams.length === 0} onChange={() => swap(step.id, { streams: [] })} />Em tudo</label>
                              {streams.map((s) => (
                                <label key={s}><input type="checkbox" checked={step.streams.includes(s)} onChange={(e) => swap(step.id, { streams: e.target.checked ? [...step.streams, s] : step.streams.filter((x) => x !== s) })} /><span className="break">{s}</span></label>
                              ))}
                            </div>
                          </fieldset>
                        )}
                        <SelectField label="Quando um registro dá erro aqui" value={step.on_error} change={(v) => swap(step.id, { on_error: v as Step["on_error"] })} choices={[{ value: "reject", label: "Mandar para a fila de erros e seguir" }, { value: "stop", label: "Parar o pipeline" }]} />
                        <Toggle label="Etapa ligada" help="Desligada, ela fica guardada e não mexe nos dados." checked={step.enabled} change={(v) => swap(step.id, { enabled: v })} />
                      </div>
                    </details>
                  </div>
                )}
              </li>
            );
          })}
        </ol>
      )}
      <div><Button icon="plus" onClick={() => setAdding(true)}>Adicionar etapa</Button></div>
      <Dialog title="Adicionar etapa" open={adding} close={() => setAdding(false)} wide>
        <div className="dialog-body step-menu">
          {groups.map(([group, name, text]) => {
            const kinds = catalog.steps.filter((s) => s.group === group);
            if (kinds.length === 0) return null;
            return (
              <section key={group}>
                <h3>{name}</h3>
                <p className="muted small">{text}</p>
                <ul>
                  {kinds.map((s) => (
                    <li key={s.kind}>
                      <button type="button" className="pick" onClick={() => add(s)}>
                        <strong>{s.label}</strong>
                        <span>{s.summary}</span>
                        {s.example_before && <span className="example"><code>{s.example_before}</code><span><Icon name="arrow" size={14} /><code>{s.example_after}</code></span></span>}
                      </button>
                    </li>
                  ))}
                </ul>
              </section>
            );
          })}
        </div>
      </Dialog>
    </div>
  );
}

function reportText(r: StepReport): string {
  const parts = [
    r.changed > 0 && `mudou ${r.changed}`,
    r.filtered > 0 && `tirou ${r.filtered}`,
    r.duplicated > 0 && `descartou ${plural(r.duplicated, "repetido", "repetidos")}`,
    r.rejected > 0 && `recusou ${r.rejected}`,
  ].filter((p): p is string => typeof p === "string");
  const total = plural(r.entered, "registro", "registros");
  return parts.length ? `De ${total}, ${words(parts)}.` : `Não mudou nada em ${total} da amostra.`;
}

function ParamField({ param: p, value, change, columns, functions }: { param: Param; value: unknown; change: (v: unknown) => void; columns: ColumnInfo[]; functions: FunctionSpec[] }) {
  const common = { label: p.label, help: p.help || undefined, optional: !p.required && p.kind !== "select" && p.kind !== "toggle" };
  const text = value === undefined || value === null ? "" : String(value);
  switch (p.kind) {
    case "toggle": return <Toggle label={p.label} help={p.help || undefined} checked={(value ?? p.default) === true} change={change} />;
    case "select": return <SelectField {...common} value={String(value ?? p.default ?? "")} change={change} choices={p.choices} />;
    case "number": return <TextField {...common} inputMode="decimal" value={text} placeholder={p.placeholder} change={(v) => change(v === "" ? undefined : Number.isFinite(Number(v)) ? Number(v) : v)} />;
    case "columns": return <Group {...common}><ColumnPicker label={p.label} value={(value as string[]) ?? []} columns={columns} change={change} fixed={p.choices} /></Group>;
    case "pairs": return <Group {...common}><Pairs param={p} value={(value as Record<string, unknown>) ?? {}} columns={columns} change={change} /></Group>;
    case "rules": return <Group {...common}><Rules param={p} value={(value as Rule[]) ?? []} columns={columns} change={change} /></Group>;
    case "expression":
    case "sql": return <Expression {...common} param={p} value={text} change={change} columns={columns} functions={functions} />;
    default: return <TextField {...common} value={text} placeholder={p.placeholder || (p.kind === "duration" ? "24h" : undefined)} change={change} />;
  }
}

function Group({ label, help, optional, children }: { label: string; help?: string; optional?: boolean; children: React.ReactNode }) {
  return (
    <fieldset className="control">
      <legend>{label}{optional && <> <span className="optional">opcional</span></>}</legend>
      {children}
      {help && <p className="help">{help}</p>}
    </fieldset>
  );
}

/** ColumnPicker escolhe colunas que existem. Uma coluna criada por outra etapa pode ser digitada. */
export function ColumnPicker({ label, value, columns, change, fixed = [] }: { label: string; value: string[]; columns: ColumnInfo[]; change: (v: string[]) => void; fixed?: { value: string; label: string }[] }) {
  const [text, setText] = useState("");
  const id = useId();
  const options = fixed.length ? fixed : columns.map((c) => ({ value: c.name, label: c.name }));
  const nameOf = (v: string) => options.find((o) => o.value === v)?.label ?? v;
  const add = (name: string) => {
    const v = name.trim();
    if (v && !value.includes(v)) change([...value, v]);
    setText("");
  };
  if (options.length > 0 && options.length <= 24) {
    const extra = value.filter((v) => !options.some((o) => o.value === v)).map((v) => ({ value: v, label: v }));
    return (
      <div className="chips">
        {[...options, ...extra].map((o) => {
          const on = value.includes(o.value);
          return (
            <button key={o.value} type="button" className={fixed.length ? "chip" : "chip code"} aria-pressed={on} onClick={() => change(on ? value.filter((v) => v !== o.value) : [...value, o.value])}>
              {on && <Icon name="check" size={14} />}
              {o.label}
            </button>
          );
        })}
      </div>
    );
  }
  return (
    <div className="chips">
      {value.map((v) => (
        <button key={v} type="button" className="chip code" aria-pressed="true" aria-label={`Tirar ${nameOf(v)}`} onClick={() => change(value.filter((x) => x !== v))}>{nameOf(v)}<Icon name="close" size={14} /></button>
      ))}
      <input
        list={id}
        aria-label={`Adicionar em ${label}`}
        placeholder="Nome da coluna"
        value={text}
        spellCheck={false}
        onChange={(e) => (options.some((o) => o.value === e.target.value) ? add(e.target.value) : setText(e.target.value))}
        onBlur={() => add(text)}
        onKeyDown={(e) => {
          if (e.key !== "Enter" && e.key !== ",") return;
          e.preventDefault();
          add(text);
        }}
      />
      <Names id={id} columns={columns} />
    </div>
  );
}

const Names = ({ id, columns }: { id: string; columns: ColumnInfo[] }) => <datalist id={id}>{columns.map((c) => <option key={c.name} value={c.name}>{c.label}</option>)}</datalist>;

/** Pairs guarda as linhas à parte: enquanto a pessoa digita, duas linhas podem ter o mesmo nome ou nenhum. */
function Pairs({ param, value, columns, change }: { param: Param; value: Record<string, unknown>; columns: ColumnInfo[]; change: (v: unknown) => void }) {
  const id = useId();
  const [rows, setRows] = useState<[string, string][]>(() => {
    const list = Object.entries(value).map(([k, v]): [string, string] => [k, String(v)]);
    return list.length ? list : [["", ""]];
  });
  const update = (next: [string, string][]) => {
    setRows(next);
    change(Object.fromEntries(next.filter(([k, v]) => k.trim() !== "" && v !== "").map(([k, v]) => [k.trim(), v])));
  };
  const names = rows.map(([k]) => k.trim()).filter(Boolean);
  const twice = names.find((n, i) => names.indexOf(n) !== i);
  const set = (i: number, row: [string, string]) => update(rows.map((r, j) => (j === i ? row : r)));
  return (
    <div className="rows">
      {rows.map(([k, v], i) => (
        <div key={i} className="row-pair">
          <input className="code" list={id} aria-label="Coluna" placeholder="Coluna" value={k} spellCheck={false} onChange={(e) => set(i, [e.target.value, v])} />
          <Icon name="arrow" size={16} />
          {param.choices.length > 0 ? (
            <select aria-label={`O que fazer com ${k || "a coluna"}`} value={v} onChange={(e) => set(i, [k, e.target.value])}>
              <option value="">Escolha</option>
              {param.choices.map((c) => <option key={c.value} value={c.value}>{c.label}</option>)}
            </select>
          ) : (
            <input className="code" aria-label={`Valor para ${k || "a coluna"}`} placeholder={param.placeholder || "Valor"} value={v} spellCheck={false} onChange={(e) => set(i, [k, e.target.value])} />
          )}
          <IconButton icon="close" label={`Tirar ${k || "linha"}`} onClick={() => update(rows.length > 1 ? rows.filter((_, j) => j !== i) : [["", ""]])} />
        </div>
      ))}
      {twice && <p className="field-error" role="alert"><Icon name="warning" size={16} />A coluna {twice} está em duas linhas. Só a última vale.</p>}
      <div><Button small tone="quiet" icon="plus" onClick={() => setRows([...rows, ["", ""]])}>Mais uma coluna</Button></div>
      <Names id={id} columns={columns} />
    </div>
  );
}

/** As regras que pedem um valor, com um exemplo dele. Uma regra nova diz o mesmo no `help` da opção. */
const ruleHints: Record<string, string> = { regex: "Padrão, como ^[A-Z]{3}$", range: "Mínimo e máximo, como 0..100", in: "Valores, como pago, aberto" };

function Rules({ param, value, columns, change }: { param: Param; value: Rule[]; columns: ColumnInfo[]; change: (v: unknown) => void }) {
  const id = useId();
  const first = param.choices[0]?.value ?? "";
  const rows = value.length ? value : [{ column: "", rule: first, value: "" }];
  const set = (i: number, patch: Partial<Rule>) => change(rows.map((r, j) => (j === i ? { ...r, ...patch } : r)));
  return (
    <div className="rows">
      {rows.map((r, i) => {
        const hint = param.choices.find((c) => c.value === r.rule)?.help ?? ruleHints[r.rule];
        return (
          <div key={i} className="row-rule">
            <input className="code" list={id} aria-label="Coluna" placeholder="Coluna" value={r.column} spellCheck={false} onChange={(e) => set(i, { column: e.target.value })} />
            <select aria-label={`Regra de ${r.column || "coluna"}`} value={r.rule} onChange={(e) => set(i, { rule: e.target.value, value: "" })}>
              {param.choices.map((c) => <option key={c.value} value={c.value}>{c.label}</option>)}
            </select>
            {(hint || r.value) && <input className="code wide-cell" aria-label={`Valor da regra de ${r.column || "coluna"}`} placeholder={hint} title={hint} value={r.value} spellCheck={false} onChange={(e) => set(i, { value: e.target.value })} />}
            <IconButton icon="close" label={`Tirar regra de ${r.column || "coluna"}`} onClick={() => change(rows.filter((_, j) => j !== i))} />
          </div>
        );
      })}
      <div><Button small tone="quiet" icon="plus" onClick={() => change([...rows, { column: "", rule: first, value: "" }])}>Mais uma regra</Button></div>
      <Names id={id} columns={columns} />
    </div>
  );
}

function Expression({ param, value, change, columns, functions, ...common }: { label: string; help?: string; optional?: boolean; param: Param; value: string; change: (v: unknown) => void; columns: ColumnInfo[]; functions: FunctionSpec[] }) {
  const [open, setOpen] = useState(false);
  const area = useRef<HTMLTextAreaElement>(null);
  const insert = (text: string) => {
    const at = area.current?.selectionStart ?? value.length;
    const end = area.current?.selectionEnd ?? at;
    change(value.slice(0, at) + text + value.slice(end));
    setOpen(false);
    requestAnimationFrame(() => {
      area.current?.focus();
      area.current?.setSelectionRange(at + text.length, at + text.length);
    });
  };
  return (
    <div className="stack tight">
      <Control {...common}>
        {(aria) => <textarea {...aria} ref={area} className="code" rows={param.kind === "sql" ? 5 : 2} spellCheck={false} value={value} placeholder={param.placeholder} onChange={(e) => change(e.target.value)} />}
      </Control>
      <div className="insert">
        {columns.slice(0, 12).map((c) => <button key={c.name} type="button" className="chip code" onClick={() => insert(c.name)} aria-label={`Inserir ${c.name}`}>{c.name}</button>)}
        {functions.length > 0 && <Button small tone="quiet" icon="help" onClick={() => setOpen(true)}>Ver funções</Button>}
      </div>
      <Dialog title="Funções" open={open} close={() => setOpen(false)} wide>
        <div className="dialog-body">
          <p className="muted">As expressões usam SQL. Escolha uma função para pôr no texto.</p>
          <ul className="functions">
            {functions.map((f) => (
              <li key={f.name}>
                <button type="button" className="pick" onClick={() => insert(f.example || f.signature)}>
                  <code>{f.signature}</code>
                  <span>{f.summary}</span>
                  {f.example && <span className="muted small">Exemplo <code>{f.example}</code></span>}
                </button>
              </li>
            ))}
          </ul>
        </div>
      </Dialog>
    </div>
  );
}

/** unfinished lista as etapas ligadas em que falta preencher algo. */
export function unfinished(steps: Step[], catalog: Catalog): string[] {
  return steps.filter((s) => s.enabled).flatMap((s) => {
    const spec = catalog.steps.find((k) => k.kind === s.kind);
    return spec && missing(spec, s).length > 0 ? [spec.label] : [];
  });
}

export const Unfinished = ({ names }: { names: string[] }) => (names.length ? <Note tone="warn" title="Falta terminar uma etapa.">Complete {words(names)} ou tire da lista para continuar.</Note> : null);

