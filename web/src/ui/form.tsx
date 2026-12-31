import { type InputHTMLAttributes, type ReactNode, type SelectHTMLAttributes, type TextareaHTMLAttributes, useId, useState } from "react";
import { Icon } from "../art/Icon";
import type { Choice, Field, Role } from "../lib/api-types";
import { appliesTo } from "../lib/spec";
import { IconButton } from "./base";

interface Common {
  label: ReactNode;
  help?: ReactNode;
  error?: string;
  optional?: boolean;
}

interface Aria {
  id: string;
  "aria-describedby"?: string;
  "aria-invalid"?: true;
}

/** Control liga nome, ajuda e erro ao campo, para o leitor de tela ler os três. */
export function Control({ label, help, error, optional, children }: Common & { children: (aria: Aria) => ReactNode }) {
  const id = useId();
  const described = [help && `${id}-help`, error && `${id}-error`].filter(Boolean).join(" ");
  return (
    <div className="control">
      <label htmlFor={id}>
        {label}
        {optional && <> <span className="optional">opcional</span></>}
      </label>
      {children({ id, "aria-describedby": described || undefined, "aria-invalid": error ? true : undefined })}
      {error && (
        <p className="field-error" id={`${id}-error`}>
          <Icon name="warning" size={16} />
          {error}
        </p>
      )}
      {help && <p className="help" id={`${id}-help`}>{help}</p>}
    </div>
  );
}

export function TextField({ label, help, error, optional, change, code, ...rest }: Common & Omit<InputHTMLAttributes<HTMLInputElement>, "onChange"> & { change: (value: string) => void; code?: boolean }) {
  return (
    <Control label={label} help={help} error={error} optional={optional}>
      {(aria) => <input spellCheck={false} autoComplete="off" {...rest} {...aria} className={code ? "code" : undefined} onChange={(e) => change(e.target.value)} />}
    </Control>
  );
}

export function AreaField({ label, help, error, optional, change, code, ...rest }: Common & Omit<TextareaHTMLAttributes<HTMLTextAreaElement>, "onChange"> & { change: (value: string) => void; code?: boolean }) {
  return (
    <Control label={label} help={help} error={error} optional={optional}>
      {(aria) => <textarea rows={3} spellCheck={!code} {...rest} {...aria} className={code ? "code" : undefined} onChange={(e) => change(e.target.value)} />}
    </Control>
  );
}

export function SelectField({ label, help, error, optional, change, choices, ...rest }: Common & Omit<SelectHTMLAttributes<HTMLSelectElement>, "onChange"> & { change: (value: string) => void; choices: Choice[] }) {
  const picked = choices.find((c) => c.value === rest.value);
  return (
    <Control label={label} help={picked?.help ?? help} error={error} optional={optional}>
      {(aria) => (
        <select {...rest} {...aria} onChange={(e) => change(e.target.value)}>
          {choices.map((c) => <option key={c.value} value={c.value}>{c.label}</option>)}
        </select>
      )}
    </Control>
  );
}

export function Toggle({ label, help, checked, change, disabled }: { label: ReactNode; help?: ReactNode; checked: boolean; change: (value: boolean) => void; disabled?: boolean }) {
  const id = useId();
  return (
    <div className="toggle">
      <input id={id} type="checkbox" role="switch" checked={checked} disabled={disabled} aria-describedby={help ? `${id}-help` : undefined} onChange={(e) => change(e.target.checked)} />
      <div>
        <label htmlFor={id}>{label}</label>
        {help && <p className="help" id={`${id}-help`}>{help}</p>}
      </div>
    </div>
  );
}

/** SecretField nunca mostra o valor guardado. Em branco, ele continua o mesmo. */
export function SecretField({ label, help, error, optional, value, change, stored, multiline, required, autoComplete = "new-password", placeholder }: Common & { required?: boolean; value: string; change: (value: string) => void; stored?: boolean; multiline?: boolean; autoComplete?: string; placeholder?: string }) {
  const [shown, setShown] = useState(false);
  const hint = stored ? "Guardado. Digite só para trocar." : placeholder;
  return (
    <Control label={label} help={help} error={error} optional={optional}>
      {(aria) =>
        multiline ? (
          <textarea {...aria} rows={4} className="code" spellCheck={false} autoComplete="off" value={value} placeholder={hint} onChange={(e) => change(e.target.value)} />
        ) : (
          <div className="secret">
            <input {...aria} required={required} type={shown ? "text" : "password"} value={value} placeholder={hint} autoComplete={autoComplete} spellCheck={false} onChange={(e) => change(e.target.value)} />
            <IconButton icon="eye" label={shown ? "Esconder" : "Mostrar"} aria-pressed={shown} onClick={() => setShown(!shown)} />
          </div>
        )
      }
    </Control>
  );
}

interface FieldsProps {
  fields: Field[];
  role: Role;
  values: Record<string, string>;
  errors?: Record<string, string>;
  /** Nomes dos segredos que o servidor já guarda. */
  stored?: string[];
  change: (name: string, value: string) => void;
}

/** CatalogFields desenha um formulário inteiro a partir do catálogo. Nada aqui conhece um conector. */
export function CatalogFields({ fields, role, values, errors = {}, stored = [], change }: FieldsProps) {
  const visible = fields.filter((f) => appliesTo(f, role, values, fields));
  const common = visible.filter((f) => !f.advanced);
  const advanced = visible.filter((f) => f.advanced);
  const draw = (f: Field) => <CatalogField key={f.name} field={f} value={values[f.name]} error={errors[f.name]} stored={stored.includes(f.name)} change={(v) => change(f.name, v)} />;
  return (
    <>
      {common.map(draw)}
      {advanced.length > 0 && (
        <details className="advanced" open={advanced.some((f) => errors[f.name]) || undefined}>
          <summary>
            <Icon name="chevron" size={16} />
            Avançado
          </summary>
          <div className="fields">{advanced.map(draw)}</div>
        </details>
      )}
    </>
  );
}

function CatalogField({ field: f, value, error, stored, change }: { field: Field; value?: string; error?: string; stored: boolean; change: (value: string) => void }) {
  const common = { label: f.label, help: f.help || undefined, error, optional: !f.required && f.kind !== "select" };
  const current = value ?? f.default;
  if (f.secret || f.kind === "password") return <SecretField {...common} value={value ?? ""} change={change} stored={stored} multiline={f.kind === "multiline"} placeholder={f.placeholder} />;
  switch (f.kind) {
    case "toggle": return <Toggle label={f.label} help={f.help || undefined} checked={current === "true"} change={(v) => change(String(v))} />;
    case "select": return <SelectField {...common} value={current} change={change} choices={f.choices.some((c) => c.value === current) ? f.choices : [{ value: "", label: "Escolha" }, ...f.choices]} />;
    case "multiline": return <AreaField {...common} code value={current} placeholder={f.placeholder} change={change} rows={5} />;
    case "number": return <TextField {...common} inputMode="numeric" value={current} placeholder={f.placeholder} change={(v) => change(v.replace(/[^\d-]/g, ""))} />;
    default: return <TextField {...common} value={current} placeholder={f.placeholder} change={change} />;
  }
}
