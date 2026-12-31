import { type FormEvent, useState } from "react";
import type { ConnectorImpact, Reference, Role } from "../lib/api-types";
import { plural } from "../lib/format";
import { Icon } from "../art/Icon";
import { Button } from "./base";
import { Dialog } from "./Dialog";

/** PlaceChange pergunta se o endereço novo leva aos mesmos dados. Só a pessoa sabe, e a resposta decide se tudo é copiado de novo. */
export function PlaceChange({ impact, role, close, answer }: { impact: ConnectorImpact; role: Role; close: () => void; answer: (same: boolean) => void }) {
  const [same, setSame] = useState<boolean | null>(null);
  const options = [
    { same: false, title: "Outros dados", text: "É outro banco, outro esquema ou outro servidor." },
    { same: true, title: "Os mesmos dados", text: "O servidor é o mesmo e só o caminho até ele mudou, como um nome novo ou um proxy." },
  ];
  const submit = (e: FormEvent) => {
    e.preventDefault();
    if (same !== null) answer(same);
  };
  return (
    <Dialog title="O endereço novo leva a quais dados?" open close={close}>
      <form className="dialog-body" onSubmit={submit}>
        <fieldset className="options" data-role={role}>
          <legend className="sr-only">O endereço novo leva a quais dados?</legend>
          {options.map((o) => (
            <label key={o.title} className="option tall">
              <input type="radio" name="place" checked={same === o.same} onChange={() => setSame(o.same)} />
              <span className="grow">
                <strong>{o.title}</strong>
                <span className="muted">{o.text}</span>
              </span>
              <span className="picked"><Icon name="check" size={18} /></span>
            </label>
          ))}
        </fieldset>
        <div className="prose" aria-live="polite">
          {same === true && <p>Os pipelines seguem de onde pararam. Se os dados forem outros, faltam registros no destino e ninguém avisa.</p>}
          {same === false && (
            <>
              {impact.reloads.length > 0 && <><p>{plural(impact.reloads.length, "pipeline copia", "pipelines copiam")} tudo de novo:</p><Names of={impact.reloads} /></>}
              {impact.next_load.length > 0 && <><p>{plural(impact.next_load.length, "pipeline só usa", "pipelines só usam")} o endereço novo na próxima carga:</p><Names of={impact.next_load} /></>}
              {role === "destination" && <p>O que já foi gravado no lugar antigo continua lá.</p>}
            </>
          )}
        </div>
        <footer>
          <Button onClick={close}>Voltar</Button>
          <Button type="submit" tone="primary" disabled={same === null}>{same === false && impact.reloads.length > 0 ? "Salvar e copiar de novo" : "Salvar conector"}</Button>
        </footer>
      </form>
    </Dialog>
  );
}

function Names({ of }: { of: Reference[] }) {
  return <ul>{of.map((p) => <li key={p.id} className="break">{p.name}</li>)}</ul>;
}
