import { Icon } from "../art/Icon";
import type { Check } from "../lib/api-types";
import { checkStates } from "../lib/phase";
import { Fix } from "./base";

/** Checks mostra cada item conferido. O que falhou traz o conserto logo embaixo. */
export function Checks({ checks }: { checks: Check[] }) {
  return (
    <ul className="checks">
      {checks.map((c, i) => {
        const state = checkStates[c.state];
        return (
          <li key={`${c.name}${i}`}>
            <span className={`check-icon ${state.tone}`}><Icon name={state.icon} size={14} /></span>
            <div>
              <p>
                <strong>{c.name}</strong> <span className="sr-only">{state.label}. </span>
                {c.message && <span className="muted">{c.message}</span>}
              </p>
              {c.fix && c.state !== "ok" && <div className="fix"><Fix text={c.fix} /></div>}
            </div>
          </li>
        );
      })}
    </ul>
  );
}
