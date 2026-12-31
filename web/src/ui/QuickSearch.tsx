import { useEffect, useId, useMemo, useRef, useState } from "react";
import { useLocation } from "wouter";
import { BrandLogo } from "../art/BrandLogo";
import { Icon, type IconName } from "../art/Icon";
import { useAccess, useConnectors, usePipelines } from "../lib/api";
import { plain } from "../lib/format";
import { useModal } from "../lib/modal";
import { phases } from "../lib/phase";
import { Tag } from "./base";

interface Hit {
  group: "Pipelines" | "Conectores" | "Páginas" | "Ações";
  label: string;
  detail?: string;
  to: string;
  icon: IconName;
  kind?: string;
  tag?: React.ReactNode;
  also?: string;
}

/** QuickSearch acha pipeline, conector, página e ação pelo teclado. */
export default function QuickSearch({ close }: { close: () => void }) {
  const [, go] = useLocation();
  const { canEdit, isAdmin } = useAccess();
  const pipelines = usePipelines().data;
  const connectors = useConnectors().data;
  const [text, setText] = useState("");
  const [picked, setPicked] = useState(0);
  const dialog = useRef<HTMLDialogElement>(null);
  const id = useId();

  useModal(dialog, true);

  const all = useMemo<Hit[]>(() => [
    ...(canEdit ? ([
      { group: "Ações", label: "Criar pipeline", to: "/pipelines/new", icon: "plus" },
      { group: "Ações", label: "Criar conector de entrada", to: "/connectors/new?role=source", icon: "source", also: "novo" },
      { group: "Ações", label: "Criar conector de saída", to: "/connectors/new?role=destination", icon: "destination", also: "novo" },
    ] as Hit[]) : []),
    ...(pipelines ?? []).map((p): Hit => ({ group: "Pipelines", label: p.spec.name, detail: `${p.source.name} → ${p.destination.name}`, to: `/pipelines/${p.id}`, icon: "pipelines", tag: <Tag state={phases[p.status.phase]} /> })),
    ...(connectors ?? []).map((c): Hit => ({ group: "Conectores", label: c.name, detail: c.role === "source" ? "Entrada" : "Saída", to: `/connectors/${c.id}`, icon: "connectors", kind: c.kind, also: c.kind })),
    { group: "Páginas", label: "Visão geral", to: "/", icon: "home" },
    { group: "Páginas", label: "Pipelines", to: "/pipelines", icon: "pipelines" },
    { group: "Páginas", label: "Conectores de entrada", to: "/connectors", icon: "source" },
    { group: "Páginas", label: "Conectores de saída", to: "/connectors?tab=destination", icon: "destination" },
    { group: "Páginas", label: "Catálogo de conectores", to: "/connectors?tab=catalog", icon: "connectors" },
    { group: "Páginas", label: "Mapa", to: "/map", icon: "map" },
    { group: "Páginas", label: "Monitoramento", to: "/monitoring", icon: "monitoring", also: "vazao atraso grafico" },
    ...(isAdmin ? ([
      { group: "Páginas", label: "Pessoas e perfis", to: "/users", icon: "people", also: "usuarios acesso" },
      { group: "Páginas", label: "Tokens de API", to: "/tokens", icon: "token" },
      { group: "Páginas", label: "Auditoria", to: "/audit", icon: "audit" },
      { group: "Páginas", label: "Workers", to: "/workers", icon: "workers" },
      { group: "Páginas", label: "Configurações", to: "/settings", icon: "settings" },
    ] as Hit[]) : []),
    { group: "Páginas", label: "Minha conta", to: "/account", icon: "user", also: "senha sair" },
  ], [pipelines, connectors, canEdit, isAdmin]);

  const wanted = plain(text).split(/\s+/).filter(Boolean);
  const hits = all.filter((h) => {
    const hay = plain(`${h.label} ${h.detail ?? ""} ${h.also ?? ""}`);
    return wanted.every((w) => hay.includes(w));
  }).slice(0, 30);
  const at = Math.min(picked, Math.max(0, hits.length - 1));

  const open = (hit?: Hit) => {
    if (!hit) return;
    close();
    go(hit.to);
  };
  useEffect(() => {
    document.getElementById(`${id}-${at}`)?.scrollIntoView({ block: "nearest" });
  }, [at, id]);

  return (
    <dialog ref={dialog} className="dialog quick" aria-label="Busca" onClose={() => { if (!dialog.current?.open) close(); }} onClick={(e) => e.target === dialog.current && close()}>
      <div className="quick-input">
        <Icon name="search" size={20} />
        <input
          autoFocus
          role="combobox"
          aria-expanded="true"
          aria-controls={`${id}-list`}
          aria-activedescendant={hits.length ? `${id}-${at}` : undefined}
          aria-label="Buscar pipeline, conector, página ou ação"
          placeholder="Buscar pipeline, conector, página ou ação"
          value={text}
          spellCheck={false}
          onChange={(e) => { setText(e.target.value); setPicked(0); }}
          onKeyDown={(e) => {
            if (e.key === "ArrowDown" || e.key === "ArrowUp") {
              e.preventDefault();
              setPicked((at + (e.key === "ArrowDown" ? 1 : hits.length - 1)) % Math.max(1, hits.length));
            } else if (e.key === "Enter") {
              e.preventDefault();
              open(hits[at]);
            }
          }}
        />
        <kbd>Esc</kbd>
      </div>
      <div className="quick-list" id={`${id}-list`} role="listbox" aria-label="Resultados">
        {hits.map((h, i) => (
          <div key={`${h.to}${h.label}`} className="quick-row">
            {h.group !== hits[i - 1]?.group && <p className="quick-group" aria-hidden="true">{h.group}</p>}
            <div id={`${id}-${i}`} role="option" aria-selected={i === at} className="quick-hit" onClick={() => open(h)} onMouseMove={() => setPicked(i)}>
              {h.kind ? <BrandLogo kind={h.kind} size={28} /> : <span className="quick-icon"><Icon name={h.icon} size={18} /></span>}
              <span className="grow">
                <strong className="break">{h.label}</strong>
                {h.detail && <span className="muted small break">{h.detail}</span>}
              </span>
              {h.tag}
            </div>
          </div>
        ))}
      </div>
      {hits.length === 0 && <p className="quick-none muted" role="status">Nada combina com “{text}”.</p>}
    </dialog>
  );
}
