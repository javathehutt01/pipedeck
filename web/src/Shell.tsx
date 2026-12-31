import { lazy, type ReactNode, Suspense, useEffect, useRef, useState } from "react";
import { Link, useLocation } from "wouter";
import { Brand } from "./art/Brand";
import { Icon, type IconName } from "./art/Icon";
import { useAccess, usePipelines, useUsers } from "./lib/api";
import { useLive } from "./lib/live";
import { useNotices } from "./lib/notice";
import { groupOf } from "./lib/phase";
import { roleNames } from "./lib/roles";
import { setTheme, type ThemeChoice, useTheme } from "./lib/theme";
import { IconButton } from "./ui/base";

const QuickSearch = lazy(() => import("./ui/QuickSearch"));

interface Item {
  to: string;
  label: string;
  icon: IconName;
  badge?: { n: number; label: string; tone: "bad" | "warn" };
}

const themes: { value: ThemeChoice; label: string; icon: IconName }[] = [
  { value: "light", label: "Tema claro", icon: "sun" },
  { value: "dark", label: "Tema escuro", icon: "moon" },
  { value: "system", label: "Tema do sistema", icon: "system" },
];

const isMac = /mac|iphone|ipad/i.test(navigator.userAgent);

/** Shell é o que fica em volta de toda página: menu, busca, avisos e o estado do canal. */
export function Shell({ children }: { children: ReactNode }) {
  const [location] = useLocation();
  const [searching, setSearching] = useState(false);
  const drawer = useRef<HTMLDialogElement>(null);
  const main = useRef<HTMLElement>(null);
  const first = useRef(true);

  useEffect(() => {
    const open = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        setSearching(true);
      }
    };
    window.addEventListener("keydown", open);
    return () => window.removeEventListener("keydown", open);
  }, []);

  const path = location.split("/").slice(0, 3).join("/");
  useEffect(() => {
    drawer.current?.close();
    if (first.current) first.current = false;
    else main.current?.focus({ preventScroll: true });
  }, [path]);

  const search = () => {
    drawer.current?.close();
    setSearching(true);
  };
  return (
    <div className="shell">
      <a className="skip" href="#main">Ir para o conteúdo</a>
      <aside className="menu wide-only" aria-label="Menu"><Menu search={search} /></aside>
      <header className="top-bar">
        <IconButton icon="menu" label="Abrir o menu" size={22} onClick={() => drawer.current?.showModal()} />
        <Link href="/" className="brand"><Brand width={42} />Pipedeck</Link>
        <IconButton icon="search" label="Buscar" size={22} onClick={search} />
      </header>
      <dialog ref={drawer} className="drawer menu" aria-label="Menu" onClick={(e) => e.target === drawer.current && drawer.current?.close()}>
        <Menu search={search} close={() => drawer.current?.close()} />
      </dialog>
      <main id="main" ref={main} tabIndex={-1}>
        <LiveNotice />
        {children}
      </main>
      <Notices />
      {searching && <Suspense fallback={null}><QuickSearch close={() => setSearching(false)} /></Suspense>}
    </div>
  );
}

function Menu({ search, close }: { search: () => void; close?: () => void }) {
  const [location] = useLocation();
  const { me, canEdit, isAdmin } = useAccess();
  const failed = usePipelines().data?.filter((p) => groupOf(p.status.phase) === "failed").length ?? 0;
  const pending = useUsers(isAdmin).data?.filter((u) => u.state === "pending").length ?? 0;
  const theme = useTheme();

  const everyone: Item[] = [
    { to: "/", label: "Visão geral", icon: "home" },
    { to: "/pipelines", label: "Pipelines", icon: "pipelines", badge: { n: failed, label: "com erro", tone: "bad" } },
    { to: "/connectors", label: "Conectores", icon: "connectors" },
    { to: "/map", label: "Mapa", icon: "map" },
    { to: "/monitoring", label: "Monitoramento", icon: "monitoring" },
  ];
  const admin: Item[] = [
    { to: "/users", label: "Pessoas e perfis", icon: "people", badge: { n: pending, label: pending === 1 ? "pedido" : "pedidos", tone: "warn" } },
    { to: "/tokens", label: "Tokens de API", icon: "token" },
    { to: "/audit", label: "Auditoria", icon: "audit" },
    { to: "/workers", label: "Workers", icon: "workers" },
    { to: "/settings", label: "Configurações", icon: "settings" },
  ];
  const draw = (items: Item[]) => (
    <ul>
      {items.map((i) => {
        const current = i.to === "/" ? location === "/" : location === i.to || location.startsWith(`${i.to}/`);
        return (
          <li key={i.to}>
            <Link href={i.to} aria-current={current ? "page" : undefined}>
              <Icon name={i.icon} size={20} />
              <span className="grow">{i.label}</span>
              {i.badge && i.badge.n > 0 && <span className={`badge ${i.badge.tone}`} title={`${i.badge.n} ${i.badge.label}`}>{i.badge.n}<span className="sr-only"> {i.badge.label}</span></span>}
            </Link>
          </li>
        );
      })}
    </ul>
  );
  return (
    <div className="menu-inner">
      <div className="menu-top">
        <Link href="/" className="brand"><Brand />Pipedeck</Link>
        {close && <IconButton icon="close" label="Fechar o menu" onClick={close} />}
      </div>
      <button type="button" className="menu-search" onClick={search}>
        <Icon name="search" size={18} />
        <span className="grow">Buscar</span>
        <kbd>{isMac ? "⌘K" : "Ctrl K"}</kbd>
      </button>
      {canEdit && <Link href="/pipelines/new" className="menu-create"><Icon name="plus" size={18} />Criar pipeline</Link>}
      <nav aria-label="Principal">
        {draw(everyone)}
        {isAdmin && (
          <>
            <h2>Administração</h2>
            {draw(admin)}
          </>
        )}
      </nav>
      <div className="menu-bottom">
        <div className="themes" role="group" aria-label="Tema">
          {themes.map((t) => (
            <button key={t.value} type="button" aria-pressed={theme === t.value} aria-label={t.label} title={t.label} onClick={() => setTheme(t.value)}><Icon name={t.icon} size={18} /></button>
          ))}
        </div>
        {me && (
          <Link href="/account" className="me" aria-current={location === "/account" ? "page" : undefined}>
            <span className="initial" aria-hidden="true">{me.name.charAt(0).toUpperCase()}</span>
            <span className="grow">
              <strong>{me.name}</strong>
              <span>{roleNames[me.role]}</span>
            </span>
          </Link>
        )}
      </div>
    </div>
  );
}

function LiveNotice() {
  const { down } = useLive();
  if (!down) return null;
  return (
    <p className="live-down" role="status">
      <Icon name="warning" size={18} />
      <span>A atualização ao vivo caiu. A tela pergunta ao servidor a cada 5 s até ela voltar.</span>
    </p>
  );
}

function Notices() {
  const { list, dismiss } = useNotices();
  return (
    <div className="notices" role="status" aria-live="polite">
      {list.map((n) => (
        <p key={n.id} className={`notice ${n.tone} rise`}>
          <Icon name={n.tone === "ok" ? "check" : "warning"} size={18} />
          <span className="grow">{n.text}</span>
          <IconButton icon="close" label="Fechar aviso" size={16} onClick={() => dismiss(n.id)} />
        </p>
      ))}
    </div>
  );
}
