import { type ButtonHTMLAttributes, type ReactNode, type RefObject, useEffect, useRef, useState } from "react";
import { Link } from "wouter";
import { Icon, type IconName } from "../art/Icon";
import { Mascot, type Pose } from "../art/Mascot";
import { ApiError } from "../lib/api";
import { useNow } from "../lib/clock";
import { ago, compact, dateTime, formatNumber, until } from "../lib/format";
import type { State, Tone } from "../lib/phase";

/** usePageTitle leva o título da página para a aba do navegador. Quem tem várias abertas acha a certa, e o leitor de tela diz onde está. */
export function usePageTitle(heading: RefObject<HTMLElement | null> | string) {
  useEffect(() => {
    const text = typeof heading === "string" ? heading : heading.current?.textContent;
    if (text) document.title = `${text} · Pipedeck`;
  });
}

type ButtonTone = "primary" | "normal" | "quiet" | "danger";

interface ButtonProps extends ButtonHTMLAttributes<HTMLButtonElement> {
  tone?: ButtonTone;
  icon?: IconName;
  busy?: boolean;
  small?: boolean;
}

export function Button({ tone = "normal", icon, busy, small, children, className = "", ...rest }: ButtonProps) {
  return (
    <button type="button" {...rest} disabled={rest.disabled || busy} aria-busy={busy || undefined} className={`button ${tone}${small ? " small-button" : ""} ${className}`}>
      {busy ? <span className="spinner" aria-hidden="true" /> : icon && <Icon name={icon} size={18} />}
      {children}
    </button>
  );
}

export function LinkButton({ to, tone = "normal", icon, small, children }: { to: string; tone?: ButtonTone; icon?: IconName; small?: boolean; children: ReactNode }) {
  return (
    <Link href={to} className={`button ${tone}${small ? " small-button" : ""}`}>
      {icon && <Icon name={icon} size={18} />}
      {children}
    </Link>
  );
}

/** IconButton só tem o ícone à vista. O nome vai para o leitor de tela e para a dica. */
export function IconButton({ icon, label, size = 18, ...rest }: ButtonHTMLAttributes<HTMLButtonElement> & { icon: IconName; label: string; size?: number }) {
  return (
    <button type="button" {...rest} className={`icon-button ${rest.className ?? ""}`} aria-label={label} title={label}>
      <Icon name={icon} size={size} />
    </button>
  );
}

const unknown: State = { label: "Desconhecido", tone: "quiet", icon: "help" };

/** Tag mostra um estado com ícone, palavra e fundo. Um servidor mais novo pode mandar um estado que esta tela não conhece. */
export function Tag({ state: known, children }: { state: State | undefined; children?: ReactNode }) {
  const state = known ?? unknown;
  return (
    <span className={`tag ${state.tone}`}>
      <Icon name={state.icon} size={14} />
      {children ?? state.label}
    </span>
  );
}

const noteIcons: Record<Tone, IconName> = { ok: "check", warn: "warning", bad: "warning", busy: "info", quiet: "info" };

/** Note é um aviso dentro da página, com o que houve e o que fazer. */
export function Note({ tone = "quiet", title, children, actions, live }: { tone?: Tone; title?: ReactNode; children?: ReactNode; actions?: ReactNode; live?: boolean }) {
  return (
    <div className={`note ${tone}`} role={live ? (tone === "bad" ? "alert" : "status") : undefined}>
      <Icon name={noteIcons[tone]} size={20} />
      <div className="note-text">
        {title && <strong>{title}</strong>}
        {children && <div>{children}</div>}
      </div>
      {actions && <div className="actions">{actions}</div>}
    </div>
  );
}

/** Failure mostra um erro da API: o que houve, como resolver e o número para achar no log. */
export function Failure({ error, retry }: { error: unknown; retry?: () => void }) {
  if (!error) return null;
  const known = error instanceof ApiError ? error : null;
  return (
    <Note tone="bad" live title={known?.message ?? "Algo deu errado nesta tela."} actions={retry && <Button small icon="redo" onClick={retry}>Tentar de novo</Button>}>
      {known?.fix && <Fix text={known.fix} />}
      {known?.requestId && <p className="small muted">Número do pedido no log do servidor <code>{known.requestId}</code></p>}
    </Note>
  );
}

const command = /^(alter |create |grant |select |revoke |insert |update |delete |drop |set |show |kafka-|gcloud |aws |az |psql |mysql |docker |rs\.|db\.|use )/i;

/** Fix separa a explicação do comando. O servidor manda o comando em uma linha só dele. */
export function Fix({ text }: { text: string }) {
  return (
    <>
      {text.split("\n").filter((line) => line.trim() !== "").map((line) =>
        command.test(line.trim()) && !line.trim().endsWith(".") ? <Code key={line} text={line.trim()} /> : <p key={line}>{line}</p>,
      )}
    </>
  );
}

export function Code({ text }: { text: string }) {
  return (
    <div className="code-block">
      <pre tabIndex={0}>{text}</pre>
      <CopyButton text={text} />
    </div>
  );
}

export function CopyButton({ text, label = "Copiar" }: { text: string; label?: string }) {
  const [result, setResult] = useState<"copied" | "failed" | null>(null);
  useEffect(() => {
    if (!result) return;
    const timer = setTimeout(() => setResult(null), result === "copied" ? 2_000 : 8_000);
    return () => clearTimeout(timer);
  }, [result]);
  return (
    <>
      <IconButton icon={result === "copied" ? "check" : "copy"} label={result === "copied" ? "Copiado" : label} onClick={(e) => { const near = e.currentTarget; void copy(text, near).then((ok) => setResult(ok ? "copied" : "failed")); }} />
      <span className={result === "failed" ? "small" : "sr-only"} role="status">{result === "copied" ? "Copiado" : result === "failed" ? "O navegador não deixou copiar. Marque o texto e copie pelo teclado." : ""}</span>
    </>
  );
}

/** O navegador só dá a área de transferência a uma página com HTTPS. Em uma rede interna sem HTTPS, sobra o jeito antigo. */
async function copy(text: string, near: HTMLElement): Promise<boolean> {
  try {
    if (!navigator.clipboard) throw new Error("sem área de transferência");
    await navigator.clipboard.writeText(text);
    return true;
  } catch {
    const area = document.createElement("textarea");
    area.className = "sr-only";
    area.value = text;
    // Dentro de um diálogo, só o que está nele recebe o foco.
    near.after(area);
    area.select();
    const done = document.execCommand("copy");
    near.focus();
    area.remove();
    return done;
  }
}

/** Loading reserva o lugar do conteúdo. Ele só aparece se a resposta demorar, para a tela não piscar. */
export function Loading({ rows = 3, label = "Carregando" }: { rows?: number; label?: string }) {
  return (
    <div className="loading" role="status">
      <span className="sr-only">{label}</span>
      {Array.from({ length: rows }, (_, i) => <span key={i} className="bone" aria-hidden="true" />)}
    </div>
  );
}

/** Empty diz por que não há nada e o que fazer. Com `whole`, ele é a página inteira e leva o título dela. */
export function Empty({ pose, title, children, actions, compact: small, whole }: { whole?: boolean; pose?: Pose; title: string; children?: ReactNode; actions?: ReactNode; compact?: boolean }) {
  const heading = useRef<HTMLHeadingElement>(null);
  usePageTitle(heading);
  return (
    <div className={small ? "empty small-empty" : "empty"}>
      {pose && <Mascot pose={pose} height={132} />}
      {whole ? <h1 ref={heading}>{title}</h1> : <h2>{title}</h2>}
      {children && <p>{children}</p>}
      {actions && <div className="actions">{actions}</div>}
    </div>
  );
}

export function PageHeader({ title, text, actions, back, before }: { title: ReactNode; text?: ReactNode; actions?: ReactNode; back?: [label: string, to: string]; before?: ReactNode }) {
  const heading = useRef<HTMLHeadingElement>(null);
  usePageTitle(heading);
  return (
    <header className="page-header">
      {back && (
        <Link href={back[1]} className="back">
          <Icon name="back" size={16} />
          {back[0]}
        </Link>
      )}
      <div className="page-title">
        {before}
        <div className="grow">
          <h1 ref={heading}>{title}</h1>
          {text && <p className="muted">{text}</p>}
        </div>
        {actions && <div className="actions">{actions}</div>}
      </div>
    </header>
  );
}

export function Card({ title, text, actions, flush, className = "", children, id }: { title?: ReactNode; text?: ReactNode; actions?: ReactNode; flush?: boolean; className?: string; children?: ReactNode; id?: string }) {
  return (
    <section className={`card${flush ? " flush" : ""} ${className}`} id={id}>
      {(title || actions) && (
        <header>
          <div className="grow">
            {title && <h2>{title}</h2>}
            {text && <p className="muted">{text}</p>}
          </div>
          {actions && <div className="actions">{actions}</div>}
        </header>
      )}
      {children}
    </section>
  );
}

/** Facts é uma lista de nome e valor. Um valor vazio não aparece. */
export function Facts({ items }: { items: [name: string, value: ReactNode][] }) {
  return (
    <dl className="facts">
      {items.filter(([, v]) => v !== null && v !== undefined && v !== "" && v !== false).map(([name, value]) => (
        <div key={name}>
          <dt>{name}</dt>
          <dd>{value}</dd>
        </div>
      ))}
    </dl>
  );
}

export function Ago({ at }: { at: string }) {
  const now = useNow();
  return <time dateTime={at} title={dateTime(at)} className="nowrap">{ago(at, now)}</time>;
}

export function Until({ at }: { at: string }) {
  const now = useNow();
  return <time dateTime={at} title={dateTime(at)} className="nowrap">{until(at, now)}</time>;
}

/** Count abrevia um número grande e guarda o exato no `title`. */
export function Count({ n }: { n: number }) {
  const short = compact(n);
  const exact = formatNumber(n);
  return short === exact ? <>{exact}</> : <span title={exact}>{short}</span>;
}

export function Tabs({ label, items, current }: { label: string; items: { to: string; label: string; count?: number; tone?: Tone; key: string }[]; current: string }) {
  const bar = useRef<HTMLElement>(null);
  // Em tela estreita, a aba aberta pode ficar fora da vista. A barra rola até ela, e a página fica parada.
  useEffect(() => {
    const tab = bar.current?.querySelector<HTMLElement>("[aria-current]");
    if (bar.current && tab) bar.current.scrollLeft = tab.offsetLeft - bar.current.offsetLeft - (bar.current.clientWidth - tab.offsetWidth) / 2;
  }, [current]);
  return (
    <nav className="tabs" aria-label={label} ref={bar}>
      {items.map((t) => (
        <Link key={t.key} href={t.to} aria-current={t.key === current ? "page" : undefined}>
          {t.label}
          {t.count !== undefined && <span className={`badge ${t.tone ?? "quiet"}`}><Count n={t.count} /></span>}
        </Link>
      ))}
    </nav>
  );
}

/** Choices é uma fileira de opções em que só uma vale, como o período de um gráfico. */
export function Choices<T extends string>({ label, value, options, change }: { label: string; value: T; options: { value: T; label: string; count?: number }[]; change: (value: T) => void }) {
  return (
    <div className="choices" role="group" aria-label={label}>
      {options.map((o) => (
        <button key={o.value} type="button" aria-pressed={o.value === value} onClick={() => change(o.value)}>
          {o.label}
          {o.count !== undefined && <span className="choice-count">{o.count}</span>}
        </button>
      ))}
    </div>
  );
}

export function SearchBox({ label, value, change, placeholder }: { label: string; value: string; change: (value: string) => void; placeholder?: string }) {
  return (
    <div className="search-box">
      <Icon name="search" size={18} />
      <input type="search" aria-label={label} placeholder={placeholder ?? label} value={value} onChange={(e) => change(e.target.value)} spellCheck={false} />
    </div>
  );
}

export function Progress({ part, whole, label }: { part: number; whole: number; label: string }) {
  const done = Math.min(1, part / Math.max(1, whole));
  return (
    <div className="progress" role="progressbar" aria-label={label} aria-valuemin={0} aria-valuemax={100} aria-valuenow={Math.floor(done * 100)}>
      <span style={{ transform: `scaleX(${done})` }} />
    </div>
  );
}

export function More({ query }: { query: { error: unknown; hasNextPage: boolean; isFetchingNextPage: boolean; isFetchNextPageError: boolean; fetchNextPage: () => unknown } }) {
  if (!query.hasNextPage) return null;
  return (
    <div className="more">
      {query.isFetchNextPageError && <Failure error={query.error} />}
      <Button busy={query.isFetchingNextPage} onClick={() => void query.fetchNextPage()}>Mostrar mais</Button>
    </div>
  );
}
