import { type InfiniteData, type QueryClient, useQueryClient } from "@tanstack/react-query";
import { createContext, type ReactNode, useContext, useEffect, useState } from "react";
import type { Event as ActivityEvent, LiveStatus, Overview, Page, Pipeline } from "./api-types";

interface Live {
  connected: boolean;
  /** A queda durou o bastante para a pessoa saber. Uma troca de rede de um segundo não vira aviso. */
  down: boolean;
}

const LiveContext = createContext<Live>({ connected: false, down: false });
export const useLive = () => useContext(LiveContext);

/** Uma aba que fica escondida por mais tempo que isto fecha o canal. */
const hiddenMs = 15_000;
const downMs = 3_000;
const retryMs = 5_000;
/** O servidor manda algo pelo menos a cada 15 s. Três silêncios seguidos são uma conexão que morreu sem avisar. */
const silentMs = 45_000;

/** applyStatus põe a situação nova na lista e na página, sem perguntar de novo. */
export function applyStatus(client: QueryClient, list: LiveStatus[]) {
  const byId = new Map(list.map((s) => [s.id, s]));
  let changed = false;
  const patch = (p: Pipeline): Pipeline => {
    const live = byId.get(p.id);
    if (!live) return p;
    // A frase do conserto, as partes e a especificação não vêm no canal. Quando o estado muda, vale buscar.
    changed ||= live.phase !== p.status.phase || live.revision !== p.revision || live.want !== p.want;
    // O canal traz só os entregues. Juntar com os lidos de antes faria a conta não fechar, então os totais esperam a busca.
    return {
      ...p,
      want: live.want,
      status: {
        ...p.status,
        phase: live.phase,
        message: live.message,
        rates: live.rates,
        lag: live.lag,
        dead_letters: live.dead_letters,
      },
    };
  };
  const known = client.getQueryData<Pipeline[]>(["pipelines"]);
  client.setQueryData<Pipeline[]>(["pipelines"], (old) => old?.map(patch));
  for (const s of list) client.setQueryData<Pipeline>(["pipelines", s.id], (old) => old && patch(old));
  const missing = known && list.some((s) => !known.some((p) => p.id === s.id));
  if (changed || missing) {
    void client.invalidateQueries({ queryKey: ["pipelines"] });
    void client.invalidateQueries({ queryKey: ["overview"] });
    void client.invalidateQueries({ queryKey: ["loads"] });
  }
}

/** applyGone tira das listas os pipelines que não existem mais. */
export function applyGone(client: QueryClient, ids: string[]) {
  client.setQueryData<Pipeline[]>(["pipelines"], (old) => old?.filter((p) => !ids.includes(p.id)));
  // Quem está na página de um deles recebe a explicação do servidor. Conectores e visão geral contam pipelines.
  for (const key of ["pipelines", "overview", "connectors"]) void client.invalidateQueries({ queryKey: [key] });
}

/** O servidor pode mandar um evento um pouco depois de outro mais novo. O número diz a ordem. */
const newestFirst = (list: ActivityEvent[]) => list.toSorted((a, b) => b.id - a.id);

type Filter = { pipeline: string; connector: string; level: string };

/** applyEvent põe um evento novo no topo de cada lista em que ele cabe. */
export function applyEvent(client: QueryClient, event: ActivityEvent) {
  for (const [key] of client.getQueriesData<InfiniteData<Page<ActivityEvent>>>({ queryKey: ["events"] })) {
    const f = key[1] as Filter;
    if ((f.pipeline && f.pipeline !== event.pipeline?.id) || (f.connector && f.connector !== event.connector?.id) || (f.level && f.level !== event.level)) continue;
    client.setQueryData<InfiniteData<Page<ActivityEvent>>>(key, (old) => {
      const first = old?.pages[0];
      if (!old || !first || first.items.some((e) => e.id === event.id)) return old;
      return { ...old, pages: [{ ...first, items: newestFirst([event, ...first.items]) }, ...old.pages.slice(1)] };
    });
  }
  client.setQueryData<Overview>(["overview"], (old) => old && { ...old, recent: newestFirst([event, ...old.recent.filter((e) => e.id !== event.id)]).slice(0, 20) });
  const id = event.pipeline?.id;
  if (id) for (const key of ["verifications", "dead-letters"]) void client.invalidateQueries({ queryKey: [key, id] });
}

function parse<T>(message: MessageEvent<string>): T | null {
  try {
    return JSON.parse(message.data) as T;
  } catch {
    return null;
  }
}

/** LiveProvider mantém um canal aberto com o servidor enquanto a aba está à vista. */
export function LiveProvider({ children }: { children: ReactNode }) {
  const client = useQueryClient();
  const [live, setLive] = useState<Live>({ connected: false, down: false });

  useEffect(() => {
    let stream: EventSource | null = null;
    let opened = false;
    let hideTimer = 0;
    let downTimer = 0;
    let retryTimer = 0;
    let silentTimer = 0;

    /** Quem dorme com a tampa fechada ou troca de rede pode ficar com um canal aberto que não traz mais nada. */
    const beat = () => {
      clearTimeout(silentTimer);
      silentTimer = window.setTimeout(() => {
        lost();
        stream?.close();
        open();
      }, silentMs);
    };
    const lost = () => {
      setLive((old) => ({ ...old, connected: false }));
      downTimer ||= window.setTimeout(() => setLive({ connected: false, down: true }), downMs);
    };
    const open = () => {
      stream = new EventSource("/api/v1/stream");
      beat();
      const hear = <T,>(name: string, use: (data: T) => void) =>
        stream?.addEventListener(name, (m) => {
          beat();
          const data = parse<T>(m as MessageEvent<string>);
          if (data !== null) use(data);
        });
      stream.onopen = () => {
        clearTimeout(downTimer);
        downTimer = 0;
        setLive({ connected: true, down: false });
        // Depois de uma queda, tudo o que está na tela pode ter mudado. O catálogo não muda.
        if (opened) void client.invalidateQueries({ predicate: (q) => q.queryKey[0] !== "catalog" && q.queryKey[0] !== "objects" });
        opened = true;
      };
      stream.onerror = () => {
        lost();
        // O navegador tenta de novo sozinho, menos quando o servidor respondeu com um erro.
        if (stream?.readyState === EventSource.CLOSED) {
          clearTimeout(retryTimer);
          retryTimer = window.setTimeout(open, retryMs);
        }
      };
      stream.addEventListener("ping", beat);
      hear<LiveStatus[]>("status", (list) => applyStatus(client, list));
      hear<ActivityEvent>("event", (event) => applyEvent(client, event));
      hear<string[]>("gone", (ids) => applyGone(client, ids));
      hear("connector", () => {
        void client.invalidateQueries({ queryKey: ["connectors"] });
        void client.invalidateQueries({ queryKey: ["overview"] });
      });
    };
    const close = () => {
      stream?.close();
      stream = null;
      clearTimeout(silentTimer);
      clearTimeout(retryTimer);
      clearTimeout(downTimer);
      downTimer = 0;
    };
    const visibility = () => {
      clearTimeout(hideTimer);
      if (document.hidden) {
        hideTimer = window.setTimeout(() => {
          close();
          setLive({ connected: false, down: false });
        }, hiddenMs);
      } else if (!stream) open();
    };

    if (!document.hidden) open();
    document.addEventListener("visibilitychange", visibility);
    return () => {
      document.removeEventListener("visibilitychange", visibility);
      clearTimeout(hideTimer);
      close();
    };
  }, [client]);

  return <LiveContext value={live}>{children}</LiveContext>;
}
