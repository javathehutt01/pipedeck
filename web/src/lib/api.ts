import { keepPreviousData, QueryClient, useInfiniteQuery, useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import type {
  AuditEntry, Catalog, Connector, DeadLetterPage, ErrorBody, Event, Level, Load, LogLine, Me, Objects, Overview, Page, Pipeline,
  RecordPair, Role, Sample, SchedulePreview, Settings, SetupState, Token, User, Verification, Worker,
} from "./api-types";
import { readJson } from "./json";
import { useLive } from "./live";

/** ApiError é uma resposta de erro. `fields` traz o problema de cada campo de um formulário. */
export class ApiError extends Error {
  readonly status: number;
  readonly fix?: string;
  readonly fields: Record<string, string>;
  readonly requestId?: string;
  constructor(status: number, body: ErrorBody) {
    super(body.message);
    this.status = status;
    this.fix = body.fix;
    this.fields = body.fields ?? {};
    this.requestId = body.request_id;
  }
}

export const signedOut = "pipedeck:signed-out";
/** O servidor recusou pelo perfil. Ele pode ter mudado com a tela aberta. */
export const refused = "pipedeck:refused";

/** O servidor desiste em 60 s. Depois disto, a resposta não vem mais. */
const patienceMs = 75_000;

interface Options {
  signal?: AbortSignal;
  /** A resposta tem registros: nenhum número pode mudar de escrita. */
  exact?: boolean;
}

export async function request<T>(method: string, path: string, body?: unknown, options: Options = {}): Promise<T> {
  let response: Response;
  let text: string;
  const patience = AbortSignal.timeout(patienceMs);
  try {
    response = await fetch(`/api/v1${path}`, {
      method,
      signal: options.signal ? AbortSignal.any([options.signal, patience]) : patience,
      // O servidor recusa uma mudança sem este cabeçalho. Outro site não consegue mandar.
      headers: { "X-Pipedeck": "1", ...(body === undefined ? {} : { "Content-Type": "application/json" }) },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    // A rede também pode cair no meio da resposta.
    text = await response.text();
  } catch (error) {
    if (options.signal?.aborted) throw error;
    const doubt = method === "GET" ? "" : " A mudança pode ter acontecido. Veja como ficou antes de repetir.";
    throw new ApiError(0, { message: "O Pipedeck não respondeu.", fix: `Confira a sua rede e se o servidor está em execução.${doubt}` });
  }
  let data: unknown = null;
  try {
    if (text !== "") data = readJson(text, options.exact);
  } catch {
    throw new ApiError(response.status, { message: "O servidor respondeu algo que a tela não entende.", fix: "Recarregue a página. Se continuar, avise quem cuida do servidor." });
  }
  if (!response.ok) {
    const entering = ["/login", "/setup", "/signup"].includes(path) || (path === "/me" && method === "GET");
    if (response.status === 401 && !entering) window.dispatchEvent(new Event(signedOut));
    if (response.status === 403 && !entering) window.dispatchEvent(new Event(refused));
    throw new ApiError(response.status, isErrorBody(data) ? data : { message: `O servidor respondeu com o erro ${response.status}.` });
  }
  return data as T;
}

const isErrorBody = (data: unknown): data is ErrorBody => typeof data === "object" && data !== null && "message" in data;

export const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      staleTime: 10_000,
      refetchOnWindowFocus: false,
      retry: (count, error) => count < 2 && !(error instanceof ApiError && error.status >= 400 && error.status < 500),
      retryDelay: (count) => 500 * 2 ** count,
    },
  },
});

/** forget apaga tudo o que veio do servidor. Quem está na tela volta para a entrada. */
export function forget(client: QueryClient) {
  client.removeQueries({ predicate: (q) => q.queryKey[0] !== "me" && q.queryKey[0] !== "setup" });
  void client.resetQueries({ queryKey: ["me"] });
}

/**
 * useRefresh dá o intervalo de uma lista. Com o canal aberto, quem avisa é o servidor. Sem ele, a tela pergunta.
 * O TanStack Query já para de perguntar em uma aba escondida.
 */
const useRefresh = (closed = 5_000, open: number | false = false) => (useLive().connected ? open : closed);

export const useSetup = () => useQuery({ queryKey: ["setup"], queryFn: () => request<SetupState>("GET", "/setup"), staleTime: 60_000 });
export const useMe = () => useQuery({ queryKey: ["me"], queryFn: () => request<Me>("GET", "/me"), staleTime: 5 * 60_000 });
/** O catálogo só muda com uma versão nova do servidor. */
export const useCatalog = () => useQuery({ queryKey: ["catalog"], queryFn: () => request<Catalog>("GET", "/catalog"), staleTime: Number.POSITIVE_INFINITY });

/** useAccess diz o que a pessoa pode fazer. O servidor confere de novo em cada pedido. */
export function useAccess() {
  const me = useMe().data;
  return { me, canEdit: me?.role === "editor" || me?.role === "admin", isAdmin: me?.role === "admin" };
}

export function useOverview() {
  return useQuery({ queryKey: ["overview"], queryFn: () => request<Overview>("GET", "/overview"), refetchInterval: useRefresh(5_000, 30_000) });
}

export function useConnectors() {
  return useQuery({ queryKey: ["connectors"], queryFn: () => request<Connector[]>("GET", "/connectors"), refetchInterval: useRefresh(15_000) });
}

/** useConnectorsOf filtra a lista guardada, para as duas abas e o assistente não perguntarem de novo. */
export function useConnectorsOf(role: Role) {
  const all = useConnectors();
  return { ...all, data: all.data?.filter((c) => c.role === role) };
}

export function useConnector(id: string) {
  return useQuery({ queryKey: ["connectors", id], queryFn: () => request<Connector>("GET", `/connectors/${id}`), refetchInterval: useRefresh(15_000) });
}

export function useObjects(id: string, enabled = true) {
  return useQuery({ queryKey: ["objects", id], enabled: enabled && id !== "", queryFn: ({ signal }) => request<Objects>("GET", `/connectors/${id}/objects`, undefined, { signal }), staleTime: 5 * 60_000, retry: false });
}

export function usePipelines() {
  return useQuery({ queryKey: ["pipelines"], queryFn: () => request<Pipeline[]>("GET", "/pipelines"), refetchInterval: useRefresh(5_000, 60_000) });
}

export function usePipeline(id: string) {
  return useQuery({ queryKey: ["pipelines", id], queryFn: () => request<Pipeline>("GET", `/pipelines/${id}`), refetchInterval: useRefresh(5_000, 10_000) });
}

export type Range = "15m" | "1h" | "6h" | "24h" | "7d" | "30d";

export function useSamples(range: Range, pipeline?: string) {
  const path = pipeline ? `/pipelines/${pipeline}/samples` : "/samples";
  return useQuery({
    queryKey: ["samples", pipeline ?? "all", range],
    queryFn: ({ signal }) => request<Sample[]>("GET", `${path}?range=${range}`, undefined, { signal }),
    placeholderData: keepPreviousData,
    refetchInterval: range === "15m" || range === "1h" ? 15_000 : 60_000,
  });
}

export function useLoads(id: string) {
  return useQuery({ queryKey: ["loads", id], queryFn: () => request<Load[]>("GET", `/pipelines/${id}/loads`), refetchInterval: useRefresh(10_000, 15_000) });
}

export function useRecords(id: string) {
  return useQuery({ queryKey: ["records", id], queryFn: () => request<RecordPair[]>("GET", `/pipelines/${id}/records`, undefined, { exact: true }), refetchInterval: 10_000 });
}

function usePages<T extends { next: string | null }>(key: unknown[], path: string, query: Record<string, string>, options: { exact?: boolean; every?: number | false } = {}) {
  return useInfiniteQuery({
    queryKey: key,
    initialPageParam: "",
    queryFn: ({ pageParam, signal }) => {
      const q = new URLSearchParams(Object.entries({ ...query, cursor: pageParam }).filter(([, v]) => v !== ""));
      return request<T>("GET", `${path}${q.size ? `?${q}` : ""}`, undefined, { signal, exact: options.exact });
    },
    getNextPageParam: (last) => last.next,
    placeholderData: keepPreviousData,
    refetchInterval: options.every ?? false,
  });
}

export function useDeadLetters(id: string, state: string) {
  return usePages<DeadLetterPage>(["dead-letters", id, state], `/pipelines/${id}/dead-letters`, { state }, { exact: true, every: useRefresh(10_000) });
}

export interface EventFilter {
  pipeline?: string;
  connector?: string;
  level?: Level | "";
}

export function useEvents({ pipeline = "", connector = "", level = "" }: EventFilter) {
  return usePages<Page<Event>>(["events", { pipeline, connector, level }], "/events", { pipeline, connector, level }, { every: useRefresh(10_000) });
}

export const useLogs = (id: string) => usePages<Page<LogLine>>(["logs", id], `/pipelines/${id}/logs`, {}, { every: 10_000 });
export const useAudit = (actor: string, action: string) => usePages<Page<AuditEntry>>(["audit", actor, action], "/audit", { actor, action });

export function useVerifications(id: string) {
  return useQuery({
    queryKey: ["verifications", id],
    queryFn: () => request<Verification[]>("GET", `/pipelines/${id}/verifications`),
    refetchInterval: (q) => (q.state.data?.some((v) => v.state === "running") ? 3_000 : false),
  });
}

export function useSchedule(cron: string, timezone: string) {
  return useQuery({
    queryKey: ["schedule", cron, timezone],
    enabled: cron !== "",
    queryFn: ({ signal }) => request<SchedulePreview>("GET", `/schedule?${new URLSearchParams({ cron, timezone })}`, undefined, { signal }),
    staleTime: 60_000,
    retry: false,
  });
}

export const useUsers = (enabled = true) => useQuery({ queryKey: ["users"], enabled, queryFn: () => request<User[]>("GET", "/users"), refetchInterval: 60_000 });
export const useTokens = () => useQuery({ queryKey: ["tokens"], queryFn: () => request<Token[]>("GET", "/tokens") });
export const useWorkers = () => useQuery({ queryKey: ["workers"], queryFn: () => request<Worker[]>("GET", "/workers"), refetchInterval: 10_000 });
export const useSettings = () => useQuery({ queryKey: ["settings"], queryFn: () => request<Settings>("GET", "/settings") });

/** useChange faz um pedido que muda algo e renova as listas citadas. */
export function useChange<In, Out = unknown>(change: (input: In) => Promise<Out>, ...stale: string[]) {
  const client = useQueryClient();
  return useMutation({
    mutationFn: change,
    onSettled: () => void Promise.all(stale.map((key) => client.invalidateQueries({ queryKey: [key] }))),
  });
}

export const fieldErrors = (error: unknown): Record<string, string> => (error instanceof ApiError ? error.fields : {});
