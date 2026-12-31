import type { IconName } from "../art/Icon";
import type { CheckState, ConnectorState, Lag, LoadState, Outcome, PartState, Phase, Pipeline, VerificationState } from "./api-types";
import { amount, duration, plural } from "./format";

/** Tone é a cor de um estado. Ela nunca vai sozinha: o ícone e a palavra vão junto. */
export type Tone = "ok" | "warn" | "bad" | "busy" | "quiet";
export interface State {
  label: string;
  tone: Tone;
  icon: IconName;
}

export const phases: Record<Phase, State> = {
  stopped: { label: "Parado", tone: "quiet", icon: "pause" },
  queued: { label: "Na fila", tone: "busy", icon: "clock" },
  starting: { label: "Iniciando", tone: "busy", icon: "clock" },
  copying: { label: "Copiando", tone: "busy", icon: "copying" },
  running: { label: "Em execução", tone: "ok", icon: "play" },
  idle: { label: "Em espera", tone: "quiet", icon: "clock" },
  retrying: { label: "Tentando de novo", tone: "warn", icon: "redo" },
  failed: { label: "Com erro", tone: "bad", icon: "warning" },
  stopping: { label: "Parando", tone: "quiet", icon: "pause" },
};

export const partStates: Record<PartState, State> = {
  stopped: { label: "Parada", tone: "quiet", icon: "pause" },
  starting: { label: "Iniciando", tone: "busy", icon: "clock" },
  running: { label: "Funcionando", tone: "ok", icon: "check" },
  // Um pipeline em execução passa boa parte do tempo sem nada novo. "Em espera" ali parecia um problema.
  idle: { label: "Em dia", tone: "quiet", icon: "check" },
  failed: { label: "Com erro", tone: "bad", icon: "warning" },
};

export const connectorStates: Record<ConnectorState, State> = {
  untested: { label: "Não testado", tone: "quiet", icon: "help" },
  ok: { label: "Conectado", tone: "ok", icon: "check" },
  warning: { label: "Com aviso", tone: "warn", icon: "warning" },
  failed: { label: "Sem conexão", tone: "bad", icon: "close" },
};

export const checkStates: Record<CheckState, State> = {
  ok: { label: "Certo", tone: "ok", icon: "check" },
  warning: { label: "Aviso", tone: "warn", icon: "warning" },
  failed: { label: "Falhou", tone: "bad", icon: "close" },
  skipped: { label: "Não conferido", tone: "quiet", icon: "minus" },
};

export const loadStates: Record<LoadState, State> = {
  running: { label: "Em andamento", tone: "busy", icon: "copying" },
  done: { label: "Terminou", tone: "ok", icon: "check" },
  failed: { label: "Falhou", tone: "bad", icon: "warning" },
  cancelled: { label: "Cancelada", tone: "quiet", icon: "close" },
};

export const verificationStates: Record<VerificationState, State> = {
  running: { label: "Comparando", tone: "busy", icon: "clock" },
  match: { label: "Tudo igual", tone: "ok", icon: "check" },
  mismatch: { label: "Há diferença", tone: "warn", icon: "warning" },
  failed: { label: "Não terminou", tone: "bad", icon: "warning" },
};

export const outcomes: Record<Outcome, State> = {
  delivered: { label: "Entregue", tone: "ok", icon: "check" },
  filtered: { label: "Filtrado", tone: "quiet", icon: "filter" },
  duplicated: { label: "Duplicado", tone: "quiet", icon: "copy" },
  rejected: { label: "Recusado", tone: "bad", icon: "warning" },
};

export type Group = "running" | "idle" | "failed" | "stopped";

/** groupOf junta os estados do jeito que a pessoa procura. Quem está tentando de novo aparece com os erros. */
export function groupOf(phase: Phase): Group {
  if (phase === "failed" || phase === "retrying") return "failed";
  if (phase === "stopped" || phase === "stopping") return "stopped";
  return phase === "idle" ? "idle" : "running";
}

export const isMoving = (phase: Phase) => phase === "running" || phase === "copying";

/** lagText diz há quanto tempo a mudança mais antiga espera. `null` é "a entrada não informa". */
export function lagText(lag: Lag): string | null {
  if (lag.seconds !== null) return lag.seconds < 1 ? "menos de 1 s" : duration(lag.seconds);
  if (lag.rows !== null) return lag.rows === 0 ? "nenhum" : plural(lag.rows, "registro", "registros");
  return null;
}

/** stateOf é a etiqueta de um pipeline. Um pipeline que alguém mandou apagar diz isso, em vez de "Parando". */
export const stateOf = (p: Pick<Pipeline, "deleting" | "status">): State => (p.deleting ? { label: "Apagando", tone: "quiet", icon: "trash" } : phases[p.status.phase]);

/** phaseSentence é a frase do topo do pipeline quando o servidor não mandou uma. */
export function phaseSentence(p: Pipeline): string {
  if (p.status.message) return p.status.message;
  const n = p.status.rates.delivered;
  switch (p.status.phase) {
    case "running": return n > 0 ? `Entregando ${amount(n)} ${n < 2 ? "registro" : "registros"} por segundo.` : "Em dia, à espera da próxima mudança.";
    case "copying": return "Copiando o que já existe na entrada.";
    case "idle": return p.status.next_run ? "À espera da próxima carga." : "À espera de alguém pedir uma carga.";
    case "stopped": return "Parado. Nenhum dado passa por aqui.";
    case "queued": return "À espera de um worker livre.";
    case "starting": return "Abrindo a entrada e a saída.";
    case "stopping": return "Entregando o que está no caminho antes de parar.";
    case "retrying": return "Algo falhou. O Pipedeck vai tentar de novo.";
    case "failed": return "O pipeline parou com um erro.";
    default: return "Esta tela não conhece a situação do pipeline. Recarregue a página.";
  }
}
