const integer = new Intl.NumberFormat("pt-BR", { maximumFractionDigits: 0 });
const oneDecimal = new Intl.NumberFormat("pt-BR", { maximumFractionDigits: 1 });
const short = new Intl.NumberFormat("pt-BR", { notation: "compact", maximumFractionDigits: 1 });

export const formatNumber = (n: number) => integer.format(n);

/** compact encurta a partir de dez mil: 12,3 mil. Antes disso o número inteiro ainda cabe. */
export const compact = (n: number) => (Math.abs(n) < 10_000 ? integer.format(n) : short.format(n).replace(/\u00a0/g, " "));

export function bytes(n: number): string {
  if (!Number.isFinite(n) || n <= 0) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB", "PB"];
  const i = Math.min(units.length - 1, Math.floor(Math.log2(n) / 10));
  return `${oneDecimal.format(n / 1024 ** i)} ${units[i]}`;
}

/** rate mostra uma vazão. Abaixo de dez, uma casa decimal faz diferença. */
export const rate = (n: number) => `${amount(n)}/s`;
/** amount é a parte do número de uma vazão. Um valor pequeno que não é zero nunca aparece como zero. */
export const amount = (n: number) => (n > 0 && n < 0.05 ? "menos de 0,1" : n > 0 && n < 10 ? oneDecimal.format(n) : compact(n));
export const byteRate = (n: number) => `${bytes(n)}/s`;
export const percent = (part: number, whole: number) => `${Math.min(100, Math.floor((part / Math.max(1, whole)) * 100))}%`;

export function duration(seconds: number): string {
  if (!Number.isFinite(seconds)) return "tempo desconhecido";
  if (seconds > 0 && seconds < 1) return "menos de 1 s";
  const s = Math.max(0, Math.round(seconds));
  if (s < 60) return `${s} s`;
  if (s < 3600) return `${Math.floor(s / 60)} min`;
  if (s < 86_400) {
    const m = Math.floor((s % 3600) / 60);
    return `${Math.floor(s / 3600)} h${m ? ` ${m} min` : ""}`;
  }
  return plural(Math.floor(s / 86_400), "dia", "dias");
}

const unknownDate = "data desconhecida";
/** O `Intl` quebra a página com uma data que não existe. Uma data ruim não pode esconder o resto. */
const written = (format: Intl.DateTimeFormat, at: string | number) => {
  const date = new Date(at);
  return Number.isNaN(date.getTime()) ? unknownDate : format.format(date);
};

export function ago(at: string, now = Date.now()): string {
  const s = (now - Date.parse(at)) / 1000;
  if (Number.isNaN(s)) return unknownDate;
  return s < 5 ? "agora" : `há ${duration(s)}`;
}

export function until(at: string, now = Date.now()): string {
  const s = (Date.parse(at) - now) / 1000;
  if (Number.isNaN(s)) return unknownDate;
  return s <= 0 ? "agora" : `em ${duration(s)}`;
}

const fullDate = new Intl.DateTimeFormat("pt-BR", { dateStyle: "short", timeStyle: "medium" });
const weekdayDate = new Intl.DateTimeFormat("pt-BR", { weekday: "short", day: "2-digit", month: "2-digit", hour: "2-digit", minute: "2-digit" });
const onlyDate = new Intl.DateTimeFormat("pt-BR", { day: "2-digit", month: "2-digit" });
const onlyDay = new Intl.DateTimeFormat("pt-BR", { dateStyle: "long" });
const clock = new Intl.DateTimeFormat("pt-BR", { hour: "2-digit", minute: "2-digit" });
const exactClock = new Intl.DateTimeFormat("pt-BR", { timeStyle: "medium" });

export const dateTime = (at: string | number) => written(fullDate, at);
export const dayAndTime = (at: string | number) => written(weekdayDate, at).replace(".", "");
/** dayAndTimeIn escreve a hora no fuso de quem agendou, que pode não ser o do navegador. */
export function dayAndTimeIn(at: string, timezone: string): string {
  try {
    return written(new Intl.DateTimeFormat("pt-BR", { ...weekdayDate.resolvedOptions(), timeZone: timezone } as Intl.DateTimeFormatOptions), at).replace(".", "");
  } catch {
    return dayAndTime(at);
  }
}
export const day = (at: string | number) => written(onlyDay, at);

/** axisTime escolhe o detalhe da hora pelo tamanho do período. */
export function axisTime(at: number, spanMs: number): string {
  if (spanMs > 2 * 86_400_000) return onlyDate.format(at);
  return (spanMs < 5 * 60_000 ? exactClock : clock).format(at);
}

/** plural escolhe a forma: plural(2, "tabela", "tabelas") dá "2 tabelas". */
export const plural = (n: number, one: string, many: string) => `${formatNumber(n)} ${n === 1 ? one : many}`;

const listWords = new Intl.ListFormat("pt-BR", { type: "conjunction" });
export const words = (items: string[]) => listWords.format(items);

/** capital põe maiúscula na primeira letra. O catálogo manda "tabela", para caber no meio de uma frase. */
export const capital = (text: string) => text.charAt(0).toUpperCase() + text.slice(1);

/** plain tira acento e maiúscula, para a busca achar "producao" em "Produção". */
export const plain = (text: string) => text.normalize("NFD").replace(/\p{M}/gu, "").toLowerCase().trim();

const byteUnits: Record<string, number> = { b: 0, kb: 1, mb: 2, gb: 3, tb: 4 };

/** parseBytes lê "10 MB", "1,5 GB" ou "1.500 MB", em que o ponto separa os milhares. Vazio vale zero, que é sem limite. `null` é um texto que não dá para ler. */
export function parseBytes(text: string): number | null {
  const t = text.trim();
  if (t === "") return 0;
  const m = /^(\d{1,3}(?:\.\d{3})+(?:,\d+)?|\d+(?:[.,]\d+)?)\s*(b|kb|mb|gb|tb)?(?:\/s)?$/i.exec(t);
  if (!m) return null;
  const digits = /^\d{1,3}(\.\d{3})+/.test(m[1]!) ? m[1]!.replaceAll(".", "") : m[1]!;
  return Math.round(Number(digits.replace(",", ".")) * 1024 ** (byteUnits[(m[2] ?? "b").toLowerCase()] ?? 0));
}
