type RawJson = { rawJSON?: (text: string) => unknown };
type Source = { source?: string };

/**
 * Exact guarda um número que o JavaScript arredondaria, como um identificador acima de 2^53 ou "10.50".
 * Ele aparece na tela e volta para o servidor do jeito que veio.
 */
export class Exact {
  readonly text: string;
  constructor(text: string) {
    this.text = text;
  }
  toString() {
    return this.text;
  }
  toJSON(): unknown {
    const raw = (JSON as RawJson).rawJSON;
    return raw ? raw(this.text) : this.text;
  }
}

/**
 * readJson lê uma resposta. Um inteiro grande demais vira `Exact` sempre. Com `exact`, todo número que mudaria de
 * escrita também vira: serve para as respostas que trazem registros.
 */
export function readJson(text: string, exact = false): unknown {
  const revive = (_: string, value: unknown, context?: Source) => {
    if (typeof value !== "number" || !context?.source) return value;
    const loses = exact ? context.source !== String(value) : Number.isInteger(value) && !Number.isSafeInteger(value);
    return loses ? new Exact(context.source) : value;
  };
  return JSON.parse(text, revive as (key: string, value: unknown) => unknown);
}

export const isNumber = (value: unknown): value is number | Exact => typeof value === "number" || value instanceof Exact;

/** show escreve um valor de registro. Espaço nas pontas aparece, porque "Ana" e " Ana" são diferentes. */
export function show(value: unknown): string {
  if (value === null || value === undefined) return "vazio";
  if (value === "") return "texto vazio";
  if (typeof value === "string") return value.replace(/^ +| +$/g, (spaces) => "␣".repeat(spaces.length));
  if (typeof value === "boolean") return value ? "sim" : "não";
  if (isNumber(value)) return String(value);
  return JSON.stringify(value);
}

export const same = (a: unknown, b: unknown) => a === b || JSON.stringify(a ?? null) === JSON.stringify(b ?? null);

/** editText é o valor dentro de um campo de edição. */
export function editText(value: unknown): string {
  if (value === null || value === undefined) return "";
  return typeof value === "object" && !(value instanceof Exact) ? JSON.stringify(value, null, 2) : String(value);
}

/** parseEdited devolve ao texto digitado o tipo que o valor tinha. O que não couber no tipo segue como texto, e o destino confere. */
export function parseEdited(text: string, original: unknown): unknown {
  if (isNumber(original)) return /^-?(0|[1-9]\d*)(\.\d+)?$/.test(text.trim()) ? new Exact(text.trim()) : text;
  if (typeof original === "boolean") return /^(true|sim)$/i.test(text.trim()) ? true : /^(false|não)$/i.test(text.trim()) ? false : text;
  if (typeof original === "object" && original !== null) {
    try {
      return readJson(text, true);
    } catch {
      return text;
    }
  }
  return text;
}
