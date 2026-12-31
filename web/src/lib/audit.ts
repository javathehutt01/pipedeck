import type { Catalog, Change, Connector } from "./api-types";
import { roleNames } from "./roles";

const fields: Record<string, string> = {
  name: "Nome", description: "Descrição", login: "Usuário", role: "Perfil", state: "Acesso", note: "Motivo do pedido", password: "Senha", expires_at: "Vale até",
  source_id: "Entrada", destination_id: "Saída", verify_every_hours: "Verificar a cada (horas)",
  "sync.mode": "Modo", "sync.schedule": "Agenda", "sync.timezone": "Fuso", "sync.wait_first": "Esperar o horário na primeira carga", "sync.mirror_deletes": "Refletir exclusões",
  "limits.read_bytes_per_second": "Limite de leitura (bytes/s)", "limits.write_bytes_per_second": "Limite de gravação (bytes/s)", "limits.max_dead_letters": "Parar com esta fila de erros",
  signup_open: "Qualquer pessoa pode pedir uma conta", session_hours: "Horas até pedir a senha de novo", retention_days: "Dias de histórico", audit_days: "Dias de auditoria", editors_see_records: "Editores veem o conteúdo dos registros",
};
const parts: Record<string, string> = { source: "na entrada", target: "no destino", keys: "chave", kind: "tipo", streams: "tabelas", on_error: "com um erro", enabled: "ligada" };
const words: Record<string, string> = { true: "sim", false: "não", continuous: "Contínuo", batch: "Batch", active: "Ativo", pending: "À espera", blocked: "Bloqueado", reject: "Manda para a fila de erros", ...roleNames };
/** Listas que o servidor manda item por item, como `steps.2.config.method`. O nome do item é o que a tela usa. */
const lists: Record<string, string> = { steps: "Etapa", streams: "Tabela" };

/** fieldLabel diz o nome do campo como a tela o mostra. Um campo que ninguém traduziu aparece como veio. */
export function fieldLabel(field: string, catalog?: Catalog): string {
  const [list = "", n, ...rest] = field.split(".");
  if (lists[list] && n && /^\d+$/.test(n)) {
    const name = rest.at(-1) ?? "";
    const param = rest[0] === "config" ? catalog?.steps.flatMap((s) => s.params).find((p) => p.name === rest[1])?.label.toLowerCase() : parts[name];
    return `${lists[list]} ${n}, ${param ?? rest.join(".")}`;
  }
  if (fields[field]) return fields[field];
  const last = field.split(".").at(-1)!;
  return catalog?.drivers.flatMap((d) => [...d.fields, ...d.source_options, ...d.destination_options]).find((f) => f.name === last)?.label ?? field;
}

export function fieldValue(field: string, value: string, catalog?: Catalog, connectors: Connector[] = []): string {
  if (field === "source_id" || field === "destination_id") return connectors.find((c) => c.id === value)?.name ?? value;
  if (/^steps\.\d+\.kind$/.test(field)) return catalog?.steps.find((s) => s.kind === value)?.label ?? value;
  if (value.startsWith("[")) {
    try {
      const list: unknown = JSON.parse(value);
      if (Array.isArray(list) && list.every((v) => typeof v === "string")) return list.join(", ");
    } catch { /* O servidor corta um texto longo. Ele aparece como veio. */ }
  }
  // Só um campo com nome conhecido passa pelo dicionário: um banco pode se chamar "batch".
  return fields[field] || field.endsWith(".enabled") || field.endsWith(".on_error") ? (words[value] ?? value) : value;
}

/** relevant tira o que não diz nada: na criação, um campo vazio ou no valor de fábrica; e o nome interno de cada etapa. */
export function relevant(changes: Change[]): Change[] {
  const created = changes.every((c) => c.before === "");
  return changes.filter((c) => !/^steps\.\d+\.id$/.test(c.field) && !(created && ["", "[]", "{}", "0", "false"].includes(c.after)));
}
