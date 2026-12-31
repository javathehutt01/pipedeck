import type { AccessRole } from "./api-types";

export const roleNames: Record<AccessRole, string> = { admin: "Admin", editor: "Editor", viewer: "Leitor" };

export const roleTexts: Record<AccessRole, string> = {
  viewer: "Vê tudo o que acontece e não muda nada.",
  editor: "Cria e muda conectores e pipelines.",
  admin: "Faz tudo e cuida de pessoas, tokens e configurações.",
};

export const roleOrder: AccessRole[] = ["viewer", "editor", "admin"];

/** O que cada perfil pode. As regras são as de docs/api.md, e o servidor confere cada pedido. */
export const abilities: { text: string; roles: AccessRole[] }[] = [
  { text: "Ver pipelines, conectores, mapa e gráficos", roles: ["viewer", "editor", "admin"] },
  { text: "Ver o motivo de cada registro recusado", roles: ["viewer", "editor", "admin"] },
  { text: "Ver o conteúdo dos registros", roles: ["editor", "admin"] },
  { text: "Criar, testar e apagar conectores", roles: ["editor", "admin"] },
  { text: "Criar, iniciar, parar e apagar pipelines", roles: ["editor", "admin"] },
  { text: "Consertar, reenviar e descartar registros", roles: ["editor", "admin"] },
  { text: "Aprovar pessoas e escolher perfis", roles: ["admin"] },
  { text: "Criar tokens de API", roles: ["admin"] },
  { text: "Ver a auditoria e os workers", roles: ["admin"] },
  { text: "Mudar as configurações", roles: ["admin"] },
];
