import type { Page } from "@playwright/test";

// Toda página da tela, com um nome curto. Os testes e as capturas usam a mesma lista.
export const pages: Record<string, string> = {
  "visao-geral": "/",
  "conectores-entrada": "/connectors",
  "conectores-saida": "/connectors?tab=destination",
  catalogo: "/connectors?tab=catalog",
  "conector-novo": "/connectors/new?kind=postgres&role=source",
  conector: "/connectors/con-loja",
  "conector-editar": "/connectors/con-loja/edit",
  pipelines: "/pipelines",
  "pipeline-novo": "/pipelines/new",
  "pipeline-editar": "/pipelines/pip-pedidos/edit",
  "pipeline-visao": "/pipelines/pip-pedidos",
  "pipeline-registros": "/pipelines/pip-pedidos/records",
  "pipeline-erros": "/pipelines/pip-pedidos/errors",
  "pipeline-conferencia": "/pipelines/pip-estoque/verification",
  "pipeline-atividade": "/pipelines/pip-pedidos/activity",
  "pipeline-configuracao": "/pipelines/pip-pedidos/config",
  mapa: "/map",
  monitoramento: "/monitoring",
  pessoas: "/users",
  tokens: "/tokens",
  auditoria: "/audit",
  trabalhadores: "/workers",
  configuracoes: "/settings",
  conta: "/account",
  "nao-existe": "/nada-aqui",
};

/** As mesmas páginas em outra situação. */
export const situations: Record<string, string> = {
  entrar: "/?cenario=entrar",
  "primeira-conta": "/?cenario=primeira-conta",
  "vazio-visao-geral": "/?cenario=vazio",
  "vazio-pipelines": "/pipelines?cenario=vazio",
  "vazio-conectores": "/connectors?cenario=vazio",
  "falha-visao-geral": "/?cenario=falha",
  "calmo-visao-geral": "/?cenario=calmo",
  "limpeza-parada": "/pipelines/pip-estoque?cenario=limpeza",
  "apagando": "/pipelines/pip-pagamentos?cenario=apagando",
  "leitor-pipeline": "/pipelines/pip-pedidos?cenario=leitor",
  "leitor-pessoas": "/users?cenario=leitor",
};

/** Cenas que só aparecem depois de um gesto. */
const go = (page: Page, name: string | RegExp) => page.getByRole("button", { name, exact: typeof name === "string" }).first().click();
const source = async (page: Page) => {
  await page.getByRole("radio", { name: /Loja, produção/ }).check();
  await page.getByRole("checkbox", { name: "public.pedidos", exact: true }).check();
};
const transform = async (page: Page) => {
  await source(page);
  await page.getByRole("checkbox", { name: "public.log_de_acesso" }).check();
  await go(page, "Continuar para a transformação");
};
const destination = async (page: Page) => {
  await go(page, "Continuar para a saída");
  await page.getByRole("radio", { name: /Data warehouse/ }).check();
};
const recipe = async (page: Page) => {
  await transform(page);
  await page.locator(".templates .pick:enabled").first().click();
  await page.locator(".step-open").first().click();
};
export const acts: Record<string, [string, (page: Page) => Promise<unknown>]> = {
  "assistente-entrada": ["/pipelines/new", async (page) => {
    await source(page);
    await page.getByRole("checkbox", { name: "public.log_de_acesso" }).check();
    await page.getByRole("radio", { name: /Batch/ }).check();
  }],
  "assistente-transformacao": ["/pipelines/new", transform],
  "assistente-etapas": ["/pipelines/new", recipe],
  "assistente-menu-de-etapas": ["/pipelines/new", async (page) => { await transform(page); await go(page, "Adicionar etapa"); }],
  "assistente-saida": ["/pipelines/new", async (page) => { await transform(page); await destination(page); }],
  "assistente-revisao": ["/pipelines/new", async (page) => { await recipe(page); await destination(page); await go(page, "Continuar para a revisão"); }],
  "consertar": ["/pipelines/pip-pedidos/errors", (page) => go(page, "Consertar")],
  "ver-registro": ["/pipelines/pip-pedidos/errors", (page) => go(page, "Ver registro")],
  "apagar-pipeline": ["/pipelines/pip-pedidos", (page) => go(page, "Apagar")],
  "copiar-de-novo": ["/pipelines/pip-pedidos", (page) => go(page, "Copiar tudo de novo")],
  "criar-token": ["/tokens", (page) => go(page, "Criar token")],
  "bloquear-conta": ["/users", (page) => page.getByRole("row", { name: /Bruno Costa/ }).getByRole("button", { name: "Bloquear" }).click()],
  "criar-conta": ["/users", (page) => go(page, "Criar conta")],
  "registro-mudado": ["/pipelines/pip-pedidos/records", (page) => page.locator(".picks button").nth(1).click()],
  "log-do-motor": ["/pipelines/pip-pedidos/activity", (page) => go(page, "Log do motor")],
  "trocar-de-lugar": ["/connectors/con-loja/edit", async (page) => {
    await page.getByLabel("Endereço").fill("db2.loja.interno");
    await page.getByLabel("Senha", { exact: true }).fill("segredo");
    await go(page, "Salvar conector");
    await page.getByRole("radio", { name: /Outros dados/ }).check();
  }],
  "testar-com-erro": ["/connectors/new?kind=postgres&role=source", async (page) => {
    await page.getByLabel("Endereço").fill("db.errado.interno");
    await page.getByLabel("Banco").fill("loja");
    await page.getByLabel("Usuário").fill("pipedeck");
    await page.getByLabel("Senha", { exact: true }).fill("segredo");
    await go(page, "Testar conexão");
  }],
  "busca": ["/", async (page) => { await page.keyboard.press("ControlOrMeta+k"); await page.getByRole("combobox").fill("loja"); }],
  "menu": ["/", (page) => page.getByRole("button", { name: "Abrir o menu" }).click({ timeout: 2_000 }).catch(() => undefined)],
};
