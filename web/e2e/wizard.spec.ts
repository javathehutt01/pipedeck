import type { Page } from "@playwright/test";
import { expect, open, test } from "./base.ts";

// O assistente e o formulário de conector não trocam, não perdem nem inventam nada do que a pessoa escolheu.

const button = (page: Page, name: string | RegExp) => page.getByRole("button", { name, exact: typeof name === "string" });
const slowly = (ms: number) => new Promise((done) => setTimeout(done, ms));
const draft = "pipedeck:draft:u-ana:new";

async function pickTables(page: Page, ...names: string[]) {
  await page.getByRole("radio", { name: /Loja, produção/ }).check();
  for (const name of names) await page.getByRole("checkbox", { name, exact: true }).check();
}

test("olhar outra entrada e voltar mantém o que estava marcado", async ({ page }) => {
  await open(page, "/pipelines/new");
  await pickTables(page, "public.pedidos", "public.produtos");
  await page.getByRole("radio", { name: /CRM/ }).check();
  await expect(page.getByText("Marque o que este pipeline vai levar.")).toBeVisible();
  await page.getByRole("radio", { name: /Loja, produção/ }).check();
  await expect(page.getByRole("checkbox", { name: "public.pedidos", exact: true })).toBeChecked({ timeout: 2_000 });
  await expect(page.getByRole("checkbox", { name: "public.produtos", exact: true })).toBeChecked();
});

test("um rascunho incompleto de uma versão antiga ainda abre", async ({ page }) => {
  await open(page, "/pipelines");
  await page.evaluate((key) => localStorage.setItem(key, JSON.stringify({ at: "source", spec: { name: "Antigo", source_id: "con-loja", streams: [{ source: "public.pedidos", target: "pedidos" }] } })), draft);
  await page.goto("/pipelines/new");
  await expect(page.getByRole("checkbox", { name: "public.pedidos", exact: true })).toBeChecked({ timeout: 3_000 });
  await button(page, "Continuar para a transformação").click();
  await expect(page.getByRole("heading", { name: "O que muda no caminho?" })).toBeVisible();
});

test("começar de novo tira o aviso de rascunho", async ({ page }) => {
  await open(page, "/pipelines/new");
  await pickTables(page, "public.pedidos");
  await page.reload();
  await expect(page.getByText("Você tem um rascunho.")).toBeVisible();
  await button(page, "Começar de novo").click();
  await page.getByRole("dialog").getByRole("button", { name: "Apagar o rascunho" }).click();
  await expect(page.getByRole("dialog")).toHaveCount(0);
  await expect(page.getByText("Você tem um rascunho.")).toHaveCount(0, { timeout: 2_000 });
});

test("um limite que a tela não entende segura o passo em vez de virar sem limite", async ({ page }) => {
  await open(page, "/pipelines/new?destination=con-dw");
  await pickTables(page, "public.pedidos");
  await button(page, "Continuar para a transformação").click();
  await button(page, "Copiar sem mudar nada").click();
  await page.getByText("Limites e verificação").click();
  await page.getByLabel(/^Ler no máximo/).fill("dez megas");
  await expect(button(page, "Continuar para a revisão")).toBeDisabled({ timeout: 2_000 });
  await expect(page.getByText("Corrija o tamanho em Limites e verificação.")).toBeVisible();
  await page.getByLabel(/^Ler no máximo/).fill("1.500 KB");
  await expect(button(page, "Continuar para a revisão")).toBeEnabled();
});

test("as próximas cargas aparecem no fuso escolhido", async ({ page }) => {
  await page.route(/\/schedule\?/, (route) => route.fulfill({ json: { text: "Todo dia às 06:00", next: ["2026-08-10T06:00:00Z", "2026-08-11T06:00:00Z", "2026-08-12T06:00:00Z"] } }));
  await open(page, "/pipelines/new");
  await pickTables(page, "public.pedidos");
  await page.getByRole("radio", { name: /Batch/ }).check();
  await page.getByLabel("Repetir").selectOption("Todo dia");
  await page.getByLabel("Fuso").selectOption("UTC");
  await expect(page.getByText(/próximas cargas/i)).toContainText("06:00", { ignoreCase: true, timeout: 3_000 });
  await expect(page.getByText(/próximas cargas/i)).not.toContainText("03:00");
});

test("o começo igual não junta dois itens no mesmo destino", async ({ page }) => {
  await page.route("**/con-loja/objects", async (route) => {
    const list = await (await route.fetch()).json();
    const [first] = list.items;
    await route.fulfill({ json: { ...list, items: ["vendas.pedidos", "compras.pedidos", "vendas.itens"].map((name) => ({ ...first, name })) } });
  });
  await open(page, "/pipelines/new?destination=con-dw");
  await pickTables(page, "vendas.pedidos", "compras.pedidos", "vendas.itens");
  await button(page, "Continuar para a transformação").click();
  await button(page, "Copiar sem mudar nada").click();
  await page.getByLabel(/^Pôr um começo igual/).fill("loja_");
  await button(page, "Aplicar em todos").click();
  await expect(page.getByLabel("Nome de vendas.itens no destino")).toHaveValue("loja_itens");
  await expect(page.getByText("Este nome está repetido.")).toHaveCount(0, { timeout: 2_000 });
});

test("sem chave, a revisão não promete que cada linha entra uma vez só", async ({ page }) => {
  await open(page, "/pipelines/new?destination=con-dw");
  await pickTables(page, "public.log_de_acesso");
  await button(page, "Continuar para a transformação").click();
  await button(page, "Copiar sem mudar nada").click();
  await button(page, "Continuar para a revisão").click();
  await expect(page.locator(".summary")).toContainText("Só acrescenta linhas");
  await expect(page.locator(".summary")).not.toContainText("exatamente uma vez", { timeout: 2_000 });
});

test("a prévia não diz que o registro foi entregue", async ({ page }) => {
  await open(page, "/pipelines/new");
  await pickTables(page, "public.pedidos");
  await button(page, "Continuar para a transformação").click();
  const preview = page.getByRole("region", { name: "Prévia" });
  await expect(preview.getByText("Registro 1 de 20")).toBeVisible();
  await expect(preview.getByText("Entregue", { exact: true })).toHaveCount(0, { timeout: 2_000 });
  await expect(preview.getByText("Segue para a saída")).toBeVisible();
});

test("o resultado de um teste não vale para um campo que mudou no meio dele", async ({ page }) => {
  await open(page, "/connectors/con-loja/edit");
  await page.route("**/connectors/test", async (route) => { await slowly(700); await route.continue(); });
  await button(page, "Testar conexão").click();
  await page.getByLabel("Banco").fill("outro_banco");
  await expect(page.getByText("Você mudou um campo durante o teste.")).toBeVisible({ timeout: 3_000 });
  await expect(page.getByText("A conexão funciona.")).toHaveCount(0);
});

test("a sessão que acaba no meio de um conector não perde o que foi digitado, e o segredo não fica no navegador", async ({ page }) => {
  await open(page, "/connectors/new?kind=postgres&role=source");
  await page.getByLabel("Nome").first().fill("Estoque central");
  await page.getByLabel("Endereço").fill("banco.interno");
  await page.getByLabel("Banco").fill("estoque");
  await page.getByLabel("Usuário").fill("pipedeck");
  await page.getByLabel("Senha", { exact: true }).fill("um segredo");
  await page.evaluate(() => fetch("/api/v1/logout", { method: "POST", headers: { "X-Pipedeck": "1" } }));
  await button(page, "Testar conexão").click();
  await expect(page.getByText("A sua sessão acabou.")).toBeVisible({ timeout: 3_000 });
  expect(await page.evaluate(() => JSON.stringify(localStorage))).not.toContain("um segredo");
  await page.getByLabel("Usuário").fill("ana");
  await page.getByLabel("Senha", { exact: true }).fill("uma senha comprida");
  await button(page, "Entrar").click();
  await expect(page.getByLabel("Nome").first()).toHaveValue("Estoque central", { timeout: 3_000 });
  await expect(page.getByLabel("Endereço")).toHaveValue("banco.interno");
  await expect(page.getByLabel("Senha", { exact: true })).toHaveValue("");
});
