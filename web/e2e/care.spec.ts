import type { Page } from "@playwright/test";
import { expect, open, test } from "./base.ts";

// O que pode dar errado enquanto alguém usa a tela: um clique fora de hora, uma resposta lenta, outra pessoa mexendo junto.

const button = (page: Page, name: string | RegExp) => page.getByRole("button", { name, exact: typeof name === "string" });
const slowly = (ms: number) => new Promise((done) => setTimeout(done, ms));
/** O foco no `body` é o foco perdido: o próximo Tab volta ao começo da página. */
const focused = (page: Page) => page.evaluate(() => document.activeElement?.tagName);
/** change faz um pedido por fora da tela, como outra pessoa faria. */
const change = (page: Page, method: string, path: string, body?: unknown) =>
  page.evaluate(([m, p, b]) => fetch(`/api/v1${p}`, { method: m!, headers: { "X-Pipedeck": "1", "Content-Type": "application/json" }, ...(b ? { body: b } : {}) }).then((r) => r.status), [method, path, body ? JSON.stringify(body) : ""]);

test("marcar um texto e soltar o botão fora do diálogo não fecha nem perde o que foi digitado", async ({ page }) => {
  await open(page, "/users");
  await button(page, "Criar conta").click();
  const name = page.getByRole("dialog").getByLabel("Nome");
  await name.fill("Rita Souza");
  const box = (await name.boundingBox())!;
  await page.mouse.move(box.x + box.width - 20, box.y + box.height / 2);
  await page.mouse.down();
  await page.mouse.move(5, box.y, { steps: 5 });
  await page.mouse.up();
  await expect(name).toHaveValue("Rita Souza", { timeout: 2_000 });
});

test("o Esc no meio de um pedido não esconde o erro que vem depois", async ({ page }) => {
  await open(page, "/users");
  await page.route("**/api/v1/users", async (route) => {
    if (route.request().method() !== "POST") return route.continue();
    await slowly(800);
    await route.fulfill({ status: 503, json: { message: "O banco de estado não respondeu." } });
  });
  await button(page, "Criar conta").click();
  const dialog = page.getByRole("dialog");
  await dialog.getByLabel("Nome").fill("Rita Souza");
  await dialog.getByLabel("Usuário").fill("rita");
  await dialog.getByLabel("Senha inicial").fill("uma senha boa");
  await dialog.getByRole("button", { name: "Criar conta" }).click();
  await expect(dialog.locator("[aria-busy]")).toBeVisible();
  await page.keyboard.press("Escape");
  await page.keyboard.press("Escape");
  await expect(dialog.getByText("O banco de estado não respondeu.")).toBeVisible({ timeout: 3_000 });
});

test("o valor de um token novo só some quando a pessoa pede", async ({ page }) => {
  await open(page, "/tokens");
  await button(page, "Criar token").click();
  const dialog = page.getByRole("dialog");
  await dialog.getByLabel("Nome").fill("Orquestrador");
  await dialog.getByRole("button", { name: "Criar token" }).click();
  await expect(dialog.getByText(/^pdk_/)).toBeVisible();
  await page.keyboard.press("Escape");
  await page.keyboard.press("Escape");
  await page.mouse.click(5, 5);
  await slowly(200);
  await expect(dialog.getByText(/^pdk_/)).toBeVisible({ timeout: 1_000 });
  await dialog.getByRole("button", { name: "Já copiei" }).click();
  await expect(dialog).toHaveCount(0);
});

test("cada token novo começa com o perfil Leitor", async ({ page }) => {
  await open(page, "/tokens");
  await button(page, "Criar token").click();
  const dialog = page.getByRole("dialog");
  await dialog.getByLabel("Perfil").selectOption("Admin");
  await dialog.getByRole("button", { name: "Voltar" }).click();
  await button(page, "Criar token").click();
  await expect(dialog.getByLabel("Perfil")).toHaveValue("viewer", { timeout: 2_000 });
});

test("copiar funciona em uma rede sem HTTPS", async ({ page }) => {
  await page.addInitScript(() => Object.defineProperty(navigator, "clipboard", { value: undefined }));
  await open(page, "/tokens");
  await button(page, "Criar token").click();
  const dialog = page.getByRole("dialog");
  await dialog.getByLabel("Nome").fill("Orquestrador");
  await dialog.getByRole("button", { name: "Criar token" }).click();
  await dialog.getByRole("button", { name: "Copiar", exact: true }).click();
  await expect(dialog.getByRole("button", { name: "Copiado" })).toBeVisible({ timeout: 2_000 });
});

test("fechar um diálogo devolve o foco ao botão que o abriu", async ({ page }) => {
  await open(page, "/pipelines/pip-pedidos/errors");
  const fix = button(page, "Consertar").first();
  await fix.click();
  await page.getByRole("dialog").getByRole("button", { name: "Voltar" }).click();
  await expect(fix).toBeFocused({ timeout: 2_000 });
});

test("o foco não se perde quando o botão usado some", async ({ page }) => {
  await open(page, "/users");
  await button(page, "Aprovar").focus();
  await page.keyboard.press("Enter");
  await expect(button(page, "Aprovar")).toHaveCount(0);
  await slowly(200);
  expect(await focused(page)).not.toBe("BODY");
});

test("dar o perfil Admin pede uma confirmação", async ({ page }) => {
  await open(page, "/users");
  await page.getByLabel("Perfil de Carla Nogueira").selectOption("Admin");
  const dialog = page.getByRole("dialog", { name: "Mudar Carla Nogueira para Admin?" });
  await expect(dialog).toBeVisible({ timeout: 2_000 });
  await dialog.getByRole("button", { name: "Voltar" }).click();
  await expect(page.getByLabel("Perfil de Carla Nogueira")).toHaveValue("viewer");
});

test("um admin bloqueado pode ser liberado", async ({ page }) => {
  await open(page, "/users");
  await change(page, "PUT", "/users/u-carla", { name: null, role: "admin", state: "blocked", password: null, revoke_tokens: null });
  await page.goto("/users");
  const carla = page.getByRole("row", { name: /Carla Nogueira/ });
  await expect(carla).toContainText("Bloqueado");
  await carla.getByRole("button", { name: "Liberar" }).click({ timeout: 2_000 });
  await expect(carla).toContainText("Ativo");
});

test("a senha digitada para outra pessoa some ao voltar", async ({ page }) => {
  await open(page, "/users");
  const ask = page.getByRole("row", { name: /Carla Nogueira/ }).getByRole("button", { name: "Nova senha" });
  await ask.click();
  const field = page.getByRole("dialog").getByLabel("Senha nova");
  await field.fill("uma senha provisória");
  await page.getByRole("dialog").getByRole("button", { name: "Voltar" }).click();
  await ask.click();
  await expect(field).toHaveValue("", { timeout: 2_000 });
});

test("salvar as configurações não desfaz o que outro admin mudou", async ({ page }) => {
  await open(page, "/settings");
  await page.getByLabel("Horas até pedir a senha de novo").fill("24");
  await change(page, "PUT", "/settings", { signup_open: false, session_hours: 12, retention_days: 90, audit_days: 400, editors_see_records: true });
  const sent = page.waitForRequest((r) => r.method() === "PUT");
  await button(page, "Salvar configurações").click();
  expect((await sent).postDataJSON()).toEqual({ session_hours: 24 });
  await expect(page.getByLabel("Dias de histórico")).toHaveValue("90");
  await expect(page.getByLabel("Horas até pedir a senha de novo")).toHaveValue("24");
});

test("a tela tira as ações quando o perfil muda com ela aberta", async ({ page, quiet }) => {
  await open(page, "/pipelines/pip-pedidos");
  await expect(button(page, "Copiar tudo de novo")).toBeVisible();
  await page.route("**/api/v1/me", (route) => route.fulfill({ json: { id: "u-ana", login: "ana", name: "Ana Lima", role: "viewer" } }));
  await page.route("**/api/v1/pipelines/pip-pedidos/reload", (route) => route.fulfill({ status: 403, json: { message: "O seu perfil não permite esta ação." } }));
  await button(page, "Copiar tudo de novo").click();
  await page.getByRole("dialog").getByRole("button", { name: "Copiar tudo de novo" }).click();
  await page.getByRole("dialog").getByRole("button", { name: "Voltar" }).click();
  await expect(button(page, "Copiar tudo de novo")).toHaveCount(0, { timeout: 3_000 });
  // O navegador escreve o 403 no console. Aqui ele é a resposta certa.
  expect(quiet.splice(0).every((line) => line.includes("403"))).toBe(true);
});

test("a tela diz que a sessão acabou", async ({ page }) => {
  await open(page, "/users");
  await change(page, "POST", "/logout");
  await button(page, "Aprovar").click();
  await expect(page.getByText("A sua sessão acabou.")).toBeVisible({ timeout: 3_000 });
  await page.getByLabel("Usuário").fill("ana");
  await page.getByLabel("Senha", { exact: true }).fill("uma senha comprida");
  await button(page, "Entrar").click();
  await expect(page.getByRole("heading", { level: 1, name: "Pessoas e perfis" })).toBeVisible();
});

test("trocar a situação na fila de erros não mostra os registros da outra", async ({ page }) => {
  await open(page, "/pipelines/pip-pedidos/errors");
  await page.route(/dead-letters\?state=discarded/, async (route) => { await slowly(1_500); await route.continue().catch(() => undefined); });
  await button(page, "Descartados").click();
  await slowly(150);
  await expect(button(page, "Consertar")).toHaveCount(0, { timeout: 300 });
});

test("Mostrar mais diz quando não conseguiu", async ({ page }) => {
  await open(page, "/pipelines/pip-pedidos/errors");
  await page.route(/dead-letters\?.*cursor=/, (route) => route.fulfill({ status: 400, json: { message: "O banco de estado não respondeu." } }));
  await button(page, "Mostrar mais").click();
  await expect(page.getByText("O banco de estado não respondeu.")).toBeVisible({ timeout: 3_000 });
});

test("a aba do navegador diz qual página está aberta", async ({ page }) => {
  await open(page, "/pipelines/pip-pedidos");
  await expect(page).toHaveTitle("Pedidos para o warehouse · Pipedeck", { timeout: 2_000 });
  await page.getByRole("navigation", { name: "Principal" }).getByRole("link", { name: "Mapa" }).click();
  await expect(page).toHaveTitle("Mapa · Pipedeck", { timeout: 2_000 });
  await page.getByRole("navigation", { name: "Principal" }).getByRole("link", { name: "Visão geral" }).click();
  await expect(page).toHaveTitle("Visão geral · Pipedeck", { timeout: 2_000 });
});

test("a primeira conta aponta o campo que falta", async ({ page }) => {
  await open(page, "/", "primeira-conta");
  await page.getByLabel("Nome").fill("Rita Souza");
  await button(page, "Criar conta").click({ timeout: 2_000 });
  await expect(page.getByLabel("Código do log")).toBeFocused();
});

test("um segundo clique não repete a ação enquanto a lista não volta", async ({ page }) => {
  await open(page, "/pipelines/pip-eventos");
  const start = button(page, "Tentar de novo");
  await expect(start).toBeVisible();
  await page.route(/\/api\/v1\/pipelines(\/pip-eventos)?$/, async (route) => { await slowly(4_000); await route.continue().catch(() => undefined); });
  // A resposta pode chegar antes de o clique terminar.
  const answered = page.waitForResponse((r) => r.request().method() === "POST");
  await start.click();
  await answered;
  await expect(start).toHaveCount(0, { timeout: 1_000 });
});

test("um pipeline parado com erro diz desde quando", async ({ page }) => {
  await open(page, "/pipelines/pip-eventos");
  await expect(page.locator(".note.bad")).toContainText(/Parou há \d+ min/, { timeout: 2_000 });
});

test("uma falha ao atualizar não apaga o gráfico que já está na tela", async ({ page }) => {
  await page.clock.install();
  await open(page, "/pipelines/pip-pedidos");
  await expect(page.locator(".plot").first()).toBeVisible();
  await page.route(/samples/, (route) => route.fulfill({ status: 400, json: { message: "O banco de estado não respondeu." } }));
  const failed = page.waitForResponse((r) => r.url().includes("samples") && r.status() === 400);
  await page.clock.runFor(16_000);
  await failed;
  await page.clock.runFor(1_000);
  await expect(page.locator(".plot").first()).toBeVisible({ timeout: 2_000 });
});

test("uma verificação que pulou um item não diz que os dois lados são iguais", async ({ page }) => {
  await page.route("**/pip-pedidos/verifications", async (route) => {
    const list = await (await route.fetch()).json();
    list[0].streams[1].skipped = "A tabela não tem chave.";
    await route.fulfill({ json: list });
  });
  await open(page, "/pipelines/pip-pedidos/verification");
  await expect(page.getByText("O que deu para comparar tem as mesmas chaves dos dois lados.")).toBeVisible({ timeout: 2_000 });
});

test("reenviar todos leva só os que a pessoa viu", async ({ page }) => {
  // A lista tem mais registros do que cabem na tela, e outro chega com o diálogo aberto.
  let newest = "";
  await page.route(/dead-letters\?state=waiting/, async (route) => {
    const list = await (await route.fetch()).json();
    newest ||= list.items[0].id;
    await route.fulfill({ json: { ...list, items: list.items.slice(0, 2), next: list.items[1].id, waiting: 9 } });
  });
  await open(page, "/pipelines/pip-pedidos/errors");
  await button(page, "Descartar os 9").click();
  const sent = page.waitForRequest((r) => r.method() === "POST" && r.url().endsWith("/dead-letters"));
  await page.getByRole("dialog").getByRole("button", { name: "Descartar" }).click();
  const body = (await sent).postDataJSON();
  expect(body).toMatchObject({ all: true, until: newest, ids: [] });
});

test("quem é Leitor lê qual perfil abre os registros", async ({ page }) => {
  await open(page, "/pipelines/pip-pedidos/records", "leitor");
  await expect(page.getByText("Esta página pede o perfil Editor")).toBeVisible({ timeout: 2_000 });
});

test("trocar o filtro da auditoria não mostra a lista do filtro anterior", async ({ page }) => {
  await open(page, "/audit");
  await expect(page.getByText("Bruno Costa iniciou o pipeline Clientes do CRM.")).toBeVisible();
  await page.route(/audit\?.*action=token/, async (route) => { await slowly(1_500); await route.continue().catch(() => undefined); });
  await page.getByLabel("Ação").selectOption("Tokens");
  await slowly(150);
  await expect(page.getByText("Bruno Costa iniciou o pipeline Clientes do CRM.")).toHaveCount(0, { timeout: 300 });
});

for (const width of [1440, 390]) {
  test(`um nome comprido e sem espaço não alarga a página em ${width} px`, async ({ page }) => {
    await page.setViewportSize({ width, height: 844 });
    const long = "sincronizacao_de_pedidos_com_itens_e_devolucoes_da_operacao_internacional_por_dia";
    await page.route(/api\/v1\/pipelines(\/pip-pedidos)?$/, async (route) => {
      const got = await (await route.fetch()).json();
      for (const p of [got].flat()) if (p.id === "pip-pedidos") p.spec.name = long;
      await route.fulfill({ json: got });
    });
    for (const path of ["/pipelines/pip-pedidos", "/map"]) {
      await open(page, path);
      await expect(page.locator("#main").getByText(long).locator("visible=true").first()).toBeVisible();
      expect(await page.evaluate(() => document.documentElement.scrollWidth - innerWidth), path).toBeLessThanOrEqual(0);
    }
  });
}

test("o texto de um registro nunca vira HTML", async ({ page }) => {
  const attack = "<img src=x onerror=\"document.body.dataset.owned='1'\">";
  await page.route(/dead-letters\?/, async (route) => {
    const got = await (await route.fetch()).json();
    got.items[0].reason = attack;
    got.items[0].record.cidade = attack;
    await route.fulfill({ json: got });
  });
  await open(page, "/pipelines/pip-pedidos/errors");
  await button(page, "Ver registro").first().click();
  await expect(page.locator("#main").getByText(attack)).toHaveCount(2);
  expect(await page.evaluate(() => document.body.dataset.owned)).toBeUndefined();
});

test("quem usa o teclado cai no que acabou de abrir", async ({ page }) => {
  await open(page, "/users");
  await button(page, "Criar conta").press("Enter");
  await expect(page.getByRole("dialog").getByLabel("Nome")).toBeFocused({ timeout: 2_000 });
  await page.goto("/pipelines/new");
  await page.getByRole("radio", { name: /Loja, produção/ }).check();
  await page.getByRole("checkbox", { name: "public.pedidos", exact: true }).check();
  await button(page, "Continuar para a transformação").click();
  await button(page, "Adicionar etapa").press("Enter");
  await page.getByRole("dialog").getByRole("button", { name: /Filtrar registros/ }).press("Enter");
  await expect(page.locator(".step").getByRole("button", { name: /^Filtrar registros/ })).toBeFocused({ timeout: 2_000 });
});

test("no celular, a fila de erros aparece sem rolar a página inteira", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await open(page, "/pipelines/pip-pedidos/errors");
  const box = await page.getByRole("heading", { name: "37 registros esperam uma decisão" }).boundingBox();
  expect(box!.y).toBeLessThan(844);
});
