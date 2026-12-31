import type { Page } from "@playwright/test";
import { expect, open, test } from "./base.ts";
import { acts } from "./pages.ts";

const button = (page: Page, name: string | RegExp) => page.getByRole("button", { name, exact: typeof name === "string" });
const heading = (page: Page, name: string | RegExp) => page.getByRole("heading", { name });

async function newConnector(page: Page, side: "entrada" | "saída", name: string) {
  await page.getByLabel("Nome").first().fill(name);
  await page.getByLabel("Endereço").fill("banco.interno");
  await page.getByLabel("Banco").fill("vendas");
  await page.getByLabel("Usuário").fill("pipedeck");
  await page.getByLabel("Senha", { exact: true }).fill("um segredo");
  await button(page, "Testar conexão").click();
  await expect(page.getByText("A conexão funciona.")).toBeVisible();
  await button(page, "Criar conector").click();
  await expect(page.getByRole("heading", { level: 1, name })).toBeVisible();
  await expect(page.locator("#main")).toContainText(side, { ignoreCase: true });
}

test("a primeira conta abre o Pipedeck e os primeiros passos", async ({ page }) => {
  await open(page, "/", "primeira-conta");
  await page.getByLabel("Código do log").fill("errado");
  await page.getByLabel("Nome").fill("Rita Souza");
  await page.getByLabel("Usuário").fill("rita");
  await page.getByLabel("Senha", { exact: true }).fill("curta");
  await page.getByLabel("Repita a senha").fill("outra");
  await button(page, "Criar conta").click();
  await expect(page.getByText("As senhas são diferentes.").first()).toBeVisible();
  await page.getByLabel("Repita a senha").fill("curta");
  await button(page, "Criar conta").click();
  await expect(page.getByText(/O código não confere/).first()).toBeVisible();
  await page.getByLabel("Código do log").fill("corti-2026");
  await button(page, "Criar conta").click();
  await expect(page.getByText("Use pelo menos 10 letras, números ou espaços.")).toBeVisible();
  await page.getByLabel("Senha", { exact: true }).fill("uma senha boa");
  await page.getByLabel("Repita a senha").fill("uma senha boa");
  await button(page, "Criar conta").click();
  await expect(page.getByRole("heading", { level: 1 })).toBeVisible();
  await expect(page.getByRole("link", { name: /Criar (uma )?entrada/ }).first()).toBeVisible();
});

test("cria uma entrada e uma saída, liga as duas e inicia", async ({ page }) => {
  await open(page, "/connectors/new?kind=postgres&role=source", "vazio");
  await newConnector(page, "entrada", "Vendas");
  await page.goto("/connectors/new?kind=postgres&role=destination");
  await newConnector(page, "saída", "Relatórios");

  await page.goto("/pipelines/new");
  await page.getByRole("radio", { name: /Vendas/ }).check();
  await page.getByRole("checkbox", { name: "public.pedidos", exact: true }).check();
  await button(page, "Continuar para a transformação").click();
  await button(page, /Dados pessoais protegidos/).click();
  await expect(page.getByText(/mudou \d+/)).toBeVisible();
  await button(page, "Continuar para a saída").click();
  await page.getByRole("radio", { name: /Relatórios/ }).check();
  await page.getByLabel("Nome de public.pedidos no destino").fill("pedidos_da_loja");
  await expect(page.getByRole("switch", { name: "Refletir exclusões" })).toBeChecked();
  await button(page, "Continuar para a revisão").click();
  await expect(page.getByLabel("Nome", { exact: true })).toHaveValue("Vendas para Relatórios");
  await expect(page.locator("#main")).toContainText("pedidos_da_loja");
  await expect(page.locator("#main")).toContainText("Quando você copiar tudo de novo, apaga o que não veio.");
  await button(page, "Criar e iniciar").click();

  await expect(page.getByRole("heading", { level: 1, name: "Vendas para Relatórios" })).toBeVisible();
  await page.goto("/pipelines");
  const row = page.getByRole("row", { name: /Vendas para Relatórios/ });
  await expect(row).toContainText("Vendas");
  await expect(row).toContainText("Relatórios");
});

test("o rascunho do assistente sobrevive a recarregar", async ({ page }) => {
  await open(page, "/pipelines/new");
  await page.getByRole("radio", { name: /Loja, produção/ }).check();
  await page.getByRole("checkbox", { name: "public.produtos", exact: true }).check();
  await page.reload();
  await expect(page.getByText("Você tem um rascunho.")).toBeVisible();
  await expect(page.getByRole("checkbox", { name: "public.produtos", exact: true })).toBeChecked();
});

test("editar um pipeline não o acusa de disputar o destino com ele mesmo", async ({ page }) => {
  await open(page, "/pipelines/pip-pedidos/edit");
  await expect(page.getByText("Nenhum outro pipeline grava nos mesmos lugares.")).toBeVisible();
  await expect(button(page, "Salvar pipeline")).toBeEnabled();
});

test("os passos seguem a ordem do desenho", async ({ page }) => {
  await open(page, "/pipelines/new");
  const steps = page.getByRole("list", { name: "Passos" }).getByRole("button");
  await expect(steps).toHaveText([/Entrada$/, /Transformação$/, /Saída$/, /Revisar$/]);
  await page.getByRole("radio", { name: /Loja, produção/ }).check();
  await page.getByRole("checkbox", { name: "public.pedidos", exact: true }).check();
  // Sem uma saída, a pessoa chega até ela e não passa para a revisão.
  await expect(steps.nth(2)).toBeEnabled();
  await expect(steps.nth(3)).toBeDisabled();
  await button(page, "Continuar para a transformação").click();
  await button(page, "Copiar sem mudar nada").click();
  await expect(steps.nth(2)).toHaveAttribute("aria-current", "step");
  await expect(page.getByText("Escolha a saída para continuar.")).toBeVisible();
  await expect(button(page, "Continuar para a revisão")).toBeDisabled();
});

test("quem vem da página de uma saída já a encontra marcada", async ({ page }) => {
  await open(page, "/pipelines/new?destination=con-dw");
  await page.getByRole("radio", { name: /Loja, produção/ }).check();
  await page.getByRole("checkbox", { name: "public.pedidos", exact: true }).check();
  await button(page, "Continuar para a transformação").click();
  await button(page, "Continuar para a saída").click();
  await expect(page.getByRole("radio", { name: /Data warehouse/ })).toBeChecked();
  await expect(button(page, "Continuar para a revisão")).toBeEnabled();
});

test("um rascunho guardado na ordem antiga abre no primeiro passo com as escolhas", async ({ page }) => {
  await open(page, "/pipelines/new");
  await page.getByRole("radio", { name: /Loja, produção/ }).check();
  await page.getByRole("checkbox", { name: "public.produtos", exact: true }).check();
  const key = "pipedeck:draft:u-ana:new";
  await expect.poll(() => page.evaluate((k) => localStorage.getItem(k), key)).toContain("produtos");
  await page.goto("/account");
  await page.evaluate((k) => {
    const { at: _, ...draft } = JSON.parse(localStorage.getItem(k)!);
    localStorage.setItem(k, JSON.stringify({ ...draft, step: 1 }));
  }, key);
  await page.goto("/pipelines/new");
  await expect(page.getByRole("list", { name: "Passos" }).getByRole("button", { name: /Entrada/ })).toHaveAttribute("aria-current", "step");
  await expect(page.getByRole("checkbox", { name: "public.produtos", exact: true })).toBeChecked();
});

test("uma tabela sem chave recebe um aviso claro", async ({ page }) => {
  await open(page, "/pipelines/new");
  await page.getByRole("radio", { name: /Loja, produção/ }).check();
  await page.getByRole("checkbox", { name: "public.log_de_acesso" }).check();
  await expect(page.getByText("public.log_de_acesso não tem chave.")).toBeVisible();
});

test("a prévia espera a pessoa parar de digitar", async ({ page }) => {
  await open(page, "/pipelines/new");
  await page.getByRole("radio", { name: /Loja, produção/ }).check();
  await page.getByRole("checkbox", { name: "public.pedidos", exact: true }).check();
  await button(page, "Continuar para a transformação").click();
  await button(page, "Adicionar etapa").click();
  await button(page, /Filtrar registros/).click();
  await page.waitForTimeout(1_500);
  let asked = 0;
  page.on("request", (r) => { if (r.url().includes("/preview")) asked++; });
  await page.getByLabel("Condição").pressSequentially("status = 'pago'", { delay: 40 });
  await expect(page.getByText(/tirou \d+/)).toBeVisible();
  expect(asked).toBeLessThanOrEqual(2);
});

test("conserta um registro da fila de erros e reenvia", async ({ page }) => {
  await open(page, "/pipelines/pip-pedidos/errors");
  await expect(heading(page, "37 registros esperam uma decisão")).toBeVisible();
  await button(page, "Consertar").first().click();
  const dialog = page.getByRole("dialog", { name: "Consertar o registro" });
  await dialog.locator("input:enabled, textarea:enabled").first().fill("10");
  await dialog.getByRole("button", { name: "Consertar e reenviar" }).click();
  await expect(page.getByText("1 registro voltou para o caminho.")).toBeVisible();
  await expect(heading(page, "36 registros esperam uma decisão")).toBeVisible();
});

test("o reenvio diz quando um registro mais antigo da mesma linha vai junto", async ({ page }) => {
  await open(page, "/pipelines/pip-pedidos/errors");
  await page.getByRole("listitem").filter({ hasText: "Mudança em" }).first().getByRole("checkbox").check();
  await button(page, "Reenviar 1 registro").click();
  await page.getByRole("dialog").getByRole("button", { name: "Reenviar" }).click();
  await expect(page.getByText("1 registro voltou para o caminho. 1 registro mais antigo da mesma linha foi junto.")).toBeVisible();
  await expect(heading(page, "35 registros esperam uma decisão")).toBeVisible();
});

test("trocar o endereço de um conector pergunta a quais dados ele leva", async ({ page }) => {
  const [path, act] = acts["trocar-de-lugar"]!;
  await open(page, path);
  await act(page);
  const dialog = page.getByRole("dialog", { name: "O endereço novo leva a quais dados?" });
  await expect(dialog).toContainText("copiam tudo de novo");
  await expect(dialog.getByRole("listitem").filter({ hasText: "Pedidos" }).first()).toBeVisible();
  await dialog.getByRole("button", { name: "Salvar e copiar de novo" }).click();
  await expect(page.getByText(/^O conector .+ foi salvo\. \d+ pipelines? (vai|vão) copiar tudo de novo\.$/)).toBeVisible();
});

test("quem diz que os dados são os mesmos não copia nada de novo", async ({ page }) => {
  const [path, act] = acts["trocar-de-lugar"]!;
  await open(page, path);
  const sent = page.waitForRequest((r) => r.method() === "PUT");
  await act(page);
  await page.getByRole("radio", { name: /Os mesmos dados/ }).check();
  await page.getByRole("dialog").getByRole("button", { name: "Salvar conector" }).click();
  expect((await sent).postDataJSON()).toMatchObject({ same_place: true });
  await expect(page.getByText(/^O conector .+ foi salvo\.$/)).toBeVisible();
});

test("mudar só o nome do conector salva sem perguntar", async ({ page }) => {
  await open(page, "/connectors/con-loja/edit");
  await page.getByLabel("Nome", { exact: true }).fill("Loja nova");
  await button(page, "Salvar conector").click();
  await expect(page.getByText("O conector Loja nova foi salvo.")).toBeVisible();
});

test("um admin apaga sem esperar a entrada e vê o que ficou nela", async ({ page }) => {
  await open(page, "/pipelines/pip-pagamentos", "apagando");
  await expect(page.locator("#main")).toContainText("Apagando");
  await expect(button(page, "Iniciar")).toHaveCount(0);
  await button(page, "Apagar sem esperar").click();
  const dialog = page.getByRole("dialog");
  await dialog.getByRole("textbox").fill("Histórico de pagamentos");
  await dialog.getByRole("button", { name: "Apagar sem esperar" }).click();
  await expect(heading(page, "Histórico de pagamentos foi apagado")).toBeVisible();
  await expect(page.getByText("SELECT pg_drop_replication_slot('pipedeck_pagamentos_k2m9qa');")).toBeVisible();
  await page.goto("/pipelines");
  await expect(page.getByRole("row", { name: /Histórico de pagamentos/ })).toHaveCount(0);
});

test("um admin solta um conector preso por uma limpeza", async ({ page }) => {
  await open(page, "/connectors/con-antiga?cenario=apagando");
  await button(page, "Apagar").click();
  await page.getByRole("dialog").getByRole("button", { name: "Apagar conector" }).click();
  const force = page.getByRole("dialog", { name: "Apagar Loja antiga sem esperar?" });
  await force.getByRole("textbox").fill("Loja antiga");
  await force.getByRole("button", { name: "Apagar sem esperar" }).click();
  await expect(heading(page, "Loja antiga foi apagado")).toBeVisible();
  await expect(page.getByText("SELECT pg_drop_replication_slot('pipedeck_antigo_a1b2c3');")).toBeVisible();
});

test("bloquear alguém apaga também os tokens dessa pessoa, a menos que o admin desmarque", async ({ page }) => {
  await open(page, "/users");
  const bruno = page.getByRole("row", { name: /Bruno Costa/ });
  await bruno.getByRole("button", { name: "Bloquear" }).click();
  const dialog = page.getByRole("dialog", { name: "Bloquear Bruno Costa?" });
  await expect(dialog.getByRole("switch", { name: "Apagar também 1 token de API que essa pessoa criou" })).toBeChecked();
  await dialog.getByRole("button", { name: "Bloquear" }).click();
  await expect(bruno).toContainText("Bloqueado");
  await page.getByRole("link", { name: "Tokens de API" }).click();
  await expect(page.getByRole("row", { name: /Airflow/ })).toBeVisible();
  await expect(page.getByRole("row", { name: /Painel da TV/ })).toHaveCount(0);
});

test("o admin pode bloquear alguém e deixar os tokens", async ({ page }) => {
  await open(page, "/users");
  await page.getByRole("row", { name: /Bruno Costa/ }).getByRole("button", { name: "Bloquear" }).click();
  const dialog = page.getByRole("dialog", { name: "Bloquear Bruno Costa?" });
  await dialog.getByRole("switch").uncheck();
  await expect(dialog).toContainText("Quem tem o valor dele continua entrando.");
  await dialog.getByRole("button", { name: "Bloquear" }).click();
  await page.getByRole("link", { name: "Tokens de API" }).click();
  await expect(page.getByRole("row", { name: /Painel da TV/ })).toBeVisible();
});

test("quem não é admin não apaga sem esperar", async ({ page }) => {
  await open(page, "/users?cenario=apagando");
  await page.evaluate(() => fetch("/api/v1/logout", { method: "POST", headers: { "X-Pipedeck": "1" } }));
  await page.goto("/pipelines/pip-pagamentos");
  await page.getByLabel("Usuário").fill("bruno");
  await page.getByLabel("Senha", { exact: true }).fill("uma senha comprida");
  await button(page, "Entrar").click();
  await expect(page.getByText("Este pipeline está sendo apagado.")).toBeVisible();
  await expect(button(page, "Apagar sem esperar")).toHaveCount(0);
});

test("a limpeza que apagaria muitas linhas espera a confirmação", async ({ page }) => {
  await open(page, "/pipelines/pip-estoque", "limpeza");
  await expect(page.getByText("A carga 38 não apagou linhas do destino.")).toBeVisible();
  await button(page, "Conferi, pode apagar").click();
  const asked = page.waitForRequest((r) => r.method() === "POST" && r.url().endsWith("/pip-estoque/run?confirm_sweep=true"));
  await page.getByRole("dialog").getByRole("button", { name: "Rodar e apagar" }).click();
  await asked;
  await expect(page.getByText(/não apagou linhas do destino/)).toHaveCount(0);
});

test("no contínuo, a confirmação da limpeza copia tudo de novo", async ({ page }) => {
  await open(page, "/pipelines/pip-pedidos", "limpeza");
  await expect(page.getByText("A carga 2 não apagou linhas do destino.")).toBeVisible();
  await button(page, "Conferi, pode apagar").click();
  const asked = page.waitForRequest((r) => r.method() === "POST" && r.url().endsWith("/pip-pedidos/reload?confirm_sweep=true"));
  await page.getByRole("dialog").getByRole("button", { name: "Copiar e apagar" }).click();
  await asked;
  await expect(page.getByText(/não apagou linhas do destino/)).toHaveCount(0);
});

test("baixar o perfil de quem tem tokens pergunta por eles", async ({ page }) => {
  await open(page, "/users");
  const role = page.getByLabel("Perfil de Bruno Costa");
  await role.selectOption("Leitor");
  const dialog = page.getByRole("dialog", { name: "Mudar Bruno Costa para Leitor?" });
  await dialog.getByRole("button", { name: "Voltar" }).click();
  await expect(role).toHaveValue("editor");
  // Subir não pergunta pelos tokens: eles continuam com o perfil que já tinham.
  await role.selectOption("Admin");
  const higher = page.getByRole("dialog", { name: "Mudar Bruno Costa para Admin?" });
  await expect(higher.getByRole("switch")).toHaveCount(0);
  await higher.getByRole("button", { name: "Mudar perfil" }).click();
  await expect(page.getByText("Bruno Costa agora é Admin.")).toBeVisible();
  await role.selectOption("Leitor");
  await dialog.getByRole("button", { name: "Mudar perfil" }).click();
  await expect(page.getByText("Bruno Costa agora é Leitor.")).toBeVisible();
  await page.getByRole("link", { name: "Tokens de API" }).click();
  await expect(page.getByRole("row", { name: /Painel da TV/ })).toHaveCount(0);
});

test("aprova um pedido de conta com o perfil escolhido", async ({ page }) => {
  await open(page, "/users");
  await page.getByLabel("Perfil de Elisa Prado").selectOption("Editor");
  await button(page, "Aprovar").click();
  await expect(page.getByText("Elisa Prado já pode entrar como Editor.")).toBeVisible();
  await expect(page.getByRole("row", { name: /Elisa Prado/ }).getByRole("combobox")).toHaveValue("editor");
  await expect(heading(page, "Pedidos de conta")).toHaveCount(0);
});

test.describe("quem é Leitor", () => {
  const actions = /^(Criar|Iniciar|Parar|Apagar|Editar|Consertar|Reenviar|Descartar|Copiar tudo|Conferir agora|Testar)/;
  for (const path of ["/", "/connectors", "/connectors?tab=catalog", "/connectors/con-loja", "/pipelines", "/pipelines/pip-pedidos", "/pipelines/pip-pedidos/errors", "/pipelines/pip-estoque/verification", "/pipelines/pip-pedidos/config"]) {
    test(`não vê ação em ${path}`, async ({ page }) => {
      await open(page, path, "leitor");
      await expect(page.getByRole("heading", { level: 1 })).toBeVisible();
      await expect(page.locator("#main").getByRole("button", { name: actions })).toHaveCount(0);
      await expect(page.locator("#main").getByRole("link", { name: actions })).toHaveCount(0);
    });
  }

  for (const path of ["/users", "/tokens", "/audit", "/workers", "/settings", "/pipelines/new", "/connectors/new?kind=postgres&role=source"]) {
    test(`recebe uma explicação em ${path}`, async ({ page }) => {
      await open(page, path, "leitor");
      await expect(page.locator("#main")).toContainText(/perfil/);
      await expect(page.locator("#main").locator("input, select, textarea")).toHaveCount(0);
    });
  }

  test("não encontra a administração no menu", async ({ page }) => {
    await open(page, "/", "leitor");
    await expect(page.getByRole("navigation", { name: "Principal" }).getByRole("link", { name: "Pessoas" })).toHaveCount(0);
  });
});

test("o menu leva a cada página sem recarregar", async ({ page }) => {
  await open(page, "/");
  const menu = page.getByRole("navigation", { name: "Principal" }).getByRole("link");
  await expect(menu).toHaveCount(10);
  await page.evaluate(() => Object.assign(window, { alive: true }));
  for (const link of await menu.all()) {
    const name = (await link.getAttribute("href"))!;
    await link.click();
    await expect(page).toHaveURL(name);
    await expect(page.getByRole("heading", { level: 1 })).toBeVisible();
    await expect(link).toHaveAttribute("aria-current", "page");
  }
  await page.goBack();
  await expect(page.getByRole("heading", { level: 1 })).toBeVisible();
  expect(await page.evaluate(() => "alive" in window)).toBe(true);
});

test("quem não tem sessão entra e volta para a página que pediu", async ({ page }) => {
  await open(page, "/pipelines/pip-pedidos", "entrar");
  await page.getByLabel("Usuário").fill("ana");
  await page.getByLabel("Senha", { exact: true }).fill("uma senha comprida");
  await button(page, "Entrar").click();
  await expect(page.getByRole("heading", { level: 1, name: "Pedidos para o warehouse" })).toBeVisible();
});

test("a busca acha um pipeline sem acento e abre pelo teclado", async ({ page }) => {
  await open(page, "/");
  await page.keyboard.press("ControlOrMeta+k");
  await page.getByRole("combobox").fill("estoque de todo");
  await page.keyboard.press("Enter");
  await expect(page).toHaveURL(/pipelines\/pip-estoque/);
});

test("uma falha do servidor vira uma explicação com saída", async ({ page }) => {
  await open(page, "/pipelines", "falha");
  await expect(button(page, "Tentar de novo").first()).toBeVisible({ timeout: 20_000 });
});

test("sem o canal, a tela avisa e continua a perguntar", async ({ page }) => {
  await open(page, "/pipelines", "sem-canal");
  await expect(page.locator("body")).toContainText(/ao vivo|tempo real/i, { timeout: 20_000 });
  await page.waitForRequest((r) => r.url().endsWith("/api/v1/pipelines"), { timeout: 15_000 });
});

test("o tema escolhido fica depois de recarregar", async ({ page }) => {
  await open(page, "/");
  await page.getByRole("group", { name: "Tema" }).getByRole("button", { name: /escuro/i }).click();
  await page.reload();
  await expect(page.locator("html")).toHaveAttribute("data-theme", "dark");
});
