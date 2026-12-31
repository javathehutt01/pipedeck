// O caminho principal contra o servidor de verdade. Só roda com PIPEDECK_REAL, porque precisa dos bancos de exemplo:
//   PIPEDECK_REAL=http://127.0.0.1:8090 SOURCE=127.0.0.1:15432 TARGET=127.0.0.1:15433 pnpm exec playwright test real
import { expect, test } from "./base.ts";

const base = process.env.PIPEDECK_REAL;
const [source, target] = [process.env.SOURCE ?? "source:5432", process.env.TARGET ?? "target:5432"];

test.skip(!base, "sem PIPEDECK_REAL");
test.use({ baseURL: base });

test("cria os conectores e o pipeline pela tela, e os dados chegam", async ({ page }) => {
  const mark = Date.now().toString(36);
  const [input, output, table] = [`Entrada ${mark}`, `Saída ${mark}`, `produtos_${mark}`];
  await page.goto("/");
  await page.getByLabel("Usuário").fill(process.env.PIPEDECK_ADMIN_LOGIN ?? "admin");
  await page.getByLabel("Senha", { exact: true }).fill(process.env.PIPEDECK_ADMIN_PASSWORD ?? "pipedeck-dev");
  await page.getByRole("button", { name: "Entrar" }).click();
  await expect(page.getByRole("link", { name: "Conectores" })).toBeVisible();

  for (const [role, name, address, database] of [["source", input, source, "loja"], ["destination", output, target, "analise"]] as const) {
    const [host = "", port = ""] = address.split(":");
    await page.goto(`/connectors/new?kind=postgres&role=${role}`);
    await page.getByLabel("Nome").first().fill(name);
    await page.getByLabel("Endereço").fill(host);
    await page.getByLabel("Porta").fill(port);
    await page.getByLabel("Banco").fill(database);
    await page.getByLabel("Usuário").fill("pipedeck");
    await page.getByLabel("Senha", { exact: true }).fill("pipedeck");
    await page.getByLabel(/TLS|SSL/).first().selectOption("disable");
    await page.getByRole("button", { name: "Testar conexão" }).click();
    await expect(page.getByText("A conexão funciona.")).toBeVisible();
    await page.getByRole("button", { name: "Criar conector" }).click();
    await expect(page.getByRole("heading", { level: 1, name })).toBeVisible();
  }

  await page.goto("/pipelines/new");
  await page.getByRole("radio", { name: new RegExp(input) }).check();
  await page.getByRole("checkbox", { name: "public.produtos", exact: true }).check();
  await page.getByRole("button", { name: "Continuar para a transformação" }).click();
  await expect(page.getByText(/Registro 1 de \d+/)).toBeVisible();
  await page.getByRole("button", { name: "Continuar para a saída" }).click();
  await page.getByRole("radio", { name: new RegExp(output) }).check();
  await page.getByLabel("Nome de public.produtos no destino").fill(`public.${table}`);
  await page.getByRole("button", { name: "Continuar para a revisão" }).click();
  await page.getByRole("button", { name: "Criar e iniciar" }).click();

  await expect(page.getByRole("heading", { level: 1, name: `${input} para ${output}` })).toBeVisible();
  await expect(page.getByText("Segue as mudanças.").first()).toBeVisible();
  await expect(page.getByRole("row", { name: /public\.produtos/ })).toContainText("Terminou");

  // Limpa o que criou. O slot sai da origem antes de o pipeline sumir.
  await page.getByRole("button", { name: "Apagar" }).click();
  await page.getByRole("dialog").getByRole("textbox").fill(`${input} para ${output}`);
  await page.getByRole("dialog").getByRole("button", { name: /Apagar/ }).click();
  await expect(page.getByRole("row", { name: new RegExp(mark) })).toHaveCount(0);
  const mine: { id: string; name: string }[] = await (await page.request.get("/api/v1/connectors")).json();
  for (const { id } of mine.filter((c) => c.name === input || c.name === output)) {
    expect((await page.request.delete(`/api/v1/connectors/${id}`, { headers: { "X-Pipedeck": "1" } })).ok()).toBe(true);
  }
});
