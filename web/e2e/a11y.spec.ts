import AxeBuilder from "@axe-core/playwright";
import type { Page } from "@playwright/test";
import { expect, open, test } from "./base.ts";
import { acts, pages, situations } from "./pages.ts";

const views = [
  { name: "claro", theme: "light", width: 1440, height: 900 },
  { name: "escuro", theme: "dark", width: 1440, height: 900 },
  { name: "celular", theme: "light", width: 390, height: 844 },
] as const;

async function check(page: Page) {
  const { violations } = await new AxeBuilder({ page }).withTags(["wcag2a", "wcag2aa", "wcag21a", "wcag21aa", "wcag22aa", "best-practice"]).analyze();
  expect(violations.map((v) => `${v.id}: ${v.nodes.map((n) => `${n.target} ${n.failureSummary}`).join(" | ")}`)).toEqual([]);
  expect(await page.evaluate(() => document.documentElement.scrollWidth - innerWidth), "a página não passa da largura").toBeLessThanOrEqual(0);
}

test("a tela continua legível enquanto a prévia e o gráfico se atualizam", async ({ page }) => {
  let slow = false;
  await page.route(/\/api\/v1\/(preview|samples)/, async (route) => {
    if (slow) await new Promise((done) => setTimeout(done, 6_000));
    await route.continue().catch(() => undefined);
  });
  const [path, act] = acts["assistente-etapas"]!;
  await open(page, path);
  await act(page);
  await expect(page.getByText("Registro 1 de 20")).toBeVisible();
  slow = true;
  await page.getByLabel("Memória").fill("48h");
  await expect(page.getByText("Atualizando com o que você mudou.")).toBeVisible();
  await check(page);
  slow = false;
  await open(page, "/monitoring");
  slow = true;
  await page.getByText("6 horas", { exact: true }).click();
  await expect(page.locator("[data-stale]").first()).toBeVisible();
  // A cor do botão escolhido leva 150 ms para chegar.
  await page.waitForTimeout(400);
  await check(page);
});

for (const view of views) {
  test.describe(`acessibilidade no ${view.name}`, () => {
    test.use({ viewport: { width: view.width, height: view.height }, colorScheme: view.theme });
    for (const [name, path] of Object.entries({ ...pages, ...situations })) {
      test(name, async ({ page }) => {
        await open(page, path);
        await check(page);
      });
    }
    for (const [name, [path, act]] of Object.entries(acts)) {
      test(`${name}, depois do gesto`, async ({ page }) => {
        test.skip(name === "menu" && view.name !== "celular", "O botão do menu só existe na tela estreita.");
        await open(page, path);
        await act(page);
        await page.waitForTimeout(600);
        await check(page);
      });
    }
  });
}
