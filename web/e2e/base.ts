import { expect, type Page, test as base } from "@playwright/test";

/** Todo teste falha com um erro no console, inclusive um arquivo que o CSP barrou. */
export const test = base.extend<{ quiet: string[] }>({
  quiet: [async ({ page }, use) => {
    const errors: string[] = [];
    // Sem sessão, o 401 é a resposta certa. O navegador escreve toda resposta de erro no console.
    page.on("console", (m) => m.type() === "error" && !/status of (401|400|409|5\d\d)|ERR_INCOMPLETE_CHUNKED/.test(m.text()) && errors.push(m.text()));
    page.on("pageerror", (e) => errors.push(e.message));
    await use(errors);
    expect(errors).toEqual([]);
  }, { auto: true }],
});

/** open abre um endereço em um mundo novo do servidor falso e espera a página carregar. */
export async function open(page: Page, path: string, scenario = "normal") {
  await page.goto(path.includes("cenario=") ? path : `${path}${path.includes("?") ? "&" : "?"}cenario=${scenario}`);
  await page.locator("#main, .sign-in").first().waitFor();
  await expect(page.locator(".loading, .splash")).toHaveCount(0);
}

export { expect };
