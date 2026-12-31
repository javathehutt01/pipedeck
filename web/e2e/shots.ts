// Tira a captura de cada página no claro, no escuro e a 390 px. O servidor falso precisa estar de pé.
// Uso: SHOTS=/pasta node e2e/shots.ts [expressão para o nome]
import { mkdirSync } from "node:fs";
import { chromium } from "@playwright/test";
import { acts, pages, situations } from "./pages.ts";

const base = process.env.PIPEDECK_URL ?? "http://127.0.0.1:5199";
const out = process.env.SHOTS ?? "test-results/capturas";
const only = new RegExp(process.argv[2] ?? "");
mkdirSync(out, { recursive: true });

const views = [
  { name: "claro", theme: "light", width: 1440, height: 900 },
  { name: "escuro", theme: "dark", width: 1440, height: 900 },
  { name: "celular", theme: "light", width: 390, height: 844 },
] as const;
const scenes: Record<string, string> = { ...pages, ...situations };
for (const [name, [path]] of Object.entries(acts)) scenes[name] = path;

const jobs = views.flatMap((view) => Object.entries(scenes).map(([name, path]) => ({ view, name, path }))).filter(({ view, name }) => only.test(`${name}-${view.name}`));
const browser = await chromium.launch();

async function shoot({ view, name, path }: (typeof jobs)[number]) {
  const context = await browser.newContext({ viewport: view, locale: "pt-BR", timezoneId: "America/Sao_Paulo", colorScheme: view.theme, reducedMotion: "reduce" });
  const page = await context.newPage();
  page.setDefaultTimeout(8_000);
  // Sem sessão, o 401 é a resposta esperada. No cenário de falha, os erros também são.
  page.on("console", (m) => m.type() === "error" && !m.text().includes("401") && !name.startsWith("falha") && console.log(`${name}-${view.name}: ${m.text()}`));
  page.on("pageerror", (e) => console.log(`${name}-${view.name}: ${e.message}`));
  await page.goto(base + path + (path.includes("cenario") ? "" : `${path.includes("?") ? "&" : "?"}cenario=normal`));
  await page.waitForLoadState("load");
  await page.waitForFunction(() => document.querySelector("#main, .sign-in") && !document.querySelector(".loading, .splash"), undefined, { timeout: 15_000 }).catch(() => console.log(`${name}-${view.name}: ainda carrega`));
  if (acts[name]) {
    await acts[name][1](page).catch((e: Error) => console.log(`${name}-${view.name}: ${e.message.split("\n").slice(0, 3).join(" ")}`));
    await page.waitForTimeout(1200);
  }
  await page.waitForTimeout(400);
  // A janela cresce até caber tudo. Assim o menu e a barra do assistente saem no lugar certo.
  const tall = await page.evaluate(() => document.documentElement.scrollHeight);
  await page.setViewportSize({ width: view.width, height: Math.max(view.height, tall) });
  await page.waitForTimeout(250);
  const wide = await page.evaluate(() => document.documentElement.scrollWidth - innerWidth);
  if (wide > 0) console.log(`${name}-${view.name}: passa ${wide}px da largura`);
  await page.screenshot({ path: `${out}/${name}-${view.name}.png` });
  await context.close();
}

// Quatro páginas por vez: rápido, sem disputar o processador a ponto de mudar a captura.
await Promise.all(Array.from({ length: 4 }, async () => {
  for (let job = jobs.shift(); job; job = jobs.shift()) await shoot(job);
}));
await browser.close();
