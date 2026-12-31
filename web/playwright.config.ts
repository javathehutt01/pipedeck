import { defineConfig } from "@playwright/test";

// Outra porta deixa duas cópias do projeto testarem ao mesmo tempo.
const port = Number(process.env.UI_PORT ?? 5199);

export default defineConfig({
  testDir: "e2e",
  // As capturas ficam ao lado. O Playwright apaga a pasta dele a cada vez.
  outputDir: "test-results/playwright",
  fullyParallel: true,
  forbidOnly: !!process.env.CI,
  retries: 0,
  workers: process.env.CI ? 2 : 3,
  timeout: 60_000,
  expect: { timeout: 15_000 },
  reporter: [["list"]],
  use: { baseURL: `http://127.0.0.1:${port}`, locale: "pt-BR", timezoneId: "America/Sao_Paulo", viewport: { width: 1440, height: 900 }, reducedMotion: "reduce", trace: "retain-on-failure" },
  webServer: { command: "node mock/serve.ts", env: { PORT: String(port) }, url: `http://127.0.0.1:${port}`, reuseExistingServer: !process.env.CI },
});
