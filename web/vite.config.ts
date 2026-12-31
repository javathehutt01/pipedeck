import react from "@vitejs/plugin-react";
import type { Plugin } from "vite";
import { defineConfig } from "vitest/config";

// Sem PIPEDECK_URL, o desenvolvimento usa o servidor falso. Ele não entra no pacote final.
const api = process.env.PIPEDECK_URL;

function mock(): Plugin {
  return {
    name: "pipedeck-mock",
    apply: "serve",
    async configureServer(server) {
      const { handle, openPage } = await import("./mock/server.ts");
      server.middlewares.use((req, res, next) => {
        if (req.url?.startsWith("/api/")) return void handle(req, res);
        if (req.headers.accept?.includes("text/html")) openPage(req, res);
        next();
      });
    },
  };
}

export default defineConfig({
  plugins: [react(), ...(api || process.env.VITEST ? [] : [mock()])],
  // O CSP do servidor só aceita arquivo próprio. Nada pode virar `data:`.
  build: { outDir: "dist", emptyOutDir: true, assetsInlineLimit: 0, target: "es2023" },
  server: { port: 5199, strictPort: true, proxy: api ? { "/api": { target: api, changeOrigin: true } } : undefined },
  // Só o teste de um componente precisa do jsdom, e ele pede no topo do arquivo.
  test: { include: ["{src,mock}/**/*.test.{ts,tsx}"], maxWorkers: 3 },
});
