// Serve o pacote pronto com o servidor falso e com o CSP do servidor de verdade. Os testes usam este programa.
import { existsSync, readFileSync } from "node:fs";
import { createServer } from "node:http";
import { extname, join, normalize } from "node:path";
import { handle, openPage } from "./server.ts";

const dist = join(import.meta.dirname, "..", "dist");
const port = Number(process.env.PORT ?? 5199);
const types: Record<string, string> = { ".html": "text/html; charset=utf-8", ".js": "text/javascript", ".css": "text/css", ".svg": "image/svg+xml", ".woff2": "font/woff2", ".png": "image/png", ".ico": "image/x-icon" };
export const csp = "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; font-src 'self'; connect-src 'self'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'";

createServer((req, res) => {
  const path = new URL(req.url ?? "/", "http://mock").pathname;
  res.setHeader("Content-Security-Policy", csp);
  if (path.startsWith("/api/")) return void handle(req, res);
  const file = join(dist, normalize(path));
  const found = path !== "/" && file.startsWith(dist) && existsSync(file) && extname(file) !== "";
  if (!found && extname(path) !== "") return res.writeHead(404).end();
  if (!found) openPage(req, res);
  const target = found ? file : join(dist, "index.html");
  res.setHeader("Content-Type", types[extname(target)] ?? "application/octet-stream");
  res.end(readFileSync(target));
}).listen(port, "127.0.0.1", () => console.log(`Pipedeck falso em http://127.0.0.1:${port}`));
