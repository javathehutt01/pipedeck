"""O que demo.py e e2e.py dividem: a API do Pipedeck, os contêineres do compose e a comparação dos dois lados.

Usa só a biblioteca padrão, para rodar em qualquer máquina com Docker e Python 3.10.
"""

import collections
import http.client
import http.cookiejar
import json
import os
import pathlib
import subprocess
import time
import urllib.error
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parent.parent
PASSWORD = {"password": "pipedeck"}  # a mesma nos três bancos de exemplo


class Failure(Exception):
    """Algo que a pessoa precisa ler. O programa mostra a frase e sai com erro."""


class Api:
    def __init__(self, base):
        self.base = base.rstrip("/")
        jar = http.cookiejar.CookieJar()
        # Sem proxy: uma variável http_proxy da máquina levaria a senha para fora.
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), urllib.request.HTTPCookieProcessor(jar))

    def call(self, method, path, body=None, timeout=60):
        data = None if body is None else json.dumps(body).encode()
        headers = {"Content-Type": "application/json", "X-Pipedeck": "1"}
        req = urllib.request.Request(f"{self.base}/api/v1{path}", data, headers, method=method)
        try:
            with self.opener.open(req, timeout=timeout) as res:
                raw = res.read()
        except urllib.error.HTTPError as err:
            raw = err.read()
            try:
                error = json.loads(raw)
                parts = [error["message"], *error.get("fields", {}).values(), error.get("fix") or ""]
                message = " ".join(dict.fromkeys(p for p in parts if p))
            except (ValueError, KeyError, TypeError):
                message = raw.decode(errors="replace")[:300]
            raise Failure(f"{method} {path} devolveu {err.code}: {message}") from None
        return json.loads(raw) if raw.strip() else None

    def sign_in(self, limit=60):
        """Entra com a conta do ambiente. Espera o servidor, que pode estar subindo."""
        login = os.environ.get("PIPEDECK_ADMIN_LOGIN", "admin")
        body = {"login": login, "password": os.environ.get("PIPEDECK_ADMIN_PASSWORD", "pipedeck-dev")}
        self.retry(lambda: self.call("POST", "/login", body), limit)
        return login

    def retry(self, action, limit=60):
        """Repete enquanto o servidor não responde. Um erro que ele mesmo devolve sai na hora."""
        end = time.time() + limit
        while True:
            try:
                return action()
            except (urllib.error.URLError, http.client.HTTPException, ConnectionError, TimeoutError) as err:
                if time.time() > end:
                    raise Failure(f"o servidor não responde em {self.base}: {err}") from None
                time.sleep(1)

    def connector(self, name, kind, role, config, secrets):
        """Cria o conector, se ele não existe, e testa a conexão."""
        found = next((c for c in self.call("GET", f"/connectors?role={role}") if c["name"] == name), None)
        if not found:
            body = {"name": name, "kind": kind, "role": role, "config": config, "secrets": secrets}
            found = self.call("POST", "/connectors", body)
        result = self.call("POST", f"/connectors/{found['id']}/test")
        if not result["ok"]:
            problems = " ".join(f"{c['name']}: {c['message']} {c.get('fix') or ''}" for c in result["checks"] if c["state"] == "failed")
            raise Failure(f"o conector {name} não passou no teste. {problems}")
        return found["id"]

    def find_pipeline(self, name):
        return next((p for p in self.call("GET", "/pipelines") if p["spec"]["name"] == name), None)

    def pipeline(self, spec):
        """Cria e inicia o pipeline, se ele não existe. Antes, mostra o que a conferência achou."""
        found = self.find_pipeline(spec["name"])
        if found:
            return found["id"]
        report = self.call("POST", "/pipelines/validate", spec, timeout=120)
        if not report["ok"]:
            problems = " ".join(f"{c['name']}: {c['message']} {c.get('fix') or ''}" for c in report["checks"] if c["state"] == "failed")
            raise Failure(f"o pipeline {spec['name']} não passou na conferência. {problems}")
        return self.call("POST", "/pipelines", {"spec": spec, "start": True})["id"]

    def status(self, pipeline):
        return self.call("GET", f"/pipelines/{pipeline}")["status"]

    def wait(self, pipeline, what, ready, limit=300, every=1.0):
        """Espera uma condição sobre a situação do pipeline. Um pipeline com erro encerra a espera."""
        end, last = time.time() + limit, None
        while time.time() < end:
            status = self.retry(lambda: self.status(pipeline))
            if ready(status):
                return status
            if status["phase"] == "failed":
                raise Failure(f"{what}: o pipeline parou. {status['message']} {status.get('fix') or ''}")
            last = f"{status['phase']} {status['message']}".strip()
            time.sleep(every)
        raise Failure(f"{what} passou de {limit} s. Última situação: {last}")

    def balance(self, pipeline):
        """Confere se todo registro lido tem um fim: entregue, filtrado, duplicado ou recusado."""
        totals = self.status(pipeline)["totals"]
        explained = sum(totals[k] for k in ("delivered", "filtered", "duplicated", "rejected"))
        if totals["read"] != explained:
            raise Failure(f"a conta não fecha: {totals['read']} lidos e {explained} explicados")
        return totals


class Stack:
    """Os contêineres de um projeto do compose."""

    def __init__(self, project="pipedeck", files=("compose.yaml",), env=None):
        self.base = ["docker", "compose", "--project-name", project]
        for name in files:
            self.base += ["--file", str(ROOT / name)]
        self.env = os.environ | (env or {})

    def run(self, *args, stdin=None, check=True, timeout=600):
        res = subprocess.run([*self.base, *args], input=stdin, text=True, capture_output=True, env=self.env, cwd=ROOT, timeout=timeout)
        if check and res.returncode:
            raise Failure(f"docker compose {args[0]} falhou: {res.stderr.strip()[-600:]}")
        return res

    def running(self, service):
        return bool(self.run("ps", "--quiet", "--status", "running", service, check=False).stdout.strip())

    def psql(self, service, user, query):
        """Roda SQL como dono do banco. As colunas saem separadas por tabulação."""
        args = ("exec", "-T", "-e", "PGTZ=UTC", service, "psql", "-U", user, "-d", user, "-v", "ON_ERROR_STOP=1", "-AtqF", "\t", "-P", "null=NULL")
        return self.run(*args, stdin=query).stdout

    def source(self, query):
        return self.psql("source", "loja", query)

    def target(self, query):
        return self.psql("target", "analise", query)

    def mysql(self, query):
        args = ("exec", "-T", "-e", "MYSQL_PWD=logistica", "source-mysql", "mysql", "-uroot", "--default-character-set=utf8mb4", "-N", "--batch", "--raw", "logistica")
        return self.run(*args, stdin=f"set time_zone = '+00:00';\n{query}").stdout


def rows(text):
    return collections.Counter(line for line in text.split("\n") if line)


class Difference:
    """O resultado de comparar uma tabela, linha a linha. Uma linha repetida conta como diferença."""

    def __init__(self, table, want, got):
        self.table, self.want, self.got = table, want.total(), got.total()
        self.missing, self.extra = want - got, got - want

    @property
    def equal(self):
        return not self.missing and not self.extra

    def __str__(self):
        text = f"  {self.table:<20} origem {self.want:>8}   destino {self.got:>8}   "
        if self.equal:
            return text + "iguais"
        keys = lambda lines: ", ".join(sorted({line.split("\t")[0] for line in lines})[:5])
        return text + f"DIFERENTES: faltam {self.missing.total()} [{keys(self.missing)}], sobram {self.extra.total()} [{keys(self.extra)}]"


def compare(stack, tables):
    """Lê os dois lados de cada tabela: `{destino: (como ler a origem, consulta da origem, consulta do destino)}`."""
    out = []
    for table, (read, want, got) in tables.items():
        try:
            actual = rows(stack.target(got))
        except Failure as err:
            if "does not exist" not in str(err):
                raise
            actual = rows("")  # o Pipedeck ainda não criou a tabela
        out.append(Difference(table, rows(read(want)), actual))
    return out


def until_equal(stack, tables, limit=180, every=1.0):
    """Compara até os dois lados ficarem iguais. Devolve o resultado e o tempo que levou."""
    began = time.time()
    while True:
        result = compare(stack, tables)
        if all(d.equal for d in result):
            return result, time.time() - began
        if time.time() - began > limit:
            raise Failure(f"origem e destino seguem diferentes depois de {limit} s\n" + "\n".join(map(str, result)))
        time.sleep(every)


def show(result):
    for difference in result:
        print(difference, flush=True)
