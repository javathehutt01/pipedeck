#!/usr/bin/env python3
"""Cria e confere os pipelines de exemplo do ambiente local. Usa só a biblioteca padrão.

  scripts/demo.py setup    cadastra os conectores de entrada e de saída e três pipelines
  scripts/demo.py verify   muda as origens e compara com o destino, linha a linha

A conferência não usa a verificação do Pipedeck: ela refaz as etapas em SQL na origem e compara com o destino.
"""

import argparse
import os
import sys
import time

from client import PASSWORD, Api, Failure, Stack, compare, show, until_equal

LIVE, NIGHTLY, DELIVERIES = "Loja em tempo real", "Loja toda madrugada", "Entregas por SQL"

SHOP = {"host": "source", "port": "5432", "database": "loja", "user": "pipedeck", "sslmode": "disable"}
LOGISTICS = {"host": "source-mysql", "port": "3306", "database": "logistica", "user": "pipedeck", "tls": "disabled"}
ANALYTICS = {"host": "target", "port": "5432", "database": "analise", "user": "pipedeck", "sslmode": "disable"}

DELIVERIES_SQL = """SELECT id, pedido_id, transportadora_id, upper(situacao) AS situacao, peso_kg,
       CAST(peso_kg * 1000 AS BIGINT) AS peso_g, prevista_para, entregue_em, atualizado_em
FROM input"""


def step(id, kind, config, streams=()):
    return {"id": id, "kind": kind, "streams": list(streams), "config": config}


CUSTOMERS = ["public.clientes"]
STEPS = [
    step("limpa", "normalize", {"columns": {"nome": "trim", "email": "email"}}, CUSTOMERS),
    step("confere", "validate", {"rules": [{"column": "cpf", "rule": "cpf", "value": ""}]}, CUSTOMERS),
    step("protege", "mask", {"columns": ["cpf"], "method": "partial", "keep_last": 4}, CUSTOMERS),
]


def moment(column):
    """Uma hora em microssegundos, para comparar sem depender do formato nem do fuso."""
    return f"(extract(epoch from {column}) * 1000000)::bigint"


# O que o destino precisa ter, calculado direto na origem.
CUSTOMER = "id, {nome}, {cpf}, {email}, telefone, cidade, uf, " + moment("criado_em") + ", " + moment("atualizado_em")
WANT = {
    "clientes": "select " + CUSTOMER.format(nome="trim(nome)", cpf="repeat('*', length(cpf) - 4) || right(cpf, 4)", email="lower(trim(email))") + " from clientes",
    "produtos": f"select id, sku, nome, categoria, preco, estoque, ativo, {moment('atualizado_em')} from produtos",
    "pedidos": f"select id, cliente_id, situacao, canal, frete, observacao, {moment('criado_em')}, {moment('atualizado_em')} from pedidos",
    "itens": "select pedido_id, produto_id, quantidade, preco_unitario from itens",
}
GOT = WANT | {"clientes": "select " + CUSTOMER.format(nome="nome", cpf="cpf", email="email") + " from clientes"}
KEYS = {"itens": ["pedido_id", "produto_id"]}

DELIVERY_WANT = """select id, pedido_id, transportadora_id, upper(situacao), peso_kg, cast(peso_kg * 1000 as signed), prevista_para,
  cast(timestampdiff(microsecond, '1970-01-01', entregue_em) as signed), cast(timestampdiff(microsecond, '1970-01-01', atualizado_em) as signed) from entregas"""
DELIVERY_GOT = f"""select id, pedido_id, transportadora_id, situacao, peso_kg, peso_g, prevista_para,
  {moment("entregue_em")}, {moment("atualizado_em")} from entregas"""


def shop_tables(stack, names, suffix=""):
    return {n + suffix: (stack.source, WANT[n], f"{GOT[n]}{suffix}") for n in names}


def streams(names, suffix=""):
    return [{"source": f"public.{n}", "target": f"public.{n}{suffix}", "keys": KEYS.get(n, ["id"])} for n in names]


def setup(api, stack):
    print("Conectores")

    def connector(name, kind, role, config, secrets=PASSWORD):
        found = api.connector(name, kind, role, config, secrets)
        print(f"  {'entrada' if role == 'source' else 'saída  '}  {name}", flush=True)
        return found

    shop = connector("Loja (Postgres)", "postgres", "source", SHOP)
    logistics = connector("Logística (MySQL)", "mysql", "source", LOGISTICS)
    analytics = connector("Análises (Postgres)", "postgres", "destination", ANALYTICS)
    # Os perfis opcionais ganham um conector quando estão no ar.
    if stack.running("mongo"):
        connector("Avaliações (MongoDB)", "mongodb", "source", {"uri": "mongodb://mongo:27017/?replicaSet=rs0", "database": "loja"}, {})
    if stack.running("kafka"):
        connector("Eventos (Kafka)", "kafka", "destination", {"brokers": "kafka:9092"}, {})
    if stack.running("minio"):
        bucket = {"bucket": "pipedeck", "region": "us-east-1", "endpoint": "http://minio:9000", "access_key": "pipedeck"}
        connector("Arquivos (MinIO)", "s3", "destination", bucket, {"secret_key": "pipedeck-dev"})

    print("Pipelines")
    live = api.pipeline({
        "name": LIVE,
        "description": "Clientes, produtos, pedidos e itens, com o CPF mascarado. Cada mudança chega em segundos.",
        "source_id": shop, "destination_id": analytics, "streams": streams(WANT), "steps": STEPS, "sync": {"mode": "continuous"},
    })
    nightly = api.pipeline({
        "name": NIGHTLY,
        "description": "Uma cópia completa às 2 h, em tabelas separadas. O que saiu da loja também sai daqui.",
        "source_id": shop, "destination_id": analytics, "streams": streams(["clientes", "pedidos"], "_diario"), "steps": STEPS,
        "sync": {"mode": "batch", "schedule": "0 2 * * *", "timezone": "America/Sao_Paulo", "mirror_deletes": True},
    })
    deliveries = api.pipeline({
        "name": DELIVERIES,
        "description": "As entregas do MySQL, com colunas escolhidas e calculadas por uma consulta.",
        "source_id": logistics, "destination_id": analytics,
        "streams": [{"source": "entregas", "target": "public.entregas", "keys": ["id"]}],
        "steps": [step("consulta", "sql", {"sql": DELIVERIES_SQL})],
        "sync": {"mode": "continuous"},
    })
    for pipeline, name, phase in ((live, LIVE, "running"), (nightly, NIGHTLY, "idle"), (deliveries, DELIVERIES, "running")):
        status = api.wait(pipeline, name, lambda s: s["phase"] == phase)
        print(f"  {name}: {status['totals']['delivered']} registros entregues", flush=True)


def verify(api, stack):
    pipelines = {name: api.find_pipeline(name) for name in (LIVE, NIGHTLY, DELIVERIES)}
    if not all(pipelines.values()):
        raise Failure("os pipelines de exemplo não existem. Rode make up")
    if stack.running("traffic"):
        raise Failure("a loja está mudando sem parar. Rode make traffic-off antes de conferir")
    continuous = shop_tables(stack, WANT) | {"entregas": (stack.mysql, DELIVERY_WANT, DELIVERY_GOT)}
    batch = shop_tables(stack, ["clientes", "pedidos"], "_diario")

    print("Contínuo, como está")
    show(until_equal(stack, continuous)[0])

    print("Contínuo, depois de inserir, mudar e apagar nas duas origens")
    stack.source("call gera_movimento(500); call gera_movimento(500);")
    stack.mysql("call gera_movimento(200);")
    result, took = until_equal(stack, continuous)
    show(result)
    print(f"  tudo chegou em {took:.1f} s")

    print("Batch, antes da carga")
    result = compare(stack, batch)
    show(result)
    if all(d.equal for d in result):
        raise Failure("o batch já tem as mudanças sem uma carga nova. A comparação não provaria nada")

    print("Batch, depois da carga")
    nightly = pipelines[NIGHTLY]["id"]
    before = api.status(nightly)["load"]["number"]
    api.call("POST", f"/pipelines/{nightly}/run")
    status = api.wait(nightly, NIGHTLY, lambda s: s["phase"] == "idle" and s["load"]["number"] > before and s["load"]["state"] != "running")
    if status["load"]["state"] != "done":
        raise Failure(f"a carga não terminou bem: {status['load']['message']}")
    show(until_equal(stack, batch, 30)[0])
    print(f"  a limpeza apagou {status['load']['removed'] or 0} linhas que saíram da loja")

    for pipeline in pipelines.values():
        api.balance(pipeline["id"])
    print("Origem e destino iguais, e a conta dos três pipelines fecha.")


def main():
    parser = argparse.ArgumentParser(description="Cria e confere os pipelines de exemplo.")
    parser.add_argument("command", choices=["setup", "verify"])
    parser.add_argument("--url", default=os.environ.get("PIPEDECK_URL", f"http://localhost:{os.environ.get('PIPEDECK_PORT', '8090')}"))
    args = parser.parse_args()
    api, stack = Api(args.url), Stack()
    login = api.sign_in()
    began = time.time()
    {"setup": setup, "verify": verify}[args.command](api, stack)
    print(f"Terminou em {time.time() - began:.0f} s.")
    if args.command == "setup":
        # A senha que a pessoa escolheu não vai para a tela.
        password = "de PIPEDECK_ADMIN_PASSWORD" if os.environ.get("PIPEDECK_ADMIN_PASSWORD") else "pipedeck-dev"
        print(f"\nAbra {args.url} e entre com o usuário {login} e a senha {password}.")


if __name__ == "__main__":
    try:
        main()
    except Failure as failure:
        sys.exit(f"erro: {failure}")
