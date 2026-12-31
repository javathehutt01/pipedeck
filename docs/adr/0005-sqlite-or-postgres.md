# 0005. Estado em SQLite ou em Postgres

* **Status:** aceito
* **Data:** 2026-12-30

## Contexto

Quem testa ou usa uma máquina não quer cuidar de um banco. Quem usa a nuvem não pode depender de um disco.

## Decisão

Sem configuração, o estado é um SQLite na pasta de dados, para um processo só.
Com `PIPEDECK_DATABASE_URL`, o estado é um Postgres, para vários servidores e workers.
As consultas são as mesmas nos dois. Os testes do estado rodam contra os dois.

## Alternativas

* **Só Postgres.** O primeiro uso ficaria mais longo.
* **Um banco embutido e replicado, como Raft próprio.** Muito código para um problema que o Postgres já resolve.

## Consequências

* As consultas usam só o que os dois bancos têm em comum.
* Não há mudança automática de SQLite para Postgres. A pessoa cadastra de novo.
* O Postgres é a parte que não pode cair. Se ele cai, os workers param antes de a posse vencer, e voltam com ele.
