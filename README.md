<p align="center">
  <img src="web/public/mascot/calm.svg" alt="O Corti, o axolote do Pipedeck, calmo" width="180">
</p>

<h1 align="center">Pipedeck</h1>

<p align="center">Leva dados de uma entrada para uma saída, muda o que precisa no caminho e prova que tudo chegou.</p>

O Pipedeck cria e opera pipelines de dados pela tela. Ele é um programa só, em Rust.
Não precisa de Kafka, de JVM nem de Kubernetes. Em uma máquina, ele guarda tudo em um arquivo.

```
 entrada  ─►  etapas  ─►  saída
 Postgres     mascara CPF    BigQuery
 MySQL        filtra         Postgres
 Kafka        calcula        S3
```

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/pipeline-dark.webp">
  <img src="docs/images/pipeline-light.webp" alt="A página de um pipeline: a entrada, as etapas e a saída no topo, e a conta de cada registro lido embaixo. Os dados são de exemplo.">
</picture>

## Suba na sua máquina

Você precisa de Docker, com 4 GB de memória livres, e de Python 3.10.

```sh
make up
```

Na primeira vez, o Docker compila o Pipedeck, e isso demora. A construção usa até 15 GB de disco.
No fim, abra <http://localhost:8090> e entre com o usuário `admin` e a senha `pipedeck-dev`.

O ambiente traz uma loja de exemplo e três pipelines:

| Pipeline | Entrada | O que mostra |
|---|---|---|
| Loja em tempo real | Postgres | cada mudança chega em menos de um segundo, com o CPF mascarado |
| Loja toda madrugada | Postgres | uma cópia completa às 2 h, que também apaga o que saiu da loja |
| Entregas por SQL | MySQL | colunas escolhidas e calculadas por uma consulta |

| Comando | O que faz |
|---|---|
| `make verify` | muda as origens e compara com o destino, linha a linha |
| `make traffic` | muda a loja sem parar; `make traffic-off` para |
| `make seed ORDERS=5000` | insere mais pedidos na loja |
| `make up PROFILES=observabilidade` | sobe também Prometheus, Grafana e Jaeger |
| `make status`, `make logs` | mostra os contêineres e o log |
| `make down` | apaga o ambiente e os dados dele |

O guia do [ambiente local](docs/guides/local.md) lista os endereços, as senhas e os outros perfis.

## Conectores

Todos servem de entrada e de saída.

| Conector | Como entrada | Como saída |
|---|---|---|
| PostgreSQL, MySQL, Cloud SQL | contínuo, pelo log do banco, e batch | insere, atualiza e apaga |
| MongoDB | contínuo, por change streams, e batch | insere, atualiza e apaga |
| Apache Kafka | contínuo e batch | publica por transação |
| Amazon S3, Google Cloud Storage, Azure Blob | arquivos JSON Lines, CSV e Parquet | arquivos Parquet, JSON Lines e CSV |
| BigQuery | por uma coluna que só cresce, e batch | insere, atualiza e apaga |

O guia de [conectores](docs/guides/connectors.md) diz o que preparar em cada sistema.

## Garantias

* **Todo registro tem um fim.** Lidos = entregues + filtrados + duplicados + recusados. Se a conta não fecha, o pipeline para.
* **Nada se perde em uma queda.** O Pipedeck só avança a posição depois que o destino gravou os dados.
* **Nada se repete em um destino com transação.** Dados e posição vão juntos para PostgreSQL, MySQL, BigQuery, Kafka e MongoDB em replica set.
  A exceção é uma tabela sem chave que perde a conexão no meio da cópia: a tela avisa que algumas linhas podem se repetir.
* **Um valor não muda em silêncio.** O que não cabe no tipo vai para a fila de erros, com o motivo.

A tabela de [garantias por saída](docs/architecture.md#garantias) tem o caso de cada conector.

## O que ainda não foi provado

* Nenhum teste automático usa uma conta de nuvem de verdade. S3, Google Cloud Storage, Azure Blob e BigQuery passam por
  serviços compatíveis e simuladores.
* O Terraform passa pela validação e por um plano simulado. Ninguém ainda aplicou os módulos.
* O chart roda em um Kubernetes local, com troca de pods e atualização sem parar. Falta rodar em um EKS e em um GKE.
* As quedas do teste de ponta a ponta usam Postgres e MySQL como entrada e Postgres como saída.

## Instale

| Onde | Como |
|---|---|
| uma máquina | [o binário ou um contêiner](docs/guides/install.md) |
| Kubernetes | [o chart Helm](docs/guides/install.md#kubernetes) |
| AWS e Google Cloud | [Terraform para EKS, GKE, ECS Fargate e Cloud Run](docs/guides/cloud.md) |

## Documentação

| Para | Leia |
|---|---|
| criar e acompanhar um pipeline | [Pipelines](docs/guides/pipelines.md) |
| transformar os dados | [Etapas e SQL](docs/guides/steps.md) |
| resolver um erro agora | [Operação](docs/guides/operations.md) |
| cuidar de pessoas, perfis e tokens | [Administração](docs/guides/administration.md) |
| automatizar | [API](docs/api.md) |
| entender por dentro | [Arquitetura](docs/architecture.md) e [decisões](docs/adr/README.md) |
| mudar o código | [Contribuição](CONTRIBUTING.md) e [guia para agentes](AGENTS.md) |

## Licença

[Apache 2.0](LICENSE).
