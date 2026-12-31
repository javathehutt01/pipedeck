# Ambiente local

O `make up` sobe o Pipedeck e os bancos de exemplo em contêineres. Toda porta abre só na sua máquina.
As senhas são públicas e só servem aqui.

| Serviço | O que é | Endereço | Usuário e senha |
|---|---|---|---|
| `pipedeck` | o servidor, a tela e um worker | <http://localhost:8090> | `admin`, `pipedeck-dev` |
| `source` | a loja, em Postgres: `clientes`, `produtos`, `pedidos` e `itens` | `localhost:15432`, banco `loja` | `loja`, `loja` |
| `source-mysql` | as entregas da loja, em MySQL | `localhost:13306`, banco `logistica` | `root`, `logistica` |
| `target` | o banco de análises, em Postgres | `localhost:15433`, banco `analise` | `analise`, `analise` |
| `state` | cadastros, posições e histórico do Pipedeck | só na rede do Docker | `pipedeck`, `pipedeck` |

Dentro da tela, use o nome do serviço como endereço. Por exemplo, `source` na porta 5432.
Os conectores de exemplo entram nos bancos com o usuário `pipedeck` e a senha `pipedeck`.

## Perfis

Um perfil sobe serviços a mais. Separe os nomes com vírgula:

```sh
make up PROFILES=kafka,observabilidade
```

| Perfil | O que sobe | Endereço |
|---|---|---|
| `trafego` | mudanças sem parar na loja | nenhum |
| `kafka` | um broker | `127.0.0.1:19092`; dentro da tela, `kafka:9092` |
| `arquivos` | MinIO, compatível com o S3, com o bucket `pipedeck` | <http://localhost:19001>, `pipedeck` e `pipedeck-dev` |
| `mongo` | MongoDB em replica set, com 500 avaliações | `localhost:17017` |
| `observabilidade` | Prometheus, Grafana e Jaeger | <http://localhost:19090>, <http://localhost:13000> e <http://localhost:16686> |

Com `kafka`, `arquivos` ou `mongo`, o `make up` também cria um conector para o serviço.

## Portas e memória

Cada porta e o limite de memória do Pipedeck vêm de uma variável. Por exemplo:

```sh
PIPEDECK_PORT=8091 PIPEDECK_MEMORY=2g make up
```

As outras são `SOURCE_PORT`, `SOURCE_MYSQL_PORT`, `TARGET_PORT`, `KAFKA_PORT`, `MINIO_PORT`, `MINIO_CONSOLE_PORT`,
`MONGO_PORT`, `PROMETHEUS_PORT`, `GRAFANA_PORT` e `JAEGER_PORT`.

A compilação dentro do Docker usa muita memória. Se ela cair, limite as tarefas com `CARGO_BUILD_JOBS=2 make up`.
Para não compilar, use uma imagem publicada: `PIPEDECK_IMAGE=ghcr.io/javathehutt01/pipedeck:VERSAO docker compose up -d --no-build`.

## Provar

`make verify` insere, muda e apaga linhas nas duas origens. Depois ele compara cada linha com o destino.
A comparação não usa o Pipedeck: ela refaz as etapas em SQL na origem.

`make e2e` derruba o que puder cair e confere que nada falta e nada sobra. Ele usa outro projeto do Docker,
na porta 18090, e não toca nos dados do `make up`.

| Cenário | O que cai |
|---|---|
| `copia` | o servidor e os workers, com `kill -9`, no meio da cópia inicial |
| `seguimento` | os mesmos, três vezes, com a origem mudando |
| `worker` | só o worker que tem o pipeline; o outro assume |
| `congelado` | um worker congela, perde a posse e acorda |
| `destino`, `estado`, `origem` | cada um dos bancos |
| `recusados` | nada; o teste conserta, reenvia e confere o registro superado |
| `lote` | o servidor e os workers, no meio de uma carga batch |
| `refeita` | o slot do Postgres some, e a queda vem no meio da carga nova |
| `mysql` | o servidor e os workers, com o MySQL como entrada |

Para rodar só alguns, use `make e2e ONLY=copia,estado`. O resultado fica em `dist/e2e/result.json`.

`make kind` instala o chart em um Kubernetes de verdade, dentro do Docker. Ele precisa de `kind`, `kubectl` e `helm`.
O cluster é novo, tem um kubeconfig só dele e some no fim. O teste faz quatro coisas e compara cada linha:

1. Instala dois servidores e dois workers, com o estado em um Postgres.
2. Apaga à força o pod que tem o pipeline, com a origem mudando.
3. Troca todos os pods em uma atualização e confere que a API não para de responder.
4. Instala um pod só, com SQLite em um volume, apaga o pod e confere que os cadastros voltam.
