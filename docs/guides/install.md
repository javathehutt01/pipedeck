# Instalação

O Pipedeck é um binário só. Ele guarda cadastros, posições e histórico em um SQLite ou em um Postgres.

| | SQLite | Postgres |
|---|---|---|
| Para | uma máquina | nuvem e várias réplicas |
| Processos | um, com servidor e worker juntos | servidores e workers, quantos você quiser |
| Se a máquina cair | os pipelines esperam ela voltar | outro worker assume em até 15 s |
| O que guardar | a pasta de dados | o banco e a chave mestra |

Para AWS e Google Cloud, siga o guia de [nuvem](cloud.md).

O projeto ainda não publica imagem nem binário. Monte o seu a partir do repositório:

```sh
git clone https://github.com/javathehutt01/pipedeck.git
cd pipedeck
```

## Um contêiner

```sh
docker build -t pipedeck:local .
docker run -d --name pipedeck --restart unless-stopped \
  -p 127.0.0.1:8090:8090 -v pipedeck:/data pipedeck:local
docker logs pipedeck
```

A primeira construção demora e usa até 15 GB de disco. Se faltar memória, acrescente `--build-arg CARGO_BUILD_JOBS=2`.

1. Abra <http://localhost:8090>.
2. Copie do log o código do primeiro acesso.
3. Crie a primeira conta. Ela é admin.

O volume `pipedeck` guarda tudo, também a chave mestra.

## O binário

1. Instale o Rust, o Node e as bibliotecas da [página de contribuição](../../CONTRIBUTING.md#prepare-a-máquina).
2. Compile com `make build`. A tela vai dentro do binário.
3. Execute:

   ```sh
   PIPEDECK_DATA_DIR=/var/lib/pipedeck target/release/pipedeck
   ```

Você pode copiar o binário para outra máquina com o mesmo sistema e a mesma arquitetura.
Nesse modo, o servidor só aceita pedidos da própria máquina. Para outro uso, mude `PIPEDECK_LISTEN` e ponha um proxy com TLS na frente.

## Kubernetes

Publique a imagem em um registro que o cluster lê:

```sh
make publish REGISTRY=ghcr.io/sua-empresa TAG=v1
```

O comando compila para a arquitetura da sua máquina. O guia de [nuvem](cloud.md#2-publique-a-imagem) mostra como trocar.

Para testar em um cluster, com um pod e um SQLite em um volume:

```sh
helm install pipedeck deploy/chart --namespace pipedeck --create-namespace \
  --set image.repository=ghcr.io/sua-empresa/pipedeck,image.tag=v1
```

O Helm mostra como abrir a tela e onde ler o código do primeiro acesso.

### Com réplicas

Crie um Secret com quatro chaves e use `state=postgres`:

| Chave | Conteúdo |
|---|---|
| `database-url` | `postgres://usuario:senha@host:5432/pipedeck?sslmode=require` |
| `master-key` | 32 bytes em base64: `openssl rand -base64 32` |
| `admin-login`, `admin-password` | a primeira conta |

```sh
helm install pipedeck deploy/chart --namespace pipedeck --create-namespace \
  --set image.repository=ghcr.io/sua-empresa/pipedeck,image.tag=v1 \
  --set state=postgres,secret.existingSecret=pipedeck
```

Se o seu Secret não tem a primeira conta, acrescente `secret.hasAdmin=false`. O servidor escreve um código no log.
O Secret pode vir do External Secrets ou de outro cofre. O chart só lê.

O `make deploy` cria o Secret e instala. O guia de [nuvem](cloud.md#3-instale) mostra as variáveis.

### Valores mais usados

| Valor | Padrão | Para que serve |
|---|---|---|
| `server.replicas`, `worker.replicas` | 2 e 2 | processos, com `state=postgres` |
| `worker.capacity` | 8 | pipelines ao mesmo tempo em cada worker |
| `worker.autoscaling.enabled` | desligado | muda o número de workers conforme a CPU |
| `ingress.enabled`, `gateway.enabled` | desligados | endereço público, por Ingress ou por Gateway API |
| `trustedProxies` | redes privadas, com endereço público | de quem o servidor aceita o endereço de quem pede |
| `networkPolicy.egress` | sem limite | aonde os conectores podem chegar |
| `serviceMonitor`, `prometheusRule`, `dashboard` | desligados | métricas, alertas e painel |
| `otlpEndpoint` | vazio | coletor de rastros por OTLP HTTP |

O arquivo [`values.yaml`](../../deploy/chart/values.yaml) explica todos.

## Endereço público

Use HTTPS na frente do servidor. Fora de `localhost`, o cookie de sessão só anda em conexão cifrada.

* Informe a rede do proxy em `PIPEDECK_TRUSTED_PROXIES`. Sem isso, todas as pessoas dividem o mesmo limite de tentativas de senha.
* A tela recebe os eventos por uma resposta que fica aberta. Se o seu proxy corta conexões sem dados, use 60 s ou mais.

## Configuração

| Variável | Padrão | Para que serve |
|---|---|---|
| `PIPEDECK_DATABASE_URL` | um SQLite na pasta de dados | endereço do estado: `postgres://...` |
| `PIPEDECK_MASTER_KEY` | um arquivo na pasta de dados | cifra as credenciais: 32 bytes em base64 |
| `PIPEDECK_ACCEPT_MASTER_KEY` | nenhum | aceita outra chave mestra, quando a antiga se perdeu |
| `PIPEDECK_DATA_DIR` | uma pasta local; na imagem, `/data` | pasta do SQLite e da chave |
| `PIPEDECK_LISTEN` | `127.0.0.1:8090`; na imagem, `0.0.0.0:8090` | tela e API |
| `PIPEDECK_METRICS_LISTEN` | desligado; na imagem, `0.0.0.0:9090` | métricas e saúde em uma porta separada |
| `PIPEDECK_WORKER_CAPACITY` | definido pelo programa | pipelines ao mesmo tempo |
| `PIPEDECK_ADMIN_LOGIN`, `PIPEDECK_ADMIN_PASSWORD` | nenhum | criam a primeira conta em uma instalação nova |
| `PIPEDECK_TRUSTED_PROXIES` | nenhum | redes dos proxies, como `10.0.0.0/8` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | nenhum | coletor dos rastros |
| `RUST_LOG` | `info` | detalhe do log |

Rode `pipedeck --help` para ver cada opção com o padrão da sua versão.

## Chave mestra

O Pipedeck cifra as credenciais dos conectores com a chave mestra.
Sem a variável, ele cria um arquivo na pasta de dados, com permissão `0600`.

**Atenção:** sem essa chave, ninguém abre as credenciais. Guarde uma cópia em um cofre, longe da cópia do banco.
Todos os servidores e workers precisam da mesma chave.

O banco de estado guarda uma impressão da chave, que não serve para descobrir a chave.
Se a chave de um processo é outra, ele não sobe e mostra o motivo. Um banco de uma versão antiga ganha a impressão na primeira partida.

### Quando a chave se perdeu

Procure antes a cópia da chave. Com a chave antiga de volta, nada muda.

Sem ela, os segredos guardados não abrem mais. Troque a chave assim:

1. Pare todos os servidores e workers.
2. Ponha a chave nova em `PIPEDECK_MASTER_KEY`, ou apague o arquivo `master.key` para o Pipedeck criar outro.
3. Suba um servidor. Ele para, e o erro mostra um código.
4. Defina `PIPEDECK_ACCEPT_MASTER_KEY` com esse código e suba tudo de novo.
5. Abra cada conector e digite os segredos dele de novo.
6. Tire a variável. O código só vale para essa chave.

**Atenção:** a máscara `hmac` usa a chave mestra. Com outra chave, o mesmo valor gera um resultado diferente.
Os registros que já estão no destino não casam com os novos. Se você cruza dados por essa coluna, faça uma carga nova.

## Cópia de segurança

* **Postgres:** use a cópia do próprio banco.
* **SQLite:** pare o Pipedeck e copie a pasta de dados inteira.

O estado guarda a posição de cada pipeline. Em uma saída com transação, o destino também guarda, e o Pipedeck usa a mais nova.
Para voltar uma cópia, siga [Restaurar uma cópia do estado](operations.md#restaurar-uma-cópia-do-estado).

## Atualizar

1. Faça uma cópia do estado.
2. Troque a versão da imagem, do binário ou do chart.
3. Confira a Visão geral.

O processo antigo entrega o que está em andamento antes de sair. Os pipelines param por alguns segundos e seguem da mesma posição.
Com réplicas, troque servidores e workers para a mesma versão.
