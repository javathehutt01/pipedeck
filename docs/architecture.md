# Arquitetura

O Pipedeck leva dados de um conector de **entrada** para um conector de **saída** e aplica **etapas** no caminho.
Ele é um programa só, em Rust. Não usa Kafka Connect, JVM nem outro serviço obrigatório.

```
 navegador ──► pipedeck server ──┐
                                 ├──► estado: SQLite (um processo) ou Postgres (vários)
              pipedeck worker ───┘
                    │
   entrada ─► [Source] ─► etapas (DataFusion) ─► [Destination] ─► saída
                    ▲                                  │
                    └────── posição confirmada ◄───────┘
```

## Processos

| Comando | O que faz |
|---|---|
| `pipedeck` | servidor e worker no mesmo processo; é o padrão em uma máquina |
| `pipedeck server` | API, tela, agenda e supervisão; aceita várias réplicas |
| `pipedeck worker` | só executa pipelines; aceita várias réplicas |

O worker não recebe conexões, além da porta de métricas. Ele pega trabalho no banco de estado:

1. Cada worker anota um sinal de vida a cada 2 s.
2. Um pipeline que deveria rodar e não tem dono vai para o worker com mais vagas livres.
3. A posse tem prazo de 15 s e um número, o `epoch`. O worker renova a posse enquanto trabalha.
4. Um worker que perde a posse para. Se ele tentar gravar, o estado e o destino recusam pelo `epoch`.

Uma réplica do servidor comanda a agenda por vez. Ela também usa uma posse com prazo.

## Crates

| Crate | O que tem | Depende de |
|---|---|---|
| `core` | modelo, contratos, lotes, JSON exato | Arrow |
| `engine` | etapas, execução, prévia e verificação | `core`, DataFusion |
| `postgres`, `mysql`, `mongodb`, `kafka`, `object`, `bigquery` | um `Driver` cada | `core` |
| `server` | estado, acesso, API, agenda, supervisor, observabilidade | `core`, `engine` |
| `pipedeck` | o programa: linha de comando e registro dos conectores | todos |

Um conector não conhece o motor, o servidor nem outro conector.

## O caminho de um registro

1. A `Source` lê e monta lotes do Arrow. Cada `SourceUnit` leva a posição depois dele.
2. O motor aplica as etapas em paralelo e mantém a ordem.
3. O motor junta passos até o tamanho que rende mais no destino.
4. O motor guarda no estado os registros recusados, ainda invisíveis.
5. O `Destination` grava os dados. Quando ele tem transação, a posição e as contas vão na mesma.
6. O motor confirma a posição, as contas e os recusados no estado.
7. A `Source` recebe a posição confirmada e só então libera o log da origem.

Uma queda entre os passos 5 e 6 não repete nada em um destino com transação: ao voltar, o motor lê a posição que o
destino gravou e usa a mais nova.

## Garantias

| Saída | Garantia |
|---|---|
| PostgreSQL, MySQL, Cloud SQL | exatamente uma vez: dados e posição na mesma transação |
| Kafka | exatamente uma vez, para quem lê com `read_committed` |
| MongoDB em replica set | exatamente uma vez por transação |
| BigQuery | exatamente uma vez, com chave ou sem chave: dados e posição na mesma transação |
| S3, GCS, Azure Blob | exatamente uma vez: o controle em `_pipedeck/` diz quais entregas valem, e uma volta apaga as outras |

A conta sempre fecha: `lidos = entregues + filtrados + duplicados + recusados`. Uma diferença para o pipeline.

## Contínuo e batch

* **Contínuo:** copia o que existe e depois segue as mudanças. Bancos usam o log (CDC). Kafka, arquivos e BigQuery
  leem o que chega.
* **Batch:** faz uma carga completa, para e espera o horário ou um pedido.

No contínuo com CDC, a origem guarda o ponto do log **antes** de copiar. Depois da cópia, ela segue o log desde esse
ponto. Uma mudança durante a cópia chega duas vezes e termina certa, porque a gravação é por chave.

**Refletir exclusões** apaga do destino, no fim de uma carga completa, as linhas com o número de uma carga antiga.
Ela não roda quando a carga teve recusados ou quando apagaria mais da metade de uma tabela com mais de 100 linhas.

No contínuo, ela roda uma vez por carga, quando a cópia de todas as tabelas termina. Depois disso, a carga termina e o
pipeline segue as mudanças. O motor guarda a decisão junto da posição. Depois de uma queda, a limpeza roda de novo.
Isso é seguro: toda linha que a carga nova gravou, pela cópia ou pelo log, já tem o número dela.

## Fila de erros

Um registro recusado fica no estado, como saiu da origem, com o motivo e quem recusou.
A pessoa conserta e reenvia, ou descarta.
Se a mesma chave é entregue depois com um valor mais novo, o registro vira **superado** e não pode mais voltar.

## Falhas

| Erro | Reação |
|---|---|
| rede ou serviço fora do ar | tenta de novo em 1 s, 2 s, 4 s, até 5 min |
| configuração, permissão ou tipo | para e mostra como resolver |
| a origem perdeu a posição | para e pede uma carga nova |
| a fila de erros passou do limite | para antes de perder o controle do que falta |
| o worker caiu | outro assume em até 15 s |
| defeito no código de um pipeline | só ele falha; os outros seguem |

## Segredos

* O estado guarda segredos com AES-256-GCM. O identificador do conector entra como dado autenticado.
* A chave mestra vem de `PIPEDECK_MASTER_KEY` ou de um arquivo com permissão `0600`.
* O estado guarda uma impressão da chave: o HMAC de um texto fixo. Com outra chave, o processo não sobe.
* Um conector não conecta em endereço link-local nem em servidor de metadados da nuvem. A regra fica em `core::net`.
* Um segredo é do tipo `Secret`, que não aparece em log, em erro nem em JSON.
* Quem muda o endereço de um conector digita os segredos dele de novo.

## Observabilidade

* `/metrics` expõe métricas para o Prometheus. `/healthz` e `/readyz` servem ao orquestrador.
* Com `OTEL_EXPORTER_OTLP_ENDPOINT`, cada entrega vira um rastro com as fases leitura, etapas e gravação.
* O log sai em JSON, com `pipeline`, `worker` e `request_id`.
* A tela mostra vazão, atraso e contas sem depender de outro serviço.
