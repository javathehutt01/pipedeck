# Operação

Use este guia quando algo está errado. Comece sempre pelo mesmo ponto:

1. Abra a Visão geral. O quadro **Precisa de você** lista cada problema com o conserto.
2. Abra o pipeline. A parte com problema, entrada, transformação ou saída, mostra o motivo.
3. Leia a aba **Atividade**.

Uma falha passageira se resolve sozinha. O Pipedeck tenta de novo em 1 s, 2 s, 4 s, até 5 min.
Um erro de configuração, de permissão ou de tipo para o pipeline e espera por você.

## O que acontece quando algo cai

| O que cai | Efeito | O que você faz |
|---|---|---|
| um servidor | outra réplica assume a agenda; os workers seguem | nada, com réplicas |
| um worker | outro assume os pipelines em até 15 s | nada, com outro worker com vaga |
| o banco de estado | os workers param por segurança e voltam com ele; a tela não abre | suba o banco |
| a entrada ou a saída | o pipeline tenta de novo; a posição fica guardada | conserte o sistema |

## Erros de um pipeline

### Não alcança o endereço

O nome não resolve, a porta está fechada ou o prazo acabou. O Pipedeck tenta de novo.

1. Rode **Testar conexão** no conector. Ele separa nome, porta, TLS, senha e permissão.
2. Confira o firewall entre os workers e o sistema. O teste roda no servidor, e o worker pode estar em outra rede.

### Senha ou permissão recusada

O pipeline para. Corrija a senha no conector ou a permissão no sistema, e inicie o pipeline.
O guia de [conectores](connectors.md) tem os comandos.

### A origem perdeu a posição

A origem apagou o log de que o pipeline precisa: o slot do Postgres se perdeu, o binlog venceu, o oplog girou ou o tópico passou da retenção.

1. Escolha **Refazer a carga**. As chaves iguais regravam a mesma linha.
2. Se **Refletir exclusões** já estava ligada, a carga apaga do destino o que saiu da origem nesse meio-tempo.
   Se não estava, rode a verificação depois da carga. Ela mostra as linhas que sobram no destino.
3. Aumente a retenção do log, para a próxima parada não repetir isso.

### O tipo da coluna no destino não serve

O Pipedeck não muda o tipo de uma coluna que já existe, porque isso pode perder dados.
Mude a coluna no destino, converta com uma etapa ou escolha outra tabela.

### Alguém rodou TRUNCATE ou DROP na origem

O pipeline para, porque apagar tudo no destino precisa ser uma escolha sua. Confira a origem e refaça a carga.

### O destino não tem mais a tabela

Esta carga já tinha gravado na tabela, e uma tabela nova não teria as linhas antigas. Por isso o pipeline para.
Descubra quem apagou ou renomeou a tabela. Depois refaça a carga para copiar tudo de novo.

### A Atividade avisa que a origem mudou

O pipeline segue, mas uma parte do destino ficou diferente da origem. O log não traz estas mudanças:

| Aviso | Conserto |
|---|---|
| Uma partição saiu da tabela (`DETACH` ou `DROP`) | As linhas dela continuam no destino. Se elas precisam sair, ligue **Refletir exclusões** e refaça a carga. |
| Alguém esvaziou uma partição com `TRUNCATE` | O mesmo da linha acima. |
| Uma coluna nova tem um valor padrão | As linhas antigas do destino ficaram sem ele. Refaça a carga. |
| Uma coluna mudou de tipo | As linhas antigas do destino ficaram com o valor anterior. Refaça a carga. |
| Uma coluna mudou de nome | O destino ganhou uma coluna com o nome novo, vazia nas linhas antigas. Refaça a carga. |

O aviso de uma coluna chega com a primeira linha que mudar na tabela depois dela.
Se o pipeline só acompanha o que é novo, uma carga nova não limpa o destino. Nesse caso, apague as linhas nele.

### A fila de erros passou do limite

O pipeline para antes de perder o controle do que falta.

1. Abra a **Fila de erros** e leia o motivo mais comum.
2. Corrija a etapa ou o destino.
3. Reenvie ou descarte os registros e inicie o pipeline.

### A conta não fecha

Lidos e explicados têm totais diferentes. Isso é um defeito do Pipedeck, e o pipeline para para proteger os dados.
Guarde o log e abra uma issue. Para voltar a rodar, refaça a carga.

### Espera um worker com vaga

Todos os workers estão cheios ou fora do ar. Veja **Workers** na administração.
Suba mais um worker ou aumente `PIPEDECK_WORKER_CAPACITY`.

### Esta versão não entende o pipeline

Uma versão mais nova do Pipedeck salvou o pipeline com algo que esta versão não conhece. Isso acontece depois de voltar de versão.
O pipeline para, a mensagem diz quais campos são, e os outros pipelines seguem.

* **Volte à versão que salvou o pipeline.** Ele continua sozinho, da mesma posição.
* **Se precisa ficar nesta versão,** abra o pipeline, confira os campos da mensagem e salve. O que a versão não entende se perde,
  e a carga começa de novo. Confira as etapas: uma máscara que sumiu mostra o dado aberto.

## Restaurar uma cópia do estado

O destino guarda a posição de cada pipeline junto com os dados. Por isso, um estado antigo não repete nem perde o que já chegou.

**Atenção:** nunca rode dois Pipedecks com cópias do mesmo banco de estado. Para testar uma cópia, use uma rede que não alcança
as origens nem os destinos.

1. Pare todos os servidores e workers que usam o banco antigo.
2. Restaure o banco. No SQLite, restaure a pasta de dados inteira.
3. Confira se a chave mestra é a mesma da época da cópia.
4. Suba o Pipedeck e abra a Visão geral.
5. Rode **Verificar** nos pipelines mais importantes.

Depois de restaurar, espere isto:

| O que mudou depois da cópia | O que acontece | O que você faz |
|---|---|---|
| um contínuo entregou mais dados | ele avisa que o estado estava atrás e segue da posição do destino | nada |
| um batch rodou mais cargas | a próxima carga recebe um número novo e lê tudo | nada |
| alguém criou um pipeline | ele some da tela, e o slot dele fica na origem | apague o slot à mão, como em [A remoção não termina](#a-remoção-não-termina) |
| alguém apagou um pipeline | ele volta, sem o slot, e pode pedir uma carga nova | apague o pipeline de novo |
| alguém reenviou ou descartou recusados | eles voltam para a fila de erros | confira a linha no destino antes de reenviar |

**Atenção:** um recusado antigo pode ser mais velho que a linha do destino. Reenviar grava o valor velho por cima do novo.

### Outro Pipedeck assumiu este pipeline

Dois Pipedecks usam cópias do mesmo estado. O destino aceita só o último que assumiu, e o outro para com esta mensagem.
Ele não tenta de novo sozinho, porque os dois ficariam se revezando.

1. Escolha qual Pipedeck fica.
2. Pare o outro por completo.
3. Neste que fica, escolha **Iniciar** nos pipelines que pararam.

Se não há outro Pipedeck, confira o relógio do servidor do banco de estado. O número de cada dono vem desse relógio.
Se ele estiver atrasado, o destino recusa o dono novo até o relógio passar da última posse.

## Problemas comuns

### O atraso cresce

1. Veja se há um limite de leitura ou de gravação na configuração do pipeline.
2. No painel do Grafana, veja o **Tempo de cada fase**: ele separa as etapas da gravação.
3. Se a gravação domina, olhe o destino: índices, bloqueios e disco.
4. Se as etapas dominam, olhe a CPU do worker.

### O disco da origem enche

Um pipeline contínuo parado segura o log do Postgres. Escolha uma saída:

* inicie o pipeline
* remova o pipeline; o Pipedeck apaga o slot
* defina `max_slot_wal_keep_size`; se o banco descartar o slot, refaça a carga

Para ver quanto cada slot segura:

```sql
SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) FROM pg_replication_slots;
```

### A verificação mostra diferença

1. Veja a fila de erros. Um registro recusado falta no destino.
2. Veja se um filtro tira essas linhas.
3. Confira se outra aplicação grava ou apaga no destino.
4. Espere o atraso zerar e verifique de novo.
5. Se a diferença continuar, refaça a carga.

### A limpeza do destino não rodou

A carga diz o motivo. Se ela trouxe menos da metade de uma tabela, conte as linhas na origem antes de tudo.
Se a origem perdeu linhas por engano, restaure a origem e carregue de novo.
Se o motivo pede a sua confirmação e está certo, confirme. No contínuo, a confirmação refaz a carga.

### A remoção não termina

O Pipedeck precisa alcançar a origem para apagar o que criou nela. Ele continua tentando e diz isso na tela.

* **O banco mudou de endereço:** corrija o conector.
* **O banco não volta mais:** um admin abre o pipeline e escolhe **Apagar sem esperar**. O pipeline some na hora. A tela
  mostra o que pode ter ficado na origem e o comando para limpar. A Auditoria guarda a mesma lista.

Para apagar um slot esquecido à mão:

```sql
SELECT pg_drop_replication_slot('pipedeck_pedidos');
DROP PUBLICATION IF EXISTS pipedeck_pedidos;
```

### Ninguém consegue entrar

* **O cookie não fica:** fora de `localhost`, a tela precisa de HTTPS.
* **Tentativas demais:** atrás de um proxy, defina `PIPEDECK_TRUSTED_PROXIES`. Sem isso, todos dividem o mesmo limite.

## Métricas e alertas

As métricas ficam em `/metrics`, na porta de `PIPEDECK_METRICS_LISTEN`. Servidores e workers têm métricas diferentes. Leia todos.

No Kubernetes, ligue `serviceMonitor`, `prometheusRule` e `dashboard` no chart. No ambiente local, use `make up PROFILES=observabilidade`.
Em outro lugar, importe [o painel](../../deploy/chart/files/dashboard.json) no Grafana e [as regras](../../deploy/chart/files/alerts.yaml) no Prometheus.

| Alerta | Quando dispara | O que fazer |
|---|---|---|
| `PipedeckForaDoAr` | nenhuma métrica há 5 min | veja os processos e o banco de estado |
| `PipedeckBancoDeEstadoForaDoAr` | nenhum servidor lê o banco há 2 min | suba o banco |
| `PipedeckPipelineParou` | um pipeline parou por erro | leia o motivo na página dele |
| `PipedeckPipelineTentaDeNovo` | falha há 15 min | teste os dois conectores |
| `PipedeckSemWorkerLivre` | na fila há 5 min | suba um worker |
| `PipedeckAtraso` | mais de 10 min atrás, por 10 min | veja [o atraso cresce](#o-atraso-cresce) |
| `PipedeckFilaDeErros` | registros à espera na fila há 5 min | leia o motivo, corrija e reenvie |
| `PipedeckCargaNaoComecou` | 15 min depois da hora da carga | veja servidores e workers |
| `PipedeckWorkersQuaseCheios` | mais de 90% das vagas em uso, por 15 min | suba um worker |
| `PipedeckPosseInstavel` | mais de 3 posses perdidas em 30 min | confira o banco de estado e a rede |
| `PipedeckErrosNaApi` | mais de 5% de erros, por 10 min | procure o `request_id` no log |

## Rastros

Com `OTEL_EXPORTER_OTLP_ENDPOINT`, cada entrega vira um rastro.
Use o rastro para saber em que parte uma entrega lenta passou o tempo. Ele não leva valores de registros.

## Log

Cada linha do log diz de qual pipeline ou de qual pedido ela fala, em `pipeline_id` ou `request_id`.
Quando a tela mostra um erro do servidor, ela dá um `request_id`. Procure por ele:

```sh
kubectl -n pipedeck logs -l app.kubernetes.io/name=pipedeck --prefix | grep REQUEST_ID
```
