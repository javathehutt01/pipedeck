# Conectores

Um conector é um sistema seu, já configurado, com um lado: entrada ou saída.
Para ler e gravar no mesmo banco, crie dois conectores. Cada um pode ter um usuário com só a permissão que usa.

O **Testar conexão** confere cada requisito desta página e mostra o conserto do que falta.
O teste roda no servidor. Os workers precisam alcançar o mesmo endereço.
O Pipedeck recusa endereços link-local (`169.254.0.0/16` e `fe80::/10`) e os servidores de metadados da nuvem. Redes privadas valem.

## Contínuo ou batch

O contínuo segue o log do banco e pede mais permissões. O batch só lê as tabelas.
Se falta algo só para o contínuo, o teste mostra um aviso, e o batch funciona.

## PostgreSQL

### Entrada contínua

1. Defina `wal_level=logical` e reinicie o banco.
2. Defina `max_slot_wal_keep_size` com um valor que o disco suporta.
3. Deixe vagas em `max_replication_slots` e `max_wal_senders`. Cada pipeline usa uma de cada.
4. Crie o usuário:

   ```sql
   CREATE ROLE pipedeck WITH LOGIN REPLICATION PASSWORD '...';
   GRANT USAGE ON SCHEMA public TO pipedeck;
   GRANT SELECT ON ALL TABLES IN SCHEMA public TO pipedeck;
   ```

5. Para criar a publicação, o usuário precisa ser dono das tabelas. Dê a ele o papel do dono:

   ```sql
   GRANT dono_das_tabelas TO pipedeck;
   ```

**Atenção:** um pipeline parado segura o log do banco. Sem `max_slot_wal_keep_size`, o disco da origem pode encher.

O Postgres não manda um valor grande que não mudou. A saída mantém o que já tem nessa coluna.
Se uma etapa lê essa coluna, o registro é recusado. Nesse caso, ligue o valor completo na tabela:

```sql
ALTER TABLE public.pedidos REPLICA IDENTITY FULL;
```

Uma tabela sem chave primária também precisa disso para enviar alterações e exclusões.

O log não traz tudo o que muda na origem:

| O que acontece na origem | O que o Pipedeck faz |
|---|---|
| `TRUNCATE` na tabela | para e pede uma carga nova |
| `ATTACH PARTITION` com linhas dentro | para e pede uma carga nova |
| `DETACH`, `DROP` ou `TRUNCATE` de uma partição | mostra um aviso em **Atividade**; as linhas continuam na saída |
| `ADD COLUMN` com valor padrão, ou `ALTER TYPE` que reescreve a tabela | mostra um aviso em **Atividade**; as linhas antigas da saída ficam com o valor anterior |
| `RENAME COLUMN` | mostra um aviso em **Atividade**; as linhas antigas da saída ficam com a coluna nova vazia |

O Pipedeck também nota o que aconteceu com o pipeline parado. O aviso de uma coluna chega com a primeira linha que mudar na tabela.
Para juntar uma partição sem parar o pipeline, junte a partição vazia e grave as linhas depois.

### Entrada em batch

```sql
CREATE ROLE pipedeck WITH LOGIN PASSWORD '...';
GRANT USAGE ON SCHEMA public TO pipedeck;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO pipedeck;
```

A entrada pode ser uma réplica de leitura. Nesse caso, ligue `hot_standby_feedback` nela.
Sem isso, a réplica pode cancelar uma cópia longa.

### Tabela sem chave primária

A cópia de uma tabela com chave primária continua de onde parou. Isso vale no batch e no contínuo.
Sem a chave, uma cópia que cai no meio recomeça do início da tabela.
Nesse caso, a saída pode receber linhas repetidas, porque ela só acrescenta.

Para evitar a repetição, crie uma chave primária na origem.
Se isso não for possível, escolha no pipeline colunas que não se repetem. A linha relida substitui a anterior.

No batch retomado, uma linha apagada ou que mudou de chave pode continuar na saída com a chave antiga.

### Saída

O usuário cria as tabelas e também `_pipedeck_commits`, que guarda a posição junto com os dados:

```sql
GRANT USAGE, CREATE ON SCHEMA public TO pipedeck;
```

O Pipedeck cria tabelas e acrescenta colunas. Ele nunca apaga nem estreita uma coluna.

## MySQL

### Entrada contínua

| Variável do servidor | Valor |
|---|---|
| `log_bin` | `ON` |
| `binlog_format` | `ROW` |
| `binlog_row_image` | `FULL` |
| `binlog_row_metadata` | `FULL`, para o log levar o nome das colunas |
| `binlog_expire_logs_seconds` | 259200 ou mais, que são 3 dias |
| `gtid_mode` | `ON`, se puder. Com ele, o pipeline continua depois de uma troca do servidor principal |

```sql
CREATE USER 'pipedeck'@'%' IDENTIFIED BY '...';
GRANT SELECT ON loja.* TO 'pipedeck'@'%';
GRANT REPLICATION SLAVE, REPLICATION CLIENT, RELOAD ON *.* TO 'pipedeck'@'%';
```

Com o GTID ligado, `RELOAD` não é necessário.

Para ler de uma réplica, ligue `log_replica_updates` nela. Sem isso, o log dela não traz o que vem do principal.
O contínuo também recusa um banco que `binlog_do_db` ou `binlog_ignore_db` deixa fora do log.

Com um desses filtros, um `ALTER`, `TRUNCATE` ou `DROP TABLE` dado a partir de um banco fora do filtro não chega ao log.
Antes desses comandos, execute `USE` com o banco da tabela.

O MariaDB escreve o log de outra forma. Use o batch nele.

Se o pipeline ficar parado por mais tempo que a retenção do log, a posição some do servidor. Refaça a carga.
Depois de um `RESET BINARY LOGS`, o pipeline para e também pede uma carga nova.

O log não traz tudo o que muda na origem:

| O que acontece na origem | O que o Pipedeck faz |
|---|---|
| `TRUNCATE`, `DROP` ou `RENAME` na tabela, ou `TRUNCATE PARTITION` e `DROP PARTITION` | para e pede uma carga nova |
| Mudança com `binlog_format` em `STATEMENT` ou `MIXED` | para quando o texto cita a tabela, ou quando ele só chama uma função |
| Transação XA que muda a tabela | para e pede uma carga nova |
| `ALTER TABLE` que muda linhas antigas, como uma coluna nova com valor padrão | avisa no log do pipeline; as linhas antigas da saída ficam com o valor anterior |
| Chave estrangeira com `CASCADE` ou `SET NULL` | avisa no log do pipeline; a saída não recebe o que a cascata mudou |

**Atenção:** não mude `binlog_format` em uma sessão. Um texto que muda a tabela por gatilho ou por view não cita o nome dela.
O Pipedeck não percebe essa mudança.

### Entrada em batch

O usuário só precisa de `SELECT` nas tabelas. A entrada pode ser uma réplica de leitura ou um MariaDB.

Se a tabela mudou desde a queda, um batch retomado lê a tabela de novo, do início.

### Tabela sem chave primária

Sem a chave, uma cópia que cai no meio recomeça do início da tabela. Isso vale no batch e no contínuo.
Nesse caso, a saída pode receber linhas repetidas, e o Pipedeck avisa no log do pipeline.
Para evitar a repetição, crie uma chave primária na origem.

### Saída

```sql
CREATE USER 'pipedeck'@'%' IDENTIFIED BY '...';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, CREATE TEMPORARY TABLES ON analise.* TO 'pipedeck'@'%';
```

O Pipedeck cria tabelas e acrescenta colunas. Ele nunca apaga nem estreita uma coluna.
As tabelas precisam usar InnoDB, porque os dados e a posição entram na mesma transação.

Remova da tabela de destino os índices únicos que não são a chave primária.
Com eles, o MySQL pode recusar duas linhas que trocam de valor entre si.

## Cloud SQL

O catálogo tem um tipo para Cloud SQL com PostgreSQL e um para Cloud SQL com MySQL. Siga a seção do banco.

* No Postgres, ligue a flag `cloudsql.logical_decoding` no lugar de `wal_level`.
* No MySQL, ligue a recuperação por ponto no tempo. Ela liga o binlog.
* Use o IP privado, na mesma rede dos workers.

## MongoDB

* A entrada contínua usa change streams. O servidor precisa fazer parte de um replica set, mesmo com um nó só.
* A saída usa transação quando há replica set. Sem ele, uma nova tentativa regrava o mesmo documento.
* O usuário precisa do papel `read` no banco de entrada ou `readWrite` no banco de saída.
* O oplog precisa guardar mais tempo que a sua maior parada.

Cada campo do primeiro nível vira uma coluna, ou o documento inteiro fica em uma coluna só. Você escolhe no pipeline.

* Se uma coleção da saída for apagada, mudar de nome ou for criada de novo, o pipeline para e pede uma carga nova.
* A saída não aceita uma coleção de tamanho fixo (`capped`), porque o MongoDB apaga os documentos mais antigos dela.
* Se a coleção da entrada for apagada ou trocada durante a cópia, a carga para. Um `$out` faz essa troca.
* No batch, a chave pode ser outro campo. Os valores dela precisam ter um tipo só: o número `1` e o texto `"1"` virariam a
  mesma linha.
* Sem chave, um documento lido duas vezes entra duas vezes na saída. A Atividade mostra um aviso.
* Com o documento inteiro em uma coluna, um campo com o nome de um tipo do Extended JSON, como `$oid`, não tem como ser
  escrito. O documento vai para a fila de erros.

## Apache Kafka

Informe os brokers como os workers os alcançam. O conector aceita TLS e SASL com PLAIN ou SCRAM.

| Lado | Permissões |
|---|---|
| Entrada | `Read` e `Describe` nos tópicos |
| Saída | `Write`, `Describe`, `DescribeConfigs` e `Create` nos tópicos, também em `_pipedeck.*` |
| Saída | `Read` em `_pipedeck.*`; `Write` e `Describe` no `transactional.id` |

* O Pipedeck não cria grupo de consumo. Como entrada, a posição dele fica no estado do Pipedeck.
* Se a retenção apaga mensagens que o pipeline ainda não leu, ele para e pede uma carga nova.
* Se alguém apaga e cria de novo um tópico da entrada, o pipeline para em cerca de 30 s e pede uma carga nova.
* Em um tópico compactado, `delete.retention.ms` precisa ser maior que a sua maior parada. Depois desse prazo, o Kafka
  apaga o aviso de exclusão, e a linha continua na saída.
* O formato JSON não lê o Schema Registry (Avro, Protobuf ou JSON Schema). O formato de bytes copia essas mensagens como estão.
* A saída grava os dados e a posição na mesma transação. Não apague os tópicos `_pipedeck.*`.
* Se você criar o tópico `_pipedeck.<pipeline>.commits` à mão, use `cleanup.policy=compact`.
* Se um tópico da saída for apagado, ou apagado e criado de novo, o pipeline para e pede uma carga nova. Com a permissão
  `Read` na saída, ele também percebe um tópico novo que já tem mais mensagens que o antigo.
* Se o tópico da entrada ganha uma partição e a retenção apaga mensagens dela antes da leitura, a Atividade mostra um aviso.

**O que ele garante**

* **Entrada:** nenhuma mensagem se perde. A ordem é a de cada partição. Se a chave do pipeline não é a chave da mensagem,
  duas versões da mesma linha podem chegar trocadas.
* **Saída:** cada mudança entra exatamente uma vez, para quem lê com `isolation.level=read_committed`.
  Sem essa opção, o leitor também vê mensagens de uma transação desfeita.
* Cada linha vira uma mensagem em JSON. A chave da mensagem é um JSON com as colunas da chave, como `{"id":1}`.
* Uma exclusão vira uma mensagem com a chave e sem corpo.

## S3, Google Cloud Storage e Azure Blob

* A entrada lê JSON Lines, CSV e Parquet. O JSON Lines e o CSV podem estar em `.gz` ou `.zst`.
* No CSV, toda coluna entra como texto, e um campo vazio é nulo. A primeira linha tem os nomes das colunas.
* Um CSV com uma aspa que não fecha para o pipeline. Sem essa parada, um valor levaria as linhas seguintes com ele.
* Uma data com nanossegundos vai para a fila de erros, porque o Pipedeck guarda até o microssegundo.
* Um arquivo alterado entra de novo, desde o começo. Um arquivo apagado não gera exclusão.
* A saída grava Parquet, JSON Lines ou CSV em `prefixo/tabela/`. Ela não muda uma linha antiga: cada mudança é uma linha nova.
* Uma exclusão vira uma linha com a coluna `_pipedeck_op`. A coluna `_pipedeck_at` diz quando. Use as duas para montar a versão atual.

| Serviço | Entrada | Saída |
|---|---|---|
| S3 | `s3:ListBucket`, `s3:GetObject` | também `s3:PutObject`, `s3:DeleteObject`, `s3:AbortMultipartUpload` |
| Google Cloud Storage | `roles/storage.objectViewer` | `roles/storage.objectUser` |
| Azure Blob | leitura e listagem | leitura, listagem, gravação e exclusão |

A saída precisa apagar porque uma entrega que não terminou deixa arquivos para trás. O Pipedeck só apaga arquivos dele.

**O que eles garantem**

* **Entrada:** cada linha entra uma vez. A ordem é a da data dos arquivos.
* Um arquivo pode aparecer com data mais de 2 horas antes do mais novo já lido. Nesse caso, ele não entra.
  Com mais de 5 mil arquivos nessas 2 horas, o prazo encurta.
* **Saída:** cada mudança fica em um só arquivo, exatamente uma vez.
* Depois de uma queda, um arquivo sem confirmação pode aparecer. O Pipedeck o apaga quando o pipeline volta.
* A pasta da saída não pode ficar dentro de uma pasta que o mesmo pipeline lê. Ele leria para sempre o que grava.
* A posição da saída fica em `_pipedeck/`, dentro da pasta. Não apague essa pasta. Sem ela, o pipeline para e pede uma
  carga nova. Você pode mover ou apagar os arquivos de dados antigos.

### Credencial e endereço alternativo

Sem credencial no formulário, o conector usa a identidade da máquina, como o papel da tarefa no ECS.
Para um serviço compatível, como o MinIO, informe o endereço alternativo.

Com um endereço alternativo, a credencial é obrigatória:

| Serviço | Preencha |
|---|---|
| S3 | a chave de acesso e o segredo dela |
| Google Cloud Storage | a chave da conta de serviço |
| Azure Blob | a chave da conta |

Sem essa regra, a identidade da máquina iria para o servidor que a pessoa digitou.
Um endereço privado do próprio serviço não precisa da chave. Ele começa com `https://` e termina em um destes nomes:

* **S3:** `.amazonaws.com` ou `.amazonaws.com.cn`.
* **Google Cloud Storage:** `.googleapis.com`.
* **Azure Blob:** `.core.windows.net`, `.core.usgovcloudapi.net` ou `.core.chinacloudapi.cn`.

## BigQuery

* A entrada consulta por uma coluna que só cresce, como `atualizado_em`. Ela não vê exclusões.
* Uma alteração que não muda essa coluna também não aparece. Sem a coluna, use batch.
* A saída junta por chave, em cargas maiores, porque o BigQuery limita o número de cargas por dia. Espere um atraso de segundos a minutos.

A conta de serviço precisa de `roles/bigquery.jobUser` no projeto.
No dataset, ela precisa de `roles/bigquery.dataViewer` como entrada ou `roles/bigquery.dataEditor` como saída.

**O que ele garante**

* **Entrada em batch:** a carga lê a tabela como ela estava no começo.
* **Entrada contínua:** cada linha em que a coluna cresceu entra uma vez.
* Uma linha atrasada só entra se couber na janela relida. A janela padrão é de 10 minutos.
* Uma coluna `DATETIME` não diz o fuso, e o Pipedeck a lê em UTC. Se a hora dela estiver à frente de UTC, cada linha entra
  com esse atraso. Com o horário de Tóquio, são 9 horas. Se puder, use uma coluna `TIMESTAMP`.
* Uma coluna de número não tem janela. Uma linha que chega com um número menor que o último lido não entra.
* Uma linha com a coluna vazia só entra na primeira cópia. Uma linha com data no futuro entra quando a data chega, em UTC.
* **Saída:** cada mudança entra exatamente uma vez, com chave ou sem chave. Os dados e a posição entram na mesma transação.
* A posição da saída fica em uma tabela `_pipedeck_commits_` por pipeline. Não apague essa tabela.
* Se uma tabela de destino some no meio de uma carga, o pipeline para e pede uma carga nova.

**Validade das tabelas:** um conjunto de dados pode dar uma validade a toda tabela nova. O Pipedeck tira essa validade da
tabela da posição, mas não das tabelas de destino. O teste de conexão avisa quando ela existe. A conferência do pipeline
também avisa sobre cada tabela de destino que apaga linhas ou partições pela idade.

**Parar no meio:** o Pipedeck pede ao BigQuery para cancelar a consulta em andamento e não espera a resposta. Se o pedido
falhar, a consulta termina sozinha e é cobrada.

**Limites**

| Limite | O que acontece |
|---|---|
| 10 GB, já comprimidos, no resultado de uma leitura | o BigQuery recusa a consulta |
| 24 horas com uma leitura parada no meio | o resultado some, e o pipeline para e pede uma carga nova |
| 100 mil linhas dentro da janela relida | o pipeline para; diminua a janela ou troque a coluna |
| 90 MB em uma linha, na saída | o Pipedeck recusa a linha, e ela vai para a fila de erros |
| coluna obrigatória do destino que falta em uma linha nova | a linha vai para a fila de erros, e o resto entra |
| JSON com metade de um caractere, como `\ud800`, em uma coluna `JSON` | a linha vai para a fila de erros |
| 99 tabelas de destino, ou 1 MB de SQL, em uma entrega | o pipeline para; divida as tabelas em mais de um pipeline |
| tabela que exige filtro de partição | a entrada em batch e a saída por chave param e mostram o comando que resolve |
| chave de texto que não separa maiúsculas de minúsculas, na saída | o pipeline para, porque duas linhas virariam uma |
| uma transação por vez em cada tabela | dois pipelines na mesma tabela esperam um pelo outro |

## Trocar o endereço

Quando você salva um endereço novo em um conector em uso, o Pipedeck pergunta a quais dados ele leva:

* **Os mesmos dados:** o servidor é o mesmo, e só o nome ou o proxy mudou. Os pipelines seguem de onde pararam.
* **Outros dados:** a posição antiga não vale mais. Um pipeline contínuo copia tudo de novo. Um batch usa o endereço
  novo na próxima carga. Os registros do lugar antigo continuam lá.

**Atenção:** se você escolher os mesmos dados e o servidor for outro, faltam registros no destino.

Se um pipeline apagado ainda precisa limpar o banco antigo, a troca de endereço espera essa limpeza.

## Como o Pipedeck guarda a senha

* O estado guarda cada segredo com AES-256-GCM. A chave fica fora do banco.
* A API e a tela nunca mostram um segredo guardado.
* Se você mudar o endereço de um conector, digite os segredos de novo. Assim ninguém manda a senha para outro servidor.
