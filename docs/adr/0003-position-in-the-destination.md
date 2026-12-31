# 0003. A posição mora junto com os dados

* **Status:** aceito
* **Data:** 2026-12-30

## Contexto

Um pipeline grava em dois lugares: os dados no destino e a posição no estado.
Uma queda entre as duas gravações repete dados ou perde dados.

## Decisão

Quando o destino tem transação, a posição e as contas vão na mesma transação dos dados.
Ao voltar, o motor lê as duas posições, a do destino e a do estado, e usa a mais nova.
O log da origem só avança depois que o estado também confirmou.

Cada worker grava com um número, o `epoch`, que sobe a cada troca. O destino recusa um número antigo.

## Alternativas

* **Só o estado guarda a posição.** Toda queda no momento errado repete uma entrega. Sem chave, a linha fica dobrada.
* **Transação em duas fases.** Poucos destinos aceitam, e uma fase pendente trava o banco da pessoa.

## Consequências

* PostgreSQL, MySQL, Kafka e MongoDB em replica set recebem cada mudança uma vez.
* O Pipedeck cria uma tabela dele no banco da pessoa, `_pipedeck_commits`, ou um tópico, no caso do Kafka.
* Arquivos não têm transação. O nome do arquivo vem do número da entrega, e repetir regrava o mesmo arquivo.
* Um worker que congela e acorda não consegue gravar por cima do novo.
