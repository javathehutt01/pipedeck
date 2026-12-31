# 0002. Lotes do Arrow e etapas no DataFusion

* **Status:** aceito
* **Data:** 2026-12-30

## Contexto

A versão 0.1 aplicava cada etapa em um registro por vez, como JSON, com uma linguagem de expressões própria.
O custo por registro limitava a vazão, e a pessoa aprendia uma linguagem que só existia aqui.

## Decisão

Os dados andam em lotes colunares do Arrow, com os tipos da origem. As etapas viram expressões do DataFusion,
compiladas uma vez por esquema. As expressões da pessoa são SQL.

## Alternativas

* **Polars.** Rápido, mas o foco é uma consulta sobre uma tabela inteira, e não um fluxo com posição.
* **Registro por registro, com tipos próprios.** Mais direto, e mais lento em todo passo.

## Consequências

* Uma etapa trabalha em milhares de linhas por chamada.
* Quando uma expressão falha no lote, o motor divide o lote até isolar a linha culpada. O caminho de erro é mais lento.
* Arrow e DataFusion mudam de versão com frequência e deixam a compilação e o binário maiores.
* A etapa `sql` aceita projeção e filtro. Junção e agregação precisam de estado entre lotes e ficam de fora.
