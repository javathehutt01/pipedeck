# 0001. Motor próprio, sem Kafka Connect

* **Status:** aceito
* **Data:** 2026-12-30

## Contexto

A versão 0.1 usava Kafka Connect e Debezium. Um pipeline entre dois bancos pedia um broker, um grupo de workers em Java
e um cluster para rodar tudo. O ambiente local levava 7 min para subir e usava 8 GB de memória.
Boa parte dos defeitos vinha da fronteira: o estado de um pipeline morava em quatro lugares.

## Decisão

O Pipedeck lê e grava com conectores próprios, em Rust. Kafka vira um conector como os outros.
Cada conector implementa o contrato de `crates/core/src/driver.rs` e não conhece o motor.

## Alternativas

* **Manter o Connect e reescrever o resto.** O peso e a fronteira continuariam.
* **Debezium Engine embutido.** Ainda pede uma JVM no processo.

## Consequências

* Um pipeline precisa só do Pipedeck e dos dois sistemas.
* Os protocolos de replicação agora são nossos: slot do Postgres, binlog do MySQL e change streams.
  Cada um precisa de testes de queda contra o sistema de verdade.
* Quem precisa de um conector raro do Connect não acha aqui. Publicar em um tópico do Kafka é a saída.
* Sem um broker no meio, um destino parado segura o log da origem.
