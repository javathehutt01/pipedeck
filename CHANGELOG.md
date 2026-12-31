# Mudanças

O formato segue o [Keep a Changelog](https://keepachangelog.com/pt-BR/1.1.0/).
As versões seguem o [versionamento semântico](https://semver.org/lang/pt-BR/).

## 2.0.0

O Pipedeck foi reescrito em Rust e virou um programa só.
Esta versão não lê o estado da versão 0.1. Crie os conectores e os pipelines de novo.

### Novo

* Um motor próprio, com lotes do Arrow e etapas no DataFusion. Kafka Connect e Strimzi saíram.
* A posição e os dados na mesma transação do destino, quando ele tem transação.
* A etapa `sql`, com um `SELECT` sobre cada registro, e expressões em SQL nas outras etapas.
* Leitura e gravação de Parquet em S3, Google Cloud Storage e Azure Blob.
* Conectores separados em entrada e saída, e um mapa que liga os dois lados.
* Painel de administração, com pessoas, perfis, tokens, auditoria e workers.
* Workers separados do servidor, que dividem os pipelines e assumem os de quem caiu.
* Uma imagem de 185 MB, sem root e sem shell. Você monta a sua a partir do repositório.
* Módulos do Terraform para ECS Fargate e Cloud Run, além de EKS e GKE.
* A identidade visual do cortisol.sh, com o Corti.

### Mudou

* O perfil owner agora se chama admin.
* As expressões usam SQL. A linguagem antiga não funciona mais.
* `PIPEDECK_DATA` virou `PIPEDECK_DATA_DIR`. `PIPEDECK_OWNER_*` virou `PIPEDECK_ADMIN_*`.

### Saiu

* Kafka obrigatório, grupos de workers, ambientes e a instalação de programas no cluster da pessoa.
* Pontos, níveis, desafios e medalhas.

## 0.1.0

A primeira versão, em Go, sobre o Kafka Connect.
