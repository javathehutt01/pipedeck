# 0004. Um binário para servidor e worker

* **Status:** aceito
* **Data:** 2026-12-30

## Contexto

A versão 0.1 publicava nove imagens e criava programas no cluster da pessoa.
O servidor precisava ler e criar segredos em todos os namespaces.

## Decisão

Existe um programa. `pipedeck` faz tudo em um processo. `pipedeck server` e `pipedeck worker` separam as partes.
O worker não recebe ordens pela rede. Ele pega trabalho no banco de estado, com uma posse que vence em 15 s.

## Alternativas

* **Um processo por pipeline.** Isola melhor, e pede um orquestrador que saiba criar processos.
* **Fila de mensagens entre servidor e worker.** Mais um serviço para operar, sem resolver a disputa pela posse.

## Consequências

* A instalação é uma imagem e um banco. O Pipedeck não fala com a API do Kubernetes.
* Pipelines dividem o mesmo processo. Um limite de vagas por worker e o isolamento de falhas por tarefa compensam em parte.
* Um pipeline com muita memória afeta os vizinhos. Para isolar, use workers com `capacity` baixa.
* A queda de um worker para os pipelines dele por até 15 s.
