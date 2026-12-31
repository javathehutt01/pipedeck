---
name: dev-up
description: Sobe o ambiente local do Pipedeck em contêineres, com bancos de exemplo e três pipelines, e confere que os dados chegam. Use quando a pessoa pedir para rodar, subir, testar localmente ou ver o Pipedeck funcionando.
---

# Subir o ambiente local

1. Rode `make up`. O comando constrói a imagem, sobe os bancos e cria os pipelines.
   Se ele acusar pouco disco, pare e avise. Um disco cheio derruba os outros contêineres da máquina.
   Não apague imagem, volume nem contêiner que você não criou.
2. Rode `make verify`. Ele muda as origens e compara com o destino, linha a linha.
3. Termine com o endereço, o usuário, a senha e o comando para apagar tudo:

   * <http://localhost:8090>
   * usuário `admin`, senha `pipedeck-dev`
   * `make down`

Depois de mudar o código, rode `make up` de novo. Para inserir mais dados, rode `make seed ORDERS=5000`.
Para Kafka, arquivos, MongoDB e observabilidade, use `make up PROFILES=kafka,arquivos,mongo,observabilidade`.

Se algo não subir, leia nesta ordem:

1. `make status`, para achar o contêiner que não subiu.
2. `make logs`, com o log do Pipedeck.
3. `docker compose logs <serviço>`, com o log de um banco.
