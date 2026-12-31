# Administração

As páginas de administração só aparecem para quem é admin.

## Perfis

| Ação | Leitor | Editor | Admin |
|---|---|---|---|
| ver pipelines, conectores, vazão e atividade | sim | sim | sim |
| ver o conteúdo dos registros | não | sim, se a configuração permitir | sim |
| criar, mudar e remover conectores e pipelines | não | sim | sim |
| iniciar, parar, carregar e verificar | não | sim | sim |
| resolver a fila de erros | não | sim | sim |
| cuidar de pessoas, tokens, auditoria, workers e configurações | não | não | sim |

O último admin ativo não pode perder o perfil, o acesso nem a conta. Ninguém muda o próprio perfil.

## Pessoas

* **Primeira conta:** quem instala cria. O servidor escreve no log o código que a tela pede.
  Com `PIPEDECK_ADMIN_LOGIN` e `PIPEDECK_ADMIN_PASSWORD`, a conta já nasce pronta.
* **Pedido de conta:** a pessoa pede na tela de entrada e diz por que precisa. Um admin aprova, escolhe o perfil ou recusa.
* **Conta criada por um admin:** o admin escolhe o nome, a senha e o perfil.
* **Bloqueio:** a pessoa perde o acesso na hora, e o nome dela continua no histórico.
  Os tokens que ela criou caem junto, a não ser que você escolha manter. O mesmo vale quando o perfil dela cai.

A troca de senha, de perfil ou de situação encerra as sessões abertas da pessoa.

Se uma pessoa esquecer a senha, um admin define outra em **Pessoas e perfis**.

## Tokens de API

Um token serve para automação. Ele tem um nome, um perfil e um prazo.

1. Crie o token em **Tokens de API**. Escolha o menor perfil que resolve.
2. Copie o valor. Ele aparece uma vez só.
3. Envie em cada pedido:

   ```sh
   curl -H "Authorization: Bearer $PIPEDECK_TOKEN" https://dados.empresa.com/api/v1/pipelines
   ```

Um token não cria pessoas nem outros tokens. Quando você remove um token, ele para de funcionar na hora.
A [API](../api.md) lista as rotas e o perfil de cada uma.

## Limites de segurança

* **Rede de saída:** o Pipedeck recusa servidores de metadados da nuvem. No Kafka, no MongoDB e na chave do BigQuery, a
  biblioteca procura o nome de novo, e um DNS malicioso pode trocar o destino. Se você não usa a identidade da máquina,
  bloqueie `169.254.169.254` na regra de saída da rede, como `networkPolicy.egress`.
* **Porta HTTP:** quem alcança a porta pode ocupar todas as conexões e atrasar a tela em até 90 s de cada vez.
  Ponha um proxy na frente, com limite de conexões por endereço, e feche a porta para o resto da rede.

## Auditoria

A auditoria guarda cada mudança: quem fez, quando, de qual endereço, e o valor antes e depois.
Um segredo aparece só como "alterado". Filtre por pessoa ou por ação.

## Workers

Cada linha é um processo que executa pipelines, com CPU, memória e vagas.

| Situação | O que quer dizer |
|---|---|
| no ar | dá sinal de vida e aceita trabalho |
| saindo | termina o que tem e não aceita mais nada |
| perdido | parou de dar sinal; os pipelines dele vão para outro em até 15 s |

Se há pipelines na fila sem vaga, suba mais um worker ou aumente `PIPEDECK_WORKER_CAPACITY`.

## Configurações

| Opção | Padrão | O que muda |
|---|---|---|
| Pedidos de conta | ligado | qualquer pessoa que abre a tela pode pedir acesso |
| Duração da sessão | 12 h | depois disso, a pessoa entra de novo |
| Histórico | 30 dias | por quanto tempo ficam vazão, atividade e log |
| Editores veem registros | ligado | desligue quando os dados são sensíveis |
