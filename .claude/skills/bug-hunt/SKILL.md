---
name: bug-hunt
description: Procura defeitos no Pipedeck com agentes de contexto limpo, prova cada um com um teste e corrige. Use quando a pessoa pedir para procurar bugs, revisar o código ou conferir a segurança.
argument-hint: [pasta ou tema]
---

# Caça a defeitos

Alvo: $ARGUMENTS (sem alvo, use o que mudou desde a última tag)

1. Divida o alvo em até três partes que não se cruzam: motor e conectores, servidor e supervisor, tela e acesso.
2. Lance um agente por parte, só de leitura. Dê a ele `docs/architecture.md`, os ADRs e o alvo.
   Não conte as suas suspeitas. Um agente com a resposta pronta tende a confirmar a resposta.
3. Peça, para cada achado: arquivo e linha, sequência que causa, efeito, correção mínima e se há prova.
4. Confira cada achado no código. Descarte o que você não consegue provar.
5. Para cada defeito real: escreva o teste que falha, corrija, veja o teste passar.
6. Procure o mesmo erro em outros lugares.
7. Siga a skill `prove`.

Pergunte sempre:

* O que acontece se o processo cai entre estas duas linhas?
* E se a resposta se perder, mas o efeito aconteceu?
* E se o worker congela, perde a posse e volta no meio da gravação?
* E com zero registros, um registro enorme, um valor nulo ou uma exclusão?
* Um erro aqui vira "não existe" em algum lugar?
* Um segredo ou um valor de registro sai em algum texto?

Relate os defeitos por gravidade. Inclua o que ficou sem correção e o motivo.
