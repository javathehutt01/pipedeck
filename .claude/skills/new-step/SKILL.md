---
name: new-step
description: Cria uma etapa de transformação nova no Pipedeck, do motor até a tela. Use quando a pessoa pedir uma transformação, um tratamento de dado ou uma regra que as etapas prontas não cobrem.
argument-hint: <o que a etapa deve fazer>
---

# Nova etapa de transformação

Pedido: $ARGUMENTS

1. Confira se uma etapa pronta já resolve. A lista está em `docs/guides/steps.md`. A etapa SQL cobre muita coisa.
2. Escreva em uma frase o que entra, o que sai e quando o registro é recusado.
3. Leia uma etapa parecida em `crates/engine/src/steps/` e o teste dela.
4. Escreva o teste antes. Cubra: valor nulo, coluna ausente, valor inválido, exclusão, lote vazio e chave que muda.
5. Implemente sobre a coluna inteira do lote, e não linha por linha.
6. Declare texto, campos, grupo e exemplo no `StepSpec`. A tela monta o formulário e o cartão do catálogo.
7. Se surgir um termo novo, inclua no vocabulário de `docs/design.md`.
8. Acrescente a etapa na tabela de `docs/guides/steps.md` e no `CHANGELOG.md`.
9. Siga a skill `prove`.

Limites:

* A etapa é uma função pura do lote. Ela não lê rede, relógio nem estado.
* O mesmo registro precisa dar sempre a mesma saída. O motor repete um lote depois de uma queda.
* Um valor que não cabe vira erro com motivo. Ele nunca vira zero, vazio nem texto cortado.
* O motivo cita a coluna, e nunca o valor.
