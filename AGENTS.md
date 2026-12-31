# Guia para agentes

Leia este arquivo antes de mudar o projeto. Ele vale para pessoas e para agentes de código.

## O projeto em um parágrafo

O Pipedeck leva dados de uma entrada para uma saída e aplica etapas no caminho.
É um programa em Rust: conectores nativos, lotes do Arrow, etapas no DataFusion e tokio em volta.
A tela (`web/`) é React e vai dentro do binário.

## Leia primeiro

1. [Arquitetura](docs/architecture.md): processos, crates, garantias e falhas.
2. [Design](docs/design.md): vocabulário, cores, o Corti e cada tela.
3. [API](docs/api.md): rotas e perfis.
4. `crates/core/src/driver.rs`: o contrato de um conector.

## Regras de escrita

* **Código em inglês:** função, variável, tipo, arquivo, classe de CSS, rota, métrica e chave de log.
* **Textos em português do Brasil:** tela, mensagem de erro, comentário, nome de teste e documentação.
* Um comentário explica o motivo. O código já diz o que faz.
* A documentação segue a skill `ste100-pt-br`.
* Um conceito tem um nome só, o de `docs/design.md`.

## Regras de dados

Estas regras vêm antes de qualquer outra. Não as troque por velocidade nem por simplicidade.

1. Todo registro lido termina entregue, filtrado, duplicado ou recusado com motivo.
2. A posição só avança depois que os dados estão duráveis no destino e a posição está gravada.
3. O log da origem só é liberado até a posição gravada.
4. Um erro de rede nunca significa "não existe".
5. Na dúvida, pare o pipeline e diga por quê.
6. Um valor nunca muda em silêncio: o que não cabe no tipo é recusado.
7. Segredo e valor de registro não aparecem em log, evento, erro, métrica nem rastro.

## Regras de Rust

* `unsafe` é proibido. `unwrap` e `expect` só em teste, ou com um comentário que prova que não falha.
* Um lock não atravessa um `await`. Trabalho de CPU acima de 1 ms vai para `spawn_blocking`.
* Todo canal tem limite. Todo laço observa o `CancellationToken`. Toda chamada de rede tem prazo.
* Uma dependência nova entra em `[workspace.dependencies]` e precisa de um motivo.
* O tipo que a tela usa mora em `core`. Depois de mudar, rode `make types`.

## Antes de terminar

| Mudou | Rode |
|---|---|
| qualquer coisa | `make check` |
| `crates/engine`, um conector, o supervisor | `make e2e` |
| `web/` | `make ui-e2e`, e olhe a tela no claro, no escuro e a 390 px |
| `deploy/` | `make chart`, e `make kind` quando os pods mudam |

Um teste novo precisa falhar sem a correção. Confira isso antes de entregar.
