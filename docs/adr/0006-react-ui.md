# 0006. Tela em React, dentro do binário

* **Status:** aceito
* **Data:** 2026-12-30

## Contexto

O motor e o servidor mudaram para Rust. Existem bibliotecas de tela em Rust, que compilam para WebAssembly.

## Decisão

A tela continua em React e TypeScript. O binário leva os arquivos prontos.
Os tipos da API nascem do código do servidor, em `web/src/lib/api-types.ts`, e um teste falha quando eles mudam.

## Alternativas

* **Leptos ou Dioxus.** Uma linguagem só, com menos componentes acessíveis, menos ferramentas de teste e carga inicial maior.
* **HTML do servidor.** Bom para formulários, e pior para a prévia ao vivo e o mapa.

## Consequências

* A compilação precisa de Node, além de Rust.
* O navegador e o servidor não discordam sobre os tipos.
* Quem instala não serve arquivos separados.
