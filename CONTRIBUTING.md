# Contribuição

Obrigado por ajudar. Leia o [guia para agentes](AGENTS.md): as regras valem para todo mundo.

## Prepare a máquina

Você precisa de Rust 1.95 ou mais novo, Node 26, pnpm, Docker e Python 3.10.
O conector do Kafka compila código C. Instale também um compilador C, o CMake e o OpenSSL:

| Sistema | Comando |
|---|---|
| macOS | `brew install cmake openssl@3` e `export OPENSSL_DIR="$(brew --prefix openssl@3)"` |
| Debian e Ubuntu | `sudo apt install build-essential cmake libssl-dev pkg-config` |

## Mude o código

1. Abra uma issue antes de uma mudança grande. Descreva o problema, e não só a solução.
2. Crie um ramo a partir de `main`.
3. Escreva um teste que falha sem a sua mudança.
4. Rode `make check` e os alvos que o [guia para agentes](AGENTS.md#antes-de-terminar) pede.
5. Abra o pull request. Diga o que mudou e como você provou.

Os testes que precisam de um banco leem o endereço de uma variável `PIPEDECK_TEST_*`. Sem ela, o teste avisa e sai.
Para subir todos os serviços e preencher as variáveis:

```sh
eval "$(scripts/test-services.sh up | sed 's/^/export /')"
cargo test --workspace --all-features
scripts/test-services.sh down
```

## Mensagem de commit

O assunto usa um prefixo e um verbo no presente, com até 50 caracteres:

```text
fix: corrige leitura do binlog vazio
```

Os prefixos são `feat`, `fix`, `docs`, `refactor`, `test`, `ci` e `chore`.
O corpo é uma lista curta do que mudou.

## Decisões

Uma decisão difícil de desfazer precisa de um registro em [`docs/adr/`](docs/adr/README.md).
Copie o formato do último arquivo e use o próximo número.

## Falhas de segurança

Não abra uma issue pública. Siga a [política de segurança](SECURITY.md).
