---
name: prove
description: Prova que uma mudança no Pipedeck funciona, com testes, navegador e queda provocada. Use antes de entregar qualquer mudança, ou quando a pessoa pedir para validar, verificar ou testar tudo.
---

# Provar uma mudança

1. Veja o que mudou: `git status` e `git diff`.
2. Rode `make check`. Ele cobre formato, clippy, testes, tipos da tela e documentação.
3. Rode o que a mudança pede:

   | Mudou | Rode também |
   |---|---|
   | `crates/engine`, um conector, o supervisor | os testes com `scripts/test-services.sh up`, e `make e2e` |
   | `crates/server/src/store` | os testes com `PIPEDECK_TEST_STATE` apontando para um Postgres |
   | o caminho dos dados, por velocidade | `make bench`, antes e depois |
   | `crates/core/src/{api,model,catalog}.rs` | `make types` |
   | `web/` | `make ui-e2e`, e olhe a tela no claro, no escuro e com 390 px de largura |
   | o assistante de pipelines ou de conectores | com o `make up` no ar: `cd web && PIPEDECK_REAL=http://127.0.0.1:8090 pnpm exec playwright test real` |
   | `Dockerfile`, `compose.yaml` | `make down`, `make up` e `make verify` |
   | `deploy/chart` | `make chart` e `make kind` |
   | `deploy/terraform` | `make terraform` |
   | uma métrica | `scripts/dashboard.py`, que refaz o painel, e `make chart`, que testa os alertas |
   | dependências | `make audit` |

4. Se corrigiu um defeito, prove o teste: desfaça só a correção, veja o teste falhar e ponha a correção de volta.
5. Relate cada comando e o resultado. Diga também o que você não testou.

Um teste que falha às vezes é um defeito. Ache a causa. Não repita até passar.
