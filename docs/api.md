# API

A API usa JSON em `/api/v1`. Os tipos estão em `web/src/lib/api-types.ts`, gerados do código do servidor.

* **Pessoa:** a sessão é um cookie `HttpOnly` e `SameSite=Strict`. Toda mudança leva o cabeçalho `X-Pipedeck: 1`.
* **Automação:** use `Authorization: Bearer pdk_...`. Um token não cria pessoas nem tokens.
* **Erro:** o corpo é um `ErrorBody`. O status é 400 (campo), 401, 403, 404, 409 (conflito), 429 ou 5xx.
* **Lista longa:** devolve `Page<T>`. Envie `next` em `?cursor=`.

A coluna **Perfil** diz o menor perfil que pode chamar a rota.

## Acesso

| Rota | Perfil | Corpo → resposta |
|---|---|---|
| `GET /setup` | aberto | → `SetupState` |
| `POST /setup` | aberto, só na primeira vez | `SetupRequest` → `Me` |
| `POST /login` | aberto | `LoginRequest` → `Me` |
| `POST /signup` | aberto | `SignupRequest` → 202 |
| `POST /logout` | viewer | → 204 |
| `GET /me`, `PUT /me` | viewer | `UpdateMe` → `Me` |

`POST /login` responde 401 com o mesmo texto para usuário que não existe, senha errada e conta à espera de aprovação.
Assim, pedir uma conta e tentar entrar não diz quais usuários existem.

## Catálogo e visão geral

| Rota | Perfil | Corpo → resposta |
|---|---|---|
| `GET /catalog` | viewer | → `Catalog` |
| `GET /overview` | viewer | → `Overview` |
| `GET /samples?range=1h` | viewer | → `Sample[]`, a soma de todos |
| `GET /events?cursor=&pipeline=&connector=&level=` | viewer | → `Page<Event>` |
| `GET /schedule?cron=&timezone=` | viewer | → `SchedulePreview` |
| `GET /stream` | viewer | SSE: `status` com `LiveStatus[]`, `event` com `Event`, `connector` com `Reference`, `gone` com os ids dos pipelines apagados. Um canal calado por 15 s manda `ping` |

`range` aceita `15m`, `1h`, `6h`, `24h`, `7d` e `30d`. A resposta tem até 300 pontos.

## Conectores

| Rota | Perfil | Corpo → resposta |
|---|---|---|
| `GET /connectors?role=` | viewer | → `Connector[]` |
| `POST /connectors` | editor | `SaveConnector` → 201 `Connector` |
| `GET /connectors/{id}` | viewer | → `Connector` |
| `PUT /connectors/{id}` | editor | `SaveConnector` → `SavedConnector` (com `reloads` e `next_load`); 409 se o lugar mudou e ainda há uma limpeza na origem antiga |
| `POST /connectors/{id}/impact` | editor | `SaveConnector` → `ConnectorImpact`: o que salvar isto faria com os pipelines. Não grava nada |
| `DELETE /connectors/{id}?force=` | editor, admin com `force=true` | → 204; 409 se um pipeline usa ou se uma limpeza espera a origem. Com `force=true`, a limpeza não espera, e a resposta é 200 `ForcedDelete` |
| `POST /connectors/test` | editor | `TestConnector` → `TestResult` |
| `POST /connectors/{id}/test` | editor | → `TestResult` |
| `GET /connectors/{id}/objects` | editor | → `Objects` |

## Pipelines

| Rota | Perfil | Corpo → resposta |
|---|---|---|
| `GET /pipelines` | viewer | → `Pipeline[]` |
| `POST /pipelines` | editor | `CreatePipeline` → 201 `Pipeline` |
| `POST /pipelines/validate` | editor | `PipelineSpec` → `ValidationReport`; `?id=` diz qual pipeline está em edição |
| `GET /pipelines/{id}` | viewer | → `Pipeline` |
| `PUT /pipelines/{id}` | editor | `UpdatePipeline` → `Pipeline`; 409 se a revisão mudou |
| `DELETE /pipelines/{id}?force=` | editor, admin com `force=true` | → 202; para e limpa a origem antes de sumir. Com `force=true`, → 200 `ForcedDelete` |
| `POST /pipelines/{id}/{action}` | editor | `start`, `stop`, `run`, `reload`, `verify` → `Pipeline`; `run` e `reload` aceitam `?confirm_sweep=true`, que libera uma limpeza grande no destino. No contínuo, só `reload` aceita |
| `GET /pipelines/{id}/samples?range=` | viewer | → `Sample[]` |
| `GET /pipelines/{id}/loads` | viewer | → `Load[]`, as 50 últimas. `can_confirm`: a limpeza não rodou, e `?confirm_sweep=true` resolve |
| `GET /pipelines/{id}/records` | editor | → `RecordPair[]`, os 50 últimos |
| `GET /pipelines/{id}/dead-letters?state=&cursor=` | viewer | → `DeadLetterPage`; `record` vazio para viewer |
| `POST /pipelines/{id}/dead-letters` | editor | `DeadLetterDecision` → `DeadLetterDecided`; `along` conta os mais antigos da mesma linha que foram junto. Com `all`, mande em `until` o id mais novo que a pessoa viu |
| `GET /pipelines/{id}/verifications` | viewer | → `Verification[]` |
| `GET /pipelines/{id}/logs?cursor=` | viewer | → `Page<LogLine>` |
| `POST /preview` | editor | `PreviewRequest` → `Preview` |

Use `DELETE /pipelines/{id}?force=true` quando a origem não volta. O pipeline some na hora, mesmo que uma exclusão
normal já esteja em andamento, e o Pipedeck não fala com a origem. A resposta diz o que pode ter ficado em cada conector
e o comando que apaga:

```json
{"leftovers": [{"connector": {"id": "0190…", "name": "Loja"},
                "items": [{"what": "Slot de replicação", "name": "pipedeck_pedidos_a1b2c3",
                           "command": "SELECT pg_drop_replication_slot(slot_name) FROM …"}]}]}
```

`leftovers` vazio diz que nada ficou. Os nomes e os comandos também vão para a auditoria (`pipeline.force_delete`) e para
um evento de aviso por item. No Postgres, um slot esquecido segura o log até encher o disco. Rode o comando.

`DELETE /connectors/{id}?force=true` faz o mesmo por um conector que só uma limpeza antiga segura. O pipeline dela já trocou
de origem ou já sumiu. A resposta tem o mesmo formato, e a ação na auditoria é `connector.force_delete`. Um conector que
um pipeline usa continua com 409.

## Administração

| Rota | Perfil | Corpo → resposta |
|---|---|---|
| `GET /users` | admin | → `User[]` |
| `POST /users` | admin | `CreateUser` → 201 `User` |
| `PUT /users/{id}` | admin | `UpdateUser` → `User` |
| `DELETE /users/{id}` | admin | `?revoke_tokens=false` mantém os tokens da pessoa → 204 |
| `GET /tokens` | admin | → `Token[]` |
| `POST /tokens` | admin | `CreateToken` → 201 `CreatedToken` |
| `DELETE /tokens/{id}` | admin | → 204 |
| `GET /audit?cursor=&actor=&action=` | admin | → `Page<AuditEntry>` |
| `GET /settings` | admin | → `Settings` |
| `PUT /settings` | admin | `UpdateSettings` → `Settings`; o que não vem fica como está |
| `GET /workers` | admin | → `Worker[]` |

Bloquear uma pessoa, apagar a conta ou baixar o perfil revoga os tokens que ela criou. Para manter, mande
`revoke_tokens: false` em `UpdateUser` ou `?revoke_tokens=false` ao apagar. `User.tokens` diz quantos ainda valem, e a auditoria diz quantos caíram.
Uma tela aberta com o acesso perdido fecha em cerca de um segundo.

O último admin ativo não pode perder o perfil, o acesso nem a conta. Ninguém muda o próprio perfil.
