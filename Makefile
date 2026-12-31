.DEFAULT_GOAL := help
SHELL := /bin/bash

# O wildcard tira o que já foi apagado mas ainda está no índice do git.
DOCS     = $(wildcard $(shell git ls-files --cached --others --exclude-standard '*.md'))
# Perfis do compose para o "make up": trafego, kafka, arquivos, mongo, observabilidade. Separe com vírgula.
PROFILES ?=
COMPOSE  := docker compose

# Com o Jaeger no ar, o Pipedeck passa a mandar os rastros para ele.
ifneq (,$(findstring observabilidade,$(PROFILES)))
export OTEL_EXPORTER_OTLP_ENDPOINT ?= http://jaeger:4318
endif
export COMPOSE_PROFILES := $(PROFILES)

.PHONY: help
help: ## mostra os alvos
	@grep -hE '^[a-z0-9-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "} {printf "  %-12s %s\n", $$1, $$2}'

# ---------------------------------------------------------------- ambiente local

.PHONY: up
up: room ## sobe tudo em http://localhost:8090 e cria os exemplos; PROFILES=kafka,mongo
	$(COMPOSE) up --detach --build --wait
	@python3 -u scripts/demo.py setup

# O disco do Docker é um só para todos os projetos da máquina. Se ele encher, os bancos dos outros param.
.PHONY: room
room:
	@docker image inspect $${PIPEDECK_IMAGE:-pipedeck:dev} >/dev/null 2>&1 || [ "$(FORCE)" = 1 ] || { \
	  free=$$(docker run --rm --entrypoint df postgres:18 -m / | awk 'END { print $$4 }'); \
	  [ "$$free" -ge 15000 ] || { echo "erro: o Docker tem $$((free / 1000)) GB livres, e a primeira construção usa até 15 GB. Libere espaço ou rode com FORCE=1" >&2; exit 1; }; }

.PHONY: verify
verify: ## muda as origens e compara com o destino, linha a linha
	@python3 -u scripts/demo.py verify

CUSTOMERS ?= 100
ORDERS    ?= 1000
.PHONY: seed
seed: ## insere dados na loja; CUSTOMERS=100 ORDERS=1000
	@$(COMPOSE) exec -T source psql -U loja -d loja -v ON_ERROR_STOP=1 -qAt \
	  -c "call semeia($(CUSTOMERS), $(ORDERS))" \
	  -c "select 'A loja tem '||(select count(*) from clientes)||' clientes e '||(select count(*) from pedidos)||' pedidos.'"

.PHONY: traffic
traffic: ## muda a loja sem parar
	$(COMPOSE) --profile trafego up --detach traffic

.PHONY: traffic-off
traffic-off: ## para as mudanças na loja
	$(COMPOSE) --profile trafego rm --stop --force traffic

.PHONY: status
status: ## mostra os contêineres e a memória de cada um
	@$(COMPOSE) --profile '*' ps --format 'table {{.Service}}\t{{.Status}}\t{{.Ports}}'
	@ids=$$($(COMPOSE) --profile '*' ps --quiet); [ -z "$$ids" ] || docker stats --no-stream --format 'table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}' $$ids

.PHONY: logs
logs: ## segue o log do Pipedeck
	$(COMPOSE) logs --follow --tail 100 pipedeck

.PHONY: down
down: ## apaga o ambiente e os dados dele
	$(COMPOSE) --profile '*' down --volumes --remove-orphans

# ---------------------------------------------------------------- código

web/node_modules: web/pnpm-lock.yaml web/package.json
	cd web && pnpm install --frozen-lockfile
	@touch $@

.PHONY: ui
ui: web/node_modules ## constrói a tela em web/dist
	cd web && pnpm build

.PHONY: build
build: ui ## constrói target/release/pipedeck para esta máquina, com a tela dentro
	cargo build --release --locked --package pipedeck

.PHONY: types
types: ## escreve para a tela os tipos da API e o catálogo de exemplo
	UPDATE_TYPES=1 cargo test --package pipedeck-core --test typescript
	UPDATE_TYPES=1 cargo test --package pipedeck catalogo

.PHONY: fmt
fmt: ## formata o código Rust
	cargo fmt --all

.PHONY: check
check: check-rust check-ui docs-lint ## roda tudo o que não precisa de contêiner

.PHONY: check-rust
check-rust: ## formato, clippy e testes
	cargo fmt --all --check
	cargo clippy --workspace --all-targets --all-features --locked -- --deny warnings
	cargo test --workspace --all-features --locked

.PHONY: check-ui
check-ui: web/node_modules ## tipos, estilo e testes da tela
	cd web && pnpm types && pnpm lint && pnpm test

.PHONY: docs-lint
docs-lint: ## confere o português simplificado da documentação
	python3 .claude/skills/ste100-pt-br/scripts/lint.py $(DOCS)

.PHONY: ui-e2e
ui-e2e: web/node_modules ## testa a tela no navegador, com acessibilidade
	cd web && pnpm exec playwright install chromium-headless-shell && pnpm e2e

.PHONY: e2e
e2e: ## prova as garantias com quedas provocadas; ONLY=copia,estado escolhe
	python3 -u scripts/e2e.py $(if $(ONLY),--only $(ONLY))

.PHONY: kind
kind: ## instala o chart em um Kubernetes dentro do Docker, derruba pods, atualiza e compara os dados
	@docker image inspect postgres:18 >/dev/null 2>&1 || docker pull --quiet postgres:18
	python3 -u scripts/kind.py

.PHONY: bench
bench: ## mede o motor em memória
	cargo bench --package pipedeck-engine

.PHONY: audit
audit: web/node_modules ## procura falhas conhecidas e licenças fora da lista nas dependências
	cargo deny --all-features check
	cd web && pnpm audit --prod

# ---------------------------------------------------------------- instalação

.PHONY: chart
chart: ## confere o chart Helm em todas as formas de instalar
	scripts/chart.sh

.PHONY: terraform
terraform: ## valida os módulos e planeja cada um com provedores simulados
	scripts/terraform.sh

.PHONY: publish
publish: ## publica a imagem; REGISTRY=... TAG=... CLOUD=aws|gcp
	scripts/cloud.sh publish

.PHONY: deploy
deploy: ## instala na nuvem; KUBE_CONTEXT=... REGISTRY=... TAG=... DATABASE_URL=... HOST=... CLOUD=aws|gcp
	scripts/cloud.sh deploy
