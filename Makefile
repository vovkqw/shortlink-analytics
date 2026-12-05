GO ?= go
VERSION ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo dev)
COMPOSE ?= docker compose --env-file .env -f deploy/docker-compose.yml
K6 ?= k6
BASE_URL ?= http://localhost:8080
CODES_FILE ?= $(CURDIR)/scripts/k6/codes.txt
GOLANGCI_LINT_VERSION ?= v2.15.0
GOLANGCI_LINT ?= $(GO) run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
GITLEAKS_VERSION ?= v8.28.0
GOVULNCHECK_VERSION ?= v1.1.4
MIGRATE_IMAGE ?= migrate/migrate:v4.20.1
MIGRATE_NETWORK ?= shortlink-analytics_default

-include .env

# Переменные из .env экспортируются в дочерние процессы.
export
export VERSION

.DEFAULT_GOAL := help

.PHONY: help build run-api run-consumer test test-integration e2e lint security up down down-v observability ps logs check kafka-init env-check migrate-up migrate-down ch-migrate bench bench-seed bench-consumer bench-full bench-seed bench-consumer

help: ## Показать список целей
	@printf 'ShortLink Analytics\n\n'
	@awk 'BEGIN {FS = ":.*## "}; /^[a-zA-Z0-9_-]+:.*## / {printf "  %-14s %s\n", $$1, $$2}' $(firstword $(MAKEFILE_LIST))

build: ## Собрать все Go-пакеты
	$(GO) build ./...

run-api: ## Запустить API локально
	$(GO) run ./cmd/api

run-consumer: ## Запустить consumer локально
	$(GO) run ./cmd/consumer

test: ## Запустить unit-тесты
	$(GO) test ./...

test-integration: ## Запустить integration-тесты (Docker, race)
	$(GO) test -tags=integration -race -count=1 -p 1 -timeout 15m ./...

e2e: env-check ## Прогнать e2e smoke против запущенного compose-стека
	./scripts/e2e.sh

lint: ## Запустить golangci-lint
	@echo "golangci-lint $(GOLANGCI_LINT_VERSION)"
	$(GOLANGCI_LINT) run

security: ## Проверить секреты и уязвимости зависимостей
	$(GO) run github.com/zricethezav/gitleaks/v8@$(GITLEAKS_VERSION) detect --source . --verbose --config .gitleaks.toml
	$(GO) run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) ./...

up: env-check ## Поднять стек, дождаться health и создать Kafka topic
	# Consumer health depends on the topic, so start infra first, create the topic,
	# then start api/consumer with one-shot migrations as dependencies.
	$(COMPOSE) up -d --wait --wait-timeout 120 postgres redis kafka clickhouse
	$(MAKE) kafka-init
	$(COMPOSE) up -d --build --wait --wait-timeout 180 api consumer

down: env-check ## Остановить стек, данные сохранить
	$(COMPOSE) down

down-v: env-check ## Остановить стек и удалить данные (вместо make down -v)
	$(COMPOSE) down -v

observability: env-check ## Поднять стек и включить Prometheus + Grafana
	$(MAKE) up
	$(COMPOSE) --profile observability up -d --wait --wait-timeout 180 prometheus grafana kafka-exporter

ps: env-check ## Показать статус контейнеров
	$(COMPOSE) ps

logs: env-check ## Смотреть логи стека
	$(COMPOSE) logs -f --tail=100

check: env-check ## Проверить PostgreSQL, Redis, Kafka и ClickHouse
	$(COMPOSE) exec -T postgres pg_isready -U shortlink -d shortlink
	$(COMPOSE) exec -T redis redis-cli ping
	$(COMPOSE) exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic link.clicks
	$(COMPOSE) exec -T clickhouse clickhouse-client --password "$$CLICKHOUSE_PASSWORD" --query 'SELECT 1'

kafka-init: env-check ## Создать Kafka topic link.clicks
	sh ./deploy/kafka-init.sh

env-check: ## Проверить наличие .env
	@test -f .env || (echo "missing .env: cp .env.example .env" >&2; exit 1)

migrate-up: env-check ## Применить миграции PostgreSQL
	@set +e; \
	out=$$(docker run --rm --network $(MIGRATE_NETWORK) \
		-v "$(CURDIR)/migrations:/migrations:ro" \
		$(MIGRATE_IMAGE) -path=/migrations \
		-database "postgres://shortlink:$$POSTGRES_PASSWORD@postgres:5432/shortlink?sslmode=disable" up 2>&1); \
	rc=$$?; \
	printf '%s\n' "$$out"; \
	if [ $$rc -eq 0 ]; then exit 0; fi; \
	if printf '%s\n' "$$out" | grep -q 'no change'; then echo 'migrate-up: no change'; exit 0; fi; \
	exit $$rc

migrate-down: env-check ## Откатить одну миграцию PostgreSQL
	@$(COMPOSE) exec -T postgres pg_isready -U shortlink -d shortlink >/dev/null 2>&1 || \
		{ echo 'migrate-down: postgres is not ready' >&2; exit 1; }; \
	version=$$($(COMPOSE) exec -T postgres psql -U shortlink -d shortlink -tAc \
		"SELECT COALESCE(MAX(version), 0) FROM schema_migrations" 2>/dev/null | tr -d '[:space:]'); \
	if [ -z "$$version" ] || [ "$$version" = "0" ]; then echo 'migrate-down: no change'; exit 0; fi; \
	set +e; \
	out=$$(docker run --rm --network $(MIGRATE_NETWORK) \
		-v "$(CURDIR)/migrations:/migrations:ro" \
		$(MIGRATE_IMAGE) -path=/migrations \
		-database "postgres://shortlink:$$POSTGRES_PASSWORD@postgres:5432/shortlink?sslmode=disable" down 1 2>&1); \
	rc=$$?; \
	printf '%s\n' "$$out"; \
	if [ $$rc -eq 0 ]; then exit 0; fi; \
	if printf '%s\n' "$$out" | grep -q 'no change'; then echo 'migrate-down: no change'; exit 0; fi; \
	exit $$rc

ch-migrate: env-check ## Применить SQL-миграции ClickHouse
	@set -e; \
	files=$$(ls migrations/clickhouse/*.sql 2>/dev/null || true); \
	if [ -z "$$files" ]; then echo 'ch-migrate: no ClickHouse migrations'; exit 0; fi; \
	for f in $$files; do \
		$(COMPOSE) exec -T clickhouse clickhouse-client --password "$$CLICKHOUSE_PASSWORD" --database "$${CLICKHOUSE_DB:-analytics}" --multiquery < "$$f"; \
	done

bench-seed: env-check ## Создать 1000 bench-ссылок и codes.txt
	BASE_URL="$(BASE_URL)" CODES_FILE="$(CODES_FILE)" ./scripts/k6/seed.sh

bench: env-check ## Запустить seed, redirect и stats k6-сценарии
	$(MAKE) bench-seed
	BASE_URL="$(BASE_URL)" CODES_FILE="$(CODES_FILE)" $(K6) run --include-system-env-vars --out json=bench/k6.json scripts/k6/redirect.js
	BASE_URL="$(BASE_URL)" CODES_FILE="$(CODES_FILE)" $(K6) run --include-system-env-vars scripts/k6/stats.js

bench-consumer: env-check ## Запустить consumer-бенчмарк
	./scripts/bench/consumer.sh

bench-full: env-check ## Полный прогон: seed, redirect, 1M consumer, stats после 1M
	$(MAKE) bench-seed
	BASE_URL="$(BASE_URL)" CODES_FILE="$(CODES_FILE)" $(K6) run --include-system-env-vars --out json=bench/k6.json scripts/k6/redirect.js
	$(MAKE) bench-consumer
	BASE_URL="$(BASE_URL)" CODES_FILE="$(CODES_FILE)" $(K6) run --include-system-env-vars scripts/k6/stats.js
