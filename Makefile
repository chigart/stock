.DEFAULT_GOAL := help

.PHONY: help up down status logs logs-kafka logs-clickhouse logs-postgres reset validate

help: ## Show available targets
	@awk 'BEGIN {FS = ":.*##"} /^[a-zA-Z0-9_-]+:.*##/ {printf "  %-20s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

up: ## Start infrastructure and wait for healthy services
	@./scripts/start.sh

down: ## Stop infrastructure without deleting data
	@./scripts/stop.sh

status: ## Show service and health status
	@./scripts/status.sh

logs: ## Show logs for all services
	@./scripts/logs.sh

logs-kafka: ## Show Kafka logs
	@./scripts/logs.sh kafka

logs-clickhouse: ## Show ClickHouse logs
	@./scripts/logs.sh clickhouse

logs-postgres: ## Show PostgreSQL logs
	@./scripts/logs.sh postgres

reset: ## Destructively remove infrastructure data after confirmation
	@./scripts/reset.sh

validate: ## Validate the Compose configuration
	@docker compose --env-file .env -f infrastructure/docker-compose.yml config --quiet
