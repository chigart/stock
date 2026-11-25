.DEFAULT_GOAL := help

KAFKA_COMPOSE := docker compose --env-file .env -f infrastructure/docker-compose.yml

.PHONY: help up down status logs logs-kafka logs-clickhouse logs-postgres reset validate \
	kafka-topics-init kafka-topics-list kafka-topics-describe kafka-produce \
	kafka-consume test-unit test-integration lint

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

kafka-topics-init: ## Create and verify the required Kafka topics
	@python -m stock_market_platform topics init

kafka-topics-list: ## List Kafka topics
	@$(KAFKA_COMPOSE) exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

kafka-topics-describe: ## Describe Kafka topics
	@$(KAFKA_COMPOSE) exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe

kafka-produce: ## Publish a sample batch of synthetic trades
	@python -m stock_market_platform produce --type trade --count 10 --rate 10 --seed 42

kafka-consume: ## Consume market events as the local debug group
	@python -m stock_market_platform consume --topics market.trades market.quotes market.bars --group-id market-data-debug

test-unit: ## Run unit tests
	@python -m pytest tests/unit -v

test-integration: ## Run tests requiring local infrastructure
	@python -m pytest tests/infrastructure tests/integration -v

lint: ## Run Ruff lint checks
	@ruff check .
