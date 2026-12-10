.DEFAULT_GOAL := help

KAFKA_COMPOSE := PROJECT_ROOT_HOST=$(CURDIR) AIRFLOW_UID=$(shell id -u) docker compose --env-file .env -f infrastructure/docker-compose.yml

.PHONY: help up down status logs logs-kafka logs-clickhouse logs-postgres logs-airflow logs-api reset validate \
	kafka-topics-init kafka-topics-list kafka-topics-describe kafka-produce \
	kafka-consume ingest-alpaca ingest-alpaca-test ingest-alpaca-dry-run \
	clickhouse-init stream-start stream-status stream-stop test-unit test-integration \
	frontend-install frontend-dev frontend-build frontend-test frontend-test-e2e \
	dashboard-install dashboard-dev dashboard-build dashboard-test \
	test-clickhouse-integration test-ingestion test-spark test-spark-integration \
	lint spark-setup spark-standalone-start spark-standalone-status \
	spark-standalone-stop airflow-up airflow-down monitoring-up monitoring-down \
	monitoring-status

help: ## Show available targets
	@awk 'BEGIN {FS = ":.*##"} /^[a-zA-Z0-9_-]+:.*##/ {printf "  %-20s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

up: ## Start the default local stack, including Airflow and host Spark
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

logs-airflow: ## Show Airflow logs
	@./scripts/logs.sh airflow

logs-api: ## Show simulation API logs
	@./scripts/logs.sh api

reset: ## Destructively remove infrastructure data after confirmation
	@./scripts/reset.sh

validate: ## Validate the Compose configuration
	@docker compose --env-file .env -f infrastructure/docker-compose.yml config --quiet

frontend-install: ## Install local React frontend dependencies
	@npm --prefix frontend install

frontend-dev: ## Start the React frontend with the local API proxy
	@npm --prefix frontend run dev

frontend-build: ## Type-check and build the frontend
	@npm --prefix frontend run build

frontend-test: ## Run frontend unit and component tests
	@npm --prefix frontend test

frontend-test-e2e: ## Run browser workflows with deterministic API fixtures
	@npm --prefix frontend run test:e2e

dashboard-install: ## Install the separate data-engineering dashboard dependencies
	@npm --prefix dashboard/frontend install

dashboard-dev: ## Run the local data-engineering dashboard frontend
	@npm --prefix dashboard/frontend run dev

dashboard-build: ## Type-check and build the data-engineering dashboard
	@npm --prefix dashboard/frontend run build

dashboard-test: ## Run data-engineering dashboard component tests
	@npm --prefix dashboard/frontend test

spark-setup: ## Install Java and the Python 3.11 host Spark environment (Ubuntu/Debian)
	@sudo -A apt-get update
	@sudo -A apt-get install -y openjdk-17-jdk
	@sudo -A update-alternatives --set java /usr/lib/jvm/java-17-openjdk-$$(dpkg --print-architecture)/bin/java
	@sudo -A update-alternatives --set javac /usr/lib/jvm/java-17-openjdk-$$(dpkg --print-architecture)/bin/javac
	@python3.11 -m venv .venv-spark
	@.venv-spark/bin/python -m pip install -e ".[spark]"

spark-standalone-start: ## Start the local host Spark Standalone master and worker
	@./scripts/spark-standalone.sh start

spark-standalone-status: ## Check the local host Spark Standalone master and worker
	@./scripts/spark-standalone.sh status

spark-standalone-stop: ## Stop the local host Spark Standalone master and worker
	@./scripts/spark-standalone.sh stop

airflow-up: up ## Alias for starting the default Airflow-enabled local stack

airflow-down: ## Stop Airflow and the host Spark Standalone services
	@$(KAFKA_COMPOSE) stop airflow-api-server airflow-scheduler airflow-dag-processor airflow-triggerer airflow-init airflow-statsd-exporter
	@./scripts/spark-standalone.sh stop

monitoring-up: ## Start the optional local monitoring stack
	@$(KAFKA_COMPOSE) --profile monitoring up -d prometheus grafana pushgateway \
		node-exporter cadvisor docker-socket-proxy docker-health-exporter \
		kafka-exporter postgres-exporter airflow-statsd-exporter

monitoring-down: ## Stop monitoring services without deleting their data
	@$(KAFKA_COMPOSE) --profile monitoring stop prometheus grafana pushgateway \
		node-exporter cadvisor docker-health-exporter docker-socket-proxy \
		kafka-exporter postgres-exporter airflow-statsd-exporter

monitoring-status: ## Show monitoring service status
	@$(KAFKA_COMPOSE) --profile monitoring ps prometheus grafana pushgateway \
		node-exporter cadvisor docker-health-exporter docker-socket-proxy \
		kafka-exporter postgres-exporter airflow-statsd-exporter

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

clickhouse-init: ## Initialize the versioned ClickHouse analytics schema
	@python -m stock_market_platform clickhouse init

ingest-alpaca: kafka-topics-init ## Ingest the configured Alpaca live feed into Kafka
	@python -m stock_market_platform ingest alpaca

ingest-alpaca-test: kafka-topics-init ## Ingest Alpaca FAKEPACA test-stream data into the raw topic
	@python -m stock_market_platform ingest alpaca --test-stream

ingest-alpaca-dry-run: ## Validate the configured Alpaca stream without Kafka publishing
	@python -m stock_market_platform ingest alpaca --dry-run

stream-start: ## Start Spark stream processing
	@python -m stock_market_platform stream start

stream-status: ## Show Spark stream process status
	@python -m stock_market_platform stream status

stream-stop: ## Gracefully stop Spark stream processing
	@python -m stock_market_platform stream stop

test-unit: ## Run unit tests
	@python -m pytest tests/unit -v

test-integration: ## Run tests requiring local infrastructure
	@python -m pytest tests/infrastructure tests/integration -v

test-clickhouse-integration: ## Run ClickHouse schema, client, and query integration tests
	@python -m pytest tests/integration/test_clickhouse.py -v

test-ingestion: ## Run ingestion unit tests and the Kafka-backed pipeline test
	@python -m pytest tests/unit/providers tests/unit/test_ingestion_pipeline.py \
		tests/unit/test_ingestion_application.py tests/unit/test_kafka_producer.py \
		tests/integration/kafka/test_alpaca_ingestion.py -v

test-spark: ## Run local Spark streaming unit tests
	@python -m pytest tests/unit/spark -v

test-spark-integration: ## Run the Kafka + Spark end-to-end integration test
	@python -m pytest tests/integration/kafka/test_spark_streaming.py -v

lint: ## Run Ruff lint checks
	@ruff check .
