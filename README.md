# Stock market data platform

Try the [production simulator](https://stock.chigart.workers.dev/).

This project combines a stock-trading simulator with a market-data platform. It streams real-time Alpaca trades, quotes, and minute bars (IEX by default), and replays historical prices in simulated portfolios—without placing real trades. Historical inputs combine NASDAQ/NYSE files with a delisted-assets archive, helping reduce, but not eliminate, survivorship bias. See the [historical dataset guide](docs/ingestion/historical-dataset.md).

Built with Python/FastAPI, React/TypeScript, Kafka, Spark Structured Streaming, Airflow, ClickHouse, PostgreSQL, Parquet, Docker Compose, and Cloudflare Workers. Live data flows through **Alpaca → Kafka → Spark → ClickHouse**. Historical data follows **Raw → Bronze → Silver → Core → Marts → Gold**: immutable CSVs, source-preserving and validated Parquet, ClickHouse analytics, and versioned Gold datasets for reproducible simulator sessions. Quality reports, replay checkpoints, and checksums support reliable processing; production sessions use pinned Gold data, separate from analytics.

[![Telegram](https://img.shields.io/badge/Telegram-26A5E4?style=for-the-badge&logo=telegram&logoColor=white)](https://telegram.me/antonmalkovdev)
[![LinkedIn](https://img.shields.io/badge/LinkedIn-0A66C2?style=for-the-badge&logo=linkedin&logoColor=white)](https://www.linkedin.com/in/antmalk/)
[![MIT License](https://img.shields.io/badge/License-MIT-yellow?style=for-the-badge)](./LICENSE)

![Stock game](./docs/images/1.png)

![Streaming dashboard](./docs/images/2.png)

## Prerequisites

- Docker Compose v2
- GNU Make
- Python 3.11+
- Node.js 20+ (frontend)
- Java 17, 21, or 25 (Spark)

## Installation and environment setup

```bash
cp .env.example .env
make validate
```

## Starting and checking infrastructure

```bash
make up
make status
```

## Local browser UIs

| Interface | URL | Availability |
|---|---|---|
| Airflow | [http://localhost:8080](http://localhost:8080) | After `make up`; credentials are in `.env`. |
| Simulation API | [http://localhost:8000/docs](http://localhost:8000/docs) | After `make up`; local OpenAPI UI. |
| Stock simulator | [http://localhost:5173](http://localhost:5173) | After `make frontend-dev`. |
| Data-engineering dashboard | [http://localhost:5174](http://localhost:5174) | After `make dashboard-dev`. |
| Dashboard API | [http://localhost:8001/docs](http://localhost:8001/docs) | After `make up`; local-only operations and observability API. |
| Spark application UI | [http://localhost:4040](http://localhost:4040) | While a local Spark task is running. |
| Spark Standalone master | [http://localhost:8081](http://localhost:8081) | After `make up` or `make spark-standalone-start`. |
| Spark Standalone worker | [http://localhost:8082](http://localhost:8082) | While the local Spark worker is running. |
| Prometheus | [http://localhost:9090](http://localhost:9090) | After `make monitoring-up`. |
| Grafana | [http://localhost:3000](http://localhost:3000) | After `make monitoring-up`; credentials are in `.env`. |
| Pushgateway | [http://localhost:9091](http://localhost:9091) | After `make monitoring-up`. |
| ClickHouse Play | [http://localhost:8123/play](http://localhost:8123/play) | With ClickHouse running; credentials are in `.env`. |
| ClickHouse SQL Console | [http://localhost:8123/ui](http://localhost:8123/ui) | With ClickHouse running. |
| ClickHouse Dashboards | [http://localhost:8123/dashboard](http://localhost:8123/dashboard) | With ClickHouse running. |
| ClickStack | [http://localhost:8123/clickstack](http://localhost:8123/clickstack) | With ClickHouse running. |

## Logs

```bash
make logs
```

## Python application

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -e ".[api,dev]"
```

## Frontend development

```bash
make frontend-install
make frontend-dev
```

## Production deployment and updates

- Frontend: deploy through Cloudflare Workers Builds.
- API: deploy a versioned Docker image behind Caddy.
- Database and data: review migrations; preserve existing versioned Gold releases.

## Historical dataset discovery and quality

```bash
make clickhouse-init
python -m stock_market_platform historical discover
python -m stock_market_platform historical validate
python -m stock_market_platform historical bronze
python -m stock_market_platform historical silver
python -m stock_market_platform historical warehouse
python -m stock_market_platform historical marts
python -m stock_market_platform historical gold --datasets game_daily_bars
```

Airflow DAG: `historical_batch_pipeline`. See the [historical dataset guide](docs/ingestion/historical-dataset.md).

## Historical trading simulator

```bash
python -m stock_market_platform simulator inspect --gold-dir data/gold
python -m stock_market_platform simulator run --gold-dir data/gold --instrument-keys replace-with-instrument-key --start-date 2010-01-01 --end-date 2020-12-31 --starting-cash 100000
```

## Local Spark setup

```bash
make spark-setup
```

## Querying ClickHouse

Use the [ClickHouse browser UI](http://localhost:8123/play) or the [SQL query examples](docs/analytics/queries/).

## Alpaca ingestion workflow

Test stream:

```bash
make ingest-alpaca-test
```

Live feed (stop with Ctrl-C):

```bash
make ingest-alpaca
```

## Integration tests

```bash
make test-unit
make test-integration
make test-clickhouse-integration
make lint
```

## Spark streaming tests

```bash
make test-spark
make test-spark-integration
```

## Stopping infrastructure

```bash
make down
```

## Resetting infrastructure

Destructive: removes local Kafka, ClickHouse, and PostgreSQL data.

```bash
make reset
```
