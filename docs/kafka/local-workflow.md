# Local Kafka workflow

This guide covers a complete local Kafka session. From the repository root,
prepare `.env` and install the Python development dependencies as described in
the [README](../../README.md#installation-and-environment-setup). Ensure
Docker Engine is available and validate the Compose configuration with
`make validate`.

## Start Kafka

Start the local infrastructure and wait for its health checks:

```bash
make up
```

The stack starts Kafka, ClickHouse, and PostgreSQL. Kafka's host listener is
configured by `KAFKA_HOST_PORT`; the Python application defaults to
`localhost:9092`. If you change the host port, keep
`KAFKA_BOOTSTRAP_SERVERS` aligned in `.env`.

## Initialize and inspect topics

Create and verify the market topics and the raw Alpaca topic. Initialization
can be repeated safely:

```bash
make kafka-topics-init
```

List topics and describe their partition and replication configuration:

```bash
make kafka-topics-list
make kafka-topics-describe
```

The expected topics are `market.trades`, `market.quotes`, `market.bars`, and
`market.raw.alpaca`, each with three partitions and replication factor one.
All use delete cleanup and seven-day retention. Initialization does not alter
existing topics; it reports configuration mismatches for manual resolution.

## Produce and consume events

Publish a deterministic sample batch of synthetic trade events:

```bash
make kafka-produce
```

The Make target uses the CLI's explicit `--type`, `--count`, `--rate`, and
`--seed` options. To publish quotes or bars, select the event type directly:

```bash
python -m stock_market_platform produce --type quote --count 10 --rate 10 --seed 42
python -m stock_market_platform produce --type bar --count 10 --rate 10 --seed 42
```

Consume all three market topics in a terminal:

```bash
make kafka-consume
```

The target uses the `market-data-debug` consumer group and runs until stopped
with Ctrl-C. To demonstrate group cooperation, start a second terminal and run
`make kafka-consume` there as well. Both consumers share the group; Kafka
assigns each partition to at most one active member. Inspect the group while
both are running:

```bash
docker compose --env-file .env -f infrastructure/docker-compose.yml \
  exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group market-data-debug
```

The output includes each partition's committed `CURRENT-OFFSET`,
`LOG-END-OFFSET`, and `LAG`. The committed offset is the next record to
consume. For more detailed multi-consumer, rebalance, recovery, independent
replay, and duplicate-delivery experiments, follow the
[partitioning and consumer-group guide](partitioning-and-consumer-groups.md)
and [offsets and delivery guide](offsets-and-delivery.md).

## Run tests and stop

Run unit tests without requiring Kafka:

```bash
make test-unit
```

Run integration tests against the local services. Configure `.env` and start
the stack first:

```bash
make test-integration
```

Run the Ruff lint checks with:

```bash
make lint
```

Stop the containers while preserving their named volumes and topic data:

```bash
make down
```

## Troubleshooting

- If services do not become healthy, inspect `make status` and `make logs-kafka`.
- If the application cannot connect, check that Kafka is running and that
  `KAFKA_BOOTSTRAP_SERVERS` matches the configured host port.
- If topic initialization reports mismatches, inspect the topic configuration
  with `make kafka-topics-describe`. Initialization does not alter an existing
  topic's partitions or delete data.
- Integration tests need service credentials in `.env`; see the
  [infrastructure guide](../infrastructure.md#integration-tests).
