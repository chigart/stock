# Local Infrastructure Images

The Compose stack uses explicit image tags rather than floating `latest` tags.
These versions were checked against the official release and image listings on
2026-11-22.

| Service | Image | Pinned version | Official source |
|---|---|---:|---|
| Apache Kafka | `apache/kafka` | `4.4.0` | [Kafka releases](https://kafka.apache.org/community/downloads/), [Kafka Docker guide](https://kafka.apache.org/44/getting-started/docker/) |
| ClickHouse | `clickhouse/clickhouse-server` | `26.10.3.7` | [ClickHouse Docker image](https://hub.docker.com/r/clickhouse/clickhouse-server) |
| PostgreSQL | `postgres` | `18.7` | [PostgreSQL Docker image](https://hub.docker.com/_/postgres) |

The selected tags are recorded in
[`infrastructure/docker-compose.yml`](../infrastructure/docker-compose.yml).
Update them deliberately after checking release support and compatibility.

## ClickHouse

ClickHouse is limited to 1.5 GiB of container memory. Its global server
allocation limit is 1.2 GB and the default per-query limit is 800 MB, leaving
headroom for the server process and other containers on the host.

`CLICKHOUSE_USER` and `CLICKHOUSE_PASSWORD` are initialization credentials;
do not use them in application connections. The initialization script creates
the application account from `CLICKHOUSE_APP_USER` and
`CLICKHOUSE_APP_PASSWORD`, granting only `SELECT`, `INSERT`, and `CREATE TABLE`
on `CLICKHOUSE_DATABASE`. The health check authenticates as that application
account and runs `SELECT 1`.

The image runs initialization scripts only when it initializes an empty data
volume. The ClickHouse initialization script is safe to run again after
changing credentials or permissions:

```bash
docker compose -f infrastructure/docker-compose.yml exec clickhouse \
  /docker-entrypoint-initdb.d/01-create-app-user.sh
```

The HTTP and native ports are bound to the local host only. Connect from the
host through `localhost:8123` or `localhost:9000`, and from other Compose
services through `clickhouse:9000`.

## Kafka memory

The Kafka container is limited to 1 GiB, with its JVM heap fixed at 512 MiB
(`-Xms512m -Xmx512m`). This leaves memory for JVM native/off-heap allocations
and other process overhead; heap size is not the container's total memory use.

Kafka writes its logs to `/var/lib/kafka/data`, backed by the `kafka_data`
named volume. This directory is present in the pinned image and writable by
its non-root `appuser`.
