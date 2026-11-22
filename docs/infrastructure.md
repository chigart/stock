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
