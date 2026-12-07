# Milestone 8 — Monitoring & Observability

## Task 1 — Prometheus & Grafana Infrastructure
- Introduce Prometheus and Grafana into the local Docker Compose environment.
- Configure persistent storage, environment variables, service networking, and resource limits.
- Define Prometheus scrape targets and scrape intervals for the local infrastructure.
- Configure Grafana with Prometheus as its default data source.
- Provision dashboards and data sources through configuration files where practical.
- Ensure monitoring services start independently and do not interfere with the existing data pipelines.

## Task 2 — Infrastructure & Service Monitoring
- Configure monitoring for the host machine, Docker containers, Kafka, ClickHouse, PostgreSQL, and Airflow.
- Add appropriate exporters or native Prometheus endpoints where available.
- Monitor CPU, memory, disk usage, network activity, container health, and service availability.
- Monitor Kafka broker health, topic throughput, consumer lag, and partition availability.
- Monitor ClickHouse query activity, inserts, storage usage, merge activity, and query failures.
- Monitor PostgreSQL connections, database availability, and resource usage.
- Monitor Airflow scheduler, DAG processor, executor, task states, and worker health.
- Avoid unnecessary exporters and excessive metric cardinality.

## Task 3 — Data Pipeline & Data Quality Observability
- Instrument historical ingestion, Spark Streaming, Spark Batch, and Airflow workflows.
- Expose pipeline execution metrics, including processing duration, records read/written, throughput, failures, retries, and last successful execution.
- Monitor Kafka ingestion and streaming processing health, including event throughput, processing latency, consumer lag, and failed events.
- Monitor Raw-to-Bronze and Bronze-to-Silver processing, including source files processed, records read, valid records, rejected records, and output volume.
- Monitor Silver-to-Core DWH loading, including inserted records, duplicate handling, load duration, and failures.
- Monitor Core-to-Marts transformations, including execution status, freshness, row counts, and processing duration.
- Track data-quality metrics such as invalid OHLCV records, missing values, duplicate records, and unresolved instrument mappings.
- Preserve dataset and pipeline version metadata in metrics or logs where appropriate, without creating high-cardinality Prometheus labels.
- Do not introduce a mandatory Gold layer or Gold-specific monitoring.

## Task 4 — Grafana Dashboards & Alerting
- Create dashboards for infrastructure health, Kafka, Spark Streaming, Spark Batch, Airflow, ClickHouse, and overall pipeline health.
- Create a data pipeline overview dashboard showing the status and freshness of each actual processing stage:
  Raw → Bronze → Silver → Core → Marts.
- Include relevant throughput, latency, record counts, data-quality metrics, and failure indicators.
- Configure Prometheus alerting rules for service unavailability, excessive resource usage, Kafka consumer lag, failed Airflow tasks, pipeline failures, and stale data.
- Configure alerts for critical data-quality failures and unexpected drops in processing volume.
- Ensure alerts use meaningful thresholds and avoid excessive noise.
- Document dashboard purpose, metric definitions, and alert severity.

## Task 5 — Instrumentation, Testing & Documentation
- Integrate application-level Prometheus metrics into ingestion scripts, Spark jobs, and relevant pipeline components.
- Ensure metrics remain available across task retries and pipeline restarts where appropriate.
- Add health checks and readiness checks for monitoring services.
- Test metric collection, dashboard queries, alert rules, and failure scenarios.
- Verify that monitoring remains functional during normal processing and simulated component failures.
- Document monitoring architecture, exporters, metrics, dashboards, alerts, and troubleshooting procedures.
- Ensure monitoring configuration can be reused and adapted for the separate production monitoring environment without deploying the local DE infrastructure to production.