## Task 1 — Production Monitoring Infrastructure

- Deploy Prometheus and Grafana on the production VPS using the existing production Docker Compose architecture.
- Configure monitoring for FastAPI, PostgreSQL, ClickHouse, Caddy, Docker containers, and host-level resources.
- Collect API request metrics: request rate, latency, error rate, and availability.
- Collect database metrics: availability, connections, resource usage, storage, and query performance where supported.
- Collect infrastructure metrics: CPU, memory, disk usage, network activity, and container health.
- Keep monitoring endpoints and dashboards private; do not expose Prometheus or database exporters publicly.
- Configure persistent storage and appropriate resource limits for monitoring services.

## Task 2 — Grafana Dashboards, Alerting & Logs

- Create production dashboards covering:
  - Overall application and API health.
  - API traffic, latency, and errors.
  - PostgreSQL and ClickHouse health and resource usage.
  - Caddy and container status.
  - VPS CPU, memory, disk, and network usage.
- Configure Prometheus alerting for service unavailability, elevated API errors or latency, database failures, disk pressure, and resource exhaustion.
- Configure alert delivery through a practical notification channel.
- Implement structured application logs and Docker log rotation with retention limits.
- Ensure logs and metrics provide enough information to diagnose production failures without introducing high-cardinality metrics.
- Add an external uptime monitor for the public frontend and API, independent of the VPS monitoring stack.

## Task 3 — Automated Backups & Retention

- Provide a manually invoked PostgreSQL backup for operational application data.
- Provide manually invoked ClickHouse Core and Marts exports.
- Include selected immutable, versioned Parquet game releases and their manifests.
- Keep secrets out of backup archives; protect backup files with restrictive permissions.
- Document secure manual transfer from the VPS to the user's local PC over SCP or rsync.
- Verify SHA-256 checksums, PostgreSQL archive readability, ClickHouse schema/counts, and Gold manifest/data integrity.
- Define a manual retention policy and document the expected recovery point for each backup.
- Implement non-destructive restoration procedures for PostgreSQL, ClickHouse, and Gold releases.
- Do not add scheduled jobs, automatic transfers, or object-storage dependencies.
- Keep backup and recovery commands manually initiated and resource use bounded on the 8 GB VPS.

## Task 4 — Disaster Recovery & Production Hardening

- Implement and test restoration procedures for PostgreSQL, ClickHouse, and versioned Parquet game datasets.
- Verify that restored datasets pass manifest, checksum, schema, and coverage validation.
- Test recovery of the application after database restoration and container/service restarts.
- Verify Docker restart policies and service recovery after a VPS reboot.
- Review SSH configuration, firewall rules, exposed ports, Docker networking, database permissions, and service access.
- Verify secrets are not committed to Git, included in container images, or exposed through logs.
- Review Caddy HTTPS configuration, API CORS settings, security headers, and rate limiting.
- Check container privileges, mounted volumes, and service permissions; apply least-privilege settings where practical.
- Fix identified security and reliability issues without introducing unnecessary infrastructure complexity.

## Task 5 — Production Readiness & Operational Documentation

- Perform an end-to-end production validation covering frontend access, authentication, user isolation, portfolios, trading sessions, historical replay, orders, executions, and accounting.
- Verify monitoring and alerting by testing representative failure scenarios.
- Perform a full manual backup-and-restore test and document its results.
- Verify that the production application continues to use:
  - PostgreSQL for operational application state.
  - ClickHouse for analytical queries.
  - Pinned versioned Parquet datasets for game simulation and historical replay.
- Document production architecture, deployed services, monitoring, alerts, manual backup retention, restoration, and recovery procedures.
- Document common operational procedures for deployment, updates, service restarts, troubleshooting, and incident recovery.
- Update the main project documentation to reflect the final production architecture and deployment.

Repository-level recovery validation completed: PostgreSQL was restored to a
new local database with all 10 public tables and matching table row counts;
all six ClickHouse Core/Marts tables were restored and count-checked, including
a one-row date fixture; and the Gold manifest checksum and simulator inspection
passed after extraction. This does not constitute a live VPS recovery test.