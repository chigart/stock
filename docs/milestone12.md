### Task 1 — Dashboard Architecture & Application Setup

Create a separate local DE Dashboard application:
- Establish a React + TypeScript frontend with routing, reusable components, API client, and centralized state management.
- Create a dedicated lightweight backend/API for dashboard operations and integrations where required.
- Keep the dashboard separate from the Stock Simulator frontend and FastAPI backend.
- Integrate with the existing local Docker Compose environment and configuration.
- Configure environment variables, service URLs, development scripts, and local deployment.
- Restrict dashboard and backend access to the local environment; do not expose operational controls publicly.
- Reuse existing infrastructure and monitoring services instead of introducing unnecessary components.

### Task 2 — Backend Integrations & Safe Pipeline Controls

Implement the dashboard backend integrations:
- Integrate with Prometheus HTTP API to retrieve infrastructure and pipeline metrics.
- Integrate with the Airflow API to retrieve DAGs, task statuses, execution history, and trigger selected DAG runs.
- Integrate with ClickHouse for read-only queries and recent processed market data.
- Retrieve Kafka topic and consumer information through existing monitoring metrics or supported service interfaces.
- Implement operational controls for starting and stopping Alpaca ingestion and Spark Structured Streaming jobs, using the existing deployment mechanisms.
- Use allowlisted operations with validated parameters; never expose arbitrary shell commands or unrestricted Docker control through the API.
- Provide clear operation status, error handling, and execution feedback.
- Keep pipeline execution logic inside existing services and Airflow DAGs rather than duplicating it in the dashboard backend.

### Task 3 — Real-Time Market Data & Ingestion Interface

Build the market data and ingestion sections:
- Display Alpaca ingestion service status, connection state, and last successful message timestamps.
- Show configured and subscribed instruments.
- Display incoming trades, quotes, and bars using available processed data.
- Provide recent market event tables with timestamps, symbols, prices, quantities, and event types where applicable.
- Display ingestion throughput, message counts, connection errors, and reconnect activity.
- Show Kafka topic throughput, message counts, and consumer lag.
- Show Spark Structured Streaming job status, processing throughput, batch duration, failures, and checkpoint health.
- Support filtering by instrument, event type, and time range.
- Clearly distinguish raw ingestion activity from successfully processed market data.

### Task 4 — Pipeline Operations & Observability Interface

Build the operational overview:
- Create a pipeline overview showing the flow from Alpaca → Kafka → Spark Structured Streaming → ClickHouse.
- Display service availability and health for Kafka, Spark, Airflow, ClickHouse, and supporting infrastructure.
- Show Airflow DAG status, recent runs, task failures, and execution duration.
- Allow users to trigger selected Airflow DAGs and inspect their execution status.
- Provide start/stop controls for supported ingestion and streaming services.
- Display recent ClickHouse ingestion results, record counts, and basic analytical summaries.
- Show CPU, RAM, disk usage, and Docker container health using existing Prometheus metrics.
- Provide links to Grafana dashboards and Airflow's native interface for detailed investigation.
- Include loading states, stale-data indicators, and clear error messages when integrations are unavailable.

### Task 5 — Integration, Testing & Local Deployment

Complete the dashboard integration:
- Connect all frontend sections to the dashboard backend and existing infrastructure services.
- Implement periodic data refresh without unnecessary polling or excessive backend requests.
- Test service-unavailable scenarios, failed operations, invalid parameters, and stale metrics.
- Test ingestion and streaming start/stop operations, Airflow DAG triggering, and read-only data access.
- Verify that operational controls cannot execute arbitrary commands or access unrelated host resources.
- Ensure the dashboard works with the existing local Docker Compose setup and does not interfere with the Stock Simulator application.
- Document configuration, startup, integrations, supported controls, and troubleshooting.