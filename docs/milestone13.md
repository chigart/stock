### Task 1 — Production VPS Foundation & Infrastructure

Prepare the Contabo VPS for production:
- Configure Linux server security, non-root deployment user, SSH access, firewall, and required system packages.
- Install Docker Engine and Docker Compose.
- Establish a production directory structure for application configuration, deployment files, persistent data, and logs.
- Create production-specific Docker Compose configuration, separate from local development.
- Configure environment variables and secure secret handling without committing credentials.
- Define internal Docker networks, persistent volumes, restart policies, health checks, and resource limits appropriate for a 12 GB RAM VPS.
- Keep the production environment independent of the local DE platform.
- Do not deploy Kafka, Spark, Airflow, Alpaca ingestion, or the Local DE Dashboard to the VPS.

### Task 2 — Production Databases & Historical Data Deployment

Deploy and configure production database services:
- Deploy PostgreSQL for operational application data: users, portfolios, orders, executions, positions, and game sessions.
- Deploy ClickHouse for historical market data, the analytical DWH, and marts.
- Configure database users, permissions, persistent storage, schemas, and connection settings.
- Apply PostgreSQL migrations and initialize required ClickHouse schemas.
- Keep database ports private within the production Docker network.
- Implement a repeatable process to transfer versioned historical game datasets from the local DE environment to the VPS.
- Export and import required ClickHouse DWH data and marts from local to production.
- Validate imported schemas, row counts, date coverage, instrument coverage, dataset manifests, and checksums.
- Ensure the production game engine can access the required historical datasets.
- Keep the version-pinned Gold Parquet release as the only historical data source used by game sessions. ClickHouse Core and Marts serve analytics; do not replace or duplicate the game engine's data access path.

### Task 3 — Backend Containerization & Production Deployment

Prepare and deploy the Stock Simulator backend:
- Create production-ready Docker configuration for the existing FastAPI application.
- Configure production settings, secrets, database connections, logging, and startup behavior.
- Integrate the existing game engine without duplicating simulation or accounting logic. Keep the engine independent of FastAPI, PostgreSQL, and ClickHouse; it consumes pinned Parquet data through its existing data access layer.
- Configure PostgreSQL for operational state, ClickHouse for read-only analytical endpoints, and the existing game engine for simulation using pinned Gold Parquet datasets.
- Keep ClickHouse out of the game engine's historical replay and simulation path.
- Implement safe database readiness checks and application initialization.
- Deploy the API through Docker Compose.
- Ensure the backend is accessible only through the reverse proxy, not through a publicly exposed application port.
- Verify database connectivity, authentication, session management, order execution, and portfolio persistence.

### Task 4 — Caddy Reverse Proxy, HTTPS & Frontend Hosting

Make the Stock Simulator publicly accessible:
- Deploy Caddy as the production reverse proxy.
- Configure production domain routing and automatic HTTPS certificate provisioning and renewal.
- Route API requests to FastAPI and keep internal service ports private.
- Prepare production frontend builds and environment variables.
- Deploy the Stock Simulator frontend to Cloudflare Workers using Workers Builds.
- Configure custom domains, HTTPS, and frontend-to-backend API connectivity.
- Configure appropriate CORS policies, forwarded headers, request limits, and proxy timeouts.
- Verify the complete browser-to-API request flow in production.
- Keep the Local DE Dashboard separate and accessible only in the local environment.

### Task 5 — Production Integration, Validation & Documentation

Validate the complete production deployment:
- Test registration, authentication, and user isolation.
- Test portfolio creation, balance management, and holdings.
- Test historical game session creation, start, pause, resume, advance, and completion.
- Test historical replay, order submission, execution, cancellation, and portfolio accounting.
- Verify persistence across API and database container restarts.
- Test application behavior when databases or historical datasets are temporarily unavailable.
- Verify that frontend, backend, PostgreSQL, ClickHouse, and Caddy work together correctly.
- Document server configuration, deployment procedures, environment variables, database migrations, dataset updates, and troubleshooting.
- Prepare the production environment for the monitoring, backup, and security-hardening work in Milestone 14.
- Create Readme instruction on how to update production in case of Frontend, Backend, Database change