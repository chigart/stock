# Milestone 1 — Local Data Infrastructure

**Project:** Stock Market Data Platform  
**Environment:** Linux, Docker Engine, Docker Compose  
**Infrastructure budget:** $0/month  
**Estimated duration:** 2–4 days  
**Target:** Four working, persistent local infrastructure services.

---

# 1. Milestone Objective

Build a local infrastructure environment consisting of:

1. Apache Kafka in KRaft mode.
2. ClickHouse.
3. PostgreSQL.
4. MinIO.

All four services must:

- Run locally through Docker Compose.
- Communicate through a shared Docker network.
- Have persistent storage.
- Have health checks.
- Use environment-based configuration.
- Survive normal shutdown and restart.
- Be independently testable.
- Have documented startup and shutdown procedures.

At the end of this milestone, the infrastructure must be usable by future Python ingestion services.

## Explicitly out of scope

Do not implement:

- Spark.
- Airflow.
- FastAPI.
- React.
- Trading logic.
- Market data ingestion.
- Market data schemas.
- Analytical data models.
- Monitoring stack.
- Kubernetes.
- Cloud infrastructure.

---

# 2. Initial Repository Structure

Create the following structure:

```text
stock-market-data-platform/
├── .github/
│   └── copilot-instructions.md
├── infrastructure/
│   ├── docker-compose.yml
│   ├── kafka/
│   │   └── config/
│   ├── clickhouse/
│   │   ├── config/
│   │   └── init/
│   ├── postgres/
│   │   └── init/
│   └── minio/
│       └── init/
├── scripts/
├── tests/
│   ├── infrastructure/
│   └── integration/
├── docs/
│   ├── architecture.md
│   ├── infrastructure.md
│   ├── milestone-1-local-infrastructure.md
│   └── decisions/
├── .env.example
├── .gitignore
├── .dockerignore
├── Makefile
└── README.md
```

Do not create application directories yet.

---

# PHASE 1 — Prepare the development environment

## Task 1.1 — Verify Linux environment

Check the operating system and available resources.

Run:

```bash
uname -a
free -h
df -h
nproc
```

Acceptance criteria:

- Operating system is Linux.
- Available RAM and disk space are understood.
- Docker resource usage can be monitored.

## Task 1.2 — Install Docker Engine

Install Docker Engine using the official instructions for the Linux distribution.

Do not use an outdated installation tutorial.

Official documentation:

https://docs.docker.com/engine/install/

Verify:

```bash
docker --version
sudo docker run --rm hello-world
```

Acceptance criteria:

- Docker Engine is installed.
- A test container starts successfully.
- Docker can download and run images.

## Task 1.3 — Install Docker Compose

Install or verify the Docker Compose plugin.

Official documentation:

https://docs.docker.com/compose/install/linux/

Verify:

```bash
docker compose version
```

Acceptance criteria:

- `docker compose` works.
- Compose is available as a Docker CLI plugin.

## Task 1.4 — Configure Docker permissions

Configure Docker access for the development user if appropriate.

Verify whether this works without `sudo`:

```bash
docker ps
```

Important: membership in the Docker group grants privileges comparable to root. Understand this security implication before adding a user to that group.

Acceptance criteria:

- Docker commands can be executed using the chosen permission model.
- The permission model is documented.

## Task 1.5 — Create the Git repository

Create the project directory:

```bash
mkdir stock-market-data-platform
cd stock-market-data-platform
git init
```

Create the initial directory structure.

Add the previously prepared `.github/copilot-instructions.md` file.

Acceptance criteria:

- Git repository exists.
- Directory structure is created.
- Copilot instructions are in the correct location.

---

# PHASE 2 — Establish repository configuration

## Task 2.1 — Create `.gitignore`

Include at least:

- `.env`
- Python virtual environments.
- Python cache files.
- Test cache files.
- IDE-specific files where appropriate.
- Local temporary files.
- Generated logs.
- Local data directories that should not be committed.

Do not ignore source configuration or documentation.

Acceptance criteria:

```bash
git status --short
```

must not show `.env` or local secret files as trackable files.

## Task 2.2 — Create `.dockerignore`

Exclude unnecessary files from Docker build contexts.

Include:

- `.git`
- `.env`
- Python caches.
- Virtual environments.
- Test caches.
- Local generated data.
- IDE files.

Acceptance criteria:

- The Docker build context will not accidentally include secrets or unnecessary local files.

## Task 2.3 — Create `.env.example`

Create a root-level `.env.example`.

Include placeholders for:

**General**
- Project environment.
- Timezone, if needed.

**Kafka**
- Host port.
- Internal listener configuration.
- External listener configuration.
- Broker ID and cluster configuration where applicable.

**ClickHouse**
- HTTP host port.
- Native host port.
- Database name.
- Application username.
- Application password.

**PostgreSQL**
- Host port.
- Database name.
- Application username.
- Application password.

**MinIO**
- API host port.
- Console host port.
- Root username.
- Root password.

Use the planned host ports:

| Service | Host port |
|---|---:|
| Kafka | 9092 |
| ClickHouse HTTP | 8123 |
| ClickHouse native | 9000 |
| PostgreSQL | 5432 |
| MinIO API | 9002 |
| MinIO Console | 9001 |

Use clear placeholder values. Do not put real credentials in this file.

Acceptance criteria:

- Every configurable credential and port is represented.
- No secrets are committed.
- All configuration variables have descriptive names.

## Task 2.4 — Create local `.env`

Copy the example:

```bash
cp .env.example .env
```

Replace placeholder credentials with local development credentials.

Use strong, unique passwords even though this is a local environment.

Acceptance criteria:

- `.env` exists.
- `.env` is ignored by Git.
- Compose can load the environment variables.

## Task 2.5 — Validate repository configuration

Run:

```bash
git status --short
```

Review `.gitignore`, `.dockerignore`, `.env.example`, and `.env`.

Acceptance criteria:

- No secrets are tracked.
- `.env.example` contains all required configuration.
- No unnecessary generated files are present.

---

# PHASE 3 — Design the Docker Compose infrastructure

## Task 3.1 — Create the Compose file

Create:

```text
infrastructure/docker-compose.yml
```

Use Docker Compose Specification syntax.

Define four services:

- `kafka`
- `clickhouse`
- `postgres`
- `minio`

Define:

- One shared network.
- Four named volumes.
- Environment variable references.
- Persistent storage mounts.
- Restart policies.
- Health checks.
- Port mappings.

Do not add application services.

Acceptance criteria:

```bash
docker compose -f infrastructure/docker-compose.yml config
```

must succeed.

## Task 3.2 — Choose and pin image versions

Select compatible, maintained versions of:

- Apache Kafka.
- ClickHouse.
- PostgreSQL.
- MinIO.

Check the official documentation and image sources.

Do not use `latest`.

Record the chosen versions in the Compose file and document them in `docs/infrastructure.md`.

For MinIO, verify that the selected image source is currently maintained and that its licensing and distribution terms are suitable.

Acceptance criteria:

- All image tags are explicit.
- All images can be pulled.
- Image versions are documented.

## Task 3.3 — Define the Docker network

Create a dedicated network for the infrastructure.

All four services must join it.

Use Docker service DNS names for internal communication.

Expected internal endpoints:

```text
kafka:9092
clickhouse:9000
postgres:5432
minio:9000
```

Acceptance criteria:

- All services share the same network.
- Services can resolve each other by service name.
- No application configuration relies on container IP addresses.

## Task 3.4 — Define persistent volumes

Create named volumes:

```text
kafka_data
clickhouse_data
postgres_data
minio_data
```

Mount each volume to the correct data directory for its service.

Verify the correct data paths using the selected images' official documentation.

Acceptance criteria:

- Every stateful service has persistent storage.
- No service stores its primary data only in the container filesystem.
- Volume names are explicit and understandable.

---

# PHASE 4 — Configure Kafka

## Task 4.1 — Configure Kafka in KRaft mode

Configure one Kafka broker using KRaft.

Requirements:

- No ZooKeeper.
- Single broker.
- Single-node configuration.
- Persistent storage.
- Explicit node ID.
- Correct KRaft roles and controller configuration.
- Replication factor of 1 for internal topics where required.

Do not create a multi-broker cluster.

Acceptance criteria:

- Kafka starts successfully.
- No ZooKeeper container exists.
- Kafka reports a healthy status.

## Task 4.2 — Configure Kafka listeners

Kafka must support two connection contexts:

1. Other Docker containers.
2. Applications running directly on the Linux host.

Configure separate internal and external listeners.

Expected client addresses:

```text
Inside Docker:
kafka:9092

From Linux host:
localhost:9092
```

Configure advertised listeners correctly.

Do not assume that exposing port 9092 alone is sufficient.

Acceptance criteria:

- A client inside Docker can connect using `kafka:9092`.
- A client on the host can connect using `localhost:9092`.
- Returned broker metadata contains reachable addresses for the relevant client context.

## Task 4.3 — Configure Kafka memory usage

Set a conservative JVM heap suitable for the machine.

Target approximately 1 GB of total Kafka container memory initially, including overhead.

Do not assume JVM heap size equals total container memory.

Acceptance criteria:

- Kafka starts within the available memory budget.
- No unnecessary large JVM allocation is configured.
- Memory settings are documented.

## Task 4.4 — Configure Kafka health check

Implement a health check that verifies the broker is operational.

Avoid a check that only confirms the process exists.

Acceptance criteria:

- Kafka eventually reports healthy after startup.
- An unavailable broker does not incorrectly report healthy.

## Task 4.5 — Start Kafka independently

Start only Kafka:

```bash
docker compose -f infrastructure/docker-compose.yml up -d kafka
```

Inspect:

```bash
docker compose -f infrastructure/docker-compose.yml ps
docker compose -f infrastructure/docker-compose.yml logs kafka
```

Acceptance criteria:

- Kafka starts.
- Kafka logs show no fatal configuration errors.
- Kafka health check passes.

## Task 4.6 — Verify Kafka connectivity

Use Kafka CLI tools from inside the container or a temporary client container.

Verify:

- Broker API connectivity.
- Metadata retrieval.
- Topic listing.

Also test a connection from the Linux host.

Acceptance criteria:

- Both internal and external connection paths work.
- No listener or advertised-listener errors occur.

---

# PHASE 5 — Configure ClickHouse

## Task 5.1 — Configure the ClickHouse service

Configure one ClickHouse instance.

Requirements:

- HTTP interface exposed on host port 8123.
- Native interface exposed on host port 9000.
- Persistent storage.
- Database named `stock_market`.
- Dedicated application user.
- Health check.

Remember:

```text
Host HTTP: localhost:8123
Host native: localhost:9000
Docker native: clickhouse:9000
```

Acceptance criteria:

- ClickHouse starts successfully.
- HTTP and native interfaces are reachable.
- Data directory is persistent.

## Task 5.2 — Configure ClickHouse database and user

Create an initialization script under:

```text
infrastructure/clickhouse/init/
```

The script should:

- Create database `stock_market`.
- Create a dedicated application user.
- Assign the minimum permissions needed for the planned application.
- Avoid granting unnecessary administrative privileges.

Use environment variables for credentials where supported by the image's initialization mechanism.

Do not use root credentials in application connections.

Acceptance criteria:

- Database exists.
- Application user can connect.
- Application user has the intended permissions.
- Initialization can be safely rerun or is otherwise designed to handle an existing initialized volume.

## Task 5.3 — Configure ClickHouse memory usage

Set conservative memory limits.

Target approximately 1.5 GB of container memory initially, subject to validation.

Avoid allowing analytical queries to consume all available host RAM.

Acceptance criteria:

- Memory settings are documented.
- ClickHouse starts within the expected resource budget.

## Task 5.4 — Configure ClickHouse health check

Use an actual ClickHouse query, such as a simple `SELECT 1`, for health verification.

Acceptance criteria:

- Health check passes after initialization.
- Invalid credentials or a stopped service do not produce a false healthy state.

## Task 5.5 — Start and verify ClickHouse

Start:

```bash
docker compose -f infrastructure/docker-compose.yml up -d clickhouse
```

Inspect logs and health.

Connect through the HTTP interface and native client.

Run:

```sql
SELECT 1;
```

Verify the database and application user.

Acceptance criteria:

- ClickHouse is healthy.
- Both interfaces work.
- Database exists.
- Application user can execute permitted queries.

---

# PHASE 6 — Configure PostgreSQL

## Task 6.1 — Configure PostgreSQL service

Configure one PostgreSQL instance.

Requirements:

- Host port 5432.
- Persistent storage.
- Dedicated database named `stock_market`.
- Dedicated application user.
- Health check.

Acceptance criteria:

- PostgreSQL starts successfully.
- Data directory is persistent.
- Credentials come from `.env`.

## Task 6.2 — Create the database and application user

Create an initialization script under:

```text
infrastructure/postgres/init/
```

It should:

- Create the application database.
- Create a dedicated application user.
- Grant the required database permissions.
- Avoid unnecessary superuser access.

Remember that standard PostgreSQL container initialization scripts run when the data directory is first initialized. They do not automatically rerun on every restart.

Design the initialization process accordingly.

Acceptance criteria:

- Database exists.
- Application user can connect.
- Application user is not a superuser.
- Initialization behavior is documented.

## Task 6.3 — Configure PostgreSQL health check

Use `pg_isready` with the appropriate connection parameters.

Acceptance criteria:

- PostgreSQL reports healthy after startup.
- The health check verifies database availability.

## Task 6.4 — Start and verify PostgreSQL

Start:

```bash
docker compose -f infrastructure/docker-compose.yml up -d postgres
```

Connect using `psql`.

Verify:

- Database connection.
- Current database.
- Current user.
- User privileges.

Run a basic table creation and insertion test.

Acceptance criteria:

- PostgreSQL is healthy.
- Application user can perform permitted operations.
- No unnecessary administrative privileges are granted.

---

# PHASE 7 — Configure MinIO

## Task 7.1 — Configure MinIO service

Configure a single local MinIO instance.

Requirements:

- Persistent storage.
- API endpoint exposed on host port 9002.
- Console exposed on host port 9001.
- Credentials supplied through `.env`.
- Health check.

Expected endpoints:

```text
Host API:
http://localhost:9002

Host Console:
http://localhost:9001

Docker API:
http://minio:9000
```

Acceptance criteria:

- MinIO starts.
- API endpoint responds.
- Console is accessible.
- Data is persistent.

## Task 7.2 — Configure MinIO credentials

Use environment variables for the root username and password.

Do not hardcode credentials in initialization scripts.

Acceptance criteria:

- Credentials are configurable.
- No secrets appear in committed files.

## Task 7.3 — Create bucket initialization

Create an initialization script under:

```text
infrastructure/minio/init/
```

Use the appropriate MinIO client or supported API.

Create these buckets:

```text
market-raw
market-processed
market-archive
```

The script must be safe to rerun.

Do not delete existing buckets or their contents during initialization.

Acceptance criteria:

- All three buckets exist.
- Re-running initialization does not delete data.
- Bucket creation is documented.

## Task 7.4 — Start and verify MinIO

Start:

```bash
docker compose -f infrastructure/docker-compose.yml up -d minio
```

Verify:

- API availability.
- Console availability.
- Authentication.
- Bucket listing.

Acceptance criteria:

- All three buckets exist.
- The service is healthy.
- A test object can be uploaded and downloaded.

---

# PHASE 8 — Integrate the four services

## Task 8.1 — Start the complete infrastructure

Start all services:

```bash
docker compose -f infrastructure/docker-compose.yml up -d
```

Check:

```bash
docker compose -f infrastructure/docker-compose.yml ps
```

Acceptance criteria:

- All four services start.
- All four services become healthy.
- No unexpected containers are created.

## Task 8.2 — Verify Docker DNS resolution

From a temporary container attached to the Compose network, test service-name resolution.

Verify:

```text
kafka
clickhouse
postgres
minio
```

Acceptance criteria:

- All service names resolve.
- No static container IPs are required.

## Task 8.3 — Verify service-to-service connectivity

From a temporary container on the shared network, verify the relevant TCP endpoints.

Test:

```text
kafka:9092
clickhouse:9000
postgres:5432
minio:9000
```

Acceptance criteria:

- All expected internal ports are reachable.
- No service attempts to connect to another container through localhost.

## Task 8.4 — Verify host connectivity

From Linux, verify:

| Service | Address |
|---|---|
| Kafka | localhost:9092 |
| ClickHouse HTTP | localhost:8123 |
| ClickHouse native | localhost:9000 |
| PostgreSQL | localhost:5432 |
| MinIO API | localhost:9002 |
| MinIO Console | localhost:9001 |

Acceptance criteria:

- All intended host endpoints work.
- No port conflicts exist.

## Task 8.5 — Review resource consumption

Run:

```bash
docker stats
free -h
```

Check that the complete infrastructure does not consume an unreasonable amount of memory.

Initial approximate service targets:

| Service | Initial target |
|---|---:|
| Kafka | 1 GB |
| ClickHouse | 1.5 GB |
| PostgreSQL | 512 MB |
| MinIO | 512 MB |
| Total | 3.5 GB |

These are initial planning targets, not guaranteed exact consumption figures.

Acceptance criteria:

- The machine retains sufficient memory for normal development.
- No service is continuously consuming excessive resources.
- Resource settings are documented.

---

# PHASE 9 — Test persistence and recovery

## Task 9.1 — Test Kafka persistence

Create a temporary test topic.

Produce several messages.

Stop the infrastructure using normal Compose shutdown.

Restart the infrastructure.

Verify the topic and messages remain available.

Acceptance criteria:

- Kafka data survives normal shutdown and restart.

## Task 9.2 — Test ClickHouse persistence

Create a temporary test table.

Insert several rows.

Stop and restart ClickHouse.

Query the table again.

Acceptance criteria:

- Table and rows remain available.

## Task 9.3 — Test PostgreSQL persistence

Create a temporary test table.

Insert several rows.

Stop and restart PostgreSQL.

Query the table again.

Acceptance criteria:

- Table and rows remain available.

## Task 9.4 — Test MinIO persistence

Upload a test object.

Stop and restart MinIO.

Download the object.

Compare its contents with the original.

Acceptance criteria:

- Bucket and object remain available.
- Downloaded content matches the original.

## Task 9.5 — Test full infrastructure restart

Stop all services:

```bash
docker compose -f infrastructure/docker-compose.yml down
```

Start them again:

```bash
docker compose -f infrastructure/docker-compose.yml up -d
```

Verify all services and repeat basic connectivity checks.

Acceptance criteria:

- All services recover.
- Persistent data is intact.
- No manual database recreation is required.

Important:

Never use `docker compose down -v` for this test. That command deletes named volumes.

---

# PHASE 10 — Create operational scripts

Create scripts under:

```text
scripts/
```

Every script must:

- Use Bash strict mode where appropriate.
- Resolve the project root independently of the current working directory.
- Reference the correct Compose file.
- Handle errors clearly.
- Avoid destructive behavior unless explicitly requested.

## Task 10.1 — Create `start.sh`

Expected behavior:

- Start the complete infrastructure.
- Wait for or report service health.
- Display the resulting service status.
- Return a non-zero exit code if startup fails.

Acceptance criteria:

```bash
./scripts/start.sh
```

works from the repository root and from another working directory.

## Task 10.2 — Create `stop.sh`

Expected behavior:

- Stop services.
- Preserve all named volumes.
- Never use `down -v`.

Acceptance criteria:

```bash
./scripts/stop.sh
```

stops the services without deleting data.

## Task 10.3 — Create `status.sh`

Expected behavior:

- Show service status.
- Show health status.
- Report stopped or unhealthy services clearly.

Acceptance criteria:

```bash
./scripts/status.sh
```

provides a readable infrastructure overview.

## Task 10.4 — Create `logs.sh`

Expected behavior:

- Display logs.
- Support an optional service argument.
- Follow logs when requested.

Examples:

```bash
./scripts/logs.sh
./scripts/logs.sh kafka
./scripts/logs.sh clickhouse
```

Acceptance criteria:

- Logs can be inspected for individual services and the full infrastructure.

## Task 10.5 — Create `reset.sh`

This is a destructive operation.

Expected behavior:

- Clearly explain that persistent data will be deleted.
- Require explicit user confirmation.
- Delete volumes only after confirmation.
- Never run automatically during startup or shutdown.

Acceptance criteria:

- Running the script without confirmation does not delete data.
- Confirmed execution performs the intended reset.
- The script clearly identifies the destructive consequences.

---

# PHASE 11 — Add a Makefile

Create root-level `Makefile`.

Provide convenient targets:

```text
make up
make down
make status
make logs
make logs-kafka
make logs-clickhouse
make logs-postgres
make logs-minio
make reset
make validate
```

The Makefile should call the operational scripts or equivalent Compose commands.

Do not duplicate complicated logic in both the Makefile and Bash scripts.

Acceptance criteria:

- All targets work.
- Destructive operations remain explicit.
- Help or usage information is available.

---

# PHASE 12 — Create infrastructure integration tests

Use pytest.

Tests should verify real service behavior rather than only checking that containers exist.

Organize tests under:

```text
tests/
├── infrastructure/
└── integration/
```

## Task 12.1 — Define test configuration

Create a central configuration mechanism for integration tests.

Use environment variables for connection settings.

Do not hardcode passwords.

Tests must distinguish between:

- Infrastructure unavailable.
- Connection failure.
- Authentication failure.
- Functional test failure.

Acceptance criteria:

- Test configuration is documented.
- Secrets are not committed.

## Task 12.2 — Kafka integration test

Test:

1. Connect to Kafka.
2. Create or use a temporary test topic.
3. Produce a test message.
4. Consume the message.
5. Verify its contents.

Use a unique test topic or another isolation strategy.

Acceptance criteria:

- Produce and consume operations work.
- Test data does not interfere with production-intended topics.

## Task 12.3 — ClickHouse integration test

Test:

1. Connect using the application user.
2. Execute `SELECT 1`.
3. Create a temporary test table.
4. Insert 100 rows.
5. Query the rows.
6. Verify the count and selected values.

Acceptance criteria:

- Connection and query operations work.
- The application user has the required permissions.

## Task 12.4 — PostgreSQL integration test

Test:

1. Connect using the application user.
2. Execute `SELECT 1`.
3. Create a temporary test table.
4. Insert test records.
5. Query and validate the records.
6. Clean up test data.

Acceptance criteria:

- CRUD operations work.
- Application user permissions are sufficient but not excessive.

## Task 12.5 — MinIO integration test

Test:

1. Connect to MinIO.
2. List buckets.
3. Upload a temporary test object.
4. Download it.
5. Compare its contents.
6. Delete only the temporary test object.

Acceptance criteria:

- Object storage operations work.
- Existing project buckets and objects are not modified.

## Task 12.6 — Run the integration suite

Run:

```bash
pytest tests/integration -v
```

Acceptance criteria:

- All integration tests pass.
- Failures provide actionable error messages.
- Tests can be repeated without manual cleanup of permanent infrastructure data.

---

# PHASE 13 — Documentation

## Task 13.1 — Document the architecture

Create `docs/architecture.md`.

Include:

- High-level architecture.
- Purpose of each service.
- Data flow planned for future milestones.
- Separation between transactional and analytical storage.
- Local-only deployment model.

Do not document unimplemented functionality as operational.

## Task 13.2 — Document infrastructure configuration

Create `docs/infrastructure.md`.

Include:

- Selected image versions.
- Host and container ports.
- Docker network.
- Named volumes.
- Environment variables.
- Service credentials setup.
- Health checks.
- Memory settings.
- Initialization behavior.
- Startup and shutdown procedures.

Do not include actual secrets.

## Task 13.3 — Document common operations

Update `README.md`.

Include:

- Project overview.
- Prerequisites.
- Installation.
- Environment setup.
- Starting infrastructure.
- Stopping infrastructure.
- Viewing logs.
- Running tests.
- Resetting the infrastructure.
- Troubleshooting common errors.

Acceptance criteria:

A developer with Docker installed should be able to follow the README and start the infrastructure without asking for undocumented information.

---

# PHASE 14 — Final validation

Perform the following checks in order.

## Infrastructure validation

- [ ] Docker Engine works.
- [ ] Docker Compose works.
- [ ] All four services start.
- [ ] All four services become healthy.
- [ ] Kafka internal listener works.
- [ ] Kafka external listener works.
- [ ] ClickHouse HTTP interface works.
- [ ] ClickHouse native interface works.
- [ ] PostgreSQL connection works.
- [ ] MinIO API works.
- [ ] MinIO Console works.
- [ ] All three MinIO buckets exist.

## Persistence validation

- [ ] Kafka data survives restart.
- [ ] ClickHouse data survives restart.
- [ ] PostgreSQL data survives restart.
- [ ] MinIO objects survive restart.
- [ ] Normal shutdown does not delete volumes.

## Integration validation

- [ ] Kafka produce/consume test passes.
- [ ] ClickHouse integration test passes.
- [ ] PostgreSQL integration test passes.
- [ ] MinIO integration test passes.

## Repository validation

- [ ] `.env` is ignored.
- [ ] No secrets are committed.
- [ ] Image versions are pinned.
- [ ] Health checks are configured.
- [ ] Docker log rotation is configured.
- [ ] Scripts work from different working directories.
- [ ] Destructive reset requires confirmation.
- [ ] README is complete.
- [ ] Infrastructure documentation is complete.

## Resource validation

- [ ] Infrastructure runs within reasonable memory limits.
- [ ] No unnecessary services are running.
- [ ] Disk usage is understood.

---

# Definition of Done

Milestone 1 is complete only when:

1. All four infrastructure services run locally through Docker Compose.
2. Each service has persistent storage.
3. Each service has a working health check.
4. Internal Docker networking works.
5. Host connectivity works.
6. Credentials are managed through `.env`.
7. Initialization procedures work.
8. Data survives normal shutdown and restart.
9. Operational scripts work.
10. Integration tests pass.
11. Documentation is sufficient for a clean setup.

Do not mark the milestone complete merely because the containers start.

The services must be usable and tested.

---

# Recommended Execution Strategy with GitHub Copilot

Work through the tasks sequentially.

For each task:

1. Give Copilot only the current task.
2. Ask it to inspect the repository before editing.
3. Ask it to implement only that task.
4. Review every changed file.
5. Run the specified validation commands yourself.
6. Fix problems before proceeding.
7. Commit the working result.

Do not ask Copilot to implement the entire milestone in one request.

Do not allow it to silently skip tests or validation.

Use small commits with descriptive messages, for example:

```text
chore: initialize project structure
chore: add local environment configuration
infra: add docker compose network and volumes
infra: configure kafka in kraft mode
infra: add clickhouse service
infra: add postgres service
infra: add minio service
test: add infrastructure integration tests
docs: document local infrastructure
```

The goal is a reproducible local data infrastructure foundation, not simply a collection of running containers.