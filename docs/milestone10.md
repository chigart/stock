# Milestone 10 — Stock Simulator Backend & API

## Task 1 — Backend Architecture & Database Design
- Establish a FastAPI backend with a modular architecture separating API routes, application services, domain logic, persistence, and configuration.
- Integrate the existing independent trading engine without duplicating its simulation or accounting logic.
- Configure PostgreSQL for application data persistence.
- Design database models and migrations for users, portfolios, trading sessions, orders, executions, positions, and portfolio snapshots.
- Define relationships, constraints, indexes, and appropriate data types for financial values and timestamps.
- Implement database connection management, transaction handling, and migration tooling.
- Keep analytical market data in ClickHouse and operational application data in PostgreSQL.
- Configure environment-specific settings and secrets.

## Task 2 — Authentication, Users & Portfolio Management
- Implement user registration, login, logout, and authentication using secure token-based authentication.
- Implement password hashing and validation.
- Add user authorization and ensure users can access only their own resources.
- Implement portfolio creation and management with configurable starting capital and supported simulation settings.
- Persist portfolio ownership, cash balance, holdings, and relevant account state.
- Implement API validation, consistent error responses, and appropriate request limits.
- Add tests for authentication, authorization, and cross-user data isolation.

## Task 3 — Trading Session & Simulation API
- Implement API endpoints for creating, configuring, starting, pausing, resuming, advancing, and finishing trading sessions.
- Integrate session execution with the Milestone 9 trading engine.
- Load and validate historical datasets through the engine's existing data access layer.
- Persist session configuration, simulation progress, lifecycle state, and dataset version.
- Support deterministic session recovery after backend restarts.
- Ensure simulation operations cannot be executed concurrently in ways that corrupt session state.
- Define clear API contracts for simulation state, available instruments, market data, and session progress.

## Task 4 — Orders, Executions & Portfolio API
- Implement endpoints for submitting, listing, cancelling, and inspecting orders.
- Integrate order validation and execution with the trading engine.
- Persist order lifecycle changes and immutable execution records in PostgreSQL.
- Expose portfolio holdings, cash balance, equity, realized/unrealized P&L, and performance history.
- Implement historical portfolio snapshots and performance queries.
- Ensure database state remains consistent with engine state across failed requests, retries, and restarts.
- Add pagination, filtering, sorting, and validation for relevant endpoints.
- Prevent duplicate order submissions through idempotency mechanisms where appropriate.

## Task 5 — API Testing, Documentation & Deployment Preparation
- Implement comprehensive API tests covering authentication, portfolios, sessions, orders, executions, and performance.
- Add integration tests using PostgreSQL and deterministic historical datasets.
- Test session recovery, concurrent requests, duplicate submissions, and transaction failures.
- Generate and maintain OpenAPI documentation with clear request/response schemas.
- Implement structured logging, health checks, readiness checks, and application-level Prometheus metrics.
- Configure Docker deployment for the backend and its PostgreSQL connection.
- Prepare environment configuration, database migrations, and startup procedures for production deployment.
- Document API architecture, endpoints, database models, authentication, and local development setup.
