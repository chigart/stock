# Project Instructions

## Project

This repository contains a financial market data platform with a stock trading simulator.

The platform supports:
- Real-time trading simulations using live market data.
- Historical trading simulations based on past market events and financial crises.

The primary purpose is to build a realistic Data Engineering portfolio project. Data ingestion, processing, streaming, orchestration, storage, reliability, and data quality take priority over application features.

## Technology Stack

The planned stack includes:

- **Languages:** Python, SQL, TypeScript
- **Streaming:** Apache Kafka
- **Processing:** Apache Spark (Structured Streaming and Batch)
- **Orchestration:** Apache Airflow
- **Analytical storage:** ClickHouse
- **Transactional storage:** PostgreSQL
- **Object storage:** local filesystem
- **Data formats:** Parquet
- **Backend:** FastAPI
- **Frontend:** React
- **Infrastructure:** Docker and Docker Compose
- **Testing:** pytest

Use the existing stack and conventions. Do not introduce additional technologies without a clear technical reason.

## Project Constraints

- Local development and execution only.
- No cloud infrastructure or paid hosting.
- No Kubernetes.
- Infrastructure budget: $0/month.
- Development machine: Linux, 16 GB RAM.

Keep resource consumption reasonable. Prefer simple, maintainable solutions over unnecessary infrastructure complexity.

## Engineering Principles

- Design for reliable, reproducible data pipelines.
- Preserve raw source data whenever practical.
- Make processing idempotent where possible.
- Handle duplicate, late, missing, and out-of-order events explicitly.
- Distinguish event time from ingestion time and publication time.
- Validate data at ingestion and transformation boundaries.
- Make failures observable; never silently discard data.
- Support replay and historical backfills.
- Separate transactional workloads from analytical workloads.
- Consider schema evolution and data lineage.
- Avoid look-ahead bias and survivorship bias in historical financial data.
- Account for corporate actions and changes in instrument availability.

## Code Quality

- Follow established conventions in the repository.
- Use type hints and clear, descriptive names.
- Keep functions and modules focused.
- Prefer explicit configuration over hidden defaults.
- Avoid unnecessary abstractions, dependencies, and duplicated logic.
- Handle errors explicitly.
- Use structured logging in application code.
- Write automated tests for meaningful functionality.
- Keep code, configuration, and documentation consistent.

## Security and Configuration

- Never hardcode credentials, tokens, or other secrets.
- Use environment variables or the project's established configuration mechanism.
- Never commit local secrets or `.env` files.
- Provide example configuration when introducing new settings.
- Follow the principle of least privilege.
- Pin dependency and container image versions where applicable.

## Documentation

- Keep documentation accurate and aligned with the implementation.
- Document non-obvious technical decisions and important trade-offs.
- Do not describe planned functionality as implemented.
- Prefer updating existing documentation over creating redundant documents.
- If important logic or architecture was changed, update `docs/architecture.md` with summary, keep it short. Don't update in case of config or UI changes.

## Frontend

- Keep all color variables in separate file, never hardcode

## GitHub Copilot Agent Guidelines

Before making changes:
1. Inspect the relevant files and existing implementation.
2. Read applicable project documentation.
3. Understand existing conventions and dependencies.

When making changes:
- Implement only the requested task.
- Avoid modifying unrelated files.
- Do not implement unrequested features or future work.
- Do not silently change architectural decisions.
- Do not add dependencies without justification.
- Prefer small, incremental changes.

After making changes:
1. Review all modified files.
2. Run relevant tests and validation commands.
3. Report what changed.
4. Report which tests were actually executed and their results.
5. Clearly identify remaining issues or manual verification.

Never claim that code, tests, or commands work unless they have actually been verified.

When requirements conflict with existing architecture or are materially ambiguous, explain the issue before making a significant design decision.

Never commit to git.

Always properly fix Pylance errors.

File size limit is 500 lines. If it gets bigger - refactor.
