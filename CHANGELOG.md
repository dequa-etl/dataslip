# Changelog

All notable changes to **dataslip** are documented in this file.

## [0.1.0] - 2026-12-29 (Alpha)

### Added
- Core Arrow streaming `TransferEngine` with bounded `MemoryBudget`, SQLite WAL checkpointing, and crash-safe resume (`dataslip-core`).
- Tier 1 O(1)-memory fingerprint short-circuit and Tier 3 streaming sorted merge-join diff (`dataslip-compare`).
- Local verified connectors: `sqlite`, `parquet` (with `ProjectionMask` pushdown), `csv`, `ndjson`.
- PostgreSQL connector (`tokio-postgres` + `rustls` TLS, `COPY`/`Upsert`/`StagingSwap`, 7/7 live Docker `postgres:16-alpine` E2E tests).
- Additional implemented connectors (pending live cloud staging): `mysql`, `mssql`, `redis`, `snowflake`, `object_store` (`S3`/`GCS`/`Azure Blob`).
- Standalone `dataslip` CLI (`transfer`, `inspect`, `status`, `cleanup`, `compare --fail-on-drift`).
- Typed PEP 561/621 Python SDK (`dataslip-python`): URI/path shorthand, helper builders, `TransferConfig` dataclasses, `rename`/`cast`, `auto=True`, `show_progress=True`, `offset=`.
- Docker image (`uid=10001`), CI SBOM/provenance attestation job, deployment templates (`deploy/`), and operational/staging guides (`docs/`).
- P0 failure-injection audit report (`docs/audits/P0_FAILURE_INJECTION_AUDIT.md`).
