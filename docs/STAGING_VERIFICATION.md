# Live Cloud & DB Staging Verification

This document tracks the current implementation status, local environment readiness, and copy-pasteable staging verification gates for **Section 3** of [PRODUCTION_CHECKLIST.md](../PRODUCTION_CHECKLIST.md).

> **Important:** No live cloud or staging database passes have been recorded yet. Do **not** promote any target in this document to production-supported until its live staging gate is executed and recorded with real evidence.

---

## 1. Current Implementation & Environment Snapshot

### Workspace & Connector Inventory
Inspected from `Cargo.toml`, `crates/dataslip-connectors/Cargo.toml`, and `crates/dataslip-connectors/src/`:

- `dataslip-connectors` defines **no optional Cargo `[features]`**.
- **Implemented modules:**
  - `crates/dataslip-connectors/src/sqlite.rs` (`SqliteConnector`) — local SQLite (`rusqlite` bundled)
  - `crates/dataslip-connectors/src/parquet_file.rs` (`ParquetConnector`, `ParquetCompression`) — local filesystem only
  - `crates/dataslip-connectors/src/csv_file.rs` (`CsvConnector`) — local filesystem only
  - `crates/dataslip-connectors/src/json_file.rs` (`NdjsonConnector`) — local filesystem only
  - `crates/dataslip-connectors/src/postgres.rs` (`PostgresConnector`) — native PostgreSQL (`tokio-postgres` + `tokio-postgres-rustls` + `rustls` with `ring` + `webpki-roots`)
  - *(Shared wrapper module: `crates/dataslip-connectors/src/rename_cast.rs` — `RenameCastSource` / `parse_cast_type`, reused by `dataslip-cli` and `dataslip-python`)*
- **Not yet implemented in `crates/dataslip-connectors/`:** MySQL, MSSQL (SQL Server), Snowflake (ADBC), Databricks (ADBC), BigQuery (ADBC), and Cloud Object Storage (`S3` / `GCS` / `Azure Blob` — no `object_store` dependency present).

### Target Status Matrix

| Target | Crate / Module | Code Status | Local Verification | Live Staging Status |
| :--- | :--- | :--- | :--- | :--- |
| **PostgreSQL (Staging / Cloud)** | `dataslip-connectors::postgres` | Implemented (`tokio-postgres`, `rustls`, `webpki-roots`, `DEFAULT_CONNECT_TIMEOUT = 15s`) | Local Docker `postgres:16-alpine` E2E verified (**5/5** per `PRODUCTION_CHECKLIST.md`) | **Pending** |
| **MySQL 8.x** | *None* | Not implemented | N/A | **Pending (blocked on implementation)** |
| **MSSQL (SQL Server)** | *None* | Not implemented | N/A | **Pending (blocked on implementation)** |
| **Snowflake (ADBC)** | *None* | Not implemented / optional ADBC | N/A | **Pending (blocked on implementation)** |
| **Databricks (ADBC)** | *None* | Not implemented / optional ADBC | N/A | **Pending (blocked on implementation)** |
| **BigQuery (ADBC)** | *None* | Not implemented / optional ADBC | N/A | **Pending (blocked on implementation)** |
| **Cloud Object Storage (`S3` / `GCS` / `Azure Blob`)** | *None* | Local filesystem only (`parquet_file`, `csv_file`, `json_file`) | Local FS only | **Pending (blocked on implementation)** |

### Local Environment Availability
Checked without printing any secret values:

- **Docker Engine:** Running (`29.10.2`). `docker-compose.test.yml` (`postgres-src` / `postgres-tgt` on `127.0.0.1:55432` and `127.0.0.1:55433`) is **not currently started**, so `postgres_live_e2e` is ready to run after bringing up the Compose stack.
- **Staging environment variables:** None set in the current shell session (checked names matching `PG`, `POSTGRES`, `MYSQL`, `MSSQL`, `SQLSERVER`, `SNOWFLAKE`, `DATABRICKS`, `BIGQUERY`, `GCP`, `GOOGLE`, `AWS`, `S3`, `AZURE`, `GCS`, `STORAGE`, `STAGING`, `DATASLIP`, `ADBC`).

---

## 2. Live PostgreSQL (Staging / Cloud)

### Code-Level Notes & Known Gaps
From `crates/dataslip-connectors/src/postgres.rs`:

- `sslmode=disable` uses `NoTls`.
- `sslmode=allow`, `sslmode=prefer`, missing, or unrecognized values map to `SslMode::Prefer` (attempts TLS via `rustls` + `webpki-roots`, then falls back to `NoTls` on error).
- `sslmode=require`, `sslmode=verify-ca`, and `sslmode=verify-full` map to `SslMode::Require` (uses `rustls` + `webpki_roots::TLS_SERVER_ROOTS` with **no** fallback to `NoTls`).
- **Known limitation:** `postgres.rs` does **not** currently parse `sslrootcert`, `sslcert`, or `sslkey`. Managed clouds or staging servers using private/self-signed CAs or mTLS will fail certificate verification until custom CA / client cert loading is added.
- **Test harness note:** `connect_admin` in `crates/dataslip-connectors/tests/postgres_live_e2e.rs` uses `NoTls`, so running `postgres_live_e2e` directly against a TLS-enforcing staging server requires updating the test helper or running verification via the `dataslip` CLI against TLS URIs.

### A. Reproduce Local Docker E2E (Ready to Run)
```powershell
docker compose -f docker-compose.test.yml up -d --wait
cargo test -p dataslip-connectors --test postgres_live_e2e -j 1 -- --ignored --test-threads=1
```

Stop and clean up the local test stack when done:
```powershell
docker compose -f docker-compose.test.yml down -v
```

### B. Live Staging Verification Procedure
Export connection URIs via environment variables (never commit or log raw credentials):
```powershell
$env:DATASLIP_PG_SOURCE_URL = "postgres://<user>:<password>@<staging-src-host>:5432/<db>?sslmode=verify-full"
$env:DATASLIP_PG_TARGET_URL = "postgres://<user>:<password>@<staging-tgt-host>:5432/<db>?sslmode=verify-full"
```

Run CLI smoke and drift checks (uses `SecretValue` / `uri_env` redaction):
```powershell
dataslip inspect --help
dataslip transfer --help
dataslip compare --help
```

### Staging Exit Gates (Record Evidence Before Checking Off)
- [ ] **TLS `verify-full` handshake:** Succeeds with `sslmode=verify-full` against a valid public-CA certificate; fails loudly without falling back to plaintext when given a mismatched hostname or untrusted cert.
- [ ] **Custom CA / mTLS (if required by target env):** Add `sslrootcert` (and `sslcert`/`sslkey` if needed) support in `postgres.rs` and verify against the staging CA.
- [ ] **Wire types & NULL fidelity:** Confirm `INT2`/`INT4`/`INT8`/`FLOAT4`/`FLOAT8`/`BOOL`/`TEXT`/`UUID`/`DATE`/`TIMESTAMPTZ`/`JSON`/`JSONB` round-trip accurately between staging source and target.
- [ ] **Failover & transient recovery:** Trigger a primary failover or transient connection drop during a multi-batch `StagingSwap` or `Upsert` transfer; verify clean failure, no partial commit corruption, and successful resume from SQLite checkpoint.
- [ ] **Latency & large-volume throughput:** Transfer a staging-representative table (e.g., ≥ 1M rows) with `--max-arrow-memory-mb` set below container limit; record elapsed time, rows/s, peak RSS, and compare result (`--fail-on-drift` exits `0`).
- [ ] **Stale staging cleanup:** Run `dataslip cleanup` dry-run and `--apply` against a test `_dataslip_stage_*` table on staging and confirm prefix guard behavior.

---

## 3. Unimplemented Connectors & Prerequisites

Before live staging verification can run for the remaining Section 3 targets, the corresponding connector implementation and test suite must be added first.

### Live MySQL (8.x)
- **Prerequisites:**
  1. Add a dedicated MySQL connector module (e.g. `crates/dataslip-connectors/src/mysql.rs`) implementing `Connector`, `SourceConnector`, and `SinkConnector` with optional Cargo feature gating (e.g. `mysql`).
  2. Support TLS (`sslmode`/CA verification), configurable connect timeout, `SecretValue` URI redaction, dialect quoting (`` `ident` ``), type mapping (including `DECIMAL`, `DATETIME`, `JSON`, `BINARY`), and atomic staging swap or upsert.
  3. Add `mysql` service to `docker-compose.test.yml` and an ignored `mysql_live_e2e.rs` integration test.
- **Staging Exit Gates:** TLS handshake, schema/wire round-trip, snapshot isolation, `Upsert`/`StagingSwap` resume, incremental watermark sync, and failover recovery against live MySQL 8.x.

### Live MSSQL (SQL Server)
- **Prerequisites:**
  1. Add a dedicated MSSQL connector module (e.g. `crates/dataslip-connectors/src/mssql.rs`) behind an optional Cargo feature (e.g. `mssql`).
  2. Support TLS encryption enforcement, Windows/SQL/managed-identity auth via `SecretValue`, bracket identifier quoting (`[ident]`), `DATETIMEOFFSET`/`DECIMAL`/`UNIQUEIDENTIFIER` mapping, and bulk load/merge semantics.
  3. Add an ignored `mssql_live_e2e.rs` integration test and Docker harness if licensing/image permits.
- **Staging Exit Gates:** Encrypted TDS handshake, auth, schema/wire round-trip, `Upsert`/`StagingSwap` resume, incremental watermark sync, and large-volume throughput on live SQL Server.

### Snowflake (Optional ADBC)
- **Prerequisites:**
  1. Add an optional ADBC connector feature (e.g. `adbc`) wired into `dataslip-connectors` and `dataslip-cli`.
  2. Support key-pair / OAuth authentication via `SecretValue` (no plaintext secrets in configs or logs).
  3. Verify Arrow-native schema mapping, `TIMESTAMP_TZ` / `NUMBER(p,s)` fidelity, and staged/bulk write throughput.
- **Staging Exit Gates:** Key-pair/OAuth auth, micro-partition/stage read-write throughput, cost/warehouse auto-resume latency handling, and drift verification against a live Snowflake staging warehouse.

### Databricks (Optional ADBC)
- **Prerequisites:**
  1. Enable the optional ADBC connector for Databricks SQL Warehouse with token/OAuth authentication via `SecretValue`.
  2. Support Unity Catalog three-level table references (`catalog.schema.table` via `TableRef`).
- **Staging Exit Gates:** Token/OAuth auth, Unity Catalog read/write, cold-start SQL Warehouse timeout handling, schema evolution policy enforcement, and drift verification.

### BigQuery (Optional ADBC)
- **Prerequisites:**
  1. Enable the optional ADBC connector (or Storage Read/Write API integration) behind an optional Cargo feature.
  2. Support ADC / service account IAM credentials via environment injection (no embedded key material).
- **Staging Exit Gates:** IAM auth, Storage Read/Write API throughput, nested/nullable/numeric type mapping, retry/backoff on quota errors, and drift verification against a live BigQuery staging dataset.

### Cloud Object Storage (`S3` / `GCS` / `Azure Blob`)
- **Prerequisites:**
  1. Add cloud storage backend support (e.g. `object_store` crate behind optional features `s3`, `gcs`, `azure`) or refactor `parquet_file`, `csv_file`, and `json_file` to abstract over local filesystem vs. object store URIs (`s3://`, `gs://`, `az://`).
  2. Support IAM/RBAC/Workload Identity credential chains with no hardcoded keys.
  3. Implement multipart streaming upload, bounded retry/backoff on `429`/`5xx`, and atomic finalize semantics.
- **Staging Exit Gates:** Read/write round-trip for Parquet/CSV/NDJSON on each cloud (`S3`, `GCS`, `Azure Blob`), multipart upload under memory cap, retry/backoff under transient failures, IAM/RBAC least-privilege validation, and cleanup of aborted multipart uploads.

---

## 4. Verification Evidence Template

When completing a live staging run, record results below (or link CI/run logs) with credentials redacted:

```text
Target:               <postgres-staging | mysql | mssql | snowflake | databricks | bigquery | s3 | gcs | azure>
Date (UTC):           YYYY-MM-DD
dataslip version/SHA: <git sha / image tag>
TLS / Auth mode:      <e.g. verify-full, key-pair, IAM role>
Dataset size:         <rows x cols, compressed/wire bytes>
Elapsed / Throughput: <seconds, rows/s, peak RSS MB>
Compare (--fail-on-drift): <exit code 0 / details>
Failure / Resume test:<pass / details>
Operator:             <name>
```
