# Production Readiness Checklist

This checklist tracks what is **verified locally** in `dataslip` and what **still requires live staging verification** before promoting a connector or deployment target to production.

---

## 1. Verified Locally (Current Release Gates)

- [x] **SQLite connector (`sqlite`)** — Native `rusqlite` (`bundled`) connector supporting full load, incremental watermark extraction, range partitioning, write modes (`Append`, `Upsert`, `Merge`, `TruncateLoad`, `StagingSwap`), and lossless widening compatibility (`Float32 → Float64`, `Int8/16/32/UInt8/16/32/Boolean → Int64`, temporal/decimal/`LargeUtf8` → `Utf8`, `LargeBinary → Binary`).
- [x] **Local Parquet connector (`parquet_file`)** — Arrow/Parquet streaming read/write with `zstd`, `snappy`, and `none` compression, `ProjectionMask` column pushdown (`include_columns`), `replaces_schema_on_truncate`, and `DataType::Dictionary(_, value)` unwrapping (verified on a real `6.63 GB`, `11,363,762` rows × `190` columns Parquet file capped at `512 MB` Arrow memory → `350.4 MB` peak; `6.48 GB → 19.86 GB CSV` in `405.8s`, `372.3 MB` peak).
- [x] **CSV connector (`csv_file`)** — Local CSV source and sink connector with `format_arrow_cell` (`Dictionary` + extended Arrow types) and untyped-file overwrite/append handling wired into `dataslip-connectors` and `dataslip-cli`.
- [x] **NDJSON connector (`json_file`)** — Local NDJSON/JSON source and sink connector reusing `format_arrow_cell` fallback and untyped-file overwrite/append handling wired into `dataslip-connectors` and `dataslip-cli`.
- [x] **Cross-DB comparison core (`dataslip-compare`)** — Tier 1 modular 64-bit fingerprint short-circuit, Tier 3 O(1)-memory two-cursor sorted merge-join diff, and `chunk_keys`.
- [x] **Standalone CLI (`dataslip-cli`)** — `dataslip` binary exposing `transfer`, `inspect`, `status`, `cleanup`, and `compare` (incl. `--fail-on-drift`) subcommands with structured JSON output and `DataslipError::exit_code()` exit codes.
- [x] **Python bindings (`dataslip-python`)** — Typed PEP 561 / PEP 621 PyO3 wheel built via `maturin` (`__init__.py`, `__init__.pyi`, `config.py`, `py.typed`): legacy helpers (`canonical_hash`, `compare_sorted_hashes`, `inspect_sqlite`, `compare_sqlite_tables`, `transfer_sqlite_to_parquet`, `transfer_sqlite_to_sqlite`), universal `transfer(...)` (URI/path shorthand, helper builders `sqlite`/`parquet`/`csv`/`ndjson`/`postgres`), typed dataclasses (`TransferConfig`, `*Endpoint`), `rename`/`cast`, `auto=True` batch-shrinking retry, and `show_progress=True`. Verified: `test_dataslip.py` (**14/14**) and `test_scenarios.py` (**11/11**).
- [x] **100K release benchmark** — `SQLite -> Parquet (zstd)`, batch=10,000, Windows x64 `--release`: `0.039s`, `2,542,142 rows/s` (`106.8 MB/s`), `1.76 MB` peak Arrow memory.

*(For PostgreSQL local Docker status, see Sections 2 and 3 below.)*

Reproduce benchmark:
```bash
cargo test --release -p dataslip-connectors --test full_load_e2e test_benchmark_100k_rows_batch_streaming_sqlite_to_parquet -- --nocapture
```

---

## 2. Current Hardening Round & Pre-Release Gates

### Completed Repo Hardening Items
- [x] **Signal handling (`tokio/signal`)** — Graceful cancellation wired in `dataslip-cli` (Windows `ctrl_c()` and Unix `SIGTERM` compiled on Linux in `dataslip:local`).
- [x] **PostgreSQL snapshot hygiene** — Snapshot epoch validation and `COMMIT;` on snapshot teardown wired and live-tested on `postgres:16-alpine` in `crates/dataslip-connectors/src/postgres.rs`.
- [x] **Local PostgreSQL test harness** — `docker-compose.test.yml` added with `postgres-src` (`localhost:55432`) and `postgres-tgt` (`localhost:55433`) using `postgres:16-alpine` and `pg_isready` healthchecks.

### Verified in Hardening Round
- [x] **Rust workspace tests (`cargo test --release -p dataslip-core -p dataslip-compare -p dataslip-connectors -p dataslip-cli -j 1`)** — **109 passed / 0 failed / 7 ignored** (`postgres_live_e2e` verified separately below; `cargo fmt --all -- --check` and `cargo clippy --workspace --all-targets -j 1 -- -D warnings` clean with **0 warnings** at `c018420`).
- [x] **Live PostgreSQL 16 Docker E2E (`postgres_live_e2e`)** — **7 passed / 0 failed** in `2.67s` against `postgres:16-alpine` (`describe_table`/exact wire types, snapshot isolation, `COPY`/`Upsert`/`StagingSwap` with resume, crash-between-commit-and-checkpoint for `Upsert` + `StagingSwap`, `Merge` composite keys/NULLs/empty-string/crash resume, FK/trigger rejection + secondary index preservation, `fetch_max_watermark`/incremental sync).
- [x] **Python SDK & ETL scenario tests** — `test_dataslip.py` (**14/14**), `test_scenarios.py` (**11/11**), and `validate_etl_scenarios.py` (**7/7** on full **1,000,000 rows** of `out/sample_1m.parquet`) passing against rebuilt `dist/dataslip-0.1.0-cp313-cp313-win_amd64.whl`.
- [x] **`dataslip-core` incremental watermark & lookback hardening** — Full composite watermark predicates, `lookback_seconds` subtraction on temporal leading watermark, and post-finalize commit ordering (`transforms_transfer_test`: 4/4).
- [x] **`dataslip-compare` collision-free composite-key encoding** — Added `encode_composite_key` (length-prefixed `N;` / `{len}:{s};`) reused by `dataslip-cli` and `dataslip-python` (`dataslip-compare` unit: 5/5).
- [x] **`dataslip-connectors` PostgreSQL TLS & connect timeout** — `sslmode` TLS (`rustls` + `webpki-roots`) and configurable connect timeout *(code-level + unit tests only since `postgres_live_e2e` uses `NoTls`; still requires live staging DB verification — see Section 3 for `sslrootcert`/mTLS gap)*. Expanded wire decoding/encoding (`INT2`/`INT4`/`FLOAT4`/`FLOAT8`/`BOOL`/`UUID`/`DATE`/`TIMESTAMPTZ`/`JSON`/`JSONB`) and typed `NULL`s in `Upsert` verified in Docker E2E above.
- [x] **`dataslip-cli` SQLite Tier 1 pushdown & `--fail-on-drift`** — Tier 1 fingerprint short-circuit before full `Vec<KeyHash>` load and CI drift exit flag (`dataslip-cli` unit: 9/9).
- [x] **`dataslip-python` shared Tokio runtime, GIL release & Tier 1 pushdown** — `OnceLock<Runtime>` reuse, `py.allow_threads(...)`, and Tier 1 short-circuit in `compare_sqlite_tables` (`test_dataslip.py`: 14/14).

### Packaging & Release Gates
- [x] **GitHub Actions CI green on latest `main` (both OSes)** — `.github/workflows/ci.yml` runs `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test -p dataslip-core -p dataslip-compare -p dataslip-connectors -p dataslip-cli -j 1`, `cargo build -p dataslip-cli --release --locked`, and `dataslip-python` wheel build/test (`test_dataslip.py` + `test_scenarios.py`) on `ubuntu-latest` and `windows-latest`, plus `postgres-integration` and `docker-build-attest` (`sbom: true`, `provenance: mode=max`) on `ubuntu-latest`. *Verified green on `main @ 9340d6b` (Run `52514886239`; earlier baseline `c018420` Run `52314217585`).*
- [x] **Docker image built & smoke-tested** — Built `dataslip:local` (`38.3 MB` compressed / `154 MB` on disk, **0 warnings**); verified `dataslip --help` exits `0` and container runs as non-root `uid=10001(dataslip) gid=10001(dataslip)`. *`docker scout` (v1.28.0) quickview: **0 fixable** critical/high CVEs (`2C 9H 11M 44L` total, all unfixed in `debian:12-slim` / `debian:bookworm-slim` packages `perl`/`openssl`/`glibc`/`zlib`); policy 5/7.*
- [~] **Public container registry publish hardening** — *CI SBOM & provenance attestations (`sbom: true`, `provenance: mode=max`, `push: false`) are now enabled and passing via `docker-build-attest` in `.github/workflows/ci.yml` (Run `52514886239`). Still pending before public GHCR publish: evaluate a distroless/minimal base image to clear unfixed `debian:bookworm-slim` CVE/copyleft policy deviations.*
- [x] **End-to-end Python smoke test** — Installed `dist/dataslip-0.1.0-cp313-cp313-win_amd64.whl` and verified **14/14** tests in `test_dataslip.py` and **11/11** tests in `test_scenarios.py`.
- [x] **Checkpoint recovery drill** — Verified via automated crash-between-commit-and-checkpoint tests for both `Upsert` and `StagingSwap` on SQLite (`fault_injection_e2e`) and live PostgreSQL 16 (`postgres_live_e2e`).
- [x] **Stale staging cleanup verification** — Verified `dataslip cleanup` dry-run and `--apply` enforce strict `_dataslip_stage_` prefix guard and clear `active_staging_table` (`test_cleanup_dry_run_and_apply_respects_prefix_guard`).
- [x] **Secrets handling check** — Verified `SecretValue` redacts `Debug`/`Display`, credentials inject via `uri_env` / `EnvSecretProvider`, and failing/malformed PostgreSQL URIs never leak passwords (`test_driver_error_never_leaks_secret_password`).
- [x] **License file added** — `LICENSE` (Apache-2.0) committed to repository root *(audited all 253 resolved crates in `Cargo.lock` via `cargo metadata`: **0** unknown/missing licenses, **0** copyleft-only crates)*.

---

## 3. Requires Live Cloud / DB Staging Verification (NOT Yet Production-Verified)

Do **not** treat the following targets as production-ready until validated against live staging instances with real network latency, auth, TLS, types, and failure recovery. See [docs/STAGING_VERIFICATION.md](docs/STAGING_VERIFICATION.md) for the exact connector inventory and copy-pasteable verification gates.

### Implemented (Pending Live Staging Verification)
- [ ] **Live PostgreSQL (Staging / Cloud)** — Local Docker `postgres:16-alpine` E2E is **verified (7/7 passed)** via:
  ```bash
  docker compose -f docker-compose.test.yml up -d --wait && cargo test --release -p dataslip-connectors --test postgres_live_e2e -j 1 -- --ignored --test-threads=1
  ```
  - **Known code gaps:** `sslrootcert`/`sslcert`/`sslkey` are not yet parsed in `postgres.rs` (needed for private/self-signed CAs or mTLS); `connect_admin` in `postgres_live_e2e.rs` uses `NoTls`.
  - **External staging pending:** Validate against a real staging instance (network latency, TLS `verify-full`, failover, and large-volume throughput).
- [ ] **Live MySQL** — Connector implemented in `dataslip-connectors` (not yet verified against live MySQL 8.x staging).
- [ ] **Live MSSQL (SQL Server)** — Connector implemented in `dataslip-connectors` (not yet verified against live SQL Server staging).
- [ ] **Redis** — Connector implemented in `dataslip-connectors` and wired into Python SDK (not yet verified against live Redis staging).
- [ ] **Snowflake** — Connector implemented in `dataslip-connectors` and wired into Python SDK (not yet verified against live Snowflake warehouse).
- [ ] **Cloud Object Storage (`S3` / `GCS` / `Azure Blob`)** — `object_store` connector implemented in `dataslip-connectors`; multipart upload, retry/backoff, IAM/RBAC, and live cloud staging tests still pending.

### Planned Connectors (Not Yet Implemented)
- [ ] **Databricks** — Optional connector not yet implemented/verified against live Databricks SQL warehouse / Unity Catalog.
- [ ] **BigQuery** — Optional connector not yet implemented/verified against live BigQuery Storage Read/Write APIs and IAM.

---

## 4. Operational Readiness Checklist

Operational runbook documented in [docs/OPERATIONS.md](docs/OPERATIONS.md) with repo-side deployment templates under [deploy/](deploy/). Confirm each item in your target deployment environment before production cutover:

- [ ] **Dedicated persistent volume** — Mounted for SQLite checkpoint DB (WAL mode requires POSIX/local filesystem; avoid NFS/SMB). *Template ready in [deploy/docker-compose.prod.yml](deploy/docker-compose.prod.yml) (`dataslip_state`, `driver: local`, `10001:10001`); provision in target env.*
- [ ] **Automated checkpoint DB backup & retention** — Policy defined and restore tested. *Script ready in [deploy/backup-checkpoint.sh](deploy/backup-checkpoint.sh) (online `.backup`, `PRAGMA integrity_check;`, `RETENTION_DAYS=30`); install `sqlite3`, schedule in target env, and test restore.*
- [ ] **Explicit memory limit** — Configured via `--max-arrow-memory-mb` sized below container memory limit. *Template ready in [deploy/docker-compose.prod.yml](deploy/docker-compose.prod.yml) (`mem_limit: 2g`, `--max-arrow-memory-mb 1024`); tune and confirm in target env.*
- [ ] **Structured log aggregation & alerting** — JSON `stdout`/`stderr` routed with alerts on non-zero exit codes. *Templates in [deploy/docker-compose.prod.yml](deploy/docker-compose.prod.yml) and [deploy/alerts.md](deploy/alerts.md) (exit codes synced to `DataslipError::exit_code()`); wire aggregator and alert routing in target env.*
- [ ] **Rollback & version-pinning verified in staging** — *Procedure documented in [docs/OPERATIONS.md](docs/OPERATIONS.md) Section 5 (immutable image tag/`@sha256` digest, `dataslip==0.1.0`, `CHECKPOINT_SCHEMA_VERSION = 1`). Still pending: replace placeholder `ghcr.io/OWNER/dataslip:0.1.0` in [deploy/docker-compose.prod.yml](deploy/docker-compose.prod.yml) with the real registry `@sha256` digest and dry-run rollback in staging before cutover.*
