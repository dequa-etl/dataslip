# Production Readiness Checklist

This checklist tracks what is **verified locally** in `dataslip` and what **still requires live staging verification** before promoting a connector or deployment target to production.

---

## 1. Verified Locally (Current Release Gates)

- [x] **SQLite connector (`sqlite`)** — Native `rusqlite` (`bundled`) connector supporting full load, incremental watermark extraction, range partitioning, and write modes (`Append`, `Upsert`, `TruncateLoad`, `StagingSwap`).
- [x] **Local Parquet connector (`parquet_file`)** — Arrow/Parquet streaming read/write with `zstd`, `snappy`, and `none` compression, including `DataType::Dictionary(_, value)` unwrapping (verified on a real `6.63 GB`, `11,363,762` rows × `190` columns Parquet file capped at `512 MB` Arrow memory → `350.4 MB` peak).
- [x] **CSV connector (`csv_file`)** — Local CSV source and sink connector wired into `dataslip-connectors` and `dataslip-cli`.
- [x] **NDJSON connector (`json_file`)** — Local NDJSON/JSON source and sink connector wired into `dataslip-connectors` and `dataslip-cli`.
- [x] **Cross-DB comparison core (`dataslip-compare`)** — Tier 1 modular 64-bit fingerprint short-circuit, Tier 3 O(1)-memory two-cursor sorted merge-join diff, and `chunk_keys`.
- [x] **Standalone CLI (`dataslip-cli`)** — `dataslip` binary exposing `transfer`, `inspect`, `status`, `cleanup`, and `compare` (incl. `--fail-on-drift`) subcommands with structured JSON output and `DataslipError::exit_code()` exit codes.
- [x] **Python bindings (`dataslip-python`)** — PyO3 wheel built via `maturin` (`dataslip.canonical_hash`, `dataslip.compare_sorted_hashes`, `dataslip.inspect_sqlite`, `dataslip.compare_sqlite_tables`, `dataslip.transfer_sqlite_to_parquet`, `dataslip.transfer_sqlite_to_sqlite`), `crates/dataslip-python/tests/test_dataslip.py` passing (**11/11 tests**).
- [x] **100K release benchmark** — `SQLite -> Parquet (zstd)`, batch=10,000, Windows x64 `--release`: `0.039s`, `2,542,142 rows/s` (`106.8 MB/s`), `1.76 MB` peak Arrow memory.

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
- [x] **Rust workspace tests (`cargo test --workspace -j 1`)** — **58 passed / 0 failed / 5 ignored** (`postgres_live_e2e` verified separately below; `cargo fmt --all -- --check` and `cargo clippy --workspace --all-targets -j 1 -- -D warnings` clean with **0 warnings**).
- [x] **Live PostgreSQL 16 Docker E2E (`postgres_live_e2e`)** — **5 passed / 0 failed** in `4.79s` against `postgres:16-alpine` (`describe_table`/exact wire types, snapshot isolation, `COPY`/`Upsert`/`StagingSwap` with resume, crash-between-commit-and-checkpoint for `Upsert` + `StagingSwap`, `fetch_max_watermark`/incremental sync).
- [x] **Python SDK tests (`python crates/dataslip-python/tests/test_dataslip.py`)** — **11 passed / 0 failed** (`0.341s`) against rebuilt `dist/dataslip-0.1.0-cp313-cp313-win_amd64.whl` (includes `DataType::Dictionary` fix).
- [x] **`dataslip-core` incremental watermark & lookback hardening** — Full composite watermark predicates, `lookback_seconds` subtraction on temporal leading watermark, and post-finalize commit ordering (`transforms_transfer_test`: 4/4).
- [x] **`dataslip-compare` collision-free composite-key encoding** — Added `encode_composite_key` (length-prefixed `N;` / `{len}:{s};`) reused by `dataslip-cli` and `dataslip-python` (`dataslip-compare` unit: 5/5).
- [x] **`dataslip-connectors` PostgreSQL TLS, connect timeout & wire types** — `sslmode` TLS (`rustls` + `webpki-roots`), configurable connect timeout, expanded wire decoding/encoding (`INT2`/`INT4`/`FLOAT4`/`FLOAT8`/`BOOL`/`UUID`/`DATE`/`TIMESTAMPTZ`/`JSON`/`JSONB`), and typed `NULL`s in `Upsert` *(code-level + unit tests only; still requires live staging DB verification)*.
- [x] **`dataslip-cli` Unix `SIGTERM`, SQLite Tier 1 pushdown & `--fail-on-drift`** — Graceful container stop signal handling, Tier 1 fingerprint short-circuit before full `Vec<KeyHash>` load, and CI drift exit flag (`dataslip-cli` unit: 8/8).
- [x] **`dataslip-python` shared Tokio runtime, GIL release & Tier 1 pushdown** — `OnceLock<Runtime>` reuse, `py.allow_threads(...)`, and Tier 1 short-circuit in `compare_sqlite_tables` (`test_dataslip.py`: 11/11).

### Packaging & Release Gates
- [x] **GitHub Actions CI green on both OSes** — `.github/workflows/ci.yml` runs `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test -p dataslip-core -p dataslip-compare -p dataslip-connectors -p dataslip-cli -j 1`, `cargo build -p dataslip-cli --release --locked`, and `dataslip-python` wheel build/test on `ubuntu-latest` and `windows-latest` (plus `postgres-integration` on `ubuntu-latest`). *Verified green: **CI #8** on `main` commit `e192ee3` (`4m 46s`), along with CI #5–#7.*
- [x] **Docker image built & smoke-tested** — Built `dataslip:local` (`38.3 MB` compressed / `154 MB` on disk, **0 warnings**); verified `dataslip --help` exits `0` and container runs as non-root `uid=10001(dataslip) gid=10001(dataslip)`. *`docker scout` (v1.28.0) quickview: **0 fixable** critical/high CVEs (`2C 9H 11M 44L` total, all unfixed in `debian:12-slim` packages `perl`/`openssl`/`glibc`/`zlib`); policy 5/7 due to copyleft OS packages and missing supply-chain attestations. Follow-up before public registry publish: enable SBOM/provenance attestations in CI and evaluate a distroless/minimal base image to clear unfixed `debian:12-slim` CVE/copyleft policy deviations.*
- [x] **End-to-end Python smoke test** — Installed `dist/dataslip-0.1.0-cp313-cp313-win_amd64.whl` in a clean virtualenv (`--no-deps`) and verified **11/11** tests pass in `crates/dataslip-python/tests/test_dataslip.py`.
- [x] **Checkpoint recovery drill** — Verified via automated crash-between-commit-and-checkpoint tests for both `Upsert` and `StagingSwap` on SQLite (`fault_injection_e2e`) and live PostgreSQL 16 (`postgres_live_e2e`).
- [x] **Stale staging cleanup verification** — Verified `dataslip cleanup` dry-run and `--apply` enforce strict `_dataslip_stage_` prefix guard and clear `active_staging_table` (`test_cleanup_dry_run_and_apply_respects_prefix_guard`).
- [x] **Secrets handling check** — Verified `SecretValue` redacts `Debug`/`Display`, credentials inject via `uri_env` / `EnvSecretProvider`, and failing/malformed PostgreSQL URIs never leak passwords (`test_driver_error_never_leaks_secret_password`).
- [x] **License file added** — `LICENSE` (Apache-2.0) committed to repository root *(audited all 253 resolved crates in `Cargo.lock` via `cargo metadata`: **0** unknown/missing licenses, **0** copyleft-only crates)*.

---

## 3. Requires Live Cloud / DB Staging Verification (NOT Yet Production-Verified)

Do **not** treat the following targets as production-ready until validated against live staging instances with real network latency, auth, TLS, types, and failure recovery. See [docs/STAGING_VERIFICATION.md](docs/STAGING_VERIFICATION.md) for the exact connector inventory, known gaps (e.g. `sslrootcert`/`sslcert`/`sslkey` not yet parsed in `postgres.rs`), and copy-pasteable verification gates.

### Implemented (Pending Live Staging Verification)
- [ ] **Live PostgreSQL (Staging / Cloud)** — Local Docker `postgres:16-alpine` E2E is **verified (5/5 passed)** via:
  ```bash
  docker compose -f docker-compose.test.yml up -d --wait && cargo test -p dataslip-connectors --test postgres_live_e2e -j 1 -- --ignored --test-threads=1
  ```
  Still required before promoting PostgreSQL to production-supported:
  - Validate against a real staging instance (network latency, TLS `verify-full`, failover, and large-volume throughput).

### Planned Connectors (Not Yet Implemented in v0.1.0)
- [ ] **Live MySQL** — Dedicated connector crate not yet implemented/verified against live MySQL 8.x.
- [ ] **Live MSSQL (SQL Server)** — Dedicated connector crate not yet implemented/verified against live SQL Server.
- [ ] **Snowflake** — Optional ADBC connector not yet implemented/verified against live Snowflake warehouse (auth, key-pair/OAuth, micro-partition/stage throughput).
- [ ] **Databricks** — Optional ADBC connector not yet implemented/verified against live Databricks SQL warehouse / Unity Catalog.
- [ ] **BigQuery** — Optional ADBC connector not yet implemented/verified against live BigQuery Storage Read/Write APIs and IAM.
- [ ] **Cloud Object Storage (`S3` / `GCS` / `Azure Blob`)** — Local Parquet/CSV/NDJSON connectors are verified on local filesystem only; multipart upload, retry/backoff, IAM/RBAC, and eventual-consistency handling on S3, GCS, and Azure Blob require implementation and live staging tests.

---

## 4. Operational Readiness Checklist

Operational runbook documented in [docs/OPERATIONS.md](docs/OPERATIONS.md) with repo-side deployment templates under [`deploy/`](deploy/). Confirm each item in your target deployment environment before production cutover:

- [ ] Dedicated persistent volume mounted for SQLite checkpoint DB (WAL mode requires POSIX/local filesystem; avoid NFS/SMB for WAL files) — *template ready in [deploy/docker-compose.prod.yml](deploy/docker-compose.prod.yml) (`dataslip_state`, `driver: local`, `10001:10001`); provision in target env.*
- [ ] Automated checkpoint DB backup and retention policy defined — *script ready in [deploy/backup-checkpoint.sh](deploy/backup-checkpoint.sh) (online `.backup`, `PRAGMA integrity_check;`, `RETENTION_DAYS=30`); install `sqlite3`, schedule in target env, and test restore.*
- [ ] Memory limit explicitly configured via `--max-arrow-memory-mb` sized below container memory limit — *template ready in [deploy/docker-compose.prod.yml](deploy/docker-compose.prod.yml) (`mem_limit: 2g`, `--max-arrow-memory-mb 1024`); tune and confirm in target env.*
- [ ] Structured JSON stdout/stderr routed to log aggregation with alerting on non-zero exit codes — *logging config in [deploy/docker-compose.prod.yml](deploy/docker-compose.prod.yml) and alert templates in [deploy/alerts.md](deploy/alerts.md) (exit codes synced to `DataslipError::exit_code()`); wire aggregator and alert routing in target env.*
- [x] Rollback / version-pinning procedure documented for both the `dataslip` container image tag and `dataslip` Python wheel version — *documented in [docs/OPERATIONS.md](docs/OPERATIONS.md) Section 5 (immutable image tag/`@sha256` digest, `dataslip==0.1.0`, `CHECKPOINT_SCHEMA_VERSION = 1`); dry-run in staging before cutover. Replace placeholder `ghcr.io/OWNER/dataslip:0.1.0` in [deploy/docker-compose.prod.yml](deploy/docker-compose.prod.yml) with the real registry `@sha256` digest before cutover.*
