# dataslip (`dataslip`)

[![CI](https://github.com/dequa-etl/dataslip/actions/workflows/ci.yml/badge.svg)](https://github.com/dequa-etl/dataslip/actions/workflows/ci.yml)

A standalone, memory-bounded Rust data movement and comparison SDK with a CLI (`dataslip`) and Python bindings (`dataslip-python`).

- **Internal data format:** Apache Arrow `RecordBatch` streams
- **Execution model:** Batch-by-batch streaming with bounded `mpsc` channels and separate reader/writer `MemoryBudget` headroom
- **Zero app coupling:** Embeddable from Rust, Python, Docker, shell scripts, CI, or any orchestrator

---

## Workspace Layout

| Crate | Purpose |
|---|---|
| `crates/dataslip-core` | Traits, `CanonicalSchema`, `MemoryBudget`, `SecretValue`, `auto_match`, `transforms`, `SqliteCheckpointStore` (WAL), `TransferEngine` (Full Load, Incremental, `resume_full_load`) |
| `crates/dataslip-connectors` | Native `sqlite` (`rusqlite`), local `parquet_file` (`zstd`/`snappy`/`none`, incl. `Dictionary` types), `csv_file`, `json_file` (NDJSON), and `postgres` (`tokio-postgres` + `rustls` TLS; Docker `postgres:16-alpine` E2E verified, remote staging pending) |
| `crates/dataslip-compare` | Cross-DB comparison core: Tier 1 modular 64-bit fingerprint short-circuit, Tier 3 O(1)-memory two-cursor sorted merge-join diff, `chunk_keys` |
| `crates/dataslip-cli` | Standalone `dataslip` binary (`transfer`, `inspect`, `status`, `cleanup`, `compare`) |
| `crates/dataslip-python` | Standalone PyO3 Python wheel (`dataslip.canonical_hash`, `dataslip.compare_sorted_hashes`, `dataslip.inspect_sqlite`, `dataslip.compare_sqlite_tables`, `dataslip.transfer_sqlite_to_parquet`, `dataslip.transfer_sqlite_to_sqlite`) |

---

## Quick Start

### 1. Run all Rust tests
```bash
cargo test --workspace -j 1
```

### 2. Run the CLI
```bash
cargo run -p dataslip-cli -- --help
cargo run -p dataslip-cli -- transfer --config examples/sqlite_to_parquet.yaml --dry-run
```

### 3. Run with Docker
The container image is built as a multi-stage `rust:1-bookworm` -> `debian:bookworm-slim` image with `/usr/local/bin/dataslip` running as non-root user `dataslip:dataslip` and working directory `/data`.

```bash
# Build the image
docker build -t dataslip:latest .

# Inspect CLI help
docker run --rm dataslip:latest --help

# Execute a transfer against mounted local data
docker run --rm -v "$(pwd):/data" dataslip:latest \
  transfer --config examples/sqlite_to_parquet.yaml --dry-run
```

### 4. Build & install the Python wheel
```bash
cd crates/dataslip-python
python -m pip install maturin
python -m maturin build --release --out dist
python -m pip install dist/dataslip-*.whl
```

```python
import dataslip

h1 = dataslip.canonical_hash(["100", "alice"])
h2 = dataslip.canonical_hash(["200", "alice"])

report = dataslip.compare_sorted_hashes(
    source=[("k1", h1[0], h1[1]), ("k2", h1[0], h1[1])],
    target=[("k1", h1[0], h1[1]), ("k2", h2[0], h2[1])],
)
print(report)
# {'total_source_rows': 2, 'total_target_rows': 2, 'matched_rows': 1, ...}
```

---

## `dataslip` CLI Subcommand Reference

All subcommands emit structured JSON on success and exit non-zero via `DataslipError::exit_code()` on failure.

### `transfer`
Execute a full or incremental data transfer from a YAML job config.
```bash
dataslip transfer --config <path> [OPTIONS]
```
| Flag | Default | Description |
|---|---|---|
| `--config <PATH>` | required | Path to YAML job configuration file |
| `--resume <JOB_ID>` | — | Resume a previous job from checkpoint |
| `--force-restart` | `false` | Force a fresh run instead of resuming |
| `--job-id <ID>` | — | Override job ID |
| `--create-table` | `false` | Create target table if missing |
| `--allow-partial-ddl` | `false` | Allow partial DDL application when creating target |
| `--dry-run` | `false` | Validate config and plan without writing data |
| `--limit <N>` | — | Limit number of transferred rows |
| `--auto-approve-mapping` | `false` | Auto-approve inferred column mappings |
| `--max-arrow-memory-mb <MB>` | `512` | Upper bound for Arrow batch memory budget |

Supported YAML connector values: `sqlite`, `parquet`, `csv`, `ndjson` (alias `json`), `postgres` (via `uri_env`).

### `inspect`
Inspect connector capabilities and run schema auto-matching between source and target.
```bash
dataslip inspect (--source-path <PATH> | --source-env <ENV>) \
            (--target-path <PATH> | --target-env <ENV>) \
            --table <NAME> [--target-table <NAME>] [--auto-match normalized]
```
`--auto-match` accepts: `exact`, `normalized` (default), `synonyms`, `fuzzy`.

### `status`
Query checkpoint state for a job stored in the SQLite checkpoint database.
```bash
dataslip status --checkpoint <DB_PATH> --job <JOB_ID>
```

### `cleanup`
List orphaned `_dataslip_stage_*` staging tables from stale jobs recorded in the checkpoint database, or drop them safely from a target SQLite DB with `--apply` (enforces strict `_dataslip_stage_` prefix guard).
```bash
# Dry run (default)
dataslip cleanup --checkpoint <DB_PATH> [--stale-after-ms 3600000]

# Apply drops against target SQLite DB
dataslip cleanup --checkpoint <DB_PATH> --stale-after-ms 3600000 --apply --target-path <TARGET_DB>
```

### `compare`
Compare two SQLite tables using Tier 1 modular 64-bit fingerprint short-circuit and Tier 3 sorted merge-join diff (prints report and up to 25 sample diffs).
```bash
dataslip compare \
  --source-path <SRC_DB> \
  --target-path <TGT_DB> \
  --source-table <TABLE> \
  [--target-table <TABLE>] \
  --keys <COL1,COL2> \
  --columns <COL1,COL2> \
  [--fail-on-drift]
```

---

## Connector Matrix

| Connector | Source | Sink | Status | Notes |
|---|:---:|:---:|---|---|
| `sqlite` | Yes | Yes | **Verified local** | Native `rusqlite` (`bundled`); `Append`, `Upsert`, `Merge`, `TruncateLoad`, `StagingSwap`, range partitioning, watermark extraction |
| `parquet` | Yes | Yes | **Verified local** | Local Apache Parquet (`zstd` / `snappy` / `none` compression) |
| `csv` | Yes | Yes | **Verified local** | Local CSV reader/writer |
| `ndjson` (`json`) | Yes | Yes | **Verified local** | Local newline-delimited JSON reader/writer |
| `postgres` | Yes | Yes | **Verified local Docker (`5/5`) / staging pending** | Streaming `query_raw`, snapshot-holding `Client` with epoch validation & `COMMIT;`, `COPY FROM STDIN`, `Upsert`, `StagingSwap` resume (incl. crash-between-commit-and-checkpoint), `fetch_max_watermark`, `sslmode` TLS (`rustls` + `webpki-roots`), connect timeout. Verified 5/5 E2E against `postgres:16-alpine` (`docker-compose.test.yml`); remote staging TLS `verify-full` & failover still pending |
| `mysql` | Yes | Yes | **Implemented / staging pending** | `mysql_async` connector implemented; local code verified, live MySQL 8.x staging verification pending |
| `mssql` | Yes | Yes | **Implemented / staging pending** | `mssql` connector implemented; local code verified, live SQL Server staging verification pending |
| `redis` | Yes | Yes | **Implemented / staging pending** | Redis connector implemented; local code verified, live Redis staging verification pending |
| `Snowflake` | Yes | Yes | **Implemented / staging pending** | Snowflake connector implemented; local code verified, live Snowflake warehouse verification pending |
| `Databricks` / `BigQuery` | Planned | Planned | **Not yet implemented** | Planned optional ADBC connectors |
| `S3` / `GCS` / `Azure Blob` | Yes | Yes | **Implemented / staging pending** | `object_store` connector implemented; multipart upload, retry/backoff, IAM/RBAC and live cloud staging verification pending |

See [PRODUCTION_CHECKLIST.md](PRODUCTION_CHECKLIST.md) for full release gates.

---

## ETL Process Guide (Python SDK & CLI)

`dataslip` supports every combination of **`sqlite`**, **`parquet`**, **`csv`**, **`ndjson` (`json`)**, and **`postgres`** as source → target in a single bounded-memory streaming pass.

| ETL Process | How to Configure (Python) | Behavior |
|---|---|---|
| **Full Load / Overwrite** | `mode="truncate_load"` *(default)* | Replaces target file/rows. File sinks (`parquet`, `csv`, `ndjson`) also allow schema changes on overwrite. |
| **Append** | `mode="append"` | Appends rows to existing target table or file (untyped sinks serialize arbitrary Arrow types to text/JSON). |
| **Upsert / Merge** | `mode="upsert"` / `mode="merge"` | Idempotent primary-key updates on DB sinks (`sqlite`, `postgres`) with checkpoint resume support. |
| **Atomic Staging Swap** | `mode="staging_swap"` | Loads `_dataslip_stage_*` table, verifies, and swaps atomically (rejects tables with FKs/triggers unless `--allow-partial-ddl`). |
| **Incremental Sync** | CLI YAML `incremental:` | Composite watermark predicates + temporal `lookback_seconds` + post-finalize checkpoint commit. |
| **Column Projection** | `include_columns=("col1", "col2")` | Pushes projection down via Parquet `ProjectionMask` (reads only requested columns from disk — **15×–30× faster** on wide files). |
| **Column Rename** | `rename={"old_col": "new_col"}` | Renames columns in schema and streaming Arrow batches (zero-copy for untouched columns). |
| **Datatype Cast** | `cast={"col": "int64" \| "int32" \| "float64" \| "float32" \| "utf8" \| "bool"}` | Casts from numeric, string, bool, or `Dictionary` columns (empty string → `NULL`; invalid values fail loudly). |
| **Auto Memory & Batch Tuning** | `auto=True` *(default)*, `max_arrow_memory_mb=512` | Automatically halves `batch_rows` and retries if a wide table triggers an `oversized batch` error under the memory cap. |
| **Live Progress Spinner** | `show_progress=True` *(default)* | Prints elapsed time and live output file bytes written to `stderr` in interactive terminals. |
| **Schema Drift & Compare** | `compare_sqlite_tables(...)` / `dataslip compare --fail-on-drift` | Tier 1 O(1)-memory fingerprint short-circuit + Tier 3 sorted merge-join diff (detects date format, value, and `NULL` changes). |
| **Schema Auto-Match** | `inspect_sqlite(..., auto_match="normalized")` | Matches columns across DBs using `exact`, `normalized`, `synonyms`, or `fuzzy`. |
| **Dry Run & Row Limit** | `dry_run=True` / `limit=100000` | Validates config without writing output, or processes only the first `N` rows for sampling/testing. |
| **Type Compatibility (SQLite)** | Automatic on `SqliteConnector` | Allows lossless widening into SQLite storage classes (`Float32 → Float64`, `Int8/16/32/UInt8/16/32/Boolean → Int64`, dates/timestamps/decimals/`LargeUtf8` → `Utf8`). |

### Complete Python ETL Example
```python
from dataslip import ParquetEndpoint, SqliteEndpoint, TransferConfig

report = TransferConfig(
    source=ParquetEndpoint(
        "./out/sample_1m.parquet",
        include_columns=("customer_ID", "S_2", "P_2", "B_1", "B_2", "D_43"),
    ),
    target=SqliteEndpoint("./out/clean.db", "accounts"),
    rename={"customer_ID": "account_id", "S_2": "statement_date"},
    cast={"P_2": "float64", "B_1": "float32", "B_2": "utf8", "D_43": "float64"},
    mode="truncate_load",
    checkpoint="./dataslip_state.db",
    auto=True,
    show_progress=True,
).run()
print(report)
```

Run the end-to-end ETL validation script against `out/sample_1m.parquet`:
```powershell
python validate_etl_scenarios.py                  # fast 100K run
python validate_etl_scenarios.py --limit 1000000  # full 1M run
```

---

## Measured Benchmark (Windows x64, `--release`)

| Workload | Rows | Elapsed | Throughput | Peak Arrow Memory |
|---|---:|---:|---:|---:|
| `SQLite -> Parquet (zstd)`, batch=10,000 | 100,000 | `0.039s` | `2,542,142 rows/s` (`106.8 MB/s`) | `1.76 MB` |
| `Parquet (6.63 GB, 190 cols) -> Parquet (zstd)`, cap=`512 MB` | 11,363,762 | `136.5s` | `83,253 rows/s` (`175.9 MB/s` Arrow) | `350.4 MB` |
| `Parquet (6.48 GB, 190 cols) -> CSV (19.86 GB)`, cap=`512 MB` | 11,363,762 | `405.8s` | `28,003 rows/s` (`50.1 MB/s` CSV) | `372.3 MB` |
| `Parquet (1M, 190 cols) -> CSV (1.7 GB)` | 1,000,000 | `36.9s`–`43.0s` | `~25,000 rows/s` | `< 512 MB` |
| `Parquet (1M, 190 cols) -> NDJSON (3.4 GB)` | 1,000,000 | `83.7s`–`91.8s` | `~11,400 rows/s` | `< 512 MB` |
| `Parquet (1M, 6 cols projected + rename) -> CSV` | 1,000,000 | `2.40s` | `416,667 rows/s` | `< 512 MB` |
| `Parquet (1M, 6 cols projected + cast) -> SQLite` | 1,000,000 | `11.30s` | `88,496 rows/s` | `< 512 MB` |

Reproduce:
```bash
cargo test --release -p dataslip-connectors --test full_load_e2e test_benchmark_100k_rows_batch_streaming_sqlite_to_parquet -- --nocapture
```

---

## Design Docs & Plans

- [Production Readiness Checklist](PRODUCTION_CHECKLIST.md)
- [Phase 1 Unified Data-Plane Design](docs/superpowers/specs/2026-12-25-unified-data-plane-sdk-design.md)
- [Phase 2 Cross-DB Data Compare Design](docs/superpowers/specs/2026-12-25-phase-2-data-compare-design.md)
- [Milestone 1 Core Foundation Plan](docs/superpowers/plans/2026-12-25-milestone-1-core-foundation.md)
- [Milestone 2 Connectors & Full Load Plan](docs/superpowers/plans/2026-12-25-milestone-2-connectors-full-load.md)
