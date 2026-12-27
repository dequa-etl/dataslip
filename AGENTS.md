# Agent Guidelines for `dataslip`

## Repository overview

`dataslip` is a Rust-based ETL/ELT tool with a Python SDK. It transfers data between
SQLite, Parquet, CSV, NDJSON, PostgreSQL, MySQL, and object storage (S3/GCS/Azure).
It supports failure injection testing, checkpoint-based resume, and structured error
handling.

## Workspace layout

```
crates/
  dataslip-core/          # Core orchestration: TransferEngine, checkpointing,
                          # memory budget, error taxonomy, schema evolution
  dataslip-compare/       # Tier 1 fingerprint + Tier 3 merge-join comparison
  dataslip-connectors/    # Source/sink connectors: sqlite, parquet, csv, ndjson,
                          # postgres, mysql, object_store (S3/GCS/Azure)
  dataslip-cli/           # CLI entry point (clap-based)
  dataslip-python/        # PyO3 Python bindings (maturin build)
```

## Key design principles

- **Failure injection first:** Every connector and the core engine are tested with
  injected failures (corrupt files, cancelled transfers, unresponsive DBs, etc.).
  See `tests/p0_*_failure_e2e.rs`.
- **Checkpoint-based resume:** Jobs are checkpointed per partition. On resume, only
  incomplete partitions are re-read. `row_limit` accounts for already-committed rows.
- **Structured errors:** `DataslipError` has a canonical taxonomy with `exit_code()`,
  `is_retryable()`, and variant-specific handling. Python bindings expose
  `exit_code`, `retryable`, and `kind` attributes on `RuntimeError`.
- **Transactions:** SQLite uses per-batch transactions. PostgreSQL Upsert wraps
  batches in `BEGIN`/`COMMIT`. Object storage objects are immutable
  (`TransactionLevel::None`).

## Adding a new connector

1. Create `crates/dataslip-connectors/src/<name>.rs` implementing
   `Connector`, `SourceConnector`, and/or `SinkConnector` from `dataslip-core`.
2. Register the module and public type in `crates/dataslip-connectors/src/lib.rs`.
3. Add dependencies to `crates/dataslip-connectors/Cargo.toml` (workspace deps in
   root `Cargo.toml`).
4. Wire into Python SDK:
   - `crates/dataslip-python/src/lib.rs`: `build_source_connector`,
     `build_sink_connector`, `parse_endpoint_str` URI scheme detection, and a
     `#[pyfunction]` endpoint helper.
   - Register the `#[pyfunction]` in the `dataslip` module.
5. Add CLI support in `crates/dataslip-cli/src/main.rs` if needed.
6. Add unit tests in `<name>.rs` and e2e tests in `crates/dataslip-connectors/tests/`.

## Testing

- `cargo test --workspace` — all unit + integration tests
- `cargo clippy --workspace --all-targets -- -D warnings` — CI lint gate
- `cargo fmt --all -- --check` — CI format gate
- Python tests: `cargo check -p dataslip-python` (build), then install wheel and run
  `tests/test_dataslip.py` and `tests/test_scenarios.py`
- PostgreSQL live tests (`postgres_live_e2e.rs`) are `#[ignored]` — requires Docker
  with PostgreSQL 16.

## Error taxonomy (`DataslipError`)

| Variant | Exit code | Retryable | Meaning |
|---------|-----------|-----------|---------|
| Cancelled | 4 | No | User cancellation |
| AuthFailed | 3 | No | Authentication failure |
| ConfigInvalid, SchemaMismatch, CapabilityUnsupported | 2 | No | Pre-flight / config error |
| TransientNetwork, Throttled, SerializationConflict | 1 | Yes | Retryable runtime error |
| Io, OversizedBatch, CheckpointCorrupt, DataConstraintViolation, EncodingViolation | 1 | No | Non-retryable runtime error |

## Python SDK

Built with PyO3 0.23 + maturin. CI uses `PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1`.
All `DataslipError` values are raised as `RuntimeError` with `exit_code`,
`retryable`, `kind`, and `message` attributes.

Helper functions: `dataslip.sqlite()`, `dataslip.parquet()`,
`dataslip.csv()`, `dataslip.ndjson()`, `dataslip.postgres()`,
`dataslip.mysql()`, `dataslip.s3()`, `dataslip.gs()`, `dataslip.az()`.

Main API: `dataslip.transfer(source, target, mode=..., ...)`.

## URI schemes

- `sqlite:///./path.db#table`
- `./path.parquet`, `./path.csv`, `./path.ndjson` (extension-inferred)
- `postgres://user:pass@host:5432/db` (via `env://` env var in Python)
- `mysql://user:pass@host:3306/db`
- `s3://bucket/key.parquet`, `gs://bucket/key.csv`, `az://container/key.ndjson`

## Commit style

Conventional commits: `fix(p0): ...`, `feat(p1): ...`, `docs: ...`, `refactor: ...`.
P0 = production-blocking defects, P1 = new connectors/features.