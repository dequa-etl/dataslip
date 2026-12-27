# `dataslip` — Gemini instructions

## Overview

Rust ETL/ELT tool with Python SDK. Connectors: SQLite, Parquet, CSV, NDJSON,
PostgreSQL, MySQL, S3/GCS/Azure object storage. Failure-injection tested.

## Critical paths

- `crates/dataslip-core/src/transfer.rs` — TransferEngine, resume logic, row_limit accounting
- `crates/dataslip-core/src/error.rs` — DataslipError taxonomy, exit_code(), is_retryable()
- `crates/dataslip-connectors/src/lib.rs` — Connector registry
- `crates/dataslip-python/src/lib.rs` — PyO3 module, endpoint helpers, into_py_err()

## Testing requirements

- `cargo test --workspace` must be green
- `cargo clippy --workspace --all-targets -- -D warnings` must be clean
- `cargo fmt --all -- --check` must be clean
- PostgreSQL live tests need Docker (`postgres_live_e2e.rs` is `#[ignored]`)

## Adding connectors

1. Implement `Connector`/`SourceConnector`/`SinkConnector` traits
2. Register in `crates/dataslip-connectors/src/lib.rs`
3. Wire into Python SDK (`build_source_connector`, `build_sink_connector`, URI parsing, pyfunction)
4. Add unit + e2e tests

## Exit codes

0=success, 1=runtime, 2=config/schema, 3=auth, 4=cancelled