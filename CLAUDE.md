# `dataslip` — Claude Code instructions

## Project

Rust ETL/ELT tool with Python SDK. Transfers data between SQLite, Parquet, CSV,
NDJSON, PostgreSQL, MySQL, and object storage (S3/GCS/Azure). Failure-injection
tested, checkpoint-based resume, structured error handling.

## Key commands

```bash
# Build & test
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all -- --check

# Python SDK (requires PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1)
PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1 cargo check -p dataslip-python

# Single test
cargo test -p dataslip-connectors --test p0_formats_failure_e2e scenario_2
```

## Architecture

- `crates/dataslip-core/` — TransferEngine, checkpoint store, memory budget, error taxonomy
- `crates/dataslip-connectors/` — Source/sink connectors (sqlite, parquet, csv, ndjson, postgres, mysql, object_store)
- `crates/dataslip-cli/` — CLI entry point
- `crates/dataslip-python/` — PyO3 bindings (maturin)

## Error taxonomy

`DataslipError` has `exit_code()` and `is_retryable()`. Python raises `RuntimeError`
with `exit_code`, `retryable`, `kind`, `message` attributes.

Exit codes: 4=cancelled, 3=auth, 2=config/schema, 1=runtime, 0=success.

## Conventions

- Conventional commits: `fix(p0):`, `feat(p1):`, `docs:`
- P0 = blocking defects, P1 = new connectors
- All errors must be `DataslipError` variants, never plain strings
- Cancellation uses `DataslipError::Cancelled`, not `Io`