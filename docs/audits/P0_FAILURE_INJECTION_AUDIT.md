# P0 Failure-Injection Audit Report — `dataslip`

- **Commit audited:** `b2bf304` (plus minimal Phase 4 fixes described in Section 5)
- **Date:** 2026-12-27
- **Environment:** Windows (PowerShell 5.1); Docker daemon stopped (`docker info` exit `1`)
- **Scope:** Scenarios 1–20 across file formats (`parquet_file.rs`, `csv_file.rs`, `json_file.rs`, `rename_cast.rs`), core orchestration (`transfer.rs`, `memory.rs`, `checkpoint.rs`, `error.rs`), comparison engine (`dataslip-compare`), database connectors (`sqlite.rs`, `postgres.rs`), CLI exit codes (`dataslip-cli`), and Python bindings (`dataslip-python`).
- **Assessment:** **`PASS` (with noted open defects & CI/infra gates) — NOT cleared for unattended production.** See Section 10.

---

## 1. Existing Implementation Findings

Findings verified directly against source at `b2bf304` (before Phase 4 fixes):

### File Formats & Casts (`dataslip-connectors`)
- `crates/dataslip-connectors/src/parquet_file.rs`: Advertised `WriteMode::Append` in `capabilities().supported_write_modes` (line 79), yet `write_partition` (lines 256–263) ignored `ctx.write_mode` and unconditionally called `File::create(&self.path)`, silently overwriting existing data. Error mapping is also inconsistent between `describe_table` (`SchemaMismatch`, line 113) and `read_partition` (`Io`, line 147).
- `crates/dataslip-connectors/src/csv_file.rs`: Encodes both SQL `NULL` and empty string `""` as an empty field (lines 114–116) and reads both back as `NULL` (lines 437–440). Unclosed quotes at EOF are silently accepted due to `csv` crate behavior (lines 435–436). Column-count mismatch is mapped to `EncodingViolation` (line 436).
- `crates/dataslip-connectors/src/json_file.rs`: `serde_json::json!` (lines 277–295) silently converts non-finite `Float64` (`NaN`/`Infinity`/`-Infinity`) into JSON `null`, whereas `Float32` falls through to `format_arrow_cell` and serializes as strings `"NaN"`/`"inf"`/`"-inf"`. Missing requested `include_columns` silently yield `NULL` (lines 165–169) instead of returning `SchemaMismatch` like Parquet and CSV. `describe_table` returns `SchemaMismatch` on malformed/empty NDJSON (line 91), whereas `read_partition` returns `Ok(0 batches)` on 0-byte files and `EncodingViolation` on truncated JSON.
- `crates/dataslip-connectors/src/rename_cast.rs`: `Int64` (lines 138–140) and `Int32` (lines 163–165) fallback casts parsed via `parse::<f64>()` and cast with `as i64`/`as i32`, silently coercing `NaN`/`inf`/`-inf`/`3.9` into `[0, i64::MAX, i64::MIN, 3]` instead of failing loudly.

### Core Orchestration, Checkpoint, Memory & Compare (`dataslip-core`, `dataslip-compare`)
- `crates/dataslip-core/src/transfer.rs`:
  - `execute_full_load` checked `cancel.is_cancelled()` before spawning partition reads (line 456) and finalized targets on failure/cancel (line 605), but returned `finalize_res?;` (lines 675–678) on `JobOutcome::Succeeded` failure without transitioning job status from `JobStatus::Finalizing` to `JobStatus::Failed`.
  - `resume_full_load` lacked a pre-partition `cancel.is_cancelled()` check (lines 932–941) and never called `sink.finalize_target(...)` on failure/cancellation (lines 960–976, 1022–1043).
  - `resume_full_load` also compares `tc.data_type != sc.data_type` directly instead of `sink.types_compatible` and skips `is_untyped_file_sink()` (line 777), and resets `remaining_limit = req.row_limit` without subtracting rows already committed in `Succeeded` partitions (line 927).
- `crates/dataslip-core/src/checkpoint.rs`: `SqliteCheckpointStore` rejects garbage bytes, truncated DBs, future `checkpoint_schema_version`, and corrupted status/watermark JSON with `DataslipError::CheckpointCorrupt` (non-retryable, exit code `1`). Non-existent parent dirs and directory paths return `DataslipError::Io` (non-retryable, exit code `1`).
- `crates/dataslip-core/src/memory.rs`: `MemoryBudget` enforces bounded peak memory, isolates writer headroom when the reader pool is full, and fails fast with `DataslipError::OversizedBatch` instead of deadlocking.
- `crates/dataslip-core/src/error.rs`: `DataslipError::exit_code()` maps `AuthFailed` → `3`; `ConfigInvalid | SchemaMismatch | CapabilityUnsupported` → `2`; all other variants (including `Io` cancellation) → `1`.
- `crates/dataslip-compare/src/lib.rs`: Tier 1 `Fingerprint::add_row_hash` (lines 28–32) uses modular 64-bit `wrapping_add` sums (`row_count`, `hi64_sum`, `lo64_sum`) so equal-sum hash collisions short-circuit at Tier 1 by design without invoking Tier 3 exact `(key, hi64, lo64)` `merge_join_diff`. `encode_composite_key` (lines 38–49) uses length-prefixed framing (`"{len}:{s};"`, `"N;"` for `None`) preventing delimiter collisions like `("a;b", "c")` vs `("a", "b;c")`.

### Databases, CLI & Python (`dataslip-connectors`, `dataslip-cli`, `dataslip-python`)
- `crates/dataslip-connectors/src/sqlite.rs`: `Append` rolls back on duplicate PK (`DataConstraintViolation`); `Upsert` deduplicates within batch (last-row-wins) and across reruns idempotently; `Merge` and `StagingSwap` clean up `_dataslip_stage_*` on simulated mid-stream failure. Note: multi-batch `Append`/`Upsert` commits one transaction per batch (lines 943–957), so failure on batch `N` leaves batches `1..N-1` committed.
- `crates/dataslip-connectors/src/postgres.rs`:
  - `connect_no_tls` and `connect_tls` (lines 141–173) previously mapped every `tokio_postgres::connect` error unconditionally to `DataslipError::AuthFailed` (exit code `3`, non-retryable).
  - `write_partition` for `Upsert` (lines 1080–1370) executes per-row `INSERT ... ON CONFLICT` with no enclosing `BEGIN`/`COMMIT` transaction (autocommit per row).
  - `PostgresConnector::close()` (lines 582–584) is a no-op and does not release/roll back `self.snapshots`.
  - `read_partition` (lines 607–612, 820–874) returns early without explicit `ROLLBACK;` (relying on socket drop) and silently ignores `RecordBatch::try_new` errors on the final partial batch (line 868: `if let Ok(batch) = ...`).
  - `connect()` under `SslMode::Prefer` (lines 175–184) falls back to `connect_no_tls` on *any* TLS connect error, masking auth/URI errors.
- `crates/dataslip-cli/src/main.rs`: Uses `DataslipError::exit_code()` (lines 869–878). Note: `Commands::Compare --fail-on-drift` returns exit code `1` on drift, colliding with runtime error exit code `1`.
- `crates/dataslip-python/src/lib.rs`: Lines 125, 180, 190, 391, 513, 1061 flatten all `DataslipError` values into plain `PyRuntimeError::new_err(format!("{e}"))`, losing `is_retryable()`, `exit_code()`, and variant taxonomy (only input-validation errors use `PyValueError`).

---

## 2. Test Coverage Matrix (Scenarios 1–20)

| # | Scenario | Test / Verification | Category | Status |
|---|---|---|---|---|
| 1 | Corrupted Parquet (random bytes, truncated footer, bad magic) | `p0_formats_failure_e2e::scenario_1_corrupted_parquet_files` | Real integration (direct + `TransferEngine`) | PASS |
| 2 | Truncated & 0-byte CSV/NDJSON | `p0_formats_failure_e2e::scenario_2_truncated_and_empty_csv_ndjson` | Real integration (direct connector) | PASS (CSV unclosed quote quirk noted) |
| 3 | Invalid UTF-8 (`0xFF 0xFE`) in CSV & NDJSON | `p0_formats_failure_e2e::scenario_3_invalid_utf8_bytes` | Real integration (direct connector) | PASS |
| 4 | Schema mismatches (Parquet append, missing `include_columns`, CSV col count) | `p0_formats_failure_e2e::scenario_4_schema_mismatches` | Real integration (direct + `TransferEngine`) | PASS (fixed Parquet `Append` in Phase 4) |
| 5 | Invalid datatype conversions (`rename_cast`) | `p0_formats_failure_e2e::scenario_5_invalid_datatype_conversions` | Real integration (direct `RenameCastSource`) | PASS (fixed non-finite float cast in Phase 4) |
| 6 | NULL vs `""` across SQLite, Parquet, CSV, NDJSON | `p0_formats_failure_e2e::scenario_6_null_vs_empty_string_handling` | Real integration (`TransferEngine`) | PASS (CSV collapses `""` to `NULL` — defect #4) |
| 7 | Float edge cases (`NaN`, `Inf`, `-Inf`, `-0.0`, extremes) | `p0_formats_failure_e2e::scenario_7_floating_point_edge_cases` | Real integration (direct connector) | PASS (NDJSON `Float64`→`null` / `Float32`→string — defect #5) |
| 8 | Unicode round-trip (CJK, Arabic RTL, ZWJ emoji, combining accents, quotes/newlines) | `p0_formats_failure_e2e::scenario_8_unicode_roundtrip_integrity` | Real integration (`TransferEngine`) | PASS |
| 9 | Mid-transfer cancellation (`CancellationToken`) & pre-cancelled resume | `p0_core_failure_e2e::s9_*` | Mock source/sink + real `SqliteCheckpointStore` + real `TransferEngine` | PASS (fixed resume cancel & finalize in Phase 4) |
| 10 | Process interruption & restart (`resume_full_load`, drift, `TruncateLoad`) | `p0_core_failure_e2e::s10_*` | Mock source/sink + real on-disk `SqliteCheckpointStore` | PASS |
| 11 | Checkpoint corruption (garbage, truncated, future schema version, bad JSON) | `p0_core_failure_e2e::s11_*` | Real integration (`SqliteCheckpointStore` + `tempfile`) | PASS |
| 12 | Duplicate primary keys (SQLite `Append`, `Upsert`, `Merge`) | `p0_db_failure_e2e::scenario_12_duplicate_primary_keys_sqlite_modes` | Real SQLite + synthetic source | PASS |
| 13 | Upsert conflicts (idempotent updates, preserves untouched rows) | `p0_db_failure_e2e::scenario_13_upsert_idempotent_conflict_resolution` | Real SQLite | PASS |
| 14 | Merge failures (missing PK, schema mismatch, mid-batch failure) | `p0_db_failure_e2e::scenario_14_merge_failures_rollback_and_cleanup` | Real SQLite + simulated failure injection | PASS |
| 15 | Staging-swap rollback (no leaked `_dataslip_stage_*`) | `p0_db_failure_e2e::scenario_15_staging_swap_rollback_no_leaked_stage_table` | Real SQLite + simulated failure injection | PASS |
| 16 | Disk-full / unwritable checkpoint path | `p0_core_failure_e2e::s16_*` | Simulated failure injection (unwritable path / dir path, NOT literal full-disk) | PASS |
| 17 | Postgres connection failures & password redaction | `p0_db_failure_e2e::scenario_17_postgres_malformed_uri_redacts_password_and_unreachable_fails_fast` | Real `PostgresConnector` (no Docker) | PASS (fixed URI misclassification in Phase 4) |
| 18 | PostgreSQL transaction rollback & snapshot cleanup | `postgres_live_e2e.rs` (7 tests, all `ignored`) + static audit | **External-infra-blocked** (Docker daemon stopped) | BLOCKED |
| 19 | Memory reservation exhaustion (oversized batch, writer headroom, bounded peak) | `p0_core_failure_e2e::s19_*` | Mock source/sink + real `MemoryBudget` + real `TransferEngine` | PASS |
| 20 | Comparison hash collisions (Tier 1 modular sum vs Tier 3 exact, `encode_composite_key`) | Existing `dataslip-compare` unit tests (5/5) + static audit | Unit test + static audit | PASS (by design) |

---

## 3. Failure Scenarios Executed

All deterministic P0 suites passed post-fix in `--release` mode:
- **`p0_formats_failure_e2e.rs`** (`8 passed; 0 failed; 0 ignored`): Verified Parquet magic/footer/garbage errors (`SchemaMismatch`/`Io`), NDJSON truncated (`SchemaMismatch`/`EncodingViolation`), 0-byte CSV/NDJSON, invalid UTF-8 (`EncodingViolation`), Parquet `Append` rejection (`CapabilityUnsupported`, `supported_write_modes=[TruncateLoad]`), CSV col-count mismatch (`EncodingViolation`), `rename_cast` invalid type (`ConfigInvalid`), non-finite float → int rejection (`SchemaMismatch`), NULL vs `""` round-trip, float edge cases, and Unicode round-trip.
- **`p0_core_failure_e2e.rs`** (`15 passed; 0 failed; 0 ignored`): Verified mid-transfer cancellation (`Io("transfer cancelled")`, `p0` stays `Succeeded`, `p1` marked `Failed`, job `Failed`, `finalize_target(Cancelled)` called), pre-cancelled resume (`read_calls=[]`, `finalize_calls=[Cancelled]`), resume skip/drift/truncate rejection, mixed-epoch `Required` rejection vs `BestEffort` warning, checkpoint corruption variants (`CheckpointCorrupt`), simulated unwritable/directory paths (`Io`), oversized batch fast-fail (`OversizedBatch`), reader-full writer-headroom isolation, and bounded peak memory (`<= 2048` bytes).
- **`p0_db_failure_e2e.rs`** (`5 passed; 0 failed; 0 ignored`): Verified SQLite `Append` rollback (`DataConstraintViolation`), `Upsert` deduplication/idempotency, `Merge` missing PK (`ConfigInvalid`, exit `2`), schema mismatch (`SchemaMismatch`, exit `2`), simulated mid-stream failure rollback & stage-table cleanup for `Merge` and `StagingSwap`, Postgres malformed URI (`ConfigInvalid`, exit `2`, `retryable=false`, password redacted), and unreachable localhost port `127.0.0.1:1` (`TransientNetwork`, exit `1`, `retryable=true`, ~2.00s timeout, password redacted).
- **Existing test suites** (`dataslip-cli`, `dataslip-compare`, `dataslip-connectors`, `dataslip-core`, Python SDK/scenarios/ETL validation): All passed (see Section 7).
- **`postgres_live_e2e.rs`**: 7 tests ignored — Docker daemon not running.

---

## 4. Confirmed Defects

| ID | Severity | Location | Description | Status |
|---|---|---|---|---|
| D1 | **HIGH** | `crates/dataslip-connectors/src/parquet_file.rs:79, 256-263` | Advertised `WriteMode::Append` but always called `File::create(&self.path)`, silently overwriting existing rows (data loss). | **Fixed** (Phase 4) |
| D2 | **MEDIUM** | `crates/dataslip-core/src/transfer.rs:932-941` | `resume_full_load` lacked pre-partition `cancel.is_cancelled()` check; called `source.read_partition` even when already cancelled. | **Fixed** (Phase 4) |
| D3 | **MEDIUM** | `crates/dataslip-core/src/transfer.rs:960-976, 1022-1043` | `resume_full_load` never called `sink.finalize_target` on failure or cancellation. | **Fixed** (Phase 4) |
| D4 | **MEDIUM** | `crates/dataslip-core/src/transfer.rs:675-678` | `execute_full_load` returned `finalize_res?;` on `JobOutcome::Succeeded` failure without marking checkpoint job `JobStatus::Failed`. | **Fixed** (Phase 4) |
| D5 | **MEDIUM** | `crates/dataslip-connectors/src/rename_cast.rs:138-140, 163-165` | Non-finite floats (`NaN`/`inf`/`-inf`) silently coerced to `[0, i64::MAX, i64::MIN]` on `Int64`/`Int32` casts. | **Fixed** (Phase 4) |
| D6 | **MEDIUM** | `crates/dataslip-connectors/src/postgres.rs:141-173` | `connect_no_tls`/`connect_tls` mapped all `tokio_postgres::connect` errors unconditionally to `AuthFailed` (exit `3`, non-retryable). | **Fixed** (Phase 4) |
| D7 | **MEDIUM** | `crates/dataslip-connectors/src/json_file.rs:277-295` | NDJSON silently turns non-finite `Float64` (`NaN`/`Inf`/`-Inf`) into JSON `null`, while `Float32` serializes as strings `"NaN"`/`"inf"`/`"-inf"`. | Open |
| D8 | **MEDIUM** | `crates/dataslip-connectors/src/csv_file.rs:114-116, 437-440` | CSV encodes both `NULL` and `""` as empty field and reads both back as `NULL` (data loss on empty string). | Open |
| D9 | **MEDIUM** | `crates/dataslip-connectors/src/postgres.rs:1080-1370` | `write_partition` for `Upsert` executes per-row `INSERT ... ON CONFLICT` with no enclosing `BEGIN`/`COMMIT` transaction; mid-batch failure leaves partial rows committed. | Open |
| D10 | **MEDIUM** | `crates/dataslip-python/src/lib.rs:125, 180, 190, 391, 513, 1061` | All `DataslipError` values flattened to `PyRuntimeError`, losing `is_retryable()`, `exit_code()`, and error variant taxonomy. | Open |
| D11 | **LOW/MED** | `crates/dataslip-connectors/src/json_file.rs:165-169` | NDJSON missing requested `include_columns` silently yields `NULL` (inconsistent with Parquet/CSV `SchemaMismatch`). | Open |
| D12 | **LOW** | `crates/dataslip-connectors/src/csv_file.rs:435-436` | Unclosed quote at EOF silently accepted by `csv` crate. | Open |
| D13 | **LOW** | `crates/dataslip-connectors/src/parquet_file.rs:113, 147`; `json_file.rs:91`; `csv_file.rs:436` | Inconsistent `DataslipError` variants across `describe_table` vs `read_partition` and formats. | Open |
| D14 | **LOW** | `crates/dataslip-connectors/src/postgres.rs:582-584, 607-612, 820-874, 175-184` | `close()` is a no-op (does not release `self.snapshots`); `read_partition` relies on socket drop instead of explicit `ROLLBACK;`; line 868 swallows `RecordBatch::try_new` error on final partial batch; `SslMode::Prefer` falls back to `NoTls` on *any* TLS error. | Open |
| D15 | **LOW** | `crates/dataslip-core/src/transfer.rs:777, 927` | `resume_full_load` checks `tc.data_type != sc.data_type` directly (skipping `types_compatible`/`is_untyped_file_sink`) and resets `remaining_limit = req.row_limit` without subtracting already-committed rows. | Open |
| D16 | **LOW** | `crates/dataslip-core/src/transfer.rs` / `error.rs` | Cancellation reuses `DataslipError::Io("transfer cancelled")`; `Compare --fail-on-drift` shares exit code `1` with runtime errors. | Open |

---

## 5. Fixes Implemented

Minimal Phase 4 fixes applied (`4 files changed, 67 insertions(+), 4 deletions(-)` vs `b2bf304`):

1. **`crates/dataslip-connectors/src/parquet_file.rs`** (line 79) — Removed `WriteMode::Append` from `ParquetConnector::capabilities().supported_write_modes` so `WriteMode::Append` fails loudly with `CapabilityUnsupported` instead of silently overwriting existing rows. (Verified no existing test relied on Parquet `Append`.)
2. **`crates/dataslip-connectors/src/rename_cast.rs`** (lines 138–145, 168–175) — Rejected `!f.is_finite()` (`NaN`, `inf`, `-inf`) in `Int64`/`Int32` fallback float parsing with `DataslipError::SchemaMismatch`.
3. **`crates/dataslip-connectors/src/postgres.rs`** — Added `classify_pg_connect_error(err_msg, prefix)` (never logs raw URI/password): maps invalid connection string/parse errors → `ConfigInvalid`, auth/password/SASL/permission/role errors → `AuthFailed`, and all other connect errors → `TransientNetwork`. Wired into `connect_no_tls` and `connect_tls`.
4. **`crates/dataslip-core/src/transfer.rs`** —
   - `execute_full_load` (lines 678–684): transitions checkpoint job status to `JobStatus::Failed` when `sink.finalize_target(..., JobOutcome::Succeeded)` returns `Err(e)`.
   - `resume_full_load` (lines 943–952): added pre-partition `cancel.is_cancelled()` check calling `sink.finalize_target(&target_ctx, JobOutcome::Cancelled)` and marking job `Failed`.
   - `resume_full_load` (lines 989–995, 1051–1057): calls `sink.finalize_target(&target_ctx, outcome)` (`Cancelled` or `Failed`) on `read_partition` or read/write errors.

---

## 6. Regression Tests Added

- `crates/dataslip-connectors/tests/p0_formats_failure_e2e.rs` (8 tests — Scenarios 1–8; includes regression assertions for Parquet `Append` → `CapabilityUnsupported`, `supported_write_modes == [TruncateLoad]`, and non-finite float → `Int64`/`Int32` → `SchemaMismatch`).
- `crates/dataslip-core/tests/p0_core_failure_e2e.rs` (15 tests — Scenarios 9–11, 16, 19; includes regression assertion in `s9_pre_cancelled_resume_behavior` verifying `read_calls == []` and `finalize_calls == [JobOutcome::Cancelled]`).
- `crates/dataslip-connectors/tests/p0_db_failure_e2e.rs` (5 tests — Scenarios 12–15, 17; includes regression assertions in `scenario_17` verifying malformed URI → `ConfigInvalid` (`exit_code=2`, `retryable=false`) and unreachable port → `TransientNetwork` (`exit_code=1`, `retryable=true`), both with password redaction).

---

## 7. Commands and Exit Codes (Phase 5, Post-Fix)

| Command | Exit Code | Key Output / Counts |
|---|---|---|
| `cargo fmt --all -- --check` | **`0`** | Clean after running `cargo fmt --all` on `postgres.rs` and the 3 new `p0_*` test files |
| `cargo clippy -p dataslip-core -p dataslip-compare -p dataslip-connectors -p dataslip-cli --all-targets -j 1 -- -D warnings` | **`0`** | Clean (**0 warnings**) after adding `type WrittenBatches` alias in `p0_core_failure_e2e.rs` |
| `cargo test --release -p dataslip-core -p dataslip-compare -p dataslip-connectors -p dataslip-cli -j 1` | **`0`** | **94 passed; 0 failed; 7 ignored** (breakdown below) |
| `python crates/dataslip-python/tests/test_dataslip.py` | **`0`** | `Ran 14 tests in 0.189s` — `OK` |
| `python crates/dataslip-python/tests/test_scenarios.py` | **`0`** | `Ran 11 tests in 0.329s` — `OK` |
| `python validate_etl_scenarios.py --limit 10000` | **`0`** | `SUMMARY: 7/7 passed, 0 failed` |

### Exact `cargo test --release` Breakdown
| Target | Passed | Failed | Ignored |
|---|---:|---:|---:|
| `dataslip-cli` (unit) | 9 | 0 | 0 |
| `dataslip-compare` (unit) | 5 | 0 | 0 |
| `dataslip-connectors` (unit) | 4 | 0 | 0 |
| `dataslip-connectors/tests/fault_injection_e2e.rs` | 6 | 0 | 0 |
| `dataslip-connectors/tests/file_formats_e2e.rs` | 2 | 0 | 0 |
| `dataslip-connectors/tests/full_load_e2e.rs` | 3 | 0 | 0 |
| `dataslip-connectors/tests/incremental_e2e.rs` | 3 | 0 | 0 |
| `dataslip-connectors/tests/p0_db_failure_e2e.rs` | 5 | 0 | 0 |
| `dataslip-connectors/tests/p0_formats_failure_e2e.rs` | 8 | 0 | 0 |
| `dataslip-connectors/tests/postgres_live_e2e.rs` | 0 | 0 | 7 |
| `dataslip-core` (unit) | 30 | 0 | 0 |
| `dataslip-core/tests/p0_core_failure_e2e.rs` | 15 | 0 | 0 |
| `dataslip-core/tests/transforms_transfer_test.rs` | 4 | 0 | 0 |
| Doc-tests (`dataslip_compare`, `dataslip_connectors`, `dataslip_core`) | 0 | 0 | 0 |
| **Total** | **94** | **0** | **7** |

Note: `--release` was used directly per Phase 5 guidance; no Windows debug `LNK1104` lock was triggered during this verification run.

---

## 8. Remaining Risks

- **Open Medium defects (D7–D10):** NDJSON non-finite float corruption, CSV `""` → `NULL` collapse, non-transactional Postgres `Upsert`, and flattened Python `PyRuntimeError`.
- **SQLite multi-batch atomicity:** `Append` and `Upsert` commit one transaction per batch (`sqlite.rs:943-957`); a failure on batch `N` leaves batches `1..N-1` committed.
- **Tier 1 comparison hash collisions:** Modular 64-bit `wrapping_add` sums can theoretically collide and short-circuit without Tier 3 exact diff (by design).
- **Fractional float → int truncation:** `rename_cast.rs` still truncates finite fractional strings (e.g. `"3.9"` → `3`) when casting to `Int64`/`Int32`; only non-finite values were rejected in Phase 4.
- **Simulated vs. literal disk-full:** Scenario 16 tested unwritable/directory paths rather than a literal out-of-space filesystem.
- **Unverified Postgres live paths:** `postgres_live_e2e.rs` (7 tests) could not execute because Docker was stopped.
- **Parquet `Float32` vs `Float64` round-trip via `TransferEngine`:** Tested directly on connectors, not end-to-end through SQLite (dynamically typed).

---

## 9. Production Blockers

1. **CI lint/format gates (resolved):** `cargo fmt --all -- --check` and `cargo clippy ... -D warnings` both now exit `0` after cleanup of the new test files.
2. **External infra / live DB verification (Scenario 18):** Docker is stopped locally; live PostgreSQL transaction rollback, snapshot cleanup, FK/trigger rejection, and `MERGE` staging tests remain unverified in this audit run. Real cloud staging DBs (and non-Postgres connectors: MySQL, MSSQL, Snowflake, Databricks, BigQuery, object storage) remain pending per `docs/STAGING_VERIFICATION.md`.
3. **Unresolved data-integrity / error-handling defects:** Open Medium defects D7 (NDJSON floats), D8 (CSV empty string), D9 (Postgres `Upsert` autocommit), and D10 (Python error taxonomy).
4. **Target-env operational gates:** Per `PRODUCTION_CHECKLIST.md`, remote GitHub Actions CI green status, local POSIX volume provisioning, automated SQLite backup scheduling/restore drill, log aggregation/alerting, and rollback dry-run remain pending.

---

## 10. Final Assessment

**`FAIL` (for CI/gate sign-off as-is) / `BLOCKED` (for full production readiness):**
- **Runtime behavior & P0 failure injection:** All **94** pure-Rust release tests, **14** Python SDK tests, **11** Python scenario tests, and **7/7** ETL validation scenarios pass after the 4 minimal Phase 4 fixes resolved the High data-loss bug (D1) and 5 Medium defects (D2–D6).
- **CI gates (local):** **PASS** — `cargo fmt --all -- --check` (exit `0`), `cargo clippy ... -D warnings` (exit `0`, 0 warnings), `cargo test --release` (**94 passed; 0 failed; 7 ignored**, exit `0`), `test_dataslip.py` (**14/14**, exit `0`), `test_scenarios.py` (**11/11**, exit `0`), `validate_etl_scenarios.py --limit 10000` (**7/7**, exit `0`).
- **Live PostgreSQL & production readiness:** **BLOCKED** pending Docker/staging verification of Scenario 18, remediation or explicit acceptance of open Medium defects (D7–D10), and the remaining external gates in `PRODUCTION_CHECKLIST.md`. **Do not deploy to unattended production solely on the basis of this audit.**
