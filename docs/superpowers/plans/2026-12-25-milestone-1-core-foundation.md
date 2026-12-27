# Milestone 1 — Core Foundation Implementation Plan

> **Status: Completed / Historical Archive** — Milestone 1 was implemented and renamed from `dcs-*` to `dataslip-*` (`dataslip-core`, `dataslip-cli`). Unchecked boxes below are preserved as historical plan steps.

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the foundational Rust Cargo workspace (`dcs-core` and `dcs-cli` skeleton) implementing canonical types, errors, secret redaction, connector/capability traits, bounded reader/writer memory accounting, composite watermark logic, and durable SQLite WAL checkpoint storage.

**Architecture:** Single workspace root with `dcs-core` (zero DB driver, DataFusion, or Python dependencies) organized into focused modules (`error`, `secret`, `schema`, `memory`, `traits`, `watermark`, `checkpoint`, `planner`), plus a minimal `dcs-cli` binary using `clap` that exposes `dcs --version` and stubbed subcommand parsing (`transfer`, `inspect`, `status`, `cleanup`). All behavior is verified via deterministic unit tests before any database connector is added in Milestone 2.

**Tech Stack:** Rust (stable), Cargo workspace, `tokio`, `async-trait`, `arrow-schema` / `arrow-array`, `serde` / `serde_json`, `sha2`, `hex`, `rusqlite` (bundled, WAL mode), `thiserror`, `tokio-util` (`CancellationToken`), `futures`, `clap`.

**Spec:** `docs/superpowers/specs/2026-12-25-unified-data-plane-sdk-design.md`

## Global Constraints
- `dcs-core` never depends on database drivers (`tokio-postgres`, `tiberius`, `mysql_async`), DataFusion, or PyO3.
- Pin a single workspace `arrow` major version (e.g., `53`) in root `Cargo.toml`.
- Target platforms: Linux, macOS, Windows (use `std::path::Path`, avoid POSIX-only APIs in core tests).
- No plaintext secrets in `Debug`, `Display`, checkpoints, logs, or errors.
- Milestone 1 produces working, tested Rust library code + CLI skeleton with no external Docker/database dependencies.

## Review Focus
1. **Single batch/row larger than `MemoryBudget`:** Must immediately return `Err(DcsError::OversizedBatch)` rather than deadlocking waiting for permits forever. (Tested in Task 4)
2. **Reader starvation of writers under full `MemoryBudget`:** Readers exhausting the entire budget must never prevent a writer from acquiring headroom to flush and free reader permits. (Tested in Task 4)
3. **Secret leakage via `Debug`, `Display`, or `serde_json`:** `SecretValue` must redact its contents everywhere, and `CheckpointRecord` must never contain raw URI strings. (Tested in Task 2 & Task 7)
4. **Composite watermark edge cases:** `lookback_seconds > 0` with a non-temporal leading column must fail pre-flight; nullable watermark columns must fail unless `allow_null_watermark: true`. (Tested in Task 6)
5. **`schema_hash` order sensitivity:** Reordering identical columns across runs must produce the same SHA-256 `schema_hash`, while changing type, nullability, or PK membership must change it. (Tested in Task 3)

---

### File Structure

```text
Cargo.toml                                  # Workspace root, pinned deps
crates/
├── dcs-core/
│   ├── Cargo.toml
│   └── src/
│       ├── lib.rs                          # Module re-exports
│       ├── error.rs                        # DcsError taxonomy + retryable() + exit_code()
│       ├── secret.rs                       # SecretValue + SecretProvider + EnvSecretProvider
│       ├── schema.rs                       # CanonicalSchema, CanonicalType, SchemaEvolutionPolicy, schema_hash()
│       ├── memory.rs                       # MemoryBudget (reader/writer pools) + MemoryReservationHandle
│       ├── traits.rs                       # Enums, ConnectorCapabilities, DialectQuoter, Connector, Source/SinkConnector
│       ├── watermark.rs                    # WatermarkColumn, WatermarkValue, lookback & null validation
│       └── checkpoint.rs                   # CheckpointStore trait, JobRecord, PartitionState, InMemory/SqliteCheckpointStore
└── dcs-cli/
    ├── Cargo.toml
    └── src/
        └── main.rs                         # clap CLI skeleton (transfer, inspect, status, cleanup)
```

---

### Task 1: Workspace Scaffold & `DcsError` Taxonomy

**Files:**
- Create: `Cargo.toml`
- Create: `crates/dcs-core/Cargo.toml`
- Create: `crates/dcs-core/src/lib.rs`
- Create: `crates/dcs-core/src/error.rs`

**Interfaces:**
- Produces:
  - `pub enum DcsError` with variants: `TransientNetwork(String)`, `Throttled(String)`, `SerializationConflict(String)`, `AuthFailed(String)`, `SchemaMismatch(String)`, `CapabilityUnsupported(String)`, `OversizedBatch { batch_bytes: usize, budget_bytes: usize }`, `CheckpointCorrupt(String)`, `SchemaChangedOnResume { expected: String, actual: String }`, `DataConstraintViolation(String)`, `EncodingViolation(String)`, `ConfigInvalid(String)`, `Io(String)`
  - `impl DcsError { pub fn is_retryable(&self) -> bool; pub fn exit_code(&self) -> u8; }`

- [ ] **Step 1: Write Cargo manifests (`Cargo.toml`, `crates/dcs-core/Cargo.toml`) and minimal `lib.rs`**
  - Define workspace members `["crates/dcs-core", "crates/dcs-cli"]` (add `dcs-connectors`/`dcs-python` in Milestones 2/4).
  - Pin `arrow-schema`, `arrow-array`, `tokio`, `async-trait`, `serde`, `serde_json`, `sha2`, `hex`, `rusqlite` (`features = ["bundled"]`), `thiserror`, `tokio-util`, `futures`, `clap`.
- [ ] **Step 2: Write failing unit tests in `crates/dcs-core/src/error.rs` (`#[cfg(test)] mod tests`)**
  - Verify `is_retryable()` is `true` only for `TransientNetwork`, `Throttled`, `SerializationConflict`.
  - Verify `exit_code()` returns `3` for `AuthFailed`, `2` for `ConfigInvalid` / `SchemaMismatch` / `CapabilityUnsupported`, `1` for runtime/other errors (matching Spec Section 11).
- [ ] **Step 3: Run `cargo test -p dcs-core error::tests` (verify FAIL)**
- [ ] **Step 4: Implement `DcsError`, `is_retryable()`, and `exit_code()`**
- [ ] **Step 5: Run `cargo test -p dcs-core error::tests` (verify PASS)**
- [ ] **Step 6: Commit** `feat: scaffold workspace and DcsError taxonomy`

---

### Task 2: `SecretValue` & `SecretProvider`

**Files:**
- Create: `crates/dcs-core/src/secret.rs`
- Modify: `crates/dcs-core/src/lib.rs`

**Interfaces:**
- Consumes: `DcsError`
- Produces:
  - `pub struct SecretValue(String)` with `expose_secret(&self) -> &str`, `Debug` printing `"[REDACTED]"`, `Display` printing `"[REDACTED]"` (no `Serialize` impl to prevent accidental checkpoint leakage).
  - `pub trait SecretProvider: Send + Sync { fn get_secret(&self, name: &str) -> Result<SecretValue, DcsError>; }`
  - `pub struct EnvSecretProvider;`

- [ ] **Step 1: Write failing tests**
  - `test_secret_value_redacts_debug_and_display`: assert `format!("{:?}", s)` and `format!("{}", s)` both equal `"[REDACTED]"` and do not contain the secret substring.
  - `test_env_secret_provider_reads_and_errors_on_missing`: set temp env var, verify `expose_secret()`, remove var, verify `Err(DcsError::AuthFailed(_))`.
- [ ] **Step 2: Run `cargo test -p dcs-core secret::tests` (verify FAIL)**
- [ ] **Step 3: Implement `SecretValue`, `SecretProvider`, `EnvSecretProvider`**
- [ ] **Step 4: Run `cargo test -p dcs-core secret::tests` (verify PASS)**
- [ ] **Step 5: Commit** `feat: add SecretValue redaction and EnvSecretProvider`

---

### Task 3: `CanonicalSchema`, Type Policies & `schema_hash`

**Files:**
- Create: `crates/dcs-core/src/schema.rs`
- Modify: `crates/dcs-core/src/lib.rs`

**Interfaces:**
- Consumes: `DcsError`
- Produces:
  - `pub enum CanonicalType` covering `Int8/16/32/64`, `UInt8/16/32/64`, `Decimal128(u8, i8)`, `Decimal256(u8, i8)`, `DecimalString`, `Float32`, `Float64`, `Utf8`, `LargeUtf8`, `Binary`, `LargeBinary`, `Uuid`, `Date32`, `TimestampMicrosUtc`, `TimestampNanosUtc`, `Time64Micros`, `Boolean`, `Json`.
  - `pub struct CanonicalColumn { pub name: String, pub data_type: CanonicalType, pub nullable: bool, pub is_primary_key: bool }`
  - `pub struct CanonicalSchema { pub columns: Vec<CanonicalColumn> }`
  - `pub enum SchemaEvolutionPolicy { Strict, IgnoreExtraSource }`
  - `pub enum UnboundedNumericMode { Fail, DecimalString }`
  - `pub enum NaiveTimestampMode { Reject, AssumeUtc }`
  - `pub enum DowncastPolicy { Fail, OptInTruncate }`
  - `impl CanonicalSchema { pub fn schema_hash(&self) -> String; pub fn primary_key_columns(&self) -> Vec<&CanonicalColumn>; }`
  - `pub fn job_contract_hash(schema: &CanonicalSchema, contract_params_json: &serde_json::Value) -> String`

- [ ] **Step 1: Write failing tests**
  - `test_schema_hash_is_order_independent`: build two `CanonicalSchema` instances with identical columns in reversed order; assert `a.schema_hash() == b.schema_hash()` and length is 64 hex chars.
  - `test_schema_hash_detects_type_nullability_and_pk_changes`: flip `nullable`, `is_primary_key`, and `Decimal128(18, 2)` → `Decimal256(38, 10)`; assert hash changes each time.
  - `test_primary_key_columns_returns_pk_subset`: verify exact column names returned.
- [ ] **Step 2: Run `cargo test -p dcs-core schema::tests` (verify FAIL)**
- [ ] **Step 3: Implement `CanonicalSchema` and `schema_hash()`** (sort clone of columns by `name`, serialize canonical JSON, hash with `sha2::Sha256`, encode lower hex via `hex::encode`).
- [ ] **Step 4: Run `cargo test -p dcs-core schema::tests` (verify PASS)**
- [ ] **Step 5: Commit** `feat: add CanonicalSchema IR and deterministic schema_hash`

---

### Task 4: `MemoryBudget` (Separate Reader/Writer Headroom & Backpressure)

**Files:**
- Create: `crates/dcs-core/src/memory.rs`
- Modify: `crates/dcs-core/src/lib.rs`

**Interfaces:**
- Consumes: `DcsError`
- Produces:
  - `pub struct MemoryBudget` (`Clone`, backed by `Arc` + `tokio::sync::Notify` + atomic/mutex accounting for `reader_used`, `writer_used`, `peak_used`, `reader_limit`, `writer_limit`, `total_limit`).
  - `pub struct MemoryReservationHandle` (releases bytes on `Drop`).
  - `impl MemoryBudget`:
    - `pub fn new(total_bytes: usize, writer_headroom_ratio: f64) -> Result<Self, DcsError>` (validates `total_bytes > 0` and `0.0 < writer_headroom_ratio < 1.0`)
    - `pub async fn acquire_reader(&self, bytes: usize) -> Result<MemoryReservationHandle, DcsError>`
    - `pub async fn acquire_writer(&self, bytes: usize) -> Result<MemoryReservationHandle, DcsError>`
    - `pub fn peak_used_bytes(&self) -> usize`

- [ ] **Step 1: Write failing tests**
  - `test_oversized_batch_fails_fast_instead_of_deadlocking`: budget 100 bytes (ratio 0.25 → reader limit 75); `acquire_reader(76)` returns `Err(DcsError::OversizedBatch { batch_bytes: 76, budget_bytes: 75 })` immediately.
  - `test_writer_can_acquire_headroom_when_reader_pool_full`: reader holds 100% of reader pool; writer immediately acquires bytes within writer headroom without blocking.
  - `test_reader_blocks_until_handle_dropped`: reader acquires full pool; second `acquire_reader` stays pending until first handle drops, then succeeds; `peak_used_bytes()` equals expected max.
- [ ] **Step 2: Run `cargo test -p dcs-core memory::tests` (verify FAIL)**
- [ ] **Step 3: Implement `MemoryBudget` and `MemoryReservationHandle`**
- [ ] **Step 4: Run `cargo test -p dcs-core memory::tests` (verify PASS)**
- [ ] **Step 5: Commit** `feat: add bounded MemoryBudget with reader/writer headroom`

---

### Task 5: Capability Structs, Enums & Core Connector Traits

**Files:**
- Create: `crates/dcs-core/src/traits.rs`
- Modify: `crates/dcs-core/src/lib.rs`

**Interfaces:**
- Consumes: `DcsError`, `CanonicalSchema`, `MemoryReservationHandle`, `WatermarkColumn`, `WatermarkValue` (define minimal stubs or order after Task 6)
- Produces: Exact enums, structs, and async traits from Spec Section 5: `WriteMode`, `TransactionLevel`, `DeliveryGuarantee`, `SnapshotConsistency`, `ConnectorCapabilities` (including `row_count_verification: bool`), `FilterOp`, `FilterPredicate`, `TableRef`, `SnapshotHandle`, `PartitionBounds`, `PartitionSpec`, `WriteStats`, `TransferReport`, `DialectQuoter`, `Connector`, `SourceConnector`, `SinkConnector`, `JobOutcome`.
  - Plus helper: `pub fn resolve_delivery_guarantee(mode: WriteMode, tx: TransactionLevel) -> DeliveryGuarantee` implementing the Spec Section 7 mapping table.

- [ ] **Step 1: Write failing test**
  - `test_delivery_guarantee_mapping_matches_spec`: verify every row of Spec Section 7 table (`StagingSwap + AtomicTableSwap -> AtomicReplace`, `TruncateLoad + MultiStatement -> AtomicReplace`, `TruncateLoad + PerChunk -> AtLeastOnce`, `Upsert/Merge + PerChunk -> IdempotentAtLeastOnce`, `Append + Any -> AtLeastOnce`).
- [ ] **Step 2: Run `cargo test -p dcs-core traits::tests` (verify FAIL)**
- [ ] **Step 3: Implement `crates/dcs-core/src/traits.rs`**
- [ ] **Step 4: Run `cargo test -p dcs-core traits::tests` (verify PASS)**
- [ ] **Step 5: Commit** `feat: add connector capability structs and core traits`

---

### Task 6: Watermark Types, Composite Comparison & Validation

**Files:**
- Create: `crates/dcs-core/src/watermark.rs`
- Modify: `crates/dcs-core/src/lib.rs`

**Interfaces:**
- Consumes: `DcsError`, `CanonicalSchema`, `CanonicalType`
- Produces:
  - `pub enum WatermarkScalar { Int(i64), UInt(u64), TimestampMicros(i64), TimestampNanos(i64), Text(String), Null }` (with lexicographical `Ord` where `Null` sorts last/handled explicitly)
  - `pub struct WatermarkColumn { pub name: String, pub is_temporal: bool }`
  - `pub struct WatermarkValue { pub values: Vec<WatermarkScalar> }` (JSON-serializable)
  - `pub fn validate_watermark_config(schema: &CanonicalSchema, columns: &[WatermarkColumn], lookback_seconds: u64, allow_null_watermark: bool) -> Result<(), DcsError>`

- [ ] **Step 1: Write failing tests**
  - `test_rejects_nullable_watermark_by_default`: nullable `updated_at` with `allow_null_watermark: false` returns `Err(DcsError::ConfigInvalid(_))`; `true` returns `Ok(())`.
  - `test_rejects_lookback_on_non_temporal_leading_column`: `(id, updated_at)` with `lookback_seconds: 60` returns `Err(DcsError::ConfigInvalid(_))`.
  - `test_composite_watermark_ordering_and_serde_roundtrip`: `(100, 2) > (100, 1)`, `(101, 0) > (100, 999)`, and `serde_json` round-trip preserves exact values.
- [ ] **Step 2: Run `cargo test -p dcs-core watermark::tests` (verify FAIL)**
- [ ] **Step 3: Implement `watermark.rs`**
- [ ] **Step 4: Run `cargo test -p dcs-core watermark::tests` (verify PASS)**
- [ ] **Step 5: Commit** `feat: add composite watermark validation and ordering`

---

### Task 7: `CheckpointStore` (`InMemoryCheckpointStore` & `SqliteCheckpointStore` WAL)

**Files:**
- Create: `crates/dcs-core/src/checkpoint.rs`
- Modify: `crates/dcs-core/src/lib.rs`

**Interfaces:**
- Consumes: `DcsError`, `WatermarkValue`
- Produces:
  - `pub enum JobStatus { Running, Finalizing, Committed, Failed }`
  - `pub enum PartitionState { Pending, InProgress, Succeeded, Failed }`
  - `pub struct JobRecord { pub checkpoint_schema_version: u32, pub job_id: String, pub pipeline_name: String, pub source_table: String, pub target_table: String, pub mode: String, pub status: JobStatus, pub job_contract_hash: String, pub resolved_mapping_json: Option<String>, pub committed_watermark: Option<WatermarkValue>, pub upper_watermark: Option<WatermarkValue>, pub snapshot_epoch: Option<String>, pub active_staging_table: Option<String>, pub heartbeat_at_epoch_ms: i64 }`
  - `pub trait CheckpointStore: Send + Sync` (`create_or_load_job`, `update_job_status`, `upsert_partition`, `list_partitions`, `commit_watermark`, `touch_heartbeat`, `find_stale_staging_tables`)
  - `pub struct InMemoryCheckpointStore`
  - `pub struct SqliteCheckpointStore` (opens with `PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 5000;`)

- [ ] **Step 1: Write failing tests**
  - `test_sqlite_wal_roundtrip_and_partition_resume`: create job + 3 partitions, mark 1 `Succeeded` and 1 `InProgress`, reopen DB file from disk, confirm exact state persisted and WAL mode active.
  - `test_commit_watermark_only_after_finalizing`: verify `committed_watermark` updates cleanly and `active_staging_table` clears on `Committed`.
  - `test_find_stale_staging_tables_skips_active_jobs`: insert 1 stale heartbeat job and 1 fresh heartbeat job; verify only stale job's `_dcs_stage_<job_id>` is returned.
  - `test_checkpoint_json_contains_no_secret_fields`: serialize `JobRecord` and confirm no `uri`, `password`, or `token` keys exist.
  - `test_rejects_unsupported_future_checkpoint_version`: store `checkpoint_schema_version = 999` in SQLite and verify load returns `Err(DcsError::CheckpointCorrupt(_))`.
- [ ] **Step 2: Run `cargo test -p dcs-core checkpoint::tests` (verify FAIL)**
- [ ] **Step 3: Implement `checkpoint.rs`** (note: use `tempfile` dev-dependency for cross-platform SQLite test paths).
- [ ] **Step 4: Run `cargo test -p dcs-core checkpoint::tests` (verify PASS)**
- [ ] **Step 5: Commit** `feat: add SqliteCheckpointStore (WAL) and InMemoryCheckpointStore`

---

### Task 8: `dcs-cli` Skeleton

**Files:**
- Create: `crates/dcs-cli/Cargo.toml`
- Create: `crates/dcs-cli/src/main.rs`

**Interfaces:**
- Consumes: `dcs-core::DcsError`
- Produces: Binary `dcs` supporting argument parsing for:
  - `dcs transfer --config <path> [--resume <job_id>] [--force-restart] [--job-id <job_id>] [--create-table] [--allow-partial-ddl] [--dry-run] [--limit <n>] [--auto-approve-mapping] [--max-arrow-memory-mb <mb>]`
  - `dcs inspect --source-env <env> --target-env <env> --table <table> [--auto-match <mode>]`
  - `dcs status --checkpoint <path> --job <job_id>`
  - `dcs cleanup --checkpoint <path>`

- [ ] **Step 1: Write `crates/dcs-cli/Cargo.toml` and `src/main.rs` with `clap` derive parser + unit test verifying CLI parsing**
  - Each subcommand returns a clear `"not yet implemented in Milestone 1"` error message with non-zero exit code via `DcsError::exit_code()`.
- [ ] **Step 2: Run `cargo test --workspace` and `cargo run -p dcs-cli -- --help`**
  - Expected: All workspace tests PASS and `--help` prints all 4 subcommands and flags matching Spec Section 11.
- [ ] **Step 3: Commit** `feat: add dcs-cli argument parsing skeleton`
