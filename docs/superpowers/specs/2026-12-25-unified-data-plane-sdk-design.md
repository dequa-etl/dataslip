# Unified Rust Data-Plane SDK — Design Document

**Date:** 2026-12-25  
**Status:** Revised after Goldfish Re-Review (all Blockers & Majors addressed; Phase 1 implemented locally; see PRODUCTION_CHECKLIST.md for remaining staging/ops gates)  
**Project:** `dataslip` (standalone Rust data movement & comparison SDK)  
**Reference Context:** Standalone, embeddable SDK with no dependency on any specific application. One planned downstream consumer is `Dequa-ETL-Tool` (an external ETL web application with a FastAPI backend that currently runs Python/SQLAlchemy/pandas row reconciliation in `hash_recon.py`).

---

## 1. Intent & Why

Data engineering pipelines commonly require two related operations across heterogeneous databases (PostgreSQL, SQLite, MSSQL, MySQL, Snowflake, Databricks, BigQuery, Oracle, Redshift, and Parquet/CSV/JSON files):

1. **Data Transfer (ETL/ELT):** Full loads and incremental syncs with Append, Upsert, Merge, Truncate-Load, and Staging-Swap write modes.
2. **Data Comparison (Reconciliation):** Verifying source-to-target equivalence while minimizing row transfer over the network.

Building these as separate tools duplicates shared infrastructure: connector auth, parallel partitioning, canonical type normalization, bounded-memory Apache Arrow streaming, retries, and observability.

**Key principle:** Build the Rust data movement engine first, exposing connector, partitioning, schema normalization, and Arrow streaming primitives that Phase 2 data comparison reuses directly.

### Goals
- Standalone, embeddable Rust core SDK, standalone CLI (`dcs`), and Python bindings (`PyO3` — Rust-to-Python extension framework). Future wrappers: Node (`napi-rs`) and gRPC (`tonic` + Arrow Flight).
- **Phase 1 (Milestones 1–4):** Full Load and Incremental Load (single and composite watermarks, durable checkpointing, retry/resume, explicit delivery guarantees).
- **Phase 2 (Separate follow-up spec):** Cross-DB pushdown checksum and streaming Arrow comparison reusing Phase 1 primitives.
- Memory-bounded Arrow data plane using bounded channels and explicit reader/writer budget tracking.
- Capability-driven connectors where **ADBC** (Arrow Database Connectivity — C/native driver interface for Arrow columnar transfer) is optional, never mandatory.
- Benchmark-verified throughput and memory usage (track wire-to-Arrow copy cost via connector capabilities rather than assuming zero-copy).

### Non-Goals (Phase 1)
- Web UI or dashboard (downstream consumers provide UI).
- Distributed multi-node scheduler (partitions are self-contained and checkpoint state is keyed by `(job_id, partition_id)` so distributed execution remains possible later).
- DAG/workflow scheduler (Airflow, Dagster, dbt invoke the CLI or SDK).
- Log-based **CDC** (Change Data Capture) ingestion.
- Mandatory SQL query engine (**DataFusion**) in the core transfer path.
- Row-level dead-lettering on bulk write paths (Phase 1 fails the offending chunk loudly with diagnostics).
- Automatic hard-delete detection in watermark-only incremental mode.
- Real-time streaming platforms (e.g., Kafka), bidirectional sync/conflict resolution, automatic DB replication/HA.
- GUI-based pipeline development, AI-powered transforms, ML-based auto-tuning.
- Built-in enterprise auth server, data catalog/lineage platform, complex multi-column transformation pipelines, cross-DB distributed transaction coordination.
- Runtime AI/LLM calls during transfers (optional out-of-band mapping suggestions are allowed strictly outside `dcs-core` during `dcs inspect --suggest-mapping`, schema-only by default).

### Anti-Goals
- Unbounded RAM growth from buffering full tables or partitions in memory.
- Silent data loss or silent truncation on type mismatches, downcasts, or retries.
- Requiring database extensions, UDFs, or write permissions on source databases.
- Coupling the SDK's data model, auth, or API to `Dequa-ETL-Tool` internals.
- Implementing Phase 2 comparison by transferring full tables when pushdown checksums can verify equality.

### Constraints
- Core language: **Rust** (stable toolchain, Tokio async runtime).
- Internal columnar format: **Apache Arrow `RecordBatch`** (single pinned workspace `arrow` major version).
- Target platforms: Linux, macOS, Windows.
- Secret hygiene: no plaintext credentials in checkpoints, logs, argv, or error strings.

### Key Ecosystem Terms
- **ADBC:** Arrow Database Connectivity; standardized driver API returning Arrow columnar batches.
- **Arrow PyCapsule:** Zero-copy C-level interchange protocol exposing Rust Arrow arrays to Python (Polars, DuckDB, PyArrow).
- **DataFusion:** Rust-based Apache Arrow SQL query engine (optional future transform plugin).
- **TDS:** Tabular Data Stream, Microsoft SQL Server's wire protocol (used by Rust crate `tiberius`).
- **object_store:** Rust crate providing a unified async interface for local disk, AWS S3, GCS, and Azure Blob.

---

## 2. Approaches Considered & Ecosystem Reuse

### Why Not Just Wrap Existing Tools?
- **`connectorx`:** Read-only extractor; lacks durable checkpointing, incremental watermarks, and sink write modes (`Upsert`/`Merge`/`StagingSwap`).
- **Embedded DuckDB:** Strong local SQL/file engine, but does not provide durable chunk-level checkpointing, cross-dialect OLTP snapshot coordination, or standalone native bulk-write pipelines (`COPY BINARY`, TDS bulk).
- **`dlt` (Python):** Python runtime overhead on high-volume row transforms and no native Rust/Arrow core for Phase 2 pushdown reconciliation.

### Architecture Approaches Evaluated

| Approach | Summary | Trade-offs | Decision |
|---|---|---|---|
| **1. Pure Native Rust Drivers** | Maintain native async Rust wire clients for every DB (Snowflake, Databricks, BigQuery, Oracle, Postgres, MSSQL, etc.). | Single static binary; high maintenance cost for auth and bulk protocols (SSO/OAuth, key-pair auth, Snowflake `PUT`/`COPY`, Databricks Unity Catalog, Oracle wire protocol). | Rejected |
| **2. Hybrid Arrow-First Core + Pluggable Adapters** | Standardize the data plane on Arrow `RecordBatch` streams and capability-driven Rust traits. Back each connector independently with a native Rust crate, vendor bulk/staging API, or optional ADBC driver. | Supports vendor-specific bulk protocols without re-implementing wire clients; decouples SDK reliability from any single driver ecosystem; shared by Phase 1 ETL and Phase 2 comparison. Optional C/Go ADBC drivers carry ABI and packaging trade-offs (see Section 13). | **Selected** |
| **3. DataFusion-Centered SQL Engine** | Wrap every DB as a DataFusion `TableProvider` and run transfers as SQL queries. | Built-in SQL transforms; larger binary and compile times; requires working around the SQL planner for DB-specific bulk loads (`COPY INTO`, `MERGE INTO`), incremental checkpoints, and cross-DB hash bisection. | Rejected |

**ADBC refinement:** ADBC is optional per connector. Every connector implements the Rust traits independently using the transport best suited to that database.

---

## 3. System Architecture

The SDK separates the **Control Plane** (planning, capabilities, schema checks, checkpoints, retries) from the **Data Plane** (bounded-memory Arrow `RecordBatch` streams).

```text
+-----------------------------------------------------------------------------+
|                        Public Interfaces (Consumers)                        |
|   Standalone CLI (dcs)  |  Rust SDK Crate  |  Python (PyO3)  |  Node/gRPC*  |
+-----------------------------------------------------------------------------+
                                       |
                                       v
+-----------------------------------------------------------------------------+
|                              Control Plane                                  |
|  JobSpec -> CapabilityChecker -> SchemaNormalizer -> ExecutionPlanner       |
|  RetryPolicy  |  CheckpointStore (pluggable)  |  Telemetry / TransferReport |
+-----------------------------------------------------------------------------+
                                       |
                   +-------------------+-------------------+
                   |                                       |
                   v                                       v
+----------------------------------+   +--------------------------------------+
|    Phase 1: Transfer Engine      |   |   Phase 2: Compare Engine (Planned)  |
|  - Full Load Executor            |   |  - Tier 1/2 Pushdown Hash Bisector   |
|  - Incremental Watermark Executor|   |  - Tier 3 Sorted Streaming Diff      |
|  - Optional DataFusion Transform*|   |  - Cell-Level Mismatch Reporter      |
+----------------------------------+   +--------------------------------------+
                   |                                       |
                   +-------------------+-------------------+
                                       |
                                       v
+-----------------------------------------------------------------------------+
|                   Data Plane (Memory-Bounded Arrow Core)                    |
|   Bounded mpsc Channels + Shared MemoryBudget (reader + writer headroom)    |
|   ChunkCoordinator (bounded parallelism, backpressure, cancellation)        |
+-----------------------------------------------------------------------------+
                                       |
                                       v
+-----------------------------------------------------------------------------+
|                 Connector Abstraction (Capability-Driven)                   |
|        Connector  |  SourceConnector  |  SinkConnector  |  DialectQuoter    |
+-----------------------------------------------------------------------------+
| Phase 1 Native (M2-M3) | Local Files (M2)     | M4 Enterprise / Optional    |
| - postgres             | - Parquet            | - mssql (tiberius TDS)      |
|   (COPY BINARY)        | - CSV                | - mysql (mysql_async)       |
| - sqlite (rusqlite)    | - JSON/NDJSON        | - adbc* (Snowflake,         |
|                        |                      |   Databricks, BigQuery)     |
|                        |                      | - object_store* (S3/GCS/AZ) |
+-----------------------------------------------------------------------------+
(* optional feature / future binding)
```

---

## 4. Rust Workspace & Crate Structure

Start minimal in Milestones 1–3 to avoid premature crate boundary churn, then add isolated driver micro-crates as optional TLS stacks or native ADBC libraries are introduced:

```text
dataslip/
├── Cargo.toml                     # Workspace root, pinned arrow/tokio/serde versions
├── crates/
│   ├── dcs-core/                  # Traits, capabilities, canonical schema, errors,
│   │                              # MemoryBudget, checkpoint, planner, transfer engine
│   ├── dcs-connectors/            # Built-in Phase 1 native (postgres, sqlite) & local files
│   ├── dcs-cli/                   # Standalone binary (`dcs`)
│   └── dcs-python/                # PyO3 + Arrow PyCapsule bindings (Milestone 4)
├── benches/                       # Throughput, RSS, CPU, and recovery harnesses
├── docs/superpowers/specs/        # Design documents
└── tests/integration/             # Dockerized Postgres/MSSQL/MySQL/SQLite suites
```

**Planned future crate splits (added only when implemented):**
- Isolated driver crates (`dcs-conn-mssql`, `dcs-conn-mysql`, `dcs-conn-adbc`, `dcs-conn-object-store`) to prevent Cargo feature unification and TLS-stack conflicts (`rustls` vs `native-tls`/OpenSSL).
- `dcs-transform-df` (optional DataFusion transform stage).
- `dcs-compare` (Phase 2 comparison engine).

**Dependency rule:** `dcs-core` never depends on database drivers, DataFusion, or Python runtimes.

---

## 5. Connector Interfaces & Capability Contracts

Every connector reports its supported capabilities at runtime. Unsupported modes fail fast at pre-flight with `CapabilityUnsupported`.

### Canonical Enums & Capability Struct

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WriteMode {
    Append,
    Upsert,
    Merge,
    TruncateLoad,
    StagingSwap,   // Load into staging table, then atomically swap with target
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TransactionLevel {
    None,
    PerChunk,
    MultiStatement,
    AtomicTableSwap,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DeliveryGuarantee {
    AtLeastOnce,
    IdempotentAtLeastOnce,  // Replay-safe via Upsert/Merge or deduplicated staging
    AtomicReplace,          // All-or-nothing staging table swap (full load)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SchemaEvolutionPolicy {
    Strict,                 // Default: fail on any schema mismatch
    IgnoreExtraSource,      // Drop unmapped source columns when explicitly opted in
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SnapshotConsistency {
    Required,               // Fail if source cannot guarantee consistent snapshot
    BestEffort,             // Default: use snapshot when supported, else warn & record
    None,                   // Partition-by-partition reads
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectorCapabilities {
    pub bulk_read: bool,
    pub bulk_write: bool,
    pub streaming_read: bool,
    pub arrow_native_wire: bool,          // True only if driver emits Arrow without row decode
    pub durable_time_travel: bool,        // True for Snowflake/Delta/Iceberg/BigQuery snapshots
    pub persistent_staging: bool,         // True if staging tables survive disconnect
    pub transactions: TransactionLevel,
    pub supported_write_modes: Vec<WriteMode>,
    pub supported_schema_policies: Vec<SchemaEvolutionPolicy>,
    pub range_partitioning: bool,         // Supports WHERE col >= ? AND col < ?
    pub row_count_verification: bool,     // Supports post-load committed row count check
    pub max_recommended_parallelism: u16,
}
```

**Reliability principle:** Never claim universal exactly-once execution. Delivery guarantees are reported per connector and `WriteMode` (`Append`: at-least-once; `Upsert`/`Merge`: idempotent only with deterministic keys; `StagingSwap`: atomic only when destination supports `AtomicTableSwap`).

### Key Supporting Types (Summary)
- `TableRef`: `{ catalog: Option<String>, schema: Option<String>, name: String }`.
- `SnapshotHandle`: Opaque token/epoch identifying a source snapshot (e.g., Postgres snapshot ID or warehouse time-travel timestamp).
- `PartitionSpec`: `{ id: String, bounds: PartitionBounds, estimated_rows: Option<u64> }` (self-contained unit of work).
- `WriteStats`: `{ rows_written: u64, bytes_written: u64, duration_ms: u64 }`.
- `TransferReport`: Final JSON/struct summary (`job_id`, `status`, `delivery_guarantee`, `snapshot_consistency_used`, `mixed_epoch_warning`, `rows_read`, `rows_written`, `bytes_transferred`, `peak_arrow_memory_bytes`, `duration_ms`, `partitions_succeeded`, `partitions_failed`, `committed_watermark`).

### Primary Traits (`dcs-core`)

```rust
pub trait DialectQuoter: Send + Sync {
    fn quote_ident(&self, ident: &str) -> String;
    fn placeholder(&self, index: usize) -> String;
}

#[async_trait]
pub trait Connector: Send + Sync {
    fn id(&self) -> &str;
    fn quoter(&self) -> &dyn DialectQuoter;
    fn capabilities(&self) -> &ConnectorCapabilities;
    async fn health_check(&self) -> Result<(), DcsError>;
    async fn describe_table(&self, table: &TableRef) -> Result<CanonicalSchema, DcsError>;
    async fn close(&self) -> Result<(), DcsError>;
}

#[async_trait]
pub trait SourceConnector: Connector {
    /// Enforce DB-level read-only session where supported; acquire optional snapshot.
    async fn begin_snapshot(&self, table: &TableRef) -> Result<Option<SnapshotHandle>, DcsError> {
        Ok(None)
    }

    async fn end_snapshot(&self, _snapshot: SnapshotHandle) -> Result<(), DcsError> {
        Ok(())
    }

    async fn plan_partitions(&self, req: &ReadPlanRequest) -> Result<Vec<PartitionSpec>, DcsError>;

    async fn read_partition(
        &self,
        req: &ReadPartitionRequest,
        snapshot: Option<&SnapshotHandle>,
        mem: MemoryReservationHandle,
        cancel: CancellationToken,
    ) -> Result<RecordBatchStream, DcsError>;

    async fn fetch_max_watermark(
        &self,
        table: &TableRef,
        columns: &[WatermarkColumn],
    ) -> Result<WatermarkValue, DcsError>;
}

#[async_trait]
pub trait SinkConnector: Connector {
    async fn prepare_target(&self, req: &PrepareTargetRequest) -> Result<TargetContext, DcsError>;

    async fn write_partition(
        &self,
        ctx: &TargetContext,
        partition: &PartitionSpec,
        stream: RecordBatchStream,
        mem: MemoryReservationHandle,
        cancel: CancellationToken,
    ) -> Result<WriteStats, DcsError>;

    async fn finalize_target(&self, ctx: &TargetContext, outcome: JobOutcome) -> Result<(), DcsError>;
}
```

**Connection lifecycle:** Each `Connector` owns its connection pool/factory and implements clean shutdown via `close()` (with best-effort cleanup on `Drop`).

---

## 6. Arrow Streaming & Memory-Bounded Execution

1. **Explicit wire-to-Arrow copy tracking:** `arrow_native_wire` in `ConnectorCapabilities` records whether a driver emits Arrow natively. For row-oriented drivers (e.g., TDS, row cursors), adapters encode directly into reusable Arrow builders, and benchmarks report decode/copy CPU cost.
2. **Primary bound — Bounded `mpsc` channels:** Reader-to-transform and transform-to-writer stages communicate over bounded `tokio::sync::mpsc::channel` (configurable; default `4` batches per worker). Backpressure stalls DB socket reads without dropping rows.
3. **Secondary bound — Shared `MemoryBudget` (readers + writers):**
   - Configured via `--max-arrow-memory-mb` (default `512` MiB). Tracks **in-flight Arrow `RecordBatch` bytes** separately from non-Arrow process RSS (driver buffers, socket buffers, Parquet compression buffers, optional ADBC C++/Go heap).
   - Separate headroom pools for readers and writers prevent readers from starving writers and deadlocking.
   - If a single batch/row exceeds the configured budget, the engine fails fast with `OversizedBatch` rather than blocking forever.
4. **Adaptive batch sizing:** Target batch size defaults to `16 MiB` uncompressed or `65_536` rows (whichever comes first). When wide rows exceed `batch_target_mb`, readers dynamically halve the next fetch row count to avoid spike allocations.
5. **Bounded parallelism:** `read_parallelism` and `write_parallelism` are capped at `min(user_setting, connector.max_recommended_parallelism)`.
6. **Optional DataFusion transform stage (`dcs-transform-df`, future):** Runs stateless projections/casts/filters on streaming batches. Stateful joins/aggregations require an explicit opt-in flag specifying temp spill directory, disk cap, and failure cleanup.

---

## 7. Full Load Execution (Phase 1)

### Pre-Execution Options (Applied Uniformly Across Planning & Verification)
- **Source projection, structured filter & throttling:** `include_columns` / `exclude_columns` drop unused or PII columns before network transfer. Source filters use a **structured bound-parameter predicate list** (`filters: [{ column, op, value }]` where `op` is `eq | ne | lt | lte | gt | gte | in | is_null | is_not_null`) rather than raw SQL strings, preventing SQL injection. The exact same filter applies to `plan_partitions`, `fetch_max_watermark`, `read_partition`, and post-load row-count verification. Optional global token-bucket throttling (`max_rows_per_second` / `max_bytes_per_second`) protects live OLTP primaries.
- **Dry-run & row limit:** `--dry-run` validates connectivity, capabilities, schema matching, partition plan, and generated SQL without writing bytes; `--limit N` supports safe smoke tests.
- **Parquet/CSV output options:** `file_output: { compression: zstd|snappy|none, row_group_rows, mode: overwrite|append, hive_partition_by }` (directory overwrite replaces target path only after all partitions succeed; `--resume` on file sinks skips completed partition files).

### Execution Pipeline
1. **Pre-flight:** Validate connectivity, enforce read-only source session where supported, check `ConnectorCapabilities`, resolve column matching/transforms, fetch schemas, apply `SchemaEvolutionPolicy`, and compute `DeliveryGuarantee` (table below).
2. **Snapshot acquisition:**
   - `SnapshotConsistency::Required`: calls `begin_snapshot`; fails fast if unsupported.
   - `SnapshotConsistency::BestEffort` (default): calls `begin_snapshot`; if unsupported, logs a warning and records `snapshot_consistency_used: None` in `TransferReport`.
   - `SnapshotConsistency::None`: skips snapshot acquisition.
   - On `--resume`: if the source has `durable_time_travel: false`, an ephemeral snapshot (e.g., `pg_export_snapshot`) cannot survive a crash. Under `Required`, `--resume` fails loudly; under `BestEffort`, it proceeds and sets `mixed_epoch_warning: true` in `TransferReport` (preserving the true `DeliveryGuarantee`).
3. **Partition planning (`PartitionPlanner`):**
   - With `range_partitioning` and a numeric/temporal monotonic split column: query `MIN`/`MAX` (or catalog stats when approximate stats exist and table is large) and build **deterministic, non-overlapping** ranges `[lo, hi)` whose union covers the entire snapshot (no gaps, no overlaps).
   - To mitigate skew on sparse IDs or hot timestamps, partitions exceeding the estimated row threshold are split once further using midpoint/sampling or fall back to a single stream when no good split key exists.
4. **Target preparation & `DeliveryGuarantee` mapping:**

| `WriteMode` | Required `TransactionLevel` | Resulting `DeliveryGuarantee` |
|---|---|---|
| `StagingSwap` | `AtomicTableSwap` | `AtomicReplace` |
| `TruncateLoad` | `MultiStatement` | `AtomicReplace` (within tx; `--resume` disallowed mid-run) |
| `TruncateLoad` | `None` / `PerChunk` | `AtLeastOnce` (`--resume` disallowed after truncate) |
| `Upsert` / `Merge` | `PerChunk` / `MultiStatement` | `IdempotentAtLeastOnce` |
| `Append` | Any | `AtLeastOnce` |

5. **Missing target tables & `StagingSwap` DDL scope:**
   - Missing target table: fail at pre-flight unless `--create-table` (or YAML `target.create_if_missing: true`) is explicitly set.
   - `StagingSwap`: clone **columns + primary key + explicit secondary indexes** before swapping. Foreign keys, triggers, defaults, and grants are out of scope for Phase 1; if the live target table has FKs or triggers, fail fast at pre-flight unless `--allow-partial-ddl` is opted in.
6. **Parallel execution, cancellation & graceful shutdown:** Workers pull `PartitionSpec` items, stream batches through `write_partition`, and record chunk state in `CheckpointStore`. A shared `CancellationToken` stops readers, drains or aborts in-flight writers, persists exact completed partition states without advancing `committed_watermark`, and releases open snapshots via `end_snapshot`.
7. **Finalize & write verification:** `finalize_target` performs the swap/commit and, when `row_count_verification: true`, confirms committed row counts match extracted counts rather than treating a bare API success response as proof of durability.

---

## 8. Incremental Load & Checkpoint Recovery (Phase 1)

### Incremental Strategies
1. **Single-column watermark:** `updated_at > :last_wm AND updated_at <= :upper_bound` (bounded upper watermark keeps retries repeatable).
2. **Composite watermark:** `(updated_at, id) > (:last_ts, :last_id)` lexicographical predicate so duplicate timestamps do not skip or double-count rows.
3. **Lookback window (`lookback_seconds`):** Requires the **leading** watermark column to be temporal (e.g., `(updated_at, id)`). Pre-flight rejects `lookback_seconds > 0` if the leading column is non-temporal. Subtracts `lookback_seconds` from the leading temporal column and resets secondary tie-breaker key(s) to minimum/unbounded to catch late-arriving transactions when paired with `Upsert` or `Merge`.
4. **Bounded backfill mode:** Optional `backfill: { start, end }` uses half-open bounds `[start, end)` inside an **isolated `job_id` checkpoint namespace** so it never touches the live incremental job's checkpoint or staging table and does not advance `committed_watermark`. Under `Upsert`/`Merge`, backfill defaults to conditional updates (`target.wm <= source.wm`) so historical rows cannot clobber newer committed rows unless `overwrite_newer: true` is set.
5. **Nullable watermark columns:** Rejected at pre-flight by default because SQL tuple predicates silently skip `NULL` rows. Opt-in `allow_null_watermark: true` adds `OR col IS NULL` guards (re-reads `NULL`-watermark rows on each run).

### Write Modes & In-Window Deduplication
- **`Append`:** Insert-only (`AtLeastOnce`).
- **`Upsert`:** Key-based insert-or-update using native syntax (`ON CONFLICT` on Postgres/SQLite, `ON DUPLICATE KEY UPDATE` on MySQL, `MERGE` on MSSQL/Snowflake/Databricks).
- **`Merge`:** Staging-table load followed by set-based `MERGE INTO`. Optional `delete_flag_column` + explicit `delete_mode: soft_delete_tombstone | hard_delete` (Boolean-only default; rejected at pre-flight on `Append`, `Upsert`, `TruncateLoad`, and `StagingSwap`).
- **In-window PK deduplication:** When `lookback_seconds` or chunk retries introduce duplicate PKs within a batch/staging table, deduplicate deterministically by highest watermark + explicit tie-breaker key (never non-deterministic "last row seen"); fail loudly on ambiguous ties with identical key and watermark.

### Durable Checkpointing & Split-Brain Mitigation
- **`CheckpointStore` trait:** Built-in `SqliteCheckpointStore` (default) and `InMemoryCheckpointStore` (tests). Additional backends (e.g., JSON/Postgres/S3) are deferred past Phase 1.
- **Persisted state (no secrets):** `checkpoint_schema_version` (`u32`; fail loudly with `CheckpointCorrupt` on unsupported future versions), `job_id`, `pipeline_name`, `table_pair`, `mode`, `job_status` (`Running | Finalizing | Committed | Failed`), `watermark_columns`, `committed_watermark`, `upper_watermark`, `snapshot_epoch`, `schema_hash`, `active_staging_table`, `heartbeat_at`, and per-partition state (`Pending | InProgress | Succeeded | Failed`).
- **7-point crash-injection test matrix (Milestone 3):** Verify restart safety with zero silently skipped records when crashing: (1) before reading a chunk, (2) during extraction, (3) during destination write, (4) after destination commit, (5) before checkpoint persistence, (6) during finalization, and (7) during cancellation.
- **Commit / split-brain protocol:**
  1. Mark job `Finalizing` before calling `finalize_target`.
  2. Call `finalize_target` (atomic swap / `MERGE`).
  3. On success, mark `Committed` and advance `committed_watermark`.
  4. On crash between steps 1 and 3, `--resume` inspects whether the `_dcs_stage_<job_id>` table still exists before replaying. (An optional target-side run-ledger table for stronger idempotency fencing is deferred past Phase 1.)
- **Job identity:** Each transfer run generates a unique `job_id` scoped under `pipeline_name` (from YAML `job:`). `--resume <job_id>` targets that exact run; `--force-restart` drops prior `_dcs_stage_<job_id>` tables associated with the latest unfinished run for `pipeline_name` (or explicit `--job-id`).
- **Persistent vs session staging:** Resuming individual failed partitions during `Merge` requires `persistent_staging: true`. On connectors with session-scoped `TEMP TABLE`s, disconnect drops staging and `--resume` restarts the sync window from scratch.
- **Orphaned staging cleanup (`dcs cleanup`):** Checks `heartbeat_at` staleness and an advisory lock file before marking a job orphaned. Verifies the strict `_dcs_stage_<job_id>` prefix and table metadata before issuing `DROP TABLE`. `--force-restart` drops prior staging tables owned by that `job_id`.

---

## 9. Schema Evolution & Type Normalization

Connectors map native DB types to/from a **Canonical Arrow Schema IR** (`dcs-core::schema`):
- **Exact numeric:** `Int8/16/32/64`, `UInt8/16/32/64`, `Decimal128(p, s)`, `Decimal256(p, s)`. Unbounded Postgres `NUMERIC` uses configurable `unbounded_numeric_mode: decimal_string | fail` (default `fail` under `Strict`).
- **Approximate numeric:** `Float32`, `Float64`.
- **Text & binary:** `Utf8`, `LargeUtf8`, `Binary`, `LargeBinary`, `FixedSizeBinary(16)` (UUID).
- **Temporal:** `Date32`, `Timestamp(Microsecond, Some("UTC"))`, `Timestamp(Nanosecond, Some("UTC"))`, `Time64(Microsecond)`. Timezone-aware timestamps convert to UTC; naive timestamps follow `naive_timestamp_mode: reject | assume_utc` (default `reject`).
- **Boolean & semi-structured:** `Boolean`; JSON/Variant/Struct/List preserved as Arrow nested types or canonical JSON `Utf8`.
- **Downcast policy:** When a target cannot represent source precision (e.g., `Timestamp(Nanosecond)` → Postgres `microsecond`, or `Decimal256` → `Decimal128`), fail at pre-flight by default (`downcast_policy: fail | opt_in_truncate`).
- **Identifier case rules:** Normalize/match according to dialect case-sensitivity rules (quoted identifiers preserve exact case; unquoted match case-insensitively).
- **`job_contract_hash` (formerly `schema_hash`) definition:** SHA-256 over the sorted resolved column mapping (`source_name`, `target_name`, canonical Arrow type, canonical transform spec, `nullable`, `is_primary_key`) **plus** run-affecting parameters (`filters`, `backfill`, `watermark_columns`, `lookback_seconds`, `allow_null_watermark`, `delete_flag_column`, `delete_mode`, `write.mode`, `unbounded_numeric_mode`, `naive_timestamp_mode`, `downcast_policy`). Auto-DDL schema evolution (`AddNullableColumns`, `WidenTypes`) is deferred past Phase 1; `--resume` fails with `SchemaChangedOnResume` if `job_contract_hash` changed mid-job.

### Column Auto-Matching, Manual Overrides & Confirmation
- **Evaluation order (single rule):** `include_columns`/`exclude_columns` → `overrides` → `auto_match` → `transforms`. Excluding a `primary_key`, `watermark_columns`, or `delete_flag_column` fails at pre-flight.
- **Zero-copy rename:** Arrow `RecordBatch` renaming updates schema field metadata only (no array buffer copy).
- **Precedence:** `overrides` → `exact` (case-insensitive) → `normalized` (strip `_`/`-`/space, split `camelCase`/`snake_case`) → type-gated `synonyms` (versioned deterministic map: `ord`↔`order`, `cust`↔`customer`, `amt`↔`amount`, `qty`↔`quantity`, `ts`↔`timestamp`, `dt`↔`date`) → `fuzzy` (Jaro-Winkler + token overlap, gated by Arrow type compatibility and strict 1-to-1 matching above `min_match_confidence`, default `0.90`; ties fail loudly).
- **Freeze on start:** The resolved column mapping is persisted inside `CheckpointStore` when a job starts and is **never** re-computed on `--resume`.
- **Positional mode (`positional`):** Opt-in ordinal index mapping (`0→0, 1→1, ...`) over the explicit post-filter projected column list (never `SELECT *`).
- **Manual overrides always win:** `schema.overrides` handles only the exceptions (`src_col: tgt_col`, or `src_col: null` to exclude).
- **Confirmation behavior:**
  - Interactive TTY: clean `exact`/`normalized` matches proceed automatically; any `fuzzy`/synonym/ambiguous/unmapped column prints the proposed table (with confidence) and prompts `[y/N]`.
  - Non-interactive (CI, Airflow, cron, SDK): never blocks on stdin; clean `exact`/`normalized` proceed, while `fuzzy`/ambiguous/unmapped fail fast with exit code `2` unless `--auto-approve-mapping` is set. `--auto-approve-mapping` **never** auto-approves `fuzzy` matches on PK, watermark, or delete-flag columns.
- **Optional AI suggestion (out-of-band, deferred past Phase 1 core):** `dcs-core` contains no LLM dependencies. An optional external suggester plugin during `dcs inspect --suggest-mapping` sends **schema metadata only** (no row samples by default) for leftover unmatched/ambiguous columns; approved results are saved into `schema.overrides` so runtime transfers remain deterministic.

### Built-In Lightweight Arrow Transforms (`schema.transforms`)
Vectorized single-column transforms run per `RecordBatch` inside `dcs-core` (no DataFusion dependency):
- **Pushdown restriction:** Phase 1 forbids transforms on `primary_key`, `watermark_columns`, `delete_flag_column`, or range-partition split columns so SQL pushdown predicates stay exact.
- **Epoch conversions:** `epoch_seconds | epoch_millis | epoch_micros | epoch_nanos` → `timestamp_utc` (`Microsecond` default; `Nanosecond` opt-in with checked range `1677–2262`) or formatted `iso8601_string` (UTC `Z`). Units are explicit (never guessed silently).
- **Other casts/formatters:** Date/time format parsing (respecting `naive_timestamp_mode`), numeric/boolean casts (`1/0` ↔ `true/false`), string `trim`/case, and typed `coalesce` null defaults.
- **Error behavior:** Overflow, out-of-range epoch, or invalid parse fails the chunk with `DataConstraintViolation` rather than writing silent `NULL` or `1970-01-01`.
- **Boundary:** Multi-column SQL expressions, joins, and aggregations remain in the optional future `dcs-transform-df` (DataFusion) crate.

### Data-Encoding & Special-Value Rules
- **Invalid UTF-8 bytes:** Must be validated and rejected with `EncodingViolation` **inside connector wire decoders before Arrow `Utf8` construction** (Arrow `Utf8` requires valid UTF-8).
- **Embedded `\0` null bytes:** Postgres `TEXT`/`VARCHAR` rejects `\0`; fail chunk loudly with `EncodingViolation`.
- **Empty string `''` vs `NULL`:** Preserve distinction across Postgres/Snowflake/MSSQL; document Oracle `'' == NULL` behavior during normalization.
- **`CHAR` padding & numeric special values:** Document fixed-width `CHAR` trailing-space behavior per dialect; fail with `EncodingViolation` on `NaN`, `+Inf`, `-Inf`, or `-0.0` when targeting dialects that reject them (e.g., MSSQL/MySQL).
- **`IDENTITY` / `SERIAL` / `AUTO_INCREMENT`:** Document explicit ID-insert handling (e.g., MSSQL `IDENTITY_INSERT ON`, Postgres sequence resync check after explicit PK bulk loads).

---

## 10. Error Handling & Transaction Guarantees

| Error Category | Examples | Retryable? | Action |
|---|---|---|---|
| `TransientNetwork` / `Throttled` | Reset, HTTP 429/503, timeout | Yes | Exponential backoff + jitter, retry partition |
| `SerializationConflict` | Deadlock, write conflict | Yes | Retry chunk transaction |
| `AuthFailed` | Bad token, expired SSO | No | Fail fast; actionable stage error without secrets |
| `SchemaMismatch` | Incompatible type, missing PK, downcast disallowed | No | Fail at pre-flight |
| `CapabilityUnsupported` | `Merge` on append-only sink | No | Fail at pre-flight |
| `OversizedBatch` | Single row/batch > `MemoryBudget` | No | Fail fast with row/byte diagnostic |
| `CheckpointCorrupt` / `SchemaChangedOnResume` | Mismatched resume state | No | Fail safely; require `--force-restart` |
| `DataConstraintViolation` | NOT NULL / PK / transform overflow / invalid date | No (Phase 1) | Fail chunk with diagnostics |
| `EncodingViolation` | Invalid UTF-8 wire bytes, `\0` in Postgres `TEXT`, unsupported `NaN`/`±Inf` | No | Fail chunk with column/row diagnostic |

---

## 11. CLI & SDK Interfaces

### Standalone CLI (`dcs`)
```bash
# Execute a transfer from YAML/TOML config
# Optional flags: --create-table, --allow-partial-ddl, --dry-run, --limit <N>, --auto-approve-mapping
dcs transfer --config job.yaml

# Resume an interrupted job from checkpoint
dcs transfer --config job.yaml --resume <job_id>

# Force clean restart (drops prior staging tables for latest unfinished run of job, or --job-id)
dcs transfer --config job.yaml --force-restart

# Inspect capabilities, schema auto-match, and optional suggested mappings (no raw URIs on argv)
dcs inspect --source-env SRC_PG_URI --target-env TGT_PG_URI --table public.orders --auto-match normalized

# Check job status
dcs status --checkpoint ./dcs_state.db --job <job_id>

# Remove orphaned staging tables from stale jobs
dcs cleanup --checkpoint ./dcs_state.db
```

**Exit codes:** `0` success, `1` runtime/transfer failure, `2` config/capability/schema pre-flight error, `3` auth error.

### Declarative Job Spec (YAML — Milestone 2–3 Example)
```yaml
job: orders_sync
mode: incremental               # full | incremental
source:
  connector: postgres
  uri_env: SRC_PG_URI           # env/file secret reference, never plaintext
  table: public.orders
  include_columns: [ord_id, cust_name, amt, created_ts, updated_at]  # optional
  exclude_columns: []                                                 # optional
  filters:                                                            # optional bound-parameter predicates (no raw SQL)
    - { column: is_active, op: eq, value: true }
target:
  connector: postgres
  uri_env: TGT_PG_URI
  table: analytics.orders
  create_if_missing: false      # fail unless true or --create-table is passed
incremental:
  watermark_columns: [updated_at, order_id]
  lookback_seconds: 300
  allow_null_watermark: false
  backfill: null                # optional: { start: "...", end: "...", overwrite_newer: false } (uses isolated job_id)
write:
  mode: upsert                  # append | upsert | merge | truncate_load | staging_swap
  primary_key: [order_id]
  delete_flag_column: null      # optional (Merge only)
  delete_mode: soft_delete_tombstone  # soft_delete_tombstone | hard_delete
schema:
  evolution: strict             # strict | ignore_extra_source
  auto_match: normalized        # exact | normalized | synonyms | fuzzy | positional
  min_match_confidence: 0.90
  overrides:                    # optional; always wins over auto_match
    ord_id: order_id
  transforms:                   # optional vectorized single-column Arrow transforms
    created_ts:
      target: created_at
      from: epoch_seconds       # epoch_seconds | epoch_millis | epoch_micros | epoch_nanos
      to: timestamp_utc         # or iso8601_string
  unbounded_numeric_mode: fail  # fail | decimal_string
  naive_timestamp_mode: reject  # reject | assume_utc
  downcast_policy: fail         # fail | opt_in_truncate
runtime:
  max_arrow_memory_mb: 512
  read_parallelism: 4
  write_parallelism: 4
  max_rows_per_second: null     # optional global OLTP throttle
  max_bytes_per_second: null    # optional global OLTP throttle
  batch_target_mb: 16
  snapshot_consistency: best_effort  # required | best_effort | none
checkpoint:
  store: sqlite
  path: ./dcs_state.db
```

### Rust SDK & Python SDK (`dcs-python` via PyO3)
- Rust: `TransferEngine::execute(&job_spec)`, `TransferEngine::resume(&job_spec, &job_id)` returning `Result<TransferReport, DcsError>`.
- Python: `dcs.transfer(config, resume_job_id=None) -> TransferReport`, `dcs.inspect(source_env, target_env, table) -> InspectReport`, and `dcs.read_stream(config) -> ArrowStream` (exports Rust Arrow `RecordBatch` buffers to Python without copying array memory via the Arrow PyCapsule interface for Polars, DuckDB, and PyArrow). **Cancellation contract:** closing or dropping the Python `ArrowStream` iterator triggers the underlying `CancellationToken`, stopping the Tokio reader task and releasing the database connection and any open snapshot.

---

## 12. Security & Credential Handling

- **No plaintext secrets in state or logs:** `SecretValue` redacts `Debug`/`Display`; checkpoints persist only `uri_env` / secret references.
- **Secret providers (Phase 1):** `EnvSecretProvider` and file-secret provider (extensible trait for external vaults later).
- **Driver URI safety:** Validate URIs against a per-connector deny-list for unsafe flags (e.g., MySQL `LOCAL INFILE`, unverified TLS `sslmode=disable` unless explicitly opted in for local dev, SQLite extension loading).
- **Read-only source enforcement:** Execute `SET TRANSACTION READ ONLY` (or driver read-only mode) on source connections where supported.
- **Identifier quoting & bound parameters:** All identifiers go through `DialectQuoter`; all filter/watermark values use bound parameters.

---

## 13. Risks, Limits & Mitigations

| Risk / Limit | Impact | Mitigation |
|---|---|---|
| **Single-node ceiling (Phase 1)** | Very large multi-TB transfers bounded by single host network/CPU. | Partitions and `(job_id, partition_id)` checkpoints stay self-contained for future distributed workers. |
| **SQLite checkpoint write contention** | High `read_parallelism` can cause `SQLITE_BUSY` on frequent chunk updates. | Use WAL mode, short batched updates from the coordinator task (not directly from worker tasks), and busy timeout. |
| **OLTP snapshot bloat** | Holding `pg_export_snapshot` across 50M+ row reads risks MVCC bloat, autovacuum lag, or replica recovery conflicts. | Default `snapshot_consistency: best_effort`, configurable query/snapshot timeout, clear operational warning in docs. |
| **Non-Arrow heap memory** | Driver/socket/Parquet/ADBC C++ heap sits outside `MemoryBudget`. | Label cap explicitly as `--max-arrow-memory-mb`; benchmark total process RSS alongside Arrow high-water mark. |
| **ADBC native-library ABI / crash risk** | Optional C/C++/Go shared libraries can conflict on signals/allocators or segfault the host process. | Keep ADBC strictly optional behind Cargo feature flags; pin driver versions; evaluate out-of-process worker isolation before shipping enterprise ADBC builds. |
| **Warehouse bulk speed vs Arrow pipe** | Routing Snowflake/Databricks/BigQuery rows through single-node Arrow can lag native `PUT`/`COPY INTO`. | Milestone 4 evaluates an optional `StagedBulkSink` fast path (flush Parquet → server-side `COPY INTO`/`MERGE`). |
| **Range partition skew** | Sparse IDs or hot timestamps create unbalanced chunks. | One-level midpoint/sample split for oversized ranges; fall back to single stream if split key is poor. |
| **Hard deletes & `READ COMMITTED` gaps** | Watermark-only incremental loads miss hard deletes and can miss late commits beyond `lookback_seconds`. | Document explicitly in v1 limits; advise `StagingSwap` or future CDC for delete-heavy sources. |
| **Filter / `auto_match` / `backfill` hazards** | Raw SQL filters risk injection; fuzzy auto-matching can mis-map similar same-type columns (`gross_amt` vs `net_amt`); backfills can clobber newer rows; throttling lengthens OLTP snapshot lifetime. | Use structured bound predicates (no raw SQL); freeze resolved mapping in checkpoint & forbid fuzzy auto-approve on key/watermark/delete columns; isolate backfill `job_id` + conditional `target.wm <= source.wm`; document throttle × snapshot MVCC trade-off. |

---

## 14. Performance Benchmarking Plan

Performance claims require reproducible runs from the `benches/` harness capturing:
- **Rows / second** (committed rows ÷ wall-clock duration)
- **MB / second** (uncompressed Arrow payload bytes ÷ wall-clock duration)
- **Peak memory (RSS)** and internal `MemoryBudget` high-water mark
- **CPU utilization** (user/sys CPU time vs wall time)
- **Network transfer** (TCP/TLS bytes read/written per connection where exposed by driver or OS)
- **Recovery overhead** (time delta killing at 50% and resuming via checkpoint)

**Initial matrix (Phase 1):**
- Local Postgres → Postgres (1M, 10M, 50M rows; narrow: 10 cols, wide: 100 cols)
- Local Postgres → Parquet; Local Parquet → Postgres (`COPY BINARY` vs batched `INSERT`)
- Memory-cap test: 50M rows with `--max-arrow-memory-mb 128` (override of `512` MiB default)
- Baseline comparison: SQLAlchemy/pandas chunked copy and `psycopg` copy.

---

## 15. Phase 2: Data Comparison Architecture (Reuse Outline)

Phase 2 will have its own detailed design document (`dcs-compare`). It reuses Phase 1 `SourceConnector`, `CanonicalSchema`, `PartitionPlanner`, and bounded Arrow streaming without modifying `SourceConnector` or `SinkConnector`. It adds an optional `PushdownDialect` trait covering:
1. **Tier 1 (Fingerprint):** Cross-DB checksum pushdown gated by per-column-class `hash_parity` (`Exact | Partial | Unsupported`). Uses 64-bit modular sums `(COUNT(*), SUM(hi64) mod 2^64, SUM(lo64) mod 2^64)` so arithmetic fits standard SQL engines including SQLite/MSSQL.
2. **Tier 2 (Recursive Bisection):** Split only mismatched ranges/buckets (supports composite keys).
3. **Tier 3 (Sorted Streaming Diff):** Server-side `(key, hash)` projection (or streaming Rust hash) emitted sorted by PK for an $O(1)$-memory two-cursor merge-join diff; chunked key lookups respecting per-dialect bind-parameter limits (to be declared on `PushdownDialect::max_bind_params` in Phase 2).
4. **`Dequa-ETL-Tool` Integration:** Calls `dcs-python` (`dcs.compare(...)`) to replace `hash_recon.py` while keeping its FastAPI backend and UI unchanged.

---

## 16. Implementation Roadmap & Acceptance Criteria (Phase 1 = M1–M4)

### Milestone 1 — Core Foundation (`dcs-core`, `dcs-cli` skeleton)
- Traits, capability struct, `CanonicalSchema`, `MemoryBudget`, `DcsError`, `EnvSecretProvider`, `SqliteCheckpointStore` (WAL) + `InMemoryCheckpointStore`.
- **Acceptance criteria:** Unit tests verify reader/writer backpressure and `OversizedBatch` fail-fast, secrets never appear in `Debug`/checkpoint JSON, composite watermark comparisons match edge cases (duplicates, opt-in `allow_null_watermark`), and `schema_hash` detects type/PK changes.

### Milestone 2 — Postgres, SQLite, Local Files & Full Load (`dcs-connectors`, `dcs-cli`)
- Native PostgreSQL (`tokio-postgres` + `COPY BINARY`), SQLite (`rusqlite`), local Parquet/CSV/JSON.
- Parallel `Full Load` (`Append`, `TruncateLoad`, `StagingSwap`).
- **Acceptance criteria:** 10M-row Postgres → Postgres and Postgres → Parquet transfers keep `MemoryBudget` high-water mark ≤ `256` MiB (explicit override of `512` MiB default) and record peak process RSS; Docker integration tests verify exact row counts and canonical type fidelity.

### Milestone 3 — Incremental Load, Upsert/Merge & Recovery
- Single & composite watermarks, `lookback_seconds`, isolated `backfill`, `Upsert`, `Merge` (with `delete_flag_column` modes), deterministic PK dedup, checkpoint resume, split-brain `Finalizing` state, `dcs cleanup`, and `auto_match` + `overrides` + built-in vectorized Arrow `schema.transforms`.
- **Acceptance criteria:** All 7 crash-injection points pass for every supported `(WriteMode, TransactionLevel, persistent_staging)` tuple (for `TruncateLoad`: clean rollback or restart-required failure; for `Append`: `AtLeastOnce` flagged); schema/filter/config drift fails at pre-flight under `Strict` (`job_contract_hash`); `dcs cleanup` drops stale `_dcs_stage_<job_id>` tables only.

### Milestone 4 — Enterprise Connectors & Python SDK
- Isolated driver crates for MSSQL (`tiberius`), MySQL (`mysql_async`), optional `object_store` (S3/GCS/Azure), and feature-gated ADBC adapters (Snowflake, Databricks, BigQuery; test matrix uses recorded/emulator fixtures plus opt-in live warehouse CI).
- `dcs-python` PyO3 wheel (`transfer`, `inspect`, `read_stream` via Arrow PyCapsule) and published benchmark report.
- **Acceptance criteria:** Wheel installs via `pip` and passes Full + Incremental integration tests against Postgres and SQLite; benchmark report records rows/s, MB/s, peak RSS, CPU utilization, and resume recovery overhead.

### Connector Support Tiers (Release Strategy)
- **Production-supported tier:** `PostgreSQL`, `SQLite`, `Local Parquet` (note: file sinks follow file-overwrite/append recovery checklist rather than DB transaction modes).
- **Experimental tier:** `MySQL`, `MSSQL`, `Snowflake`, `Databricks`, `BigQuery` (promoted to production-supported only after passing the shared correctness, recovery, type-fidelity, and benchmark suite).

### Phase 1 Release Gates
1. **Correctness:** No unexplained missing, duplicated, or corrupted records in controlled test suites (including encoding/UTF-8/`\0` wire validation and `schema.transforms` overflow checks).
2. **Recovery:** All 7 crash-injection points pass per `(WriteMode, TransactionLevel, persistent_staging)` guarantee (atomic rollback/restart-required for `TruncateLoad`; idempotent replay for `Upsert`/`Merge` with persistent staging; full-window restart for session staging).
3. **Memory & Resources:** Execution stays within configured memory, concurrency, connection-pool, and temp-disk limits, or fails explicitly (`OversizedBatch`).
4. **Security:** Secrets are redacted, driver URI deny-list enforced, structured bound filters used (no raw SQL), and unsafe SQL identifiers rejected.
5. **Performance:** Published benchmarks are reproducible and record hardware, dataset shape, and connector details.
6. **Integration:** CLI, Rust crate, and Python bindings pass independent integration tests.

---

## 17. Settled Design Calls & Items Left to the Builder

| Item | Status |
|---|---|
| `snapshot_consistency` default | Settled: `BestEffort` (fails loudly on `--resume` if `Required` without `durable_time_travel`). |
| Nullable watermark columns | Settled: Rejected by default; opt-in `allow_null_watermark: true`. |
| Wide decimals / ns timestamps | Settled: `Decimal256` + `Timestamp(Nanosecond, Some("UTC"))`; explicit `downcast_policy: fail` default. |
| Orphaned staging cleanup | Settled: Tracked in `CheckpointStore`, guarded by heartbeat/lock/prefix check in `dcs cleanup`. |
| Phase 1 bulk dead-letter | Settled: Deferred; fail chunk loudly in Phase 1. |
| Column matching & overrides | Settled: `overrides` → `exact` → `normalized` → `synonyms` → `fuzzy` (type-gated, 1-to-1); interactive confirmation on non-exact matches, fail fast in CI unless `--auto-approve-mapping`; AI strictly offline suggest-only. |
| Simple column transforms | Settled: built-in vectorized Arrow transforms (`epoch_*`, date format, casts, trim, coalesce) in `dcs-core`; explicit units; complex SQL stays in optional `dcs-transform-df`. |
| Missing target & `StagingSwap` DDL | Settled: fail unless `--create-table` / `create_if_missing: true`; clone columns + PK + explicit secondary indexes; fail on FKs/triggers unless `--allow-partial-ddl`. |
| Connector release tiers | Settled: `PostgreSQL`, `SQLite`, `Local Parquet` production-supported; `MySQL`, `MSSQL`, `Snowflake`, `Databricks`, `BigQuery` experimental until passing full release gates. |
| Warehouse `StagedBulkSink` fast path | Deferred to Milestone 4 (evaluate Parquet → `COPY INTO`/`MERGE` for Snowflake/Databricks/BigQuery). |
| CLI parser / logging / SQLite crate for `dcs-core` checkpoint module | Left to builder (`clap`, `tracing`, `rusqlite` vs `sqlx` for checkpoint store). |
| Default batch/channel tuning constants | Left to builder (validate with Milestone 2 benchmarks). |
| ADBC dynamic library packaging | Left to builder (bundled wheels vs lazy downloader vs out-of-process worker). |
