# Milestone 2 — First Connectors, Batch-by-Batch Full Load & Benchmarks

> **For agentic workers:** Implementing natively in this session.

**Goal:** Deliver the first working end-to-end batch-by-batch Full Load engine (`TransferEngine`) with production-supported `SQLite`, `Local Parquet`, and `PostgreSQL` connectors, wired into `dcs-cli` and verified by automated integration tests and a real throughput benchmark.

**Spec:** `docs/superpowers/specs/2026-12-25-unified-data-plane-sdk-design.md`

## Tasks
1. **Task 1 (`dcs-core::transfer`):** `TransferEngine` executing pre-flight capability checks, `SnapshotConsistency`, `plan_partitions`, bounded-channel streaming with `MemoryBudget` reader/writer permits, `CheckpointStore` transitions (`Running` → `Finalizing` → `Committed`/`Failed`), cancellation, and `TransferReport`.
2. **Task 2 (`dcs-connectors::sqlite`):** Real `SourceConnector` + `SinkConnector` over `rusqlite` with `DialectQuoter`, canonical type mapping, batch-by-batch Arrow `RecordBatch` reads/writes, `Append`/`TruncateLoad`/`StagingSwap`, range partitioning, `create_if_missing`, and row-count verification.
3. **Task 3 (`dcs-connectors::parquet`):** Real `SourceConnector` + `SinkConnector` over Apache Parquet (`zstd`/`snappy`/`none` compression) streaming `RecordBatch`es with overwrite semantics.
4. **Task 4 (`dcs-connectors::postgres`):** Native `tokio-postgres` connector (`DialectQuoter`, `SET TRANSACTION READ ONLY`, `pg_export_snapshot` support hook, `COPY` / binary-friendly streaming, `StagingSwap`/`TruncateLoad`/`Append`).
5. **Task 5 (`dcs-cli` + End-to-End Tests + Benchmark):** YAML config loader (`transfer` & `inspect` for SQLite/Parquet/Postgres), `status` & `cleanup` wired to `SqliteCheckpointStore`, cross-connector round-trip tests (SQLite ↔ Parquet, SQLite → SQLite `StagingSwap`), and a 100K-row batch-by-batch throughput + memory benchmark.
