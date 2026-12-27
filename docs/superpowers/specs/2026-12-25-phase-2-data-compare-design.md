# Phase 2: Cross-Database Data Comparison Engine (`dcs-compare`) — Design Document

**Date:** 2026-12-25  
**Status:** Implemented (renamed from `dcs-compare` to `dataslip-compare`)  
**Depends on:** Phase 1 (`dcs-core`, `dcs-connectors`, `dcs-cli`)  
**Primary Consumer Example:** Drop-in replacement for `Dequa-ETL-Tool/backend/app/services/hash_recon.py`

---

## 1. Goal & Why

Phase 1 built the reusable data movement core (`SourceConnector`, `CanonicalSchema`, `MemoryBudget`, `auto_match`, bounded `mpsc` streaming, `SqliteCheckpointStore`). Phase 2 adds **`dcs-compare`** as a new crate reusing those primitives **without modifying `SourceConnector` or `SinkConnector`**.

**Why existing cross-DB comparison in `Dequa-ETL-Tool` is slow:**
- Same-DB comparisons use 3-tier pushdown (`SUM(hash)` → 100 flat buckets → DuckDB).
- Cross-DB comparisons (Snowflake ↔ Postgres, Databricks ↔ MSSQL) **skip Tiers 1 & 2 completely**, streaming 100% of `(key, md5)` rows into Python lists → pandas → DuckDB in RAM.
- Tier 2 uses fixed 100 buckets and only `key_cols[0]` (breaks on composite keys).
- Dialect-dependent `CAST(col AS TEXT)` causes false-positive mismatches on floats, decimals, booleans, and timestamps.

---

## 2. Three-Tier Cross-DB Comparison Algorithm

### Tier 1 — Aggregate Pushdown Fingerprint (0 Rows Transferred)
- Gated per column by `HashParity`: `Exact | Partial | Unsupported` (declared by each `PushdownDialect`).
- If `hash_parity == Exact` for the compared columns on both engines, run a **single parallel aggregate query on source and target**:
  - `COUNT(*)`
  - `SUM(hi64) mod 2^64` and `SUM(lo64) mod 2^64` (two 64-bit halves of the canonicalized row hash — works cleanly in Postgres, Snowflake, Databricks, MSSQL, MySQL, BigQuery, Oracle, **and** SQLite without needing 128-bit SQL arithmetic).
- **Short-circuit:** If `(count, hi64_sum, lo64_sum)` match → **tables are identical, 0 rows transferred, DONE.**

### Tier 2 — Recursive Adaptive Bisection (Composite Keys Supported)
- Instead of fixed 100 flat buckets, split only mismatched key ranges recursively (`bisect_depth`, `fanout`, default `fanout = 16`).
- Supports **composite primary keys** cleanly via lexicographical range/hash bucket expressions.
- Stops recursing when a bucket's estimated row count drops below `tier3_row_threshold` (default `50_000` rows) or matches between source and target.

### Tier 3 — Bounded-Memory Sorted Streaming Merge-Join Diff
- For mismatched leaf buckets **only**, stream `(key, canonical_hash)` sorted by primary key (or spill to external merge-sort file when DB sorting is unavailable).
- Rust runs a true **$O(1)$-memory two-cursor merge-join** emitting:
  - `MissingInTarget` (present in source, absent in target)
  - `MissingInSource` (present in target, absent in source)
  - `ValueMismatch` (key in both, different canonical hash)
- For cell-level samples (or full mismatch export), call `PushdownDialect::fetch_rows_by_keys` in **chunks respecting `max_bind_params`** (MSSQL `2,100`, Oracle `1,000`, Postgres `65,535`).
- Stream mismatch output directly to **Parquet / CSV / NDJSON** (never holding all mismatches in RAM).

---

## 3. Trait Contract (`dcs-compare`)

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HashParity {
    Exact,        // Byte-identical canonical SQL formatting across dialects
    Partial,      // Safe subset only (e.g., Int, UUID, Date, Bool)
    Unsupported,  // Skip SQL hash pushdown; stream into Rust hasher directly
}

#[async_trait]
pub trait PushdownDialect: SourceConnector {
    fn max_bind_params(&self) -> usize;
    fn hash_parity(&self, col_type: &CanonicalType) -> HashParity;

    async fn aggregate_fingerprint(
        &self,
        req: &FingerprintRequest,
    ) -> Result<Fingerprint, DcsError>;

    async fn bucket_fingerprints(
        &self,
        req: &BucketRequest,
    ) -> Result<Vec<BucketHash>, DcsError>;

    async fn stream_key_hashes_sorted(
        &self,
        req: &KeyHashStreamRequest,
        mem: MemoryReservationHandle,
        cancel: CancellationToken,
    ) -> Result<RecordBatchStream, DcsError>;

    async fn fetch_rows_by_keys(
        &self,
        req: &KeyLookupRequest,
        mem: MemoryReservationHandle,
        cancel: CancellationToken,
    ) -> Result<RecordBatchStream, DcsError>;
}
```

---

## 4. Canonical Cross-DB Formatting Rules (Version 1)
To prevent false-positive mismatches between engines:
- **NULL sentinel:** Distinct marker (e.g. `0x00` byte / `\u{001F}NULL\u{001F}`) separate from empty string `""`.
- **Booleans:** Canonical `'1'` / `'0'`.
- **Integers:** Base-10 no leading zeros.
- **Decimals:** Normalized scale with trailing fractional zeros trimmed and `-0` normalized to `0`.
- **Timestamps:** Converted to UTC ISO-8601 microsecond precision (`YYYY-MM-DDTHH:MM:SS.ffffffZ`).
- **UUIDs:** Lowercase hyphenated 36-char string.
- **Column pairing:** Reuses `dcs-core::auto_match` (`overrides → exact → normalized → synonyms → fuzzy`).

**Fallback when `hash_parity != Exact`:** Rather than wasting two full-table SQL scans that will falsely mismatch, `dcs compare` splits columns into deterministic (`Exact`) vs dialect-sensitive (`Partial`/`Unsupported`), running pushdown on the deterministic set and streaming Rust-side XXH3/BLAKE3 hashing for sensitive columns.

---

## 5. CLI & Python Integration Surface
```bash
# Compare two tables using config
dcs compare --config compare.yaml --output-dir ./diff_out

# Python binding (drop-in for Dequa-ETL-Tool)
# report = dcs.compare(config_dict)
# report.summary -> { total_src, total_tgt, matched, missing_in_target, missing_in_source, value_mismatches, bytes_transferred }
```

---

## 6. Acceptance Criteria (Phase 2)
1. **Identical tables (1M+ rows):** Tier 1 short-circuits with `0` row transfers.
2. **0.1% drift (1M+ rows):** Tier 2 isolates only bad buckets; Tier 3 transfers only mismatched buckets' `(key, hash)` pairs.
3. **Composite keys:** Exact detection of missing, extra, and mutated rows on `(tenant_id, order_id)` keys.
4. **Memory bound:** Streaming merge-join stays within configured `--max-arrow-memory-mb`.
5. **Chunked key lookup:** Correctly splits `IN (...)` queries across `max_bind_params` boundaries.
