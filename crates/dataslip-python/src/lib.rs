use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use arrow_array::builder::{
    BooleanBuilder, Float32Builder, Float64Builder, Int32Builder, Int64Builder, StringBuilder,
};
use arrow_array::{
    Array, ArrayRef, BooleanArray, DictionaryArray, Float32Array, Float64Array, Int16Array,
    Int32Array, Int64Array, Int8Array, LargeStringArray, RecordBatch, StringArray, UInt16Array,
    UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use dataslip_compare::{
    canonical_row_hash, compare_tier1_or_diff, encode_composite_key, merge_join_diff, DiffKind,
    Fingerprint, KeyHash,
};
use dataslip_connectors::{
    CsvConnector, NdjsonConnector, ParquetCompression, ParquetConnector, PostgresConnector,
    SqliteConnector,
};
use dataslip_core::{
    resolve_column_matches, AutoMatchMode, CanonicalSchema, CanonicalType, CheckpointStore,
    Connector, ConnectorCapabilities, DataslipError, DialectQuoter, EnvSecretProvider,
    InMemoryCheckpointStore, MemoryReservationHandle, ReadPartitionRequest, ReadPlanRequest,
    RecordBatchStream, SecretProvider, SinkConnector, SnapshotHandle, SourceConnector,
    SqliteCheckpointStore, TableRef, TransferEngine, TransferRequest, WriteMode,
};
use futures::StreamExt;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList};
use tokio_util::sync::CancellationToken;

static TOKIO_RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();

fn get_runtime() -> PyResult<&'static tokio::runtime::Runtime> {
    if let Some(rt) = TOKIO_RUNTIME.get() {
        return Ok(rt);
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| PyRuntimeError::new_err(format!("tokio runtime error: {e}")))?;
    Ok(TOKIO_RUNTIME.get_or_init(|| rt))
}

/// Compute canonical `(hi64, lo64)` SHA-256 hash over a row of optional strings.
#[pyfunction]
fn canonical_hash(values: Vec<Option<String>>) -> (u64, u64) {
    let refs: Vec<Option<&str>> = values.iter().map(|v| v.as_deref()).collect();
    canonical_row_hash(&refs)
}

/// Streaming O(1)-memory two-cursor merge-join diff over PK-sorted `(key, hi64, lo64)` lists.
#[pyfunction]
fn compare_sorted_hashes(
    py: Python<'_>,
    source: Vec<(String, u64, u64)>,
    target: Vec<(String, u64, u64)>,
) -> PyResult<Py<PyDict>> {
    let src_iter = source
        .into_iter()
        .map(|(key, hi64, lo64)| KeyHash { key, hi64, lo64 });
    let tgt_iter = target
        .into_iter()
        .map(|(key, hi64, lo64)| KeyHash { key, hi64, lo64 });

    let mut missing_in_target = Vec::new();
    let mut missing_in_source = Vec::new();
    let mut value_mismatches = Vec::new();

    let report = merge_join_diff(src_iter, tgt_iter, |d| match d.kind {
        DiffKind::MissingInTarget => missing_in_target.push(d.key),
        DiffKind::MissingInSource => missing_in_source.push(d.key),
        DiffKind::ValueMismatch => value_mismatches.push(d.key),
    });

    let out = PyDict::new(py);
    out.set_item("total_source_rows", report.total_source_rows)?;
    out.set_item("total_target_rows", report.total_target_rows)?;
    out.set_item("matched_rows", report.matched_rows)?;
    out.set_item("missing_in_target_count", report.missing_in_target)?;
    out.set_item("missing_in_source_count", report.missing_in_source)?;
    out.set_item("value_mismatches_count", report.value_mismatches)?;
    out.set_item("missing_in_target", missing_in_target)?;
    out.set_item("missing_in_source", missing_in_source)?;
    out.set_item("value_mismatches", value_mismatches)?;
    Ok(out.into())
}

/// Batch-by-batch Full Load transfer from a SQLite table to a local Parquet (zstd) file.
#[pyfunction]
#[pyo3(signature = (source_db, table, parquet_path, batch_rows=10000, max_arrow_memory_mb=64))]
fn transfer_sqlite_to_parquet(
    py: Python<'_>,
    source_db: String,
    table: String,
    parquet_path: String,
    batch_rows: usize,
    max_arrow_memory_mb: usize,
) -> PyResult<Py<PyDict>> {
    let rt = get_runtime()?;

    let report = py
        .allow_threads(|| {
            rt.block_on(async move {
                let source = Arc::new(SqliteConnector::new("source", &source_db));
                let sink = Arc::new(ParquetConnector::new(
                    "target",
                    &parquet_path,
                    ParquetCompression::Zstd,
                ));
                let engine = TransferEngine::new(Arc::new(InMemoryCheckpointStore::default()));
                engine
                    .execute_full_load(
                        source,
                        sink,
                        &TransferRequest {
                            pipeline_name: format!("py_{table}"),
                            source_table: TableRef {
                                catalog: None,
                                schema: None,
                                name: table,
                            },
                            target_table: TableRef {
                                catalog: None,
                                schema: None,
                                name: parquet_path,
                            },
                            write_mode: WriteMode::TruncateLoad,
                            batch_target_rows: batch_rows.max(1),
                            read_parallelism: 1,
                            max_arrow_memory_bytes: max_arrow_memory_mb.max(1) * 1024 * 1024,
                            ..Default::default()
                        },
                        CancellationToken::new(),
                    )
                    .await
            })
        })
        .map_err(|e| PyRuntimeError::new_err(format!("{e}")))?;

    let out = PyDict::new(py);
    out.set_item("job_id", report.job_id)?;
    out.set_item("rows_read", report.rows_read)?;
    out.set_item("rows_written", report.rows_written)?;
    out.set_item("bytes_transferred", report.bytes_transferred)?;
    out.set_item("peak_arrow_memory_bytes", report.peak_arrow_memory_bytes)?;
    out.set_item("duration_ms", report.duration_ms)?;
    Ok(out.into())
}

/// Inspect and auto-match column schemas between two SQLite tables.
#[pyfunction]
#[pyo3(signature = (source_db, target_db, source_table, target_table=None, auto_match="normalized"))]
fn inspect_sqlite(
    py: Python<'_>,
    source_db: String,
    target_db: String,
    source_table: String,
    target_table: Option<String>,
    auto_match: &str,
) -> PyResult<Py<PyDict>> {
    let mode = match auto_match.to_ascii_lowercase().as_str() {
        "exact" => AutoMatchMode::Exact,
        "normalized" => AutoMatchMode::Normalized,
        "synonyms" => AutoMatchMode::Synonyms,
        "fuzzy" => AutoMatchMode::Fuzzy,
        other => {
            return Err(PyValueError::new_err(format!(
                "invalid auto_match mode '{other}'"
            )))
        }
    };
    let rt = get_runtime()?;

    let (src_schema, tgt_schema) = py
        .allow_threads(|| {
            rt.block_on(async move {
                let src = SqliteConnector::new("source", &source_db);
                let tgt = SqliteConnector::new("target", &target_db);
                let s_tbl = TableRef {
                    catalog: None,
                    schema: None,
                    name: source_table.clone(),
                };
                let t_tbl = TableRef {
                    catalog: None,
                    schema: None,
                    name: target_table.unwrap_or(source_table),
                };
                Ok::<_, dataslip_core::DataslipError>((
                    src.describe_table(&s_tbl).await?,
                    tgt.describe_table(&t_tbl).await?,
                ))
            })
        })
        .map_err(|e| PyRuntimeError::new_err(format!("{e}")))?;

    let plan = resolve_column_matches(
        &src_schema,
        &tgt_schema,
        mode,
        0.90,
        &std::collections::BTreeMap::new(),
    )
    .map_err(|e| PyRuntimeError::new_err(format!("{e}")))?;

    let out = PyDict::new(py);
    let matched_list: Vec<(String, String, String, f64)> = plan
        .matched
        .into_iter()
        .map(|m| (m.source, m.target, format!("{:?}", m.reason), m.confidence))
        .collect();
    out.set_item("matched", matched_list)?;
    out.set_item("unmatched_sources", plan.unmatched_sources)?;
    out.set_item("unmatched_targets", plan.unmatched_targets)?;
    Ok(out.into())
}

fn quote_sqlite_ident(id: &str) -> String {
    format!("\"{}\"", id.replace('"', "\"\""))
}

fn sqlite_row_count(path: &str, table: &str) -> Result<u64, DataslipError> {
    let conn = rusqlite::Connection::open(path).map_err(|e| DataslipError::Io(e.to_string()))?;
    let sql = format!("SELECT COUNT(*) FROM {}", quote_sqlite_ident(table));
    let count: i64 = conn
        .query_row(&sql, [], |r| r.get(0))
        .map_err(|e| DataslipError::Io(e.to_string()))?;
    Ok(count.max(0) as u64)
}

/// Stream a SQLite table in O(1) memory to compute only its modular Tier 1 `Fingerprint`.
fn compute_sqlite_fingerprint(
    path: &str,
    table: &str,
    keys: &[String],
    cols: &[String],
) -> Result<Fingerprint, DataslipError> {
    let conn = rusqlite::Connection::open(path).map_err(|e| DataslipError::Io(e.to_string()))?;
    let mut select_cols = keys.to_vec();
    select_cols.extend(cols.iter().cloned());
    let sql_cols = select_cols
        .iter()
        .map(|c| quote_sqlite_ident(c))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT {sql_cols} FROM {}", quote_sqlite_ident(table));
    let mut stmt = conn
        .prepare(&sql)
        .map_err(|e| DataslipError::Io(e.to_string()))?;
    let mut rows = stmt
        .query([])
        .map_err(|e| DataslipError::Io(e.to_string()))?;
    let mut fp = Fingerprint::default();
    let mut hash_strs: Vec<Option<String>> = Vec::with_capacity(select_cols.len());
    while let Some(row) = rows.next().map_err(|e| DataslipError::Io(e.to_string()))? {
        hash_strs.clear();
        for i in 0..select_cols.len() {
            let v = row
                .get_ref(i)
                .map_err(|e| DataslipError::Io(e.to_string()))?;
            let s = match v {
                rusqlite::types::ValueRef::Null => None,
                rusqlite::types::ValueRef::Integer(n) => Some(n.to_string()),
                rusqlite::types::ValueRef::Real(f) => Some(f.to_string()),
                rusqlite::types::ValueRef::Text(b) => Some(
                    std::str::from_utf8(b)
                        .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?
                        .to_string(),
                ),
                rusqlite::types::ValueRef::Blob(b) => Some(format!("{b:?}")),
            };
            hash_strs.push(s);
        }
        let refs: Vec<Option<&str>> = hash_strs.iter().map(|s| s.as_deref()).collect();
        let (hi64, lo64) = canonical_row_hash(&refs);
        fp.add_row_hash(hi64, lo64);
    }
    Ok(fp)
}

/// Load sorted `(key, hi64, lo64)` hashes and modular Tier 1 fingerprint from a SQLite table.
fn load_sqlite_key_hashes(
    path: &str,
    table: &str,
    keys: &[String],
    cols: &[String],
) -> Result<(Fingerprint, Vec<KeyHash>), DataslipError> {
    let conn = rusqlite::Connection::open(path).map_err(|e| DataslipError::Io(e.to_string()))?;
    let mut select_cols = keys.to_vec();
    select_cols.extend(cols.iter().cloned());
    let sql_cols = select_cols
        .iter()
        .map(|c| quote_sqlite_ident(c))
        .collect::<Vec<_>>()
        .join(", ");
    let order_by = keys
        .iter()
        .map(|c| quote_sqlite_ident(c))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "SELECT {sql_cols} FROM {} ORDER BY {order_by}",
        quote_sqlite_ident(table)
    );
    let mut stmt = conn
        .prepare(&sql)
        .map_err(|e| DataslipError::Io(e.to_string()))?;
    let mut rows = stmt
        .query([])
        .map_err(|e| DataslipError::Io(e.to_string()))?;
    let mut fp = Fingerprint::default();
    let mut out = Vec::new();
    while let Some(row) = rows.next().map_err(|e| DataslipError::Io(e.to_string()))? {
        let mut key_parts: Vec<Option<String>> = Vec::with_capacity(keys.len());
        let mut hash_strs: Vec<Option<String>> = Vec::with_capacity(select_cols.len());
        for i in 0..select_cols.len() {
            let v = row
                .get_ref(i)
                .map_err(|e| DataslipError::Io(e.to_string()))?;
            let s = match v {
                rusqlite::types::ValueRef::Null => None,
                rusqlite::types::ValueRef::Integer(n) => Some(n.to_string()),
                rusqlite::types::ValueRef::Real(f) => Some(f.to_string()),
                rusqlite::types::ValueRef::Text(b) => Some(
                    std::str::from_utf8(b)
                        .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?
                        .to_string(),
                ),
                rusqlite::types::ValueRef::Blob(b) => Some(format!("{b:?}")),
            };
            if i < keys.len() {
                key_parts.push(s.clone());
            }
            hash_strs.push(s);
        }
        let refs: Vec<Option<&str>> = hash_strs.iter().map(|s| s.as_deref()).collect();
        let (hi64, lo64) = canonical_row_hash(&refs);
        fp.add_row_hash(hi64, lo64);
        let key = if key_parts.len() == 1 {
            key_parts[0].clone().unwrap_or_default()
        } else {
            let key_refs: Vec<Option<&str>> = key_parts.iter().map(|s| s.as_deref()).collect();
            encode_composite_key(&key_refs)
        };
        out.push(KeyHash { key, hi64, lo64 });
    }
    // Sort lexicographically to match `merge_join_diff` (`s.key.cmp(&t.key)`)
    // even for integer keys crossing digit boundaries (e.g., "10" vs "2").
    out.sort_by(|a, b| a.key.cmp(&b.key));
    Ok((fp, out))
}

/// Compare two SQLite tables using Tier 1 pushdown (row count + streaming fingerprint short-circuit)
/// before falling back to loading `Vec<KeyHash>` for Tier 3 sorted merge-join diff.
#[pyfunction]
#[pyo3(signature = (source_db, target_db, source_table, target_table=None, keys=vec![], columns=vec![], max_sample_diffs=25))]
#[allow(clippy::too_many_arguments)]
fn compare_sqlite_tables(
    py: Python<'_>,
    source_db: String,
    target_db: String,
    source_table: String,
    target_table: Option<String>,
    keys: Vec<String>,
    columns: Vec<String>,
    max_sample_diffs: usize,
) -> PyResult<Py<PyDict>> {
    if keys.is_empty() {
        return Err(PyValueError::new_err(
            "compare_sqlite_tables requires at least one key column",
        ));
    }
    let tgt_table = target_table.unwrap_or_else(|| source_table.clone());

    let (report, sample_diffs) = py
        .allow_threads(|| -> Result<_, DataslipError> {
            // Tier 1 pushdown: check row counts first before allocating or hashing rows.
            let src_count = sqlite_row_count(&source_db, &source_table)?;
            let tgt_count = sqlite_row_count(&target_db, &tgt_table)?;

            if src_count == tgt_count {
                // Stream modular fingerprints in O(1) memory with zero Vec<KeyHash> allocation.
                let src_fp =
                    compute_sqlite_fingerprint(&source_db, &source_table, &keys, &columns)?;
                let tgt_fp = compute_sqlite_fingerprint(&target_db, &tgt_table, &keys, &columns)?;
                if src_fp == tgt_fp {
                    let short_report = compare_tier1_or_diff(
                        src_fp,
                        tgt_fp,
                        Vec::<KeyHash>::new,
                        Vec::<KeyHash>::new,
                        |_| {},
                    );
                    return Ok((short_report, Vec::new()));
                }
            }

            // Tier 3 fallback: load sorted (key, hash) vectors for merge-join diff.
            let (src_fp, src_kh) =
                load_sqlite_key_hashes(&source_db, &source_table, &keys, &columns)?;
            let (tgt_fp, tgt_kh) = load_sqlite_key_hashes(&target_db, &tgt_table, &keys, &columns)?;

            let mut sample_diffs = Vec::new();
            let report = compare_tier1_or_diff(
                src_fp,
                tgt_fp,
                || src_kh,
                || tgt_kh,
                |d| {
                    if sample_diffs.len() < max_sample_diffs {
                        sample_diffs.push(d);
                    }
                },
            );
            Ok((report, sample_diffs))
        })
        .map_err(|e| PyRuntimeError::new_err(format!("{e}")))?;

    let py_diffs = PyList::empty(py);
    for d in sample_diffs {
        let item = PyDict::new(py);
        item.set_item("key", d.key)?;
        let kind_str = match d.kind {
            DiffKind::MissingInTarget => "missing_in_target",
            DiffKind::MissingInSource => "missing_in_source",
            DiffKind::ValueMismatch => "value_mismatch",
        };
        item.set_item("kind", kind_str)?;
        py_diffs.append(item)?;
    }

    let out = PyDict::new(py);
    out.set_item("total_source_rows", report.total_source_rows)?;
    out.set_item("total_target_rows", report.total_target_rows)?;
    out.set_item("matched_rows", report.matched_rows)?;
    out.set_item("missing_in_target_count", report.missing_in_target)?;
    out.set_item("missing_in_source_count", report.missing_in_source)?;
    out.set_item("value_mismatches_count", report.value_mismatches)?;
    out.set_item("short_circuited_tier1", report.short_circuited_tier1)?;
    out.set_item("rows_transferred", report.rows_transferred)?;
    out.set_item("sample_diffs", py_diffs)?;
    Ok(out.into())
}

/// Transfer a table between two SQLite databases using `TransferEngine`.
#[pyfunction]
#[pyo3(signature = (
    source_db,
    target_db,
    source_table,
    target_table=None,
    write_mode="upsert",
    create_if_missing=true,
    batch_rows=10000,
    max_arrow_memory_mb=64,
    checkpoint_path=None
))]
#[allow(clippy::too_many_arguments)]
fn transfer_sqlite_to_sqlite(
    py: Python<'_>,
    source_db: String,
    target_db: String,
    source_table: String,
    target_table: Option<String>,
    write_mode: &str,
    create_if_missing: bool,
    batch_rows: usize,
    max_arrow_memory_mb: usize,
    checkpoint_path: Option<String>,
) -> PyResult<Py<PyDict>> {
    let mode = match write_mode.to_ascii_lowercase().as_str() {
        "append" => WriteMode::Append,
        "upsert" => WriteMode::Upsert,
        "merge" => WriteMode::Merge,
        "truncate_load" | "truncateload" | "truncate" => WriteMode::TruncateLoad,
        "staging_swap" | "stagingswap" | "swap" => WriteMode::StagingSwap,
        other => {
            return Err(PyValueError::new_err(format!(
                "invalid write_mode '{other}' (expected append|upsert|merge|truncate_load|staging_swap)"
            )))
        }
    };
    let tgt_table = target_table.unwrap_or_else(|| source_table.clone());

    let rt = get_runtime()?;

    let report = py
        .allow_threads(|| {
            rt.block_on(async move {
                let source = Arc::new(SqliteConnector::new("source", &source_db));
                let sink = Arc::new(SqliteConnector::new("target", &target_db));
                let store: Arc<dyn CheckpointStore> = match checkpoint_path {
                    Some(ref p) => Arc::new(SqliteCheckpointStore::open(std::path::Path::new(p))?),
                    None => Arc::new(InMemoryCheckpointStore::default()),
                };
                let engine = TransferEngine::new(store);
                engine
                    .execute_full_load(
                        source,
                        sink,
                        &TransferRequest {
                            pipeline_name: format!("py_{source_table}_to_{tgt_table}"),
                            source_table: TableRef {
                                catalog: None,
                                schema: None,
                                name: source_table,
                            },
                            target_table: TableRef {
                                catalog: None,
                                schema: None,
                                name: tgt_table,
                            },
                            write_mode: mode,
                            create_if_missing,
                            batch_target_rows: batch_rows.max(1),
                            read_parallelism: 1,
                            max_arrow_memory_bytes: max_arrow_memory_mb.max(1) * 1024 * 1024,
                            ..Default::default()
                        },
                        CancellationToken::new(),
                    )
                    .await
            })
        })
        .map_err(|e| PyRuntimeError::new_err(format!("{e}")))?;

    let out = PyDict::new(py);
    out.set_item("job_id", report.job_id)?;
    out.set_item("rows_read", report.rows_read)?;
    out.set_item("rows_written", report.rows_written)?;
    out.set_item("bytes_transferred", report.bytes_transferred)?;
    out.set_item("peak_arrow_memory_bytes", report.peak_arrow_memory_bytes)?;
    out.set_item("duration_ms", report.duration_ms)?;
    Ok(out.into())
}

fn parse_write_mode(write_mode: &str) -> PyResult<WriteMode> {
    match write_mode.to_ascii_lowercase().as_str() {
        "append" => Ok(WriteMode::Append),
        "upsert" => Ok(WriteMode::Upsert),
        "merge" => Ok(WriteMode::Merge),
        "truncate_load" | "truncateload" | "truncate" => Ok(WriteMode::TruncateLoad),
        "staging_swap" | "stagingswap" | "swap" => Ok(WriteMode::StagingSwap),
        other => Err(PyValueError::new_err(format!(
            "invalid write_mode '{other}' (expected append|upsert|merge|truncate_load|staging_swap)"
        ))),
    }
}

fn parse_parquet_compression(value: &str) -> PyResult<ParquetCompression> {
    match value.to_ascii_lowercase().as_str() {
        "zstd" => Ok(ParquetCompression::Zstd),
        "snappy" => Ok(ParquetCompression::Snappy),
        "none" | "uncompressed" => Ok(ParquetCompression::None),
        other => Err(PyValueError::new_err(format!(
            "invalid parquet compression '{other}' (expected zstd|snappy|none)"
        ))),
    }
}

struct ParsedEndpoint {
    connector: String,
    path: Option<String>,
    uri_env: Option<String>,
    schema: Option<String>,
    table: String,
    compression: ParquetCompression,
    include_columns: Vec<String>,
}

fn split_schema_table(raw: &str) -> (Option<String>, String) {
    if let Some((schema, table)) = raw.split_once('.') {
        if !schema.is_empty() && !table.is_empty() {
            return (Some(schema.to_string()), table.to_string());
        }
    }
    (None, raw.to_string())
}

fn parse_endpoint_str(spec: &str, role: &str) -> PyResult<ParsedEndpoint> {
    let trimmed = spec.trim();
    if trimmed.is_empty() {
        return Err(PyValueError::new_err(format!("{role} cannot be empty")));
    }

    // Split optional `#table` (or `#schema.table`) fragment.
    let (before_frag, frag) = match trimmed.split_once('#') {
        Some((a, b)) => (a, Some(b.trim())),
        None => (trimmed, None),
    };

    // Split optional `?k=v&...` query string.
    let (base, query) = match before_frag.split_once('?') {
        Some((a, b)) => (a, Some(b)),
        None => (before_frag, None),
    };

    let mut compression = ParquetCompression::Zstd;
    if let Some(q) = query {
        for pair in q.split('&').filter(|s| !s.is_empty()) {
            if let Some((k, v)) = pair.split_once('=') {
                if k.eq_ignore_ascii_case("compression") {
                    compression = parse_parquet_compression(v)?;
                }
            }
        }
    }

    if let Some(env_name) = base.strip_prefix("env://") {
        if env_name.is_empty() {
            return Err(PyValueError::new_err(format!(
                "{role} env:// URI requires an environment variable name (e.g. 'env://MY_PG_URL#public.orders')"
            )));
        }
        let raw_table = frag.filter(|f| !f.is_empty()).ok_or_else(|| {
            PyValueError::new_err(format!(
                "{role} env:// URI requires '#table' fragment (e.g. 'env://MY_PG_URL#public.orders')"
            ))
        })?;
        let (schema, table) = split_schema_table(raw_table);
        return Ok(ParsedEndpoint {
            connector: "postgres".to_string(),
            path: None,
            uri_env: Some(env_name.to_string()),
            schema,
            table,
            compression,
            include_columns: Vec::new(),
        });
    }

    if let Some(db_path) = base
        .strip_prefix("sqlite:///")
        .or_else(|| base.strip_prefix("sqlite://"))
    {
        if db_path.is_empty() {
            return Err(PyValueError::new_err(format!(
                "{role} sqlite:// URI requires a database path"
            )));
        }
        let table = frag.filter(|f| !f.is_empty()).ok_or_else(|| {
            PyValueError::new_err(format!(
                "{role} sqlite:// URI requires '#table' fragment (e.g. 'sqlite:///./source.db#orders')"
            ))
        })?;
        return Ok(ParsedEndpoint {
            connector: "sqlite".to_string(),
            path: Some(db_path.to_string()),
            uri_env: None,
            schema: None,
            table: table.to_string(),
            compression,
            include_columns: Vec::new(),
        });
    }

    // Plain file path: infer connector from extension.
    let ext = std::path::Path::new(base)
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase());
    let connector = match ext.as_deref() {
        Some("parquet") | Some("pq") => "parquet",
        Some("csv") => "csv",
        Some("ndjson") | Some("jsonl") | Some("json") => "ndjson",
        Some("db") | Some("sqlite") | Some("sqlite3") => {
            if frag.filter(|f| !f.is_empty()).is_none() {
                return Err(PyValueError::new_err(format!(
                    "{role} SQLite path '{base}' requires '#table' fragment (e.g. '{base}#orders')"
                )));
            }
            "sqlite"
        }
        other => {
            return Err(PyValueError::new_err(format!(
                "cannot infer connector for {role} '{base}' (extension: {other:?}); use a dict or dataslip.sqlite/parquet/csv/ndjson/postgres helper"
            )))
        }
    };

    let table = frag
        .filter(|f| !f.is_empty())
        .map(|s| s.to_string())
        .unwrap_or_else(|| base.to_string());

    Ok(ParsedEndpoint {
        connector: connector.to_string(),
        path: Some(base.to_string()),
        uri_env: None,
        schema: None,
        table,
        compression,
        include_columns: Vec::new(),
    })
}

fn parse_endpoint_obj(obj: &Bound<'_, PyAny>, role: &str) -> PyResult<ParsedEndpoint> {
    if let Ok(s) = obj.extract::<String>() {
        return parse_endpoint_str(&s, role);
    }
    let dict = obj.downcast::<PyDict>().map_err(|_| {
        PyValueError::new_err(format!(
            "{role} must be a URI/path string or a dict (use dataslip.sqlite/parquet/csv/ndjson/postgres helpers)"
        ))
    })?;

    let connector: String = dict
        .get_item("connector")?
        .ok_or_else(|| PyValueError::new_err(format!("{role} dict requires 'connector'")))?
        .extract::<String>()?
        .to_ascii_lowercase();

    let path: Option<String> = match dict.get_item("path")? {
        Some(v) if !v.is_none() => Some(v.extract()?),
        _ => None,
    };
    let uri_env: Option<String> = match dict.get_item("uri_env")? {
        Some(v) if !v.is_none() => Some(v.extract()?),
        _ => None,
    };
    let raw_schema: Option<String> = match dict.get_item("schema")? {
        Some(v) if !v.is_none() => Some(v.extract()?),
        _ => None,
    };
    let raw_table: Option<String> = match dict.get_item("table")? {
        Some(v) if !v.is_none() => Some(v.extract()?),
        _ => None,
    };
    let compression = match dict.get_item("compression")? {
        Some(v) if !v.is_none() => parse_parquet_compression(&v.extract::<String>()?)?,
        _ => ParquetCompression::Zstd,
    };
    let include_columns: Vec<String> = match dict.get_item("include_columns")? {
        Some(v) if !v.is_none() => v.extract()?,
        _ => Vec::new(),
    };

    let (schema, table) = match (raw_schema, raw_table) {
        (Some(s), Some(t)) => (Some(s), t),
        (None, Some(t)) if connector == "postgres" => split_schema_table(&t),
        (None, Some(t)) => (None, t),
        (_, None) if matches!(connector.as_str(), "parquet" | "csv" | "ndjson" | "json") => {
            let p = path.clone().ok_or_else(|| {
                PyValueError::new_err(format!("{role} '{connector}' requires 'path'"))
            })?;
            (None, p)
        }
        _ => {
            return Err(PyValueError::new_err(format!(
                "{role} '{connector}' requires 'table'"
            )))
        }
    };

    match connector.as_str() {
        "sqlite" | "parquet" | "csv" | "ndjson" | "json" => {
            if path.is_none() {
                return Err(PyValueError::new_err(format!(
                    "{role} '{connector}' requires 'path'"
                )));
            }
        }
        "postgres" => {
            if uri_env.is_none() {
                return Err(PyValueError::new_err(format!(
                    "{role} 'postgres' requires 'uri_env' (environment variable holding the connection URI)"
                )));
            }
        }
        other => return Err(PyValueError::new_err(format!(
            "unsupported {role} connector '{other}' (expected sqlite|parquet|csv|ndjson|postgres)"
        ))),
    }

    Ok(ParsedEndpoint {
        connector: if connector == "json" {
            "ndjson".to_string()
        } else {
            connector
        },
        path,
        uri_env,
        schema,
        table,
        compression,
        include_columns,
    })
}

fn build_source_connector(ep: &ParsedEndpoint) -> Result<Arc<dyn SourceConnector>, DataslipError> {
    match ep.connector.as_str() {
        "sqlite" => Ok(Arc::new(SqliteConnector::new(
            "source",
            ep.path.as_deref().unwrap_or_default(),
        ))),
        "parquet" => Ok(Arc::new(ParquetConnector::new(
            "source",
            ep.path.as_deref().unwrap_or_default(),
            ep.compression,
        ))),
        "csv" => Ok(Arc::new(CsvConnector::new(
            "source",
            ep.path.as_deref().unwrap_or_default(),
        ))),
        "ndjson" => Ok(Arc::new(NdjsonConnector::new(
            "source",
            ep.path.as_deref().unwrap_or_default(),
        ))),
        "postgres" => {
            let env_name = ep.uri_env.as_deref().ok_or_else(|| {
                DataslipError::ConfigInvalid("postgres source requires 'uri_env'".into())
            })?;
            let uri = EnvSecretProvider.get_secret(env_name)?;
            Ok(Arc::new(PostgresConnector::new("source", uri)))
        }
        other => Err(DataslipError::CapabilityUnsupported(format!(
            "unsupported source connector '{other}'"
        ))),
    }
}

fn build_sink_connector(ep: &ParsedEndpoint) -> Result<Arc<dyn SinkConnector>, DataslipError> {
    match ep.connector.as_str() {
        "sqlite" => Ok(Arc::new(SqliteConnector::new(
            "target",
            ep.path.as_deref().unwrap_or_default(),
        ))),
        "parquet" => Ok(Arc::new(ParquetConnector::new(
            "target",
            ep.path.as_deref().unwrap_or_default(),
            ep.compression,
        ))),
        "csv" => Ok(Arc::new(CsvConnector::new(
            "target",
            ep.path.as_deref().unwrap_or_default(),
        ))),
        "ndjson" => Ok(Arc::new(NdjsonConnector::new(
            "target",
            ep.path.as_deref().unwrap_or_default(),
        ))),
        "postgres" => {
            let env_name = ep.uri_env.as_deref().ok_or_else(|| {
                DataslipError::ConfigInvalid("postgres target requires 'uri_env'".into())
            })?;
            let uri = EnvSecretProvider.get_secret(env_name)?;
            Ok(Arc::new(PostgresConnector::new("target", uri)))
        }
        other => Err(DataslipError::CapabilityUnsupported(format!(
            "unsupported target connector '{other}'"
        ))),
    }
}

/// Build a SQLite endpoint config dict for `dataslip.transfer(...)`.
#[pyfunction]
#[pyo3(signature = (path, table, include_columns=None))]
fn sqlite(
    py: Python<'_>,
    path: String,
    table: String,
    include_columns: Option<Vec<String>>,
) -> PyResult<Py<PyDict>> {
    let out = PyDict::new(py);
    out.set_item("connector", "sqlite")?;
    out.set_item("path", path)?;
    out.set_item("table", table)?;
    if let Some(cols) = include_columns {
        out.set_item("include_columns", cols)?;
    }
    Ok(out.into())
}

/// Build a Parquet endpoint config dict for `dataslip.transfer(...)`.
#[pyfunction]
#[pyo3(signature = (path, compression="zstd", table=None, include_columns=None))]
fn parquet(
    py: Python<'_>,
    path: String,
    compression: &str,
    table: Option<String>,
    include_columns: Option<Vec<String>>,
) -> PyResult<Py<PyDict>> {
    let _ = parse_parquet_compression(compression)?;
    let out = PyDict::new(py);
    out.set_item("connector", "parquet")?;
    out.set_item("path", path.clone())?;
    out.set_item("compression", compression.to_ascii_lowercase())?;
    out.set_item("table", table.unwrap_or(path))?;
    if let Some(cols) = include_columns {
        out.set_item("include_columns", cols)?;
    }
    Ok(out.into())
}

/// Build a CSV endpoint config dict for `dataslip.transfer(...)`.
#[pyfunction]
#[pyo3(signature = (path, table=None, include_columns=None))]
fn csv(
    py: Python<'_>,
    path: String,
    table: Option<String>,
    include_columns: Option<Vec<String>>,
) -> PyResult<Py<PyDict>> {
    let out = PyDict::new(py);
    out.set_item("connector", "csv")?;
    out.set_item("path", path.clone())?;
    out.set_item("table", table.unwrap_or(path))?;
    if let Some(cols) = include_columns {
        out.set_item("include_columns", cols)?;
    }
    Ok(out.into())
}

/// Build an NDJSON endpoint config dict for `dataslip.transfer(...)`.
#[pyfunction]
#[pyo3(signature = (path, table=None, include_columns=None))]
fn ndjson(
    py: Python<'_>,
    path: String,
    table: Option<String>,
    include_columns: Option<Vec<String>>,
) -> PyResult<Py<PyDict>> {
    let out = PyDict::new(py);
    out.set_item("connector", "ndjson")?;
    out.set_item("path", path.clone())?;
    out.set_item("table", table.unwrap_or(path))?;
    if let Some(cols) = include_columns {
        out.set_item("include_columns", cols)?;
    }
    Ok(out.into())
}

/// Build a PostgreSQL endpoint config dict for `dataslip.transfer(...)`.
/// Always pass the name of the environment variable holding the URI (never hardcode passwords).
#[pyfunction]
#[pyo3(signature = (uri_env, table, schema=None, include_columns=None))]
fn postgres(
    py: Python<'_>,
    uri_env: String,
    table: String,
    schema: Option<String>,
    include_columns: Option<Vec<String>>,
) -> PyResult<Py<PyDict>> {
    let (parsed_schema, parsed_table) = match schema {
        Some(s) => (Some(s), table),
        None => split_schema_table(&table),
    };
    let out = PyDict::new(py);
    out.set_item("connector", "postgres")?;
    out.set_item("uri_env", uri_env)?;
    if let Some(s) = parsed_schema {
        out.set_item("schema", s)?;
    }
    out.set_item("table", parsed_table)?;
    if let Some(cols) = include_columns {
        out.set_item("include_columns", cols)?;
    }
    Ok(out.into())
}

fn parse_cast_type(raw: &str) -> PyResult<CanonicalType> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "int64" | "i64" | "bigint" | "int" | "integer" => Ok(CanonicalType::Int64),
        "int32" | "i32" => Ok(CanonicalType::Int32),
        "float64" | "f64" | "double" | "float" => Ok(CanonicalType::Float64),
        "float32" | "f32" => Ok(CanonicalType::Float32),
        "utf8" | "str" | "string" | "text" => Ok(CanonicalType::Utf8),
        "bool" | "boolean" => Ok(CanonicalType::Boolean),
        other => Err(PyValueError::new_err(format!(
            "unsupported cast target type '{other}' (expected int64|int32|float64|float32|utf8|bool)"
        ))),
    }
}

fn canonical_type_to_arrow(t: &CanonicalType) -> DataType {
    match t {
        CanonicalType::Int64 => DataType::Int64,
        CanonicalType::Int32 => DataType::Int32,
        CanonicalType::Float64 => DataType::Float64,
        CanonicalType::Float32 => DataType::Float32,
        CanonicalType::Boolean => DataType::Boolean,
        _ => DataType::Utf8,
    }
}

fn value_as_string(col: &dyn Array, row: usize) -> Option<String> {
    if col.is_null(row) {
        return None;
    }
    macro_rules! dict_str {
        ($key_ty:ty) => {{
            let d = col.as_any().downcast_ref::<DictionaryArray<$key_ty>>()?;
            let idx = d.keys().value(row) as usize;
            value_as_string(d.values().as_ref(), idx)
        }};
    }
    match col.data_type() {
        DataType::Int8 => col
            .as_any()
            .downcast_ref::<Int8Array>()
            .map(|a| a.value(row).to_string()),
        DataType::Int16 => col
            .as_any()
            .downcast_ref::<Int16Array>()
            .map(|a| a.value(row).to_string()),
        DataType::Int32 => col
            .as_any()
            .downcast_ref::<Int32Array>()
            .map(|a| a.value(row).to_string()),
        DataType::Int64 => col
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|a| a.value(row).to_string()),
        DataType::UInt8 => col
            .as_any()
            .downcast_ref::<UInt8Array>()
            .map(|a| a.value(row).to_string()),
        DataType::UInt16 => col
            .as_any()
            .downcast_ref::<UInt16Array>()
            .map(|a| a.value(row).to_string()),
        DataType::UInt32 => col
            .as_any()
            .downcast_ref::<UInt32Array>()
            .map(|a| a.value(row).to_string()),
        DataType::UInt64 => col
            .as_any()
            .downcast_ref::<UInt64Array>()
            .map(|a| a.value(row).to_string()),
        DataType::Float32 => col
            .as_any()
            .downcast_ref::<Float32Array>()
            .map(|a| a.value(row).to_string()),
        DataType::Float64 => col
            .as_any()
            .downcast_ref::<Float64Array>()
            .map(|a| a.value(row).to_string()),
        DataType::Boolean => col
            .as_any()
            .downcast_ref::<BooleanArray>()
            .map(|a| a.value(row).to_string()),
        DataType::Utf8 => col
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|a| a.value(row).to_string()),
        DataType::LargeUtf8 => col
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .map(|a| a.value(row).to_string()),
        DataType::Dictionary(k, _) => match k.as_ref() {
            DataType::Int8 => dict_str!(arrow_array::types::Int8Type),
            DataType::Int16 => dict_str!(arrow_array::types::Int16Type),
            DataType::Int32 => dict_str!(arrow_array::types::Int32Type),
            DataType::Int64 => dict_str!(arrow_array::types::Int64Type),
            DataType::UInt8 => dict_str!(arrow_array::types::UInt8Type),
            DataType::UInt16 => dict_str!(arrow_array::types::UInt16Type),
            DataType::UInt32 => dict_str!(arrow_array::types::UInt32Type),
            DataType::UInt64 => dict_str!(arrow_array::types::UInt64Type),
            _ => None,
        },
        _ => None,
    }
}

fn cast_arrow_array(
    col: &ArrayRef,
    col_name: &str,
    target: &CanonicalType,
) -> Result<ArrayRef, DataslipError> {
    let n = col.len();
    match target {
        CanonicalType::Int64 => {
            let mut b = Int64Builder::with_capacity(n);
            for i in 0..n {
                match value_as_string(col.as_ref(), i) {
                    None => b.append_null(),
                    Some(s) => {
                        let t = s.trim();
                        if t.is_empty() {
                            b.append_null();
                        } else if let Ok(v) = t.parse::<i64>() {
                            b.append_value(v);
                        } else if let Ok(f) = t.parse::<f64>() {
                            b.append_value(f as i64);
                        } else {
                            return Err(DataslipError::SchemaMismatch(format!(
                                "cannot cast column '{col_name}' value '{t}' to Int64"
                            )));
                        }
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        CanonicalType::Int32 => {
            let mut b = Int32Builder::with_capacity(n);
            for i in 0..n {
                match value_as_string(col.as_ref(), i) {
                    None => b.append_null(),
                    Some(s) => {
                        let t = s.trim();
                        if t.is_empty() {
                            b.append_null();
                        } else if let Ok(v) = t.parse::<i32>() {
                            b.append_value(v);
                        } else if let Ok(f) = t.parse::<f64>() {
                            b.append_value(f as i32);
                        } else {
                            return Err(DataslipError::SchemaMismatch(format!(
                                "cannot cast column '{col_name}' value '{t}' to Int32"
                            )));
                        }
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        CanonicalType::Float64 => {
            let mut b = Float64Builder::with_capacity(n);
            for i in 0..n {
                match value_as_string(col.as_ref(), i) {
                    None => b.append_null(),
                    Some(s) => {
                        let t = s.trim();
                        if t.is_empty() {
                            b.append_null();
                        } else if let Ok(v) = t.parse::<f64>() {
                            b.append_value(v);
                        } else {
                            return Err(DataslipError::SchemaMismatch(format!(
                                "cannot cast column '{col_name}' value '{t}' to Float64"
                            )));
                        }
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        CanonicalType::Float32 => {
            let mut b = Float32Builder::with_capacity(n);
            for i in 0..n {
                match value_as_string(col.as_ref(), i) {
                    None => b.append_null(),
                    Some(s) => {
                        let t = s.trim();
                        if t.is_empty() {
                            b.append_null();
                        } else if let Ok(v) = t.parse::<f32>() {
                            b.append_value(v);
                        } else {
                            return Err(DataslipError::SchemaMismatch(format!(
                                "cannot cast column '{col_name}' value '{t}' to Float32"
                            )));
                        }
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        CanonicalType::Boolean => {
            let mut b = BooleanBuilder::with_capacity(n);
            for i in 0..n {
                match value_as_string(col.as_ref(), i) {
                    None => b.append_null(),
                    Some(s) => match s.trim().to_ascii_lowercase().as_str() {
                        "" => b.append_null(),
                        "true" | "1" | "yes" | "y" | "t" => b.append_value(true),
                        "false" | "0" | "no" | "n" | "f" => b.append_value(false),
                        other => {
                            return Err(DataslipError::SchemaMismatch(format!(
                                "cannot cast column '{col_name}' value '{other}' to Boolean"
                            )));
                        }
                    },
                }
            }
            Ok(Arc::new(b.finish()))
        }
        _ => {
            let mut b = StringBuilder::new();
            for i in 0..n {
                match value_as_string(col.as_ref(), i) {
                    None => b.append_null(),
                    Some(s) => b.append_value(s),
                }
            }
            Ok(Arc::new(b.finish()))
        }
    }
}

struct RenameCastSource {
    inner: Arc<dyn SourceConnector>,
    rename: BTreeMap<String, String>,
    cast: BTreeMap<String, CanonicalType>,
}

#[async_trait]
impl Connector for RenameCastSource {
    fn id(&self) -> &str {
        self.inner.id()
    }

    fn quoter(&self) -> &dyn DialectQuoter {
        self.inner.quoter()
    }

    fn capabilities(&self) -> &ConnectorCapabilities {
        self.inner.capabilities()
    }

    async fn health_check(&self) -> Result<(), DataslipError> {
        self.inner.health_check().await
    }

    async fn describe_table(&self, table: &TableRef) -> Result<CanonicalSchema, DataslipError> {
        let mut schema = self.inner.describe_table(table).await?;
        for col in &mut schema.columns {
            let orig = col.name.clone();
            let new_name = self
                .rename
                .get(&orig)
                .cloned()
                .unwrap_or_else(|| orig.clone());
            if let Some(target_ty) = self.cast.get(&orig).or_else(|| self.cast.get(&new_name)) {
                col.data_type = target_ty.clone();
            }
            col.name = new_name;
        }
        Ok(schema)
    }

    async fn close(&self) -> Result<(), DataslipError> {
        self.inner.close().await
    }
}

#[async_trait]
impl SourceConnector for RenameCastSource {
    async fn begin_snapshot(
        &self,
        table: &TableRef,
    ) -> Result<Option<SnapshotHandle>, DataslipError> {
        self.inner.begin_snapshot(table).await
    }

    async fn end_snapshot(&self, snapshot: SnapshotHandle) -> Result<(), DataslipError> {
        self.inner.end_snapshot(snapshot).await
    }

    async fn plan_partitions(
        &self,
        req: &ReadPlanRequest,
    ) -> Result<Vec<dataslip_core::PartitionSpec>, DataslipError> {
        self.inner.plan_partitions(req).await
    }

    async fn read_partition(
        &self,
        req: &ReadPartitionRequest,
        snapshot: Option<&SnapshotHandle>,
        mem: MemoryReservationHandle,
        cancel: CancellationToken,
    ) -> Result<RecordBatchStream, DataslipError> {
        let mut inner_req = req.clone();
        if !self.rename.is_empty() && !inner_req.columns.is_empty() {
            let rev: BTreeMap<&str, &str> = self
                .rename
                .iter()
                .map(|(k, v)| (v.as_str(), k.as_str()))
                .collect();
            inner_req.columns = inner_req
                .columns
                .iter()
                .map(|c| {
                    rev.get(c.as_str())
                        .copied()
                        .unwrap_or(c.as_str())
                        .to_string()
                })
                .collect();
        }
        let inner_stream = self
            .inner
            .read_partition(&inner_req, snapshot, mem, cancel)
            .await?;
        let rename = self.rename.clone();
        let cast = self.cast.clone();
        let mapped = inner_stream.map(move |item| {
            let batch = item?;
            let old_schema = batch.schema();
            let mut new_fields = Vec::with_capacity(batch.num_columns());
            let mut new_cols = Vec::with_capacity(batch.num_columns());
            for (i, field) in old_schema.fields().iter().enumerate() {
                let orig_name = field.name().as_str();
                let new_name = rename
                    .get(orig_name)
                    .map(|s| s.as_str())
                    .unwrap_or(orig_name);
                let col = batch.column(i);
                if let Some(target_ty) = cast.get(orig_name).or_else(|| cast.get(new_name)) {
                    let casted = cast_arrow_array(col, orig_name, target_ty)?;
                    new_fields.push(Field::new(
                        new_name,
                        canonical_type_to_arrow(target_ty),
                        field.is_nullable(),
                    ));
                    new_cols.push(casted);
                } else {
                    new_fields.push(Field::new(
                        new_name,
                        field.data_type().clone(),
                        field.is_nullable(),
                    ));
                    new_cols.push(Arc::clone(col));
                }
            }
            RecordBatch::try_new(Arc::new(Schema::new(new_fields)), new_cols)
                .map_err(|e| DataslipError::SchemaMismatch(e.to_string()))
        });
        Ok(Box::pin(mapped))
    }

    async fn fetch_max_watermark(
        &self,
        table: &TableRef,
        columns: &[dataslip_core::WatermarkColumn],
        filters: &[dataslip_core::FilterPredicate],
    ) -> Result<dataslip_core::WatermarkValue, DataslipError> {
        self.inner
            .fetch_max_watermark(table, columns, filters)
            .await
    }
}

/// Universal Python transfer API (no YAML needed).
/// Accepts either URI/path shorthand strings (e.g. `"./orders.csv"`, `"sqlite:///./src.db#orders"`,
/// `"env://MY_PG_URL#public.orders"`) or dicts from `dataslip.sqlite/parquet/csv/ndjson/postgres(...)`.
#[pyfunction]
#[pyo3(signature = (
    source,
    target,
    mode="truncate_load",
    create_if_missing=true,
    batch_rows=10000,
    read_parallelism=1,
    max_arrow_memory_mb=512,
    checkpoint=None,
    pipeline_name=None,
    dry_run=false,
    limit=None,
    rename=None,
    cast=None
))]
#[allow(clippy::too_many_arguments)]
fn transfer(
    py: Python<'_>,
    source: &Bound<'_, PyAny>,
    target: &Bound<'_, PyAny>,
    mode: &str,
    create_if_missing: bool,
    batch_rows: usize,
    read_parallelism: u16,
    max_arrow_memory_mb: usize,
    checkpoint: Option<String>,
    pipeline_name: Option<String>,
    dry_run: bool,
    limit: Option<u64>,
    rename: Option<BTreeMap<String, String>>,
    cast: Option<BTreeMap<String, String>>,
) -> PyResult<Py<PyDict>> {
    let src_ep = parse_endpoint_obj(source, "source")?;
    let tgt_ep = parse_endpoint_obj(target, "target")?;
    let write_mode = parse_write_mode(mode)?;
    let rename_map = rename.unwrap_or_default();
    let mut cast_map = BTreeMap::new();
    if let Some(raw_cast) = cast {
        for (col, ty_str) in raw_cast {
            cast_map.insert(col, parse_cast_type(&ty_str)?);
        }
    }

    let rt = get_runtime()?;

    let report = py
        .allow_threads(|| -> Result<_, DataslipError> {
            let mut src_conn = build_source_connector(&src_ep)?;
            if !rename_map.is_empty() || !cast_map.is_empty() {
                src_conn = Arc::new(RenameCastSource {
                    inner: src_conn,
                    rename: rename_map.clone(),
                    cast: cast_map,
                });
            }
            let tgt_conn = build_sink_connector(&tgt_ep)?;
            let store: Arc<dyn CheckpointStore> = match checkpoint {
                Some(ref p) => Arc::new(SqliteCheckpointStore::open(std::path::Path::new(p))?),
                None => Arc::new(InMemoryCheckpointStore::default()),
            };
            let engine = TransferEngine::new(store);
            let name = pipeline_name.unwrap_or_else(|| {
                format!(
                    "py_{}_{}_to_{}_{}",
                    src_ep.connector, src_ep.table, tgt_ep.connector, tgt_ep.table
                )
            });
            let include_columns: Vec<String> = src_ep
                .include_columns
                .into_iter()
                .map(|c| rename_map.get(&c).cloned().unwrap_or(c))
                .collect();
            let req = TransferRequest {
                pipeline_name: name,
                source_table: TableRef {
                    catalog: None,
                    schema: src_ep.schema,
                    name: src_ep.table,
                },
                target_table: TableRef {
                    catalog: None,
                    schema: tgt_ep.schema,
                    name: tgt_ep.table,
                },
                include_columns,
                write_mode,
                create_if_missing,
                dry_run,
                row_limit: limit,
                batch_target_rows: batch_rows.max(1),
                read_parallelism: read_parallelism.max(1),
                max_arrow_memory_bytes: max_arrow_memory_mb.max(1) * 1024 * 1024,
                ..Default::default()
            };
            rt.block_on(engine.execute_full_load(
                src_conn,
                tgt_conn,
                &req,
                CancellationToken::new(),
            ))
        })
        .map_err(|e| PyRuntimeError::new_err(format!("{e}")))?;

    let out = PyDict::new(py);
    out.set_item("job_id", report.job_id)?;
    out.set_item("status", format!("{:?}", report.status))?;
    out.set_item("rows_read", report.rows_read)?;
    out.set_item("rows_written", report.rows_written)?;
    out.set_item("bytes_transferred", report.bytes_transferred)?;
    out.set_item("peak_arrow_memory_bytes", report.peak_arrow_memory_bytes)?;
    out.set_item("duration_ms", report.duration_ms)?;
    Ok(out.into())
}

#[pymodule]
fn dataslip(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add_function(wrap_pyfunction!(canonical_hash, m)?)?;
    m.add_function(wrap_pyfunction!(compare_sorted_hashes, m)?)?;
    m.add_function(wrap_pyfunction!(compare_sqlite_tables, m)?)?;
    m.add_function(wrap_pyfunction!(transfer_sqlite_to_parquet, m)?)?;
    m.add_function(wrap_pyfunction!(transfer_sqlite_to_sqlite, m)?)?;
    m.add_function(wrap_pyfunction!(inspect_sqlite, m)?)?;
    m.add_function(wrap_pyfunction!(sqlite, m)?)?;
    m.add_function(wrap_pyfunction!(parquet, m)?)?;
    m.add_function(wrap_pyfunction!(csv, m)?)?;
    m.add_function(wrap_pyfunction!(ndjson, m)?)?;
    m.add_function(wrap_pyfunction!(postgres, m)?)?;
    m.add_function(wrap_pyfunction!(transfer, m)?)?;
    Ok(())
}
