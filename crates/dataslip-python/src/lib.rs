use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use dataslip_compare::{
    canonical_row_hash, compare_tier1_or_diff, encode_composite_key, merge_join_diff, DiffKind,
    Fingerprint, KeyHash,
};
use dataslip_connectors::{
    parse_cast_type, CsvConnector, MssqlConnector, MySqlConnector, NdjsonConnector,
    ObjectCompression, ObjectFormat, ObjectStoreConnector, ParquetCompression, ParquetConnector,
    PostgresConnector, RedisConnector, RenameCastSource, SnowflakeConnector, SqliteConnector,
};
use dataslip_core::{
    resolve_column_matches, AutoMatchMode, CheckpointStore, Connector, DataslipError,
    EnvSecretProvider, InMemoryCheckpointStore, SecretProvider, SinkConnector, SourceConnector,
    SqliteCheckpointStore, TableRef, TransferEngine, TransferRequest, WriteMode,
};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList};
use pyo3::{Bound, IntoPyObject, PyAny};
use tokio_util::sync::CancellationToken;

static TOKIO_RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();

/// Convert a `DataslipError` into a structured Python exception (D10).
///
/// Uses `PyRuntimeError` as the base (so `except RuntimeError` keeps working)
/// while attaching `exit_code`, `retryable`, and `kind` attributes so callers
/// can handle errors granularly instead of catching a flattened `PyRuntimeError`.
fn into_py_err(e: DataslipError, py: Python) -> PyErr {
    let (exit_code, retryable, kind) = match &e {
        DataslipError::TransientNetwork(_) => (1u8, true, "transient_network"),
        DataslipError::Throttled(_) => (1u8, true, "throttled"),
        DataslipError::SerializationConflict(_) => (1u8, true, "serialization_conflict"),
        DataslipError::AuthFailed(_) => (3u8, false, "auth_failed"),
        DataslipError::SchemaMismatch(_) => (2u8, false, "schema_mismatch"),
        DataslipError::CapabilityUnsupported(_) => (2u8, false, "capability_unsupported"),
        DataslipError::OversizedBatch { .. } => (1u8, false, "oversized_batch"),
        DataslipError::CheckpointCorrupt(_) => (1u8, false, "checkpoint_corrupt"),
        DataslipError::SchemaChangedOnResume { .. } => (2u8, false, "schema_changed_on_resume"),
        DataslipError::DataConstraintViolation(_) => (1u8, false, "data_constraint_violation"),
        DataslipError::EncodingViolation(_) => (1u8, false, "encoding_violation"),
        DataslipError::ConfigInvalid(_) => (2u8, false, "config_invalid"),
        DataslipError::Io(_) => (1u8, false, "io"),
        DataslipError::Cancelled(_) => (4u8, false, "cancelled"),
    };
    let msg = e.to_string();
    let py_err = PyRuntimeError::new_err(msg);
    let bound = py_err.into_pyobject(py).unwrap();
    if let Err(e) = bound.setattr("exit_code", exit_code) {
        return e;
    }
    if let Err(e) = bound.setattr("retryable", retryable) {
        return e;
    }
    if let Err(e) = bound.setattr("kind", kind) {
        return e;
    }
    PyErr::from_value(bound.into_any())
}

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
        .map_err(|e| into_py_err(e, py))?;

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
        .map_err(|e| into_py_err(e, py))?;

    let plan = resolve_column_matches(
        &src_schema,
        &tgt_schema,
        mode,
        0.90,
        &std::collections::BTreeMap::new(),
    )
    .map_err(|e| into_py_err(e, py))?;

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
        .map_err(|e| into_py_err(e, py))?;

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
        .map_err(|e| into_py_err(e, py))?;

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

    // Object storage URIs: s3://, gs://, gcs://, az://, azure://, wasbs://
    if let Some(scheme) = base
        .strip_prefix("s3://")
        .or_else(|| base.strip_prefix("gs://"))
        .or_else(|| base.strip_prefix("gcs://"))
        .or_else(|| base.strip_prefix("az://"))
        .or_else(|| base.strip_prefix("azure://"))
        .or_else(|| base.strip_prefix("wasbs://"))
    {
        // Validate it has a bucket and key
        let (_bucket, _key) = scheme.split_once('/').ok_or_else(|| {
            PyValueError::new_err(format!(
                "{role} object URI '{base}' missing bucket/key (expected s3://bucket/key)"
            ))
        })?;
        return Ok(ParsedEndpoint {
            connector: "object_store".to_string(),
            path: Some(base.to_string()),
            uri_env: None,
            schema: None,
            table: frag
                .filter(|f| !f.is_empty())
                .map(|f| f.to_string())
                .unwrap_or_else(|| scheme.to_string()),
            compression,
            include_columns: Vec::new(),
        });
    }

    // MySQL URIs: mysql://user:pass@host:3306/dbname
    if let Some(rest) = base.strip_prefix("mysql://") {
        if rest.is_empty() {
            return Err(PyValueError::new_err(format!(
                "{role} MySQL URI '{base}' missing connection details (expected mysql://user:pass@host:3306/db)"
            )));
        }
        return Ok(ParsedEndpoint {
            connector: "mysql".to_string(),
            path: Some(base.to_string()),
            uri_env: None,
            schema: None,
            table: frag
                .filter(|f| !f.is_empty())
                .map(|f| f.to_string())
                .unwrap_or_else(|| rest.to_string()),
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
        other => {
            return Err(PyValueError::new_err(format!(
            "unsupported {role} connector '{other}' (expected sqlite|parquet|csv|ndjson|object_store|mysql|postgres|redis|snowflake)"
        )))
        }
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
        "object_store" => {
            let uri = ep.path.as_deref().unwrap_or_default();
            let parsed = dataslip_connectors::object_store::parse_object_uri(uri).map_err(|e| {
                DataslipError::ConfigInvalid(format!("object_store source URI '{uri}': {e}"))
            })?;
            let key = &parsed.key;
            let format = ObjectFormat::from_key(key).ok_or_else(|| {
                DataslipError::ConfigInvalid(format!(
                    "object_store source URI '{uri}' has unrecognized file extension (expected .parquet/.csv/.ndjson)"
                ))
            })?;
            let compression = match ep.compression {
                ParquetCompression::Zstd => ObjectCompression::Zstd,
                ParquetCompression::Snappy => ObjectCompression::Snappy,
                ParquetCompression::None => ObjectCompression::None,
            };
            Ok(Arc::new(ObjectStoreConnector::new(
                "source",
                uri,
                format,
                compression,
            )?))
        }
        "mysql" => {
            let uri = ep.path.as_deref().unwrap_or_default();
            Ok(Arc::new(MySqlConnector::new("source", uri)))
        }
        "mssql" => {
            let uri = ep.path.as_deref().unwrap_or_default();
            Ok(Arc::new(MssqlConnector::new("source", uri)))
        }
        "redis" => {
            let uri = ep.path.as_deref().unwrap_or_default();
            Ok(Arc::new(RedisConnector::new("source", uri)))
        }
        "snowflake" => {
            let uri = ep.path.as_deref().unwrap_or_default();
            Ok(Arc::new(SnowflakeConnector::new("source", uri)?))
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
        "object_store" => {
            let uri = ep.path.as_deref().unwrap_or_default();
            let parsed = dataslip_connectors::object_store::parse_object_uri(uri).map_err(|e| {
                DataslipError::ConfigInvalid(format!("object_store target URI '{uri}': {e}"))
            })?;
            let key = &parsed.key;
            let format = ObjectFormat::from_key(key).ok_or_else(|| {
                DataslipError::ConfigInvalid(format!(
                    "object_store target URI '{uri}' has unrecognized file extension (expected .parquet/.csv/.ndjson)"
                ))
            })?;
            let compression = match ep.compression {
                ParquetCompression::Zstd => ObjectCompression::Zstd,
                ParquetCompression::Snappy => ObjectCompression::Snappy,
                ParquetCompression::None => ObjectCompression::None,
            };
            Ok(Arc::new(ObjectStoreConnector::new(
                "target",
                uri,
                format,
                compression,
            )?))
        }
        "mysql" => {
            let uri = ep.path.as_deref().unwrap_or_default();
            Ok(Arc::new(MySqlConnector::new("target", uri)))
        }
        "mssql" => {
            let uri = ep.path.as_deref().unwrap_or_default();
            Ok(Arc::new(MssqlConnector::new("target", uri)))
        }
        "redis" => {
            let uri = ep.path.as_deref().unwrap_or_default();
            Ok(Arc::new(RedisConnector::new("target", uri)))
        }
        "snowflake" => {
            let uri = ep.path.as_deref().unwrap_or_default();
            Ok(Arc::new(SnowflakeConnector::new("target", uri)?))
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

/// Build an S3 object storage endpoint config dict for `dataslip.transfer(...)`.
/// `path` is a full object URI such as `s3://bucket/path/to/data.parquet`.
/// The format is inferred from the file extension (.parquet, .csv, .ndjson).
#[pyfunction]
#[pyo3(signature = (path, table=None, include_columns=None))]
fn s3(
    py: Python<'_>,
    path: String,
    table: Option<String>,
    include_columns: Option<Vec<String>>,
) -> PyResult<Py<PyDict>> {
    let out = PyDict::new(py);
    out.set_item("connector", "object_store")?;
    out.set_item("path", path.clone())?;
    out.set_item("table", table.unwrap_or(path))?;
    if let Some(cols) = include_columns {
        out.set_item("include_columns", cols)?;
    }
    Ok(out.into())
}

/// Build a Google Cloud Storage endpoint config dict for `dataslip.transfer(...)`.
/// `path` is a full object URI such as `gs://bucket/path/to/data.parquet`.
#[pyfunction]
#[pyo3(signature = (path, table=None, include_columns=None))]
fn gs(
    py: Python<'_>,
    path: String,
    table: Option<String>,
    include_columns: Option<Vec<String>>,
) -> PyResult<Py<PyDict>> {
    let out = PyDict::new(py);
    out.set_item("connector", "object_store")?;
    out.set_item("path", path.clone())?;
    out.set_item("table", table.unwrap_or(path))?;
    if let Some(cols) = include_columns {
        out.set_item("include_columns", cols)?;
    }
    Ok(out.into())
}

/// Build an Azure Blob Storage endpoint config dict for `dataslip.transfer(...)`.
/// `path` is a full object URI such as `az://container/path/to/data.parquet`.
#[pyfunction]
#[pyo3(signature = (path, table=None, include_columns=None))]
fn az(
    py: Python<'_>,
    path: String,
    table: Option<String>,
    include_columns: Option<Vec<String>>,
) -> PyResult<Py<PyDict>> {
    let out = PyDict::new(py);
    out.set_item("connector", "object_store")?;
    out.set_item("path", path.clone())?;
    out.set_item("table", table.unwrap_or(path))?;
    if let Some(cols) = include_columns {
        out.set_item("include_columns", cols)?;
    }
    Ok(out.into())
}

/// Build a MySQL endpoint config dict for `dataslip.transfer(...)`.
/// `path` is a full MySQL connection URL such as `mysql://user:pass@host:3306/dbname`.
#[pyfunction]
#[pyo3(signature = (path, table=None, include_columns=None))]
fn mysql(
    py: Python<'_>,
    path: String,
    table: Option<String>,
    include_columns: Option<Vec<String>>,
) -> PyResult<Py<PyDict>> {
    let out = PyDict::new(py);
    out.set_item("connector", "mysql")?;
    out.set_item("path", path.clone())?;
    out.set_item("table", table.unwrap_or(path))?;
    if let Some(cols) = include_columns {
        out.set_item("include_columns", cols)?;
    }
    Ok(out.into())
}

/// Build an MSSQL endpoint config dict for `dataslip.transfer(...)`.
/// `path` is a full MSSQL connection URL such as `mssql://user:pass@host:1433/dbname`.
#[pyfunction]
#[pyo3(signature = (path, table=None, include_columns=None))]
fn mssql(
    py: Python<'_>,
    path: String,
    table: Option<String>,
    include_columns: Option<Vec<String>>,
) -> PyResult<Py<PyDict>> {
    let out = PyDict::new(py);
    out.set_item("connector", "mssql")?;
    out.set_item("path", path.clone())?;
    out.set_item("table", table.unwrap_or(path))?;
    if let Some(cols) = include_columns {
        out.set_item("include_columns", cols)?;
    }
    Ok(out.into())
}

/// Build a Redis endpoint config dict for `dataslip.transfer(...)`.
/// `path` is a full Redis connection URL such as `redis://user:password@host:6379/0`.
#[pyfunction]
#[pyo3(signature = (path, table=None, include_columns=None))]
fn redis(
    py: Python<'_>,
    path: String,
    table: Option<String>,
    include_columns: Option<Vec<String>>,
) -> PyResult<Py<PyDict>> {
    let out = PyDict::new(py);
    out.set_item("connector", "redis")?;
    out.set_item("path", path.clone())?;
    out.set_item("table", table.unwrap_or(path))?;
    if let Some(cols) = include_columns {
        out.set_item("include_columns", cols)?;
    }
    Ok(out.into())
}

/// Build a Snowflake endpoint config dict for `dataslip.transfer(...)`.
/// `path` is a full Snowflake connection URL such as
/// `snowflake://user@account/database?public_key=...&private_key=...`.
#[pyfunction]
#[pyo3(signature = (path, table=None, include_columns=None))]
fn snowflake(
    py: Python<'_>,
    path: String,
    table: Option<String>,
    include_columns: Option<Vec<String>>,
) -> PyResult<Py<PyDict>> {
    let out = PyDict::new(py);
    out.set_item("connector", "snowflake")?;
    out.set_item("path", path.clone())?;
    out.set_item("table", table.unwrap_or(path))?;
    if let Some(cols) = include_columns {
        out.set_item("include_columns", cols)?;
    }
    Ok(out.into())
}

/// Universal Python transfer API (no YAML needed).
/// Accepts either URI/path shorthand strings (e.g. `"./orders.csv"`, `"sqlite:///./src.db#orders"`,
/// `"env://MY_PG_URL#public.orders"`, `"s3://bucket/key.parquet"`, `"mysql://user:pass@host:3306/db"`, `"mssql://user:pass@host:1433/db"`, `"redis://host:6379/0#keys"`, `"snowflake://user@account/db?public_key=...&private_key=..."`) or dicts from
/// `dataslip.sqlite/parquet/csv/ndjson/postgres/s3/gs/az/mysql/mssql/redis/snowflake(...)`.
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
    offset=0,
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
    offset: u64,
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
            cast_map.insert(
                col,
                parse_cast_type(&ty_str).map_err(|e| PyValueError::new_err(e.to_string()))?,
            );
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
                offset,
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
        .map_err(|e| into_py_err(e, py))?;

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
    m.add_function(wrap_pyfunction!(s3, m)?)?;
    m.add_function(wrap_pyfunction!(gs, m)?)?;
    m.add_function(wrap_pyfunction!(az, m)?)?;
    m.add_function(wrap_pyfunction!(mysql, m)?)?;
    m.add_function(wrap_pyfunction!(mssql, m)?)?;
    m.add_function(wrap_pyfunction!(redis, m)?)?;
    m.add_function(wrap_pyfunction!(snowflake, m)?)?;
    m.add_function(wrap_pyfunction!(transfer, m)?)?;
    Ok(())
}
