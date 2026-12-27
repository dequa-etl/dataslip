use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Parser, Subcommand};
use dataslip_compare::{
    canonical_row_hash, compare_tier1_or_diff, encode_composite_key, Fingerprint, KeyHash,
};
use dataslip_connectors::{
    parse_cast_type, CsvConnector, NdjsonConnector, ParquetCompression, ParquetConnector,
    PostgresConnector, RenameCastSource, SqliteConnector,
};
use dataslip_core::{
    resolve_column_matches, AutoMatchMode, CheckpointStore, DataslipError, EnvSecretProvider,
    EpochTransformSpec, FilterPredicate, SchemaEvolutionPolicy, SecretProvider, SinkConnector,
    SnapshotConsistency, SourceConnector, SqliteCheckpointStore, TableRef, TransferEngine,
    TransferRequest, WriteMode,
};
use serde::Deserialize;
use tokio_util::sync::CancellationToken;

const STAGING_TABLE_PREFIX: &str = "_dataslip_stage_";

#[derive(Debug, Parser)]
#[command(name = "dataslip", version, about = "Unified Rust Data-Plane SDK CLI")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Execute a full or incremental data transfer
    Transfer {
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        resume: Option<String>,
        #[arg(long)]
        force_restart: bool,
        #[arg(long)]
        job_id: Option<String>,
        #[arg(long)]
        create_table: bool,
        #[arg(long)]
        allow_partial_ddl: bool,
        #[arg(long)]
        dry_run: bool,
        #[arg(long)]
        limit: Option<u64>,
        #[arg(long)]
        auto_approve_mapping: bool,
        #[arg(long, default_value_t = 512)]
        max_arrow_memory_mb: usize,
    },
    /// Inspect connector capabilities and schema auto-matching
    Inspect {
        #[arg(long)]
        source_env: Option<String>,
        #[arg(long)]
        target_env: Option<String>,
        #[arg(long)]
        source_path: Option<PathBuf>,
        #[arg(long)]
        target_path: Option<PathBuf>,
        #[arg(long)]
        table: String,
        #[arg(long)]
        target_table: Option<String>,
        #[arg(long, default_value = "normalized")]
        auto_match: String,
    },
    /// Check checkpoint status for a job
    Status {
        #[arg(long)]
        checkpoint: PathBuf,
        #[arg(long)]
        job: String,
    },
    /// Remove orphaned staging tables from stale jobs
    Cleanup {
        #[arg(long)]
        checkpoint: PathBuf,
        #[arg(long, default_value_t = 3_600_000)]
        stale_after_ms: i64,
        /// Actually drop stale `_dataslip_stage_*` tables from `--target-path`
        #[arg(long)]
        apply: bool,
        /// Target SQLite database path containing stale staging tables (required with --apply)
        #[arg(long)]
        target_path: Option<PathBuf>,
    },
    /// Compare two SQLite tables using Tier 1 fingerprint + Tier 3 sorted merge-join diff
    Compare {
        #[arg(long)]
        source_path: PathBuf,
        #[arg(long)]
        target_path: PathBuf,
        #[arg(long)]
        source_table: String,
        #[arg(long)]
        target_table: Option<String>,
        #[arg(long, value_delimiter = ',')]
        keys: Vec<String>,
        #[arg(long, value_delimiter = ',')]
        columns: Vec<String>,
        /// Exit with code 1 if any drift (mismatch or missing rows) is detected
        #[arg(long)]
        fail_on_drift: bool,
    },
}

#[derive(Debug, Deserialize)]
struct EndpointSpec {
    connector: String,
    path: Option<PathBuf>,
    uri_env: Option<String>,
    table: String,
    schema: Option<String>,
    #[serde(default)]
    include_columns: Vec<String>,
    #[serde(default)]
    exclude_columns: Vec<String>,
    #[serde(default)]
    filters: Vec<FilterPredicate>,
    #[serde(default)]
    create_if_missing: bool,
}

#[derive(Debug, Default, Deserialize)]
struct RuntimeSpec {
    batch_target_rows: Option<usize>,
    read_parallelism: Option<u16>,
    max_retries: Option<u32>,
    base_backoff_ms: Option<u64>,
    max_backoff_ms: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct IncrementalSpec {
    watermark_columns: Vec<dataslip_core::WatermarkColumn>,
    #[serde(default)]
    lookback_seconds: u64,
    #[serde(default)]
    allow_nullable_watermark: bool,
    previous_job_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct CheckpointSpec {
    path: PathBuf,
}

#[derive(Debug, Deserialize)]
struct WriteSpec {
    mode: WriteMode,
}

#[derive(Debug, Default, Deserialize)]
struct SchemaSpec {
    #[serde(default)]
    transforms: BTreeMap<String, EpochTransformSpec>,
    #[serde(default)]
    rename: BTreeMap<String, String>,
    #[serde(default)]
    cast: BTreeMap<String, String>,
}

#[derive(Debug, Deserialize)]
struct JobYaml {
    job: String,
    source: EndpointSpec,
    target: EndpointSpec,
    write: WriteSpec,
    checkpoint: CheckpointSpec,
    #[serde(default)]
    schema: Option<SchemaSpec>,
    #[serde(default)]
    runtime: Option<RuntimeSpec>,
    #[serde(default)]
    incremental: Option<IncrementalSpec>,
}

fn quote_sqlite_ident(id: &str) -> String {
    format!("\"{}\"", id.replace('"', "\"\""))
}

fn sqlite_row_count(path: &PathBuf, table: &str) -> Result<u64, DataslipError> {
    let conn = rusqlite::Connection::open(path).map_err(|e| DataslipError::Io(e.to_string()))?;
    let sql = format!("SELECT COUNT(*) FROM {}", quote_sqlite_ident(table));
    let count: i64 = conn
        .query_row(&sql, [], |r| r.get(0))
        .map_err(|e| DataslipError::Io(e.to_string()))?;
    Ok(count.max(0) as u64)
}

fn sqlite_value_to_string(
    v: rusqlite::types::ValueRef<'_>,
) -> Result<Option<String>, DataslipError> {
    match v {
        rusqlite::types::ValueRef::Null => Ok(None),
        rusqlite::types::ValueRef::Integer(n) => Ok(Some(n.to_string())),
        rusqlite::types::ValueRef::Real(f) => Ok(Some(f.to_string())),
        rusqlite::types::ValueRef::Text(b) => Ok(Some(
            std::str::from_utf8(b)
                .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?
                .to_string(),
        )),
        rusqlite::types::ValueRef::Blob(b) => Ok(Some(format!("{b:?}"))),
    }
}

/// Tier 1 O(1)-memory streaming fingerprint over a SQLite table (no `Vec<KeyHash>` allocation).
fn sqlite_streaming_fingerprint(
    path: &PathBuf,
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
    while let Some(row) = rows.next().map_err(|e| DataslipError::Io(e.to_string()))? {
        let mut hash_strs: Vec<Option<String>> = Vec::with_capacity(select_cols.len());
        for i in 0..select_cols.len() {
            let v = row
                .get_ref(i)
                .map_err(|e| DataslipError::Io(e.to_string()))?;
            hash_strs.push(sqlite_value_to_string(v)?);
        }
        let refs: Vec<Option<&str>> = hash_strs.iter().map(|s| s.as_deref()).collect();
        let (hi64, lo64) = canonical_row_hash(&refs);
        fp.add_row_hash(hi64, lo64);
    }
    Ok(fp)
}

fn sqlite_load_key_hashes(
    path: &PathBuf,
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
        let mut hash_strs: Vec<Option<String>> = Vec::with_capacity(select_cols.len());
        for i in 0..select_cols.len() {
            let v = row
                .get_ref(i)
                .map_err(|e| DataslipError::Io(e.to_string()))?;
            hash_strs.push(sqlite_value_to_string(v)?);
        }
        let key_refs: Vec<Option<&str>> = hash_strs[..keys.len()]
            .iter()
            .map(|s| s.as_deref())
            .collect();
        let all_refs: Vec<Option<&str>> = hash_strs.iter().map(|s| s.as_deref()).collect();
        let (hi64, lo64) = canonical_row_hash(&all_refs);
        fp.add_row_hash(hi64, lo64);
        out.push(KeyHash {
            key: encode_composite_key(&key_refs),
            hi64,
            lo64,
        });
    }
    // Sort lexicographically to match `merge_join_diff` (`s.key.cmp(&t.key)`).
    out.sort_by(|a, b| a.key.cmp(&b.key));
    Ok((fp, out))
}

fn compare_sqlite_tables_cli(
    source_path: &PathBuf,
    target_path: &PathBuf,
    source_table: &str,
    target_table: &str,
    keys: &[String],
    columns: &[String],
) -> Result<
    (
        dataslip_compare::CompareReport,
        Vec<dataslip_compare::DiffRecord>,
    ),
    DataslipError,
> {
    // Tier 1 pushdown: check row counts first before scanning full key hashes into memory.
    let src_count = sqlite_row_count(source_path, source_table)?;
    let tgt_count = sqlite_row_count(target_path, target_table)?;

    if src_count == tgt_count {
        let src_fp = sqlite_streaming_fingerprint(source_path, source_table, keys, columns)?;
        let tgt_fp = sqlite_streaming_fingerprint(target_path, target_table, keys, columns)?;
        if src_fp == tgt_fp {
            let report = compare_tier1_or_diff(
                src_fp,
                tgt_fp,
                Vec::<KeyHash>::new,
                Vec::<KeyHash>::new,
                |_| {},
            );
            return Ok((report, Vec::new()));
        }
    }

    // Tier 3 fallback: load sorted (key, hash) streams and run merge-join diff.
    let (src_fp, src_kh) = sqlite_load_key_hashes(source_path, source_table, keys, columns)?;
    let (tgt_fp, tgt_kh) = sqlite_load_key_hashes(target_path, target_table, keys, columns)?;
    let mut diffs = Vec::new();
    let report = compare_tier1_or_diff(src_fp, tgt_fp, || src_kh, || tgt_kh, |d| diffs.push(d));
    let sample_diffs = diffs.into_iter().take(25).collect();
    Ok((report, sample_diffs))
}

fn is_valid_staging_table_name(name: &str) -> bool {
    name.starts_with(STAGING_TABLE_PREFIX)
        && name.len() > STAGING_TABLE_PREFIX.len()
        && !name.contains('\0')
}

async fn execute_cleanup(
    checkpoint: &std::path::Path,
    stale_after_ms: i64,
    apply: bool,
    target_path: Option<&PathBuf>,
) -> Result<serde_json::Value, DataslipError> {
    if apply && target_path.is_none() {
        return Err(DataslipError::ConfigInvalid(
            "cleanup --apply requires --target-path <sqlite_db>".into(),
        ));
    }

    let ckpt = SqliteCheckpointStore::open(checkpoint)?;
    let cutoff = dataslip_core::now_epoch_ms().saturating_sub(stale_after_ms);
    let stale = ckpt.find_stale_staging_tables(cutoff).await?;

    let mut stale_tables = Vec::with_capacity(stale.len());
    let mut dropped = Vec::new();
    let mut skipped = Vec::new();

    let conn = if apply {
        let p = target_path.expect("checked above");
        Some(rusqlite::Connection::open(p).map_err(|e| DataslipError::Io(e.to_string()))?)
    } else {
        None
    };

    for (job_id, table) in stale {
        let eligible = is_valid_staging_table_name(&table);
        stale_tables.push(serde_json::json!({
            "job_id": job_id,
            "table": table,
            "eligible": eligible,
        }));

        if !eligible {
            skipped.push(serde_json::json!({
                "job_id": job_id,
                "table": table,
                "reason": "table name does not satisfy strict '_dataslip_stage_' prefix check",
            }));
            continue;
        }

        if let Some(ref c) = conn {
            let sql = format!("DROP TABLE IF EXISTS {}", quote_sqlite_ident(&table));
            c.execute(&sql, [])
                .map_err(|e| DataslipError::Io(e.to_string()))?;
            ckpt.clear_active_staging_table(&job_id).await?;
            dropped.push(serde_json::json!({
                "job_id": job_id,
                "table": table,
            }));
        }
    }

    Ok(serde_json::json!({
        "dry_run": !apply,
        "cutoff_epoch_ms": cutoff,
        "stale_tables": stale_tables,
        "dropped": dropped,
        "skipped": skipped,
    }))
}

fn build_source(spec: &EndpointSpec) -> Result<Arc<dyn SourceConnector>, DataslipError> {
    match spec.connector.as_str() {
        "sqlite" => {
            let p = spec.path.as_ref().ok_or_else(|| {
                DataslipError::ConfigInvalid("sqlite source requires 'path'".into())
            })?;
            Ok(Arc::new(SqliteConnector::new("source", p)))
        }
        "parquet" => {
            let p = spec.path.as_ref().ok_or_else(|| {
                DataslipError::ConfigInvalid("parquet source requires 'path'".into())
            })?;
            Ok(Arc::new(ParquetConnector::new(
                "source",
                p,
                ParquetCompression::Zstd,
            )))
        }
        "csv" => {
            let p = spec
                .path
                .as_ref()
                .ok_or_else(|| DataslipError::ConfigInvalid("csv source requires 'path'".into()))?;
            Ok(Arc::new(CsvConnector::new("source", p)))
        }
        "ndjson" | "json" => {
            let p = spec.path.as_ref().ok_or_else(|| {
                DataslipError::ConfigInvalid("ndjson source requires 'path'".into())
            })?;
            Ok(Arc::new(NdjsonConnector::new("source", p)))
        }
        "postgres" => {
            let env = spec.uri_env.as_deref().ok_or_else(|| {
                DataslipError::ConfigInvalid("postgres source requires 'uri_env'".into())
            })?;
            let uri = EnvSecretProvider.get_secret(env)?;
            Ok(Arc::new(PostgresConnector::new("source", uri)))
        }
        other => Err(DataslipError::CapabilityUnsupported(format!(
            "unsupported source connector '{other}'"
        ))),
    }
}

fn build_sink(spec: &EndpointSpec) -> Result<Arc<dyn SinkConnector>, DataslipError> {
    match spec.connector.as_str() {
        "sqlite" => {
            let p = spec.path.as_ref().ok_or_else(|| {
                DataslipError::ConfigInvalid("sqlite target requires 'path'".into())
            })?;
            Ok(Arc::new(SqliteConnector::new("target", p)))
        }
        "parquet" => {
            let p = spec.path.as_ref().ok_or_else(|| {
                DataslipError::ConfigInvalid("parquet target requires 'path'".into())
            })?;
            Ok(Arc::new(ParquetConnector::new(
                "target",
                p,
                ParquetCompression::Zstd,
            )))
        }
        "csv" => {
            let p = spec
                .path
                .as_ref()
                .ok_or_else(|| DataslipError::ConfigInvalid("csv target requires 'path'".into()))?;
            Ok(Arc::new(CsvConnector::new("target", p)))
        }
        "ndjson" | "json" => {
            let p = spec.path.as_ref().ok_or_else(|| {
                DataslipError::ConfigInvalid("ndjson target requires 'path'".into())
            })?;
            Ok(Arc::new(NdjsonConnector::new("target", p)))
        }
        "postgres" => {
            let env = spec.uri_env.as_deref().ok_or_else(|| {
                DataslipError::ConfigInvalid("postgres target requires 'uri_env'".into())
            })?;
            let uri = EnvSecretProvider.get_secret(env)?;
            Ok(Arc::new(PostgresConnector::new("target", uri)))
        }
        other => Err(DataslipError::CapabilityUnsupported(format!(
            "unsupported target connector '{other}'"
        ))),
    }
}

fn report_has_drift(report: &dataslip_compare::CompareReport) -> bool {
    report.value_mismatches > 0 || report.missing_in_source > 0 || report.missing_in_target > 0
}

async fn run(cli: Cli) -> Result<ExitCode, DataslipError> {
    match cli.command {
        Commands::Transfer {
            config,
            resume,
            force_restart,
            job_id,
            create_table,
            allow_partial_ddl,
            dry_run,
            limit,
            auto_approve_mapping,
            max_arrow_memory_mb,
        } => {
            if force_restart && resume.is_some() {
                return Err(DataslipError::ConfigInvalid(
                    "--force-restart cannot be combined with --resume".into(),
                ));
            }
            let raw = std::fs::read_to_string(&config)
                .map_err(|e| DataslipError::ConfigInvalid(format!("read config failed: {e}")))?;
            let spec: JobYaml = serde_yaml::from_str(&raw)
                .map_err(|e| DataslipError::ConfigInvalid(format!("invalid yaml: {e}")))?;

            let transforms = spec
                .schema
                .as_ref()
                .map(|s| s.transforms.clone())
                .unwrap_or_default();
            let runtime = spec.runtime.unwrap_or_default();
            let retry_policy = dataslip_core::RetryPolicy {
                max_retries: runtime.max_retries.unwrap_or(3),
                base_backoff_ms: runtime.base_backoff_ms.unwrap_or(50),
                max_backoff_ms: runtime.max_backoff_ms.unwrap_or(5_000),
            };

            let mut source = build_source(&spec.source)?;
            let sink = build_sink(&spec.target)?;
            let ckpt = Arc::new(SqliteCheckpointStore::open(&spec.checkpoint.path)?);
            let engine = TransferEngine::new(ckpt);

            let rename_map = spec
                .schema
                .as_ref()
                .map(|s| s.rename.clone())
                .unwrap_or_default();
            let mut cast_map = BTreeMap::new();
            if let Some(ref sc) = spec.schema {
                for (col, ty_str) in &sc.cast {
                    cast_map.insert(col.clone(), parse_cast_type(ty_str)?);
                }
            }
            if !rename_map.is_empty() || !cast_map.is_empty() {
                source = Arc::new(RenameCastSource::new(source, rename_map.clone(), cast_map));
            }

            let src_table_ref = TableRef {
                catalog: None,
                schema: spec.source.schema,
                name: spec.source.table,
            };
            let tgt_table_ref = TableRef {
                catalog: None,
                schema: spec.target.schema,
                name: spec.target.table,
            };

            let include_columns = if !spec.source.exclude_columns.is_empty() {
                let base_cols = if spec.source.include_columns.is_empty() {
                    source
                        .describe_table(&src_table_ref)
                        .await?
                        .columns
                        .into_iter()
                        .map(|c| c.name)
                        .collect::<Vec<_>>()
                } else {
                    spec.source
                        .include_columns
                        .into_iter()
                        .map(|c| rename_map.get(&c).cloned().unwrap_or(c))
                        .collect()
                };
                base_cols
                    .into_iter()
                    .filter(|c| !spec.source.exclude_columns.iter().any(|ex| ex == c))
                    .collect()
            } else {
                spec.source
                    .include_columns
                    .into_iter()
                    .map(|c| rename_map.get(&c).cloned().unwrap_or(c))
                    .collect()
            };

            if auto_approve_mapping {
                if let (Ok(src_schema), Ok(tgt_schema)) = (
                    source.describe_table(&src_table_ref).await,
                    sink.describe_table(&tgt_table_ref).await,
                ) {
                    let _plan = resolve_column_matches(
                        &src_schema,
                        &tgt_schema,
                        AutoMatchMode::Normalized,
                        0.85,
                        &std::collections::BTreeMap::new(),
                    )?;
                }
            }

            let effective_job_id = if force_restart { None } else { job_id };

            let mut req = TransferRequest {
                pipeline_name: spec.job,
                job_id: effective_job_id,
                source_table: src_table_ref,
                target_table: tgt_table_ref,
                include_columns,
                filters: spec.source.filters,
                write_mode: spec.write.mode,
                schema_evolution: SchemaEvolutionPolicy::Strict,
                snapshot_consistency: SnapshotConsistency::BestEffort,
                create_if_missing: create_table || spec.target.create_if_missing,
                allow_partial_ddl,
                dry_run,
                row_limit: limit,
                max_arrow_memory_bytes: max_arrow_memory_mb * 1024 * 1024,
                transforms,
                retry_policy,
                ..Default::default()
            };
            if let Some(batch_rows) = runtime.batch_target_rows {
                req.batch_target_rows = batch_rows.max(1);
            }
            if let Some(read_par) = runtime.read_parallelism {
                req.read_parallelism = read_par.max(1);
            }

            let cancel = CancellationToken::new();
            let cancel_sig = cancel.clone();
            tokio::spawn(async move {
                #[cfg(unix)]
                {
                    use tokio::signal::unix::{signal, SignalKind};
                    let mut sigterm = signal(SignalKind::terminate()).ok();
                    tokio::select! {
                        _ = tokio::signal::ctrl_c() => {}
                        _ = async {
                            if let Some(ref mut s) = sigterm {
                                s.recv().await;
                            } else {
                                std::future::pending::<()>().await;
                            }
                        } => {}
                    }
                }
                #[cfg(not(unix))]
                {
                    let _ = tokio::signal::ctrl_c().await;
                }
                cancel_sig.cancel();
            });

            let report = match (resume, spec.incremental) {
                (Some(resume_id), _) => {
                    engine
                        .resume_full_load(source, sink, &req, &resume_id, cancel)
                        .await?
                }
                (None, Some(inc)) => {
                    engine
                        .execute_incremental(
                            source,
                            sink,
                            &req,
                            &inc.watermark_columns,
                            inc.lookback_seconds,
                            inc.allow_nullable_watermark,
                            inc.previous_job_id.as_deref(),
                            cancel,
                        )
                        .await?
                }
                (None, None) => engine.execute_full_load(source, sink, &req, cancel).await?,
            };
            println!(
                "{}",
                serde_json::to_string_pretty(&report)
                    .map_err(|e| DataslipError::Io(e.to_string()))?
            );
            Ok(ExitCode::SUCCESS)
        }
        Commands::Status { checkpoint, job } => {
            let ckpt = SqliteCheckpointStore::open(&checkpoint)?;
            let rec = ckpt
                .load_job(&job)
                .await?
                .ok_or_else(|| DataslipError::ConfigInvalid(format!("job '{job}' not found")))?;
            println!(
                "{}",
                serde_json::to_string_pretty(&rec).map_err(|e| DataslipError::Io(e.to_string()))?
            );
            Ok(ExitCode::SUCCESS)
        }
        Commands::Cleanup {
            checkpoint,
            stale_after_ms,
            apply,
            target_path,
        } => {
            let out =
                execute_cleanup(&checkpoint, stale_after_ms, apply, target_path.as_ref()).await?;
            println!(
                "{}",
                serde_json::to_string_pretty(&out).map_err(|e| DataslipError::Io(e.to_string()))?
            );
            Ok(ExitCode::SUCCESS)
        }
        Commands::Inspect {
            source_env,
            target_env,
            source_path,
            target_path,
            table,
            target_table,
            auto_match,
        } => {
            let mode = match auto_match.to_ascii_lowercase().as_str() {
                "exact" => AutoMatchMode::Exact,
                "normalized" => AutoMatchMode::Normalized,
                "synonyms" => AutoMatchMode::Synonyms,
                "fuzzy" => AutoMatchMode::Fuzzy,
                other => {
                    return Err(DataslipError::ConfigInvalid(format!(
                    "invalid auto_match mode '{other}' (expected exact|normalized|synonyms|fuzzy)"
                )))
                }
            };

            let src_conn: Arc<dyn SourceConnector> = if let Some(p) = source_path {
                match p
                    .extension()
                    .and_then(|e| e.to_str())
                    .map(|s| s.to_ascii_lowercase())
                    .as_deref()
                {
                    Some("parquet") => {
                        Arc::new(ParquetConnector::new("source", p, ParquetCompression::Zstd))
                    }
                    Some("csv") => Arc::new(CsvConnector::new("source", p)),
                    Some("ndjson") | Some("json") => Arc::new(NdjsonConnector::new("source", p)),
                    _ => Arc::new(SqliteConnector::new("source", p)),
                }
            } else if let Some(env) = source_env {
                let uri = EnvSecretProvider.get_secret(&env)?;
                Arc::new(PostgresConnector::new("source", uri))
            } else {
                return Err(DataslipError::ConfigInvalid(
                    "inspect requires --source-path or --source-env".into(),
                ));
            };

            let tgt_conn: Arc<dyn SourceConnector> = if let Some(p) = target_path {
                match p
                    .extension()
                    .and_then(|e| e.to_str())
                    .map(|s| s.to_ascii_lowercase())
                    .as_deref()
                {
                    Some("parquet") => {
                        Arc::new(ParquetConnector::new("target", p, ParquetCompression::Zstd))
                    }
                    Some("csv") => Arc::new(CsvConnector::new("target", p)),
                    Some("ndjson") | Some("json") => Arc::new(NdjsonConnector::new("target", p)),
                    _ => Arc::new(SqliteConnector::new("target", p)),
                }
            } else if let Some(env) = target_env {
                let uri = EnvSecretProvider.get_secret(&env)?;
                Arc::new(PostgresConnector::new("target", uri))
            } else {
                return Err(DataslipError::ConfigInvalid(
                    "inspect requires --target-path or --target-env".into(),
                ));
            };

            let src_tbl = TableRef {
                catalog: None,
                schema: None,
                name: table.clone(),
            };
            let tgt_tbl = TableRef {
                catalog: None,
                schema: None,
                name: target_table.unwrap_or(table),
            };
            let src_schema = src_conn.describe_table(&src_tbl).await?;
            let tgt_schema = tgt_conn.describe_table(&tgt_tbl).await?;
            let plan = resolve_column_matches(
                &src_schema,
                &tgt_schema,
                mode,
                0.90,
                &std::collections::BTreeMap::new(),
            )?;

            let out = serde_json::json!({
                "source_capabilities": src_conn.capabilities(),
                "target_capabilities": tgt_conn.capabilities(),
                "match_plan": plan,
            });
            println!(
                "{}",
                serde_json::to_string_pretty(&out).map_err(|e| DataslipError::Io(e.to_string()))?
            );
            Ok(ExitCode::SUCCESS)
        }
        Commands::Compare {
            source_path,
            target_path,
            source_table,
            target_table,
            keys,
            columns,
            fail_on_drift,
        } => {
            if keys.is_empty() {
                return Err(DataslipError::ConfigInvalid(
                    "compare requires at least one key column via --keys".into(),
                ));
            }
            let tgt_table = target_table.unwrap_or_else(|| source_table.clone());
            let (report, sample_diffs) = compare_sqlite_tables_cli(
                &source_path,
                &target_path,
                &source_table,
                &tgt_table,
                &keys,
                &columns,
            )?;
            let drifted = report_has_drift(&report);
            let out = serde_json::json!({
                "report": report,
                "sample_diffs": sample_diffs,
            });
            println!(
                "{}",
                serde_json::to_string_pretty(&out).map_err(|e| DataslipError::Io(e.to_string()))?
            );
            if fail_on_drift && drifted {
                Ok(ExitCode::from(1))
            } else {
                Ok(ExitCode::SUCCESS)
            }
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli).await {
        Ok(code) => code,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::from(err.exit_code())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cli_parses_all_subcommands() {
        let transfer = Cli::try_parse_from([
            "dataslip",
            "transfer",
            "--config",
            "job.yaml",
            "--resume",
            "j1",
            "--dry-run",
            "--limit",
            "100",
            "--auto-approve-mapping",
            "--max-arrow-memory-mb",
            "256",
        ])
        .expect("parse transfer");
        assert!(matches!(transfer.command, Commands::Transfer { .. }));

        let inspect = Cli::try_parse_from([
            "dataslip",
            "inspect",
            "--source-env",
            "SRC_URI",
            "--target-env",
            "TGT_URI",
            "--table",
            "public.orders",
            "--auto-match",
            "fuzzy",
        ])
        .expect("parse inspect");
        assert!(matches!(inspect.command, Commands::Inspect { .. }));

        let status = Cli::try_parse_from([
            "dataslip",
            "status",
            "--checkpoint",
            "state.db",
            "--job",
            "j1",
        ])
        .expect("parse status");
        assert!(matches!(status.command, Commands::Status { .. }));

        let cleanup = Cli::try_parse_from([
            "dataslip",
            "cleanup",
            "--checkpoint",
            "state.db",
            "--apply",
            "--target-path",
            "target.db",
        ])
        .expect("parse cleanup");
        assert!(matches!(
            cleanup.command,
            Commands::Cleanup {
                apply: true,
                target_path: Some(_),
                ..
            }
        ));

        let compare = Cli::try_parse_from([
            "dataslip",
            "compare",
            "--source-path",
            "src.db",
            "--target-path",
            "tgt.db",
            "--source-table",
            "orders",
            "--keys",
            "id",
            "--columns",
            "amount,status",
        ])
        .expect("parse compare");
        assert!(matches!(compare.command, Commands::Compare { .. }));
    }

    #[test]
    fn test_yaml_config_parsing() {
        let yaml = r#"
job: orders_sync
source:
  connector: sqlite
  path: ./data/source.db
  table: orders
  include_columns:
    - order_id
    - created_ts
    - amount
  filters:
    - column: is_active
      op: Eq
      value: 1
target:
  connector: parquet
  path: ./out/orders.parquet
  table: orders.parquet
  create_if_missing: true
write:
  mode: TruncateLoad
checkpoint:
  path: ./dataslip_state.db
schema:
  transforms:
    created_ts:
      target_name: created_at
      from: Seconds
      to: TimestampMicrosUtc
"#;
        let parsed: JobYaml = serde_yaml::from_str(yaml).expect("valid JobYaml");
        assert_eq!(parsed.job, "orders_sync");
        assert_eq!(parsed.source.connector, "sqlite");
        assert_eq!(parsed.source.include_columns.len(), 3);
        assert_eq!(parsed.source.filters.len(), 1);
        assert!(parsed.target.create_if_missing);
        assert_eq!(parsed.write.mode, WriteMode::TruncateLoad);
        let transforms = parsed.schema.expect("schema section").transforms;
        assert!(transforms.contains_key("created_ts"));

        let bad_yaml = "job: missing_fields";
        assert!(serde_yaml::from_str::<JobYaml>(bad_yaml).is_err());
    }

    #[test]
    fn test_example_yaml_files_parse() {
        let examples_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("..")
            .join("examples");
        let parquet_raw = std::fs::read_to_string(examples_dir.join("sqlite_to_parquet.yaml"))
            .expect("read sqlite_to_parquet.yaml");
        let parsed_parquet: JobYaml =
            serde_yaml::from_str(&parquet_raw).expect("parse sqlite_to_parquet.yaml");
        assert_eq!(parsed_parquet.job, "orders_export");

        let sqlite_raw = std::fs::read_to_string(examples_dir.join("sqlite_to_sqlite.yaml"))
            .expect("read sqlite_to_sqlite.yaml");
        let parsed_sqlite: JobYaml =
            serde_yaml::from_str(&sqlite_raw).expect("parse sqlite_to_sqlite.yaml");
        assert_eq!(parsed_sqlite.job, "orders_sync_sqlite");
    }

    #[test]
    fn test_staging_table_prefix_guard() {
        assert!(is_valid_staging_table_name("_dataslip_stage_abc123"));
        assert!(!is_valid_staging_table_name("_dataslip_stage_"));
        assert!(!is_valid_staging_table_name("orders"));
        assert!(!is_valid_staging_table_name("my_dataslip_stage_tbl"));
        assert!(!is_valid_staging_table_name("_dataslip_stage_bad\0name"));
    }

    #[test]
    fn test_composite_key_encoding_is_collision_free() {
        let k1 = encode_composite_key(&[Some("a|b"), Some("c")]);
        let k2 = encode_composite_key(&[Some("a"), Some("b|c")]);
        assert_ne!(k1, k2);
        let k_null = encode_composite_key(&[None, Some("x")]);
        let k_empty = encode_composite_key(&[Some(""), Some("x")]);
        assert_ne!(k_null, k_empty);
    }

    #[test]
    fn test_compare_sqlite_tables_tier1_short_circuit_and_diff() {
        let base = std::env::temp_dir().join(format!(
            "dataslip_cli_compare_test_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&base).expect("mkdir");
        let src_path = base.join("src.db");
        let tgt_path = base.join("tgt.db");

        {
            let src = rusqlite::Connection::open(&src_path).expect("open src");
            src.execute_batch(
                "CREATE TABLE items (k1 TEXT, k2 TEXT, val TEXT);
                 INSERT INTO items VALUES ('a|b', 'c', '1'), ('a', 'b|c', '2');",
            )
            .expect("seed src");
            let tgt = rusqlite::Connection::open(&tgt_path).expect("open tgt");
            tgt.execute_batch(
                "CREATE TABLE items (k1 TEXT, k2 TEXT, val TEXT);
                 INSERT INTO items VALUES ('a', 'b|c', '2'), ('a|b', 'c', '1');",
            )
            .expect("seed tgt");
        }

        let keys = vec!["k1".to_string(), "k2".to_string()];
        let cols = vec!["val".to_string()];

        let (report, diffs) =
            compare_sqlite_tables_cli(&src_path, &tgt_path, "items", "items", &keys, &cols)
                .expect("tier1 compare");
        assert!(report.short_circuited_tier1);
        assert_eq!(report.matched_rows, 2);
        assert_eq!(report.rows_transferred, 0);
        assert!(diffs.is_empty());

        // Mutate one row and verify Tier 3 fallback catches the mismatch cleanly
        {
            let tgt = rusqlite::Connection::open(&tgt_path).expect("reopen tgt");
            tgt.execute("UPDATE items SET val = '99' WHERE k1 = 'a|b'", [])
                .expect("mutate");
        }
        let (report2, diffs2) =
            compare_sqlite_tables_cli(&src_path, &tgt_path, "items", "items", &keys, &cols)
                .expect("tier3 compare");
        assert!(!report2.short_circuited_tier1);
        assert_eq!(report2.value_mismatches, 1);
        assert_eq!(diffs2.len(), 1);

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn test_cleanup_dry_run_and_apply_respects_prefix_guard() {
        let base = std::env::temp_dir().join(format!(
            "dataslip_cli_cleanup_test_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&base).expect("mkdir");
        let ckpt_path = base.join("ckpt.db");
        let target_path = base.join("target.db");

        // Seed target DB with a real table, a stale staging table, and a LIKE-wildcard lookalike
        {
            let conn = rusqlite::Connection::open(&target_path).expect("open target");
            conn.execute_batch(
                "CREATE TABLE orders (id INTEGER PRIMARY KEY);
                 CREATE TABLE xdcs_stage_fake (id INTEGER);
                 CREATE TABLE _dataslip_stage_old_job (id INTEGER);",
            )
            .expect("seed target");
        }

        // Seed checkpoint DB with stale jobs: one valid staging table, one LIKE-wildcard lookalike
        {
            let ckpt = SqliteCheckpointStore::open(&ckpt_path).expect("open ckpt");
            let old_ts = dataslip_core::now_epoch_ms() - 10_000_000;
            ckpt.create_or_load_job(dataslip_core::JobRecord {
                checkpoint_schema_version: dataslip_core::CHECKPOINT_SCHEMA_VERSION,
                job_id: "stale_safe".into(),
                pipeline_name: "p".into(),
                source_table: "s".into(),
                target_table: "orders".into(),
                mode: "TruncateLoad".into(),
                status: dataslip_core::JobStatus::Failed,
                job_contract_hash: "h".into(),
                resolved_mapping_json: None,
                committed_watermark: None,
                upper_watermark: None,
                snapshot_epoch: None,
                active_staging_table: Some("_dataslip_stage_old_job".into()),
                heartbeat_at_epoch_ms: old_ts,
            })
            .await
            .expect("seed job 1");
            ckpt.create_or_load_job(dataslip_core::JobRecord {
                checkpoint_schema_version: dataslip_core::CHECKPOINT_SCHEMA_VERSION,
                job_id: "stale_like_spoof".into(),
                pipeline_name: "p".into(),
                source_table: "s".into(),
                target_table: "orders".into(),
                mode: "TruncateLoad".into(),
                status: dataslip_core::JobStatus::Failed,
                job_contract_hash: "h".into(),
                resolved_mapping_json: None,
                committed_watermark: None,
                upper_watermark: None,
                snapshot_epoch: None,
                active_staging_table: Some("xdcs_stage_fake".into()),
                heartbeat_at_epoch_ms: old_ts,
            })
            .await
            .expect("seed job 2");
        }

        // Dry run should NOT drop anything; wildcard spoof `xdcs_stage_fake` is already filtered out in CheckpointStore
        let dry = execute_cleanup(&ckpt_path, 1_000, false, None)
            .await
            .expect("dry run");
        assert_eq!(dry["dry_run"], true);
        assert_eq!(dry["stale_tables"].as_array().unwrap().len(), 1);
        assert_eq!(dry["stale_tables"][0]["table"], "_dataslip_stage_old_job");
        assert_eq!(dry["dropped"].as_array().unwrap().len(), 0);
        assert_eq!(dry["skipped"].as_array().unwrap().len(), 0);

        // Apply without target_path must fail with ConfigInvalid (exit code 2)
        let err = execute_cleanup(&ckpt_path, 1_000, true, None)
            .await
            .expect_err("apply without target_path must fail");
        assert_eq!(err.exit_code(), 2);

        // Apply with target_path drops ONLY `_dataslip_stage_old_job`, clears checkpoint, and preserves `orders` & `xdcs_stage_fake`
        let applied = execute_cleanup(&ckpt_path, 1_000, true, Some(&target_path))
            .await
            .expect("apply cleanup");
        assert_eq!(applied["dry_run"], false);
        assert_eq!(applied["dropped"].as_array().unwrap().len(), 1);
        assert_eq!(applied["dropped"][0]["table"], "_dataslip_stage_old_job");
        assert_eq!(applied["skipped"].as_array().unwrap().len(), 0);

        // Re-running cleanup dry-run now reports 0 stale tables because `active_staging_table` was cleared
        let after = execute_cleanup(&ckpt_path, 1_000, false, None)
            .await
            .expect("after cleanup");
        assert_eq!(after["stale_tables"].as_array().unwrap().len(), 0);

        let conn = rusqlite::Connection::open(&target_path).expect("reopen target");
        let table_names: Vec<String> = conn
            .prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
            .expect("prepare")
            .query_map([], |r| r.get(0))
            .expect("query")
            .collect::<Result<_, _>>()
            .expect("collect");
        assert_eq!(
            table_names,
            vec!["orders".to_string(), "xdcs_stage_fake".to_string()]
        );

        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn test_compare_fail_on_drift_flag_and_helper() {
        let cli = Cli::try_parse_from([
            "dataslip",
            "compare",
            "--source-path",
            "a.db",
            "--target-path",
            "b.db",
            "--source-table",
            "t",
            "--keys",
            "id",
            "--columns",
            "name",
            "--fail-on-drift",
        ])
        .expect("parse compare --fail-on-drift");
        assert!(matches!(
            cli.command,
            Commands::Compare {
                fail_on_drift: true,
                ..
            }
        ));

        let clean = dataslip_compare::CompareReport {
            total_source_rows: 10,
            total_target_rows: 10,
            matched_rows: 10,
            value_mismatches: 0,
            missing_in_source: 0,
            missing_in_target: 0,
            short_circuited_tier1: true,
            rows_transferred: 0,
        };
        assert!(!report_has_drift(&clean));

        let drifted = dataslip_compare::CompareReport {
            value_mismatches: 1,
            ..clean
        };
        assert!(report_has_drift(&drifted));
    }

    #[test]
    fn test_yaml_parses_runtime_exclude_and_incremental_fields() {
        let yaml = r#"
job: inc_orders
source:
  connector: sqlite
  path: ./data/source.db
  table: orders
  exclude_columns:
    - internal_note
target:
  connector: sqlite
  path: ./out/target.db
  table: orders
write:
  mode: Upsert
checkpoint:
  path: ./dataslip_state.db
runtime:
  batch_target_rows: 5000
  read_parallelism: 2
  max_retries: 4
  base_backoff_ms: 25
  max_backoff_ms: 1000
incremental:
  watermark_columns:
    - name: updated_at
      is_temporal: true
    - name: order_id
      is_temporal: false
  lookback_seconds: 30
  allow_nullable_watermark: false
  previous_job_id: prev_123
"#;
        let parsed: JobYaml = serde_yaml::from_str(yaml).expect("parse extended JobYaml");
        assert_eq!(parsed.source.exclude_columns, vec!["internal_note"]);
        let rt = parsed.runtime.expect("runtime present");
        assert_eq!(rt.batch_target_rows, Some(5000));
        assert_eq!(rt.read_parallelism, Some(2));
        assert_eq!(rt.max_retries, Some(4));
        assert_eq!(rt.base_backoff_ms, Some(25));
        assert_eq!(rt.max_backoff_ms, Some(1000));
        let inc = parsed.incremental.expect("incremental present");
        assert_eq!(inc.watermark_columns.len(), 2);
        assert_eq!(inc.lookback_seconds, 30);
        assert_eq!(inc.previous_job_id.as_deref(), Some("prev_123"));
    }
}
