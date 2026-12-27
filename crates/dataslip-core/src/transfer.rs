use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::checkpoint::{
    CheckpointStore, JobRecord, JobStatus, PartitionRecord, PartitionState,
    CHECKPOINT_SCHEMA_VERSION,
};
use crate::error::DataslipError;
use crate::memory::MemoryBudget;
use crate::retry::{retry_with_backoff, RetryPolicy};
use crate::schema::{job_contract_hash, SchemaEvolutionPolicy};
use crate::traits::{
    resolve_delivery_guarantee, FilterOp, FilterPredicate, JobOutcome, PrepareTargetRequest,
    ReadPartitionRequest, ReadPlanRequest, SinkConnector, SnapshotConsistency, SourceConnector,
    TableRef, TransferReport, WriteMode,
};
use crate::transforms::{
    apply_batch_transforms, resolve_transformed_schema, validate_transform_target_column,
    EpochTransformSpec,
};
use crate::watermark::{
    validate_watermark_config, WatermarkColumn, WatermarkScalar, WatermarkValue,
};

fn watermark_scalar_to_json(scalar: &WatermarkScalar) -> Option<serde_json::Value> {
    match scalar {
        WatermarkScalar::Int(n) => Some(serde_json::json!(n)),
        WatermarkScalar::UInt(u) => Some(serde_json::json!(u)),
        WatermarkScalar::TimestampMicros(t) => Some(serde_json::json!(t)),
        WatermarkScalar::TimestampNanos(t) => Some(serde_json::json!(t)),
        WatermarkScalar::Text(s) => Some(serde_json::json!(s)),
        WatermarkScalar::Null => None,
    }
}

/// Applies `lookback_seconds` to the leading temporal watermark scalar and resets
/// tie-breaker columns to `Null` so no earlier rows in the lookback window are skipped.
pub fn apply_watermark_lookback(
    prev: &WatermarkValue,
    lookback_seconds: u64,
) -> (WatermarkValue, bool) {
    if lookback_seconds == 0 || prev.values.is_empty() {
        return (prev.clone(), false);
    }
    let adjusted_lead = match &prev.values[0] {
        WatermarkScalar::TimestampMicros(t) => {
            let delta = (lookback_seconds as i64).saturating_mul(1_000_000);
            Some(WatermarkScalar::TimestampMicros(t.saturating_sub(delta)))
        }
        WatermarkScalar::TimestampNanos(t) => {
            let delta = (lookback_seconds as i64).saturating_mul(1_000_000_000);
            Some(WatermarkScalar::TimestampNanos(t.saturating_sub(delta)))
        }
        WatermarkScalar::Int(t) => Some(WatermarkScalar::Int(
            t.saturating_sub(lookback_seconds as i64),
        )),
        WatermarkScalar::UInt(u) => Some(WatermarkScalar::UInt(u.saturating_sub(lookback_seconds))),
        WatermarkScalar::Text(_) | WatermarkScalar::Null => None,
    };

    if let Some(lead) = adjusted_lead {
        let mut values = Vec::with_capacity(prev.values.len());
        values.push(lead);
        for _ in 1..prev.values.len() {
            values.push(WatermarkScalar::Null);
        }
        (WatermarkValue { values }, true)
    } else {
        (prev.clone(), false)
    }
}

/// Builds sound AND-only pushdown `FilterPredicate`s for single or composite watermarks.
///
/// For a single watermark column without lookback, uses strict `col0 > prev0` and `col0 <= upper0`.
/// For lookback windows or composite watermarks (where `AND col1 > prev1` would wrongly exclude
/// rows with `col0 > prev0 AND col1 <= prev1`), uses the sound inclusive superset
/// `col0 >= adjusted_prev0 AND col0 <= upper0` so no rows are silently dropped; full composite
/// watermark tuples remain preserved in `upper_wm` and `committed_watermark`.
pub fn build_watermark_filters(
    watermark_columns: &[WatermarkColumn],
    prev_wm: Option<&WatermarkValue>,
    upper_wm: &WatermarkValue,
    lookback_seconds: u64,
) -> Vec<FilterPredicate> {
    let mut filters = Vec::new();
    let is_composite = watermark_columns.len() > 1;

    if let Some(last) = prev_wm {
        let (effective_prev, lookback_applied) = apply_watermark_lookback(last, lookback_seconds);
        if let (Some(col), Some(scalar)) =
            (watermark_columns.first(), effective_prev.values.first())
        {
            if let Some(val_json) = watermark_scalar_to_json(scalar) {
                let op = if lookback_applied || is_composite {
                    FilterOp::Gte
                } else {
                    FilterOp::Gt
                };
                filters.push(FilterPredicate {
                    column: col.name.clone(),
                    op,
                    value: Some(val_json),
                });
            }
        }
    }

    if let (Some(col), Some(scalar)) = (watermark_columns.first(), upper_wm.values.first()) {
        if let Some(val_json) = watermark_scalar_to_json(scalar) {
            filters.push(FilterPredicate {
                column: col.name.clone(),
                op: FilterOp::Lte,
                value: Some(val_json),
            });
        }
    }

    filters
}

pub fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferRequest {
    pub pipeline_name: String,
    pub job_id: Option<String>,
    pub source_table: TableRef,
    pub target_table: TableRef,
    pub include_columns: Vec<String>,
    pub filters: Vec<FilterPredicate>,
    #[serde(default)]
    pub transforms: BTreeMap<String, EpochTransformSpec>,
    pub write_mode: WriteMode,
    pub schema_evolution: SchemaEvolutionPolicy,
    pub snapshot_consistency: SnapshotConsistency,
    pub create_if_missing: bool,
    pub allow_partial_ddl: bool,
    pub dry_run: bool,
    pub row_limit: Option<u64>,
    /// Number of rows to skip from the source before reading (chunked reads).
    pub offset: u64,
    pub max_arrow_memory_bytes: usize,
    pub writer_headroom_ratio: f64,
    pub batch_target_rows: usize,
    pub batch_target_bytes: usize,
    pub channel_capacity: usize,
    pub read_parallelism: u16,
    pub write_parallelism: u16,
    #[serde(default)]
    pub retry_policy: RetryPolicy,
}

impl Default for TransferRequest {
    fn default() -> Self {
        Self {
            pipeline_name: "default_job".into(),
            job_id: None,
            source_table: TableRef {
                catalog: None,
                schema: None,
                name: String::new(),
            },
            target_table: TableRef {
                catalog: None,
                schema: None,
                name: String::new(),
            },
            include_columns: Vec::new(),
            filters: Vec::new(),
            transforms: BTreeMap::new(),
            write_mode: WriteMode::Append,
            schema_evolution: SchemaEvolutionPolicy::Strict,
            snapshot_consistency: SnapshotConsistency::BestEffort,
            create_if_missing: false,
            allow_partial_ddl: false,
            dry_run: false,
            row_limit: None,
            offset: 0,
            max_arrow_memory_bytes: 512 * 1024 * 1024,
            writer_headroom_ratio: 0.25,
            batch_target_rows: 65_536,
            batch_target_bytes: 16 * 1024 * 1024,
            channel_capacity: 4,
            read_parallelism: 4,
            write_parallelism: 4,
            retry_policy: RetryPolicy::default(),
        }
    }
}

/// Core batch-by-batch Full Load transfer engine backed by bounded `mpsc`
/// channels and shared `MemoryBudget` reader/writer headroom.
pub struct TransferEngine {
    checkpoints: Arc<dyn CheckpointStore>,
}

impl TransferEngine {
    pub fn new(checkpoints: Arc<dyn CheckpointStore>) -> Self {
        Self { checkpoints }
    }

    pub async fn execute_full_load(
        &self,
        source: Arc<dyn SourceConnector>,
        sink: Arc<dyn SinkConnector>,
        req: &TransferRequest,
        cancel: CancellationToken,
    ) -> Result<TransferReport, DataslipError> {
        let start = Instant::now();
        let job_id = req
            .job_id
            .clone()
            .unwrap_or_else(|| Uuid::new_v4().simple().to_string());

        // 1. Pre-flight capability checks
        let src_caps = source.capabilities();
        let tgt_caps = sink.capabilities();

        if !tgt_caps.supported_write_modes.contains(&req.write_mode) {
            return Err(DataslipError::CapabilityUnsupported(format!(
                "sink '{}' does not support write mode {:?}",
                sink.id(),
                req.write_mode
            )));
        }
        if !tgt_caps
            .supported_schema_policies
            .contains(&req.schema_evolution)
        {
            return Err(DataslipError::CapabilityUnsupported(format!(
                "sink '{}' does not support schema policy {:?}",
                sink.id(),
                req.schema_evolution
            )));
        }

        let delivery_guarantee = resolve_delivery_guarantee(req.write_mode, tgt_caps.transactions);

        // 2. Describe source schema & apply projection
        let full_schema = source.describe_table(&req.source_table).await?;
        let mut projected_columns: Vec<String> = if req.include_columns.is_empty() {
            full_schema.columns.iter().map(|c| c.name.clone()).collect()
        } else {
            for col in &req.include_columns {
                if !full_schema.columns.iter().any(|c| c.name == *col) {
                    return Err(DataslipError::SchemaMismatch(format!(
                        "requested column '{col}' does not exist in source table '{}'",
                        req.source_table.name
                    )));
                }
            }
            req.include_columns.clone()
        };

        let mut projected_schema = crate::schema::CanonicalSchema {
            columns: full_schema
                .columns
                .iter()
                .filter(|c| projected_columns.iter().any(|p| p == &c.name))
                .cloned()
                .collect(),
        };

        let primary_key: Vec<String> = projected_schema
            .primary_key_columns()
            .into_iter()
            .map(|c| c.name.clone())
            .collect();

        for col_name in req.transforms.keys() {
            validate_transform_target_column(col_name, &primary_key)?;
        }
        let mut target_schema = resolve_transformed_schema(&projected_schema, &req.transforms)?;

        // Validate schema evolution against existing target table (when present and non-empty).
        // Untyped file sinks (CSV/NDJSON) rewrite headers/rows completely on TruncateLoad and
        // serialize arbitrary Arrow types to text on Append, so skip rigid target type checks.
        let untyped_sink = sink.is_untyped_file_sink();
        let skip_target_schema_check =
            sink.replaces_schema_on_truncate() && req.write_mode == WriteMode::TruncateLoad;
        if !skip_target_schema_check {
            if let Ok(existing_tgt) = sink.describe_table(&req.target_table).await {
                if !existing_tgt.columns.is_empty() {
                    for tc in &existing_tgt.columns {
                        match target_schema.columns.iter().find(|sc| sc.name == tc.name) {
                            None => {
                                if req.schema_evolution == SchemaEvolutionPolicy::Strict {
                                    return Err(DataslipError::SchemaMismatch(format!(
                                        "target column '{}' missing in source under Strict policy",
                                        tc.name
                                    )));
                                }
                            }
                            Some(sc)
                                if !untyped_sink
                                    && !sink.types_compatible(&sc.data_type, &tc.data_type) =>
                            {
                                return Err(DataslipError::SchemaMismatch(format!(
                                    "column '{}' type mismatch: source={:?}, target={:?}",
                                    sc.name, sc.data_type, tc.data_type
                                )));
                            }
                            Some(_) => {}
                        }
                    }
                    match req.schema_evolution {
                        SchemaEvolutionPolicy::Strict => {
                            for sc in &target_schema.columns {
                                if !existing_tgt.columns.iter().any(|tc| tc.name == sc.name) {
                                    return Err(DataslipError::SchemaMismatch(format!(
                                        "source column '{}' missing in target under Strict policy",
                                        sc.name
                                    )));
                                }
                            }
                        }
                        SchemaEvolutionPolicy::IgnoreExtraSource => {
                            let kept: Vec<String> = projected_columns
                                .into_iter()
                                .filter(|col| {
                                    let out_name = req
                                        .transforms
                                        .get(col)
                                        .and_then(|spec| spec.target_name.as_deref())
                                        .unwrap_or(col.as_str());
                                    existing_tgt.columns.iter().any(|tc| tc.name == out_name)
                                })
                                .collect();
                            projected_columns = kept;
                            projected_schema = crate::schema::CanonicalSchema {
                                columns: full_schema
                                    .columns
                                    .iter()
                                    .filter(|c| projected_columns.iter().any(|p| p == &c.name))
                                    .cloned()
                                    .collect(),
                            };
                            target_schema =
                                resolve_transformed_schema(&projected_schema, &req.transforms)?;
                        }
                    }
                }
            }
        }

        let contract_hash = job_contract_hash(
            &projected_schema,
            &serde_json::json!({
                "mode": "full",
                "write_mode": req.write_mode,
                "filters": req.filters,
                "row_limit": req.row_limit,
                "schema_evolution": req.schema_evolution,
                "transforms": req.transforms,
            }),
        );

        let effective_read_par = req
            .read_parallelism
            .max(1)
            .min(src_caps.max_recommended_parallelism.max(1))
            .min(tgt_caps.max_recommended_parallelism.max(1));

        // 3. Snapshot acquisition
        let (snapshot, snapshot_used) = match req.snapshot_consistency {
            SnapshotConsistency::None => (None, SnapshotConsistency::None),
            SnapshotConsistency::Required => {
                let s = source.begin_snapshot(&req.source_table).await?;
                if s.is_none() {
                    return Err(DataslipError::CapabilityUnsupported(format!(
                        "source '{}' does not support required snapshot consistency",
                        source.id()
                    )));
                }
                (s, SnapshotConsistency::Required)
            }
            SnapshotConsistency::BestEffort => {
                let s = source.begin_snapshot(&req.source_table).await?;
                let used = if s.is_some() {
                    SnapshotConsistency::Required
                } else {
                    SnapshotConsistency::None
                };
                (s, used)
            }
        };

        // 4. Plan deterministic non-overlapping partitions
        let partitions = source
            .plan_partitions(&ReadPlanRequest {
                table: req.source_table.clone(),
                columns: projected_columns.clone(),
                filters: req.filters.clone(),
                desired_partitions: effective_read_par,
            })
            .await?;

        if req.dry_run {
            if let Some(snap) = snapshot {
                let _ = source.end_snapshot(snap).await;
            }
            return Ok(TransferReport {
                job_id,
                status: JobOutcome::Succeeded,
                delivery_guarantee,
                snapshot_consistency_used: snapshot_used,
                mixed_epoch_warning: false,
                rows_read: 0,
                rows_written: 0,
                bytes_transferred: 0,
                peak_arrow_memory_bytes: 0,
                duration_ms: start.elapsed().as_millis() as u64,
                partitions_succeeded: partitions.len() as u64,
                partitions_failed: 0,
                committed_watermark: None,
            });
        }

        let staging_name = if matches!(req.write_mode, WriteMode::StagingSwap | WriteMode::Merge) {
            Some(format!("_dataslip_stage_{job_id}"))
        } else {
            None
        };

        // 5. Persist initial job checkpoint
        let job_record = JobRecord {
            checkpoint_schema_version: CHECKPOINT_SCHEMA_VERSION,
            job_id: job_id.clone(),
            pipeline_name: req.pipeline_name.clone(),
            source_table: req.source_table.name.clone(),
            target_table: req.target_table.name.clone(),
            mode: "full".into(),
            status: JobStatus::Running,
            job_contract_hash: contract_hash,
            resolved_mapping_json: None,
            committed_watermark: None,
            upper_watermark: None,
            snapshot_epoch: snapshot.as_ref().map(|s| s.epoch.clone()),
            active_staging_table: staging_name.clone(),
            heartbeat_at_epoch_ms: now_epoch_ms(),
        };
        self.checkpoints.create_or_load_job(job_record).await?;

        // 6. Prepare target (uses post-transform schema when transforms are configured)
        let target_ctx = match sink
            .prepare_target(&PrepareTargetRequest {
                table: req.target_table.clone(),
                schema: target_schema.clone(),
                write_mode: req.write_mode,
                primary_key,
                create_if_missing: req.create_if_missing,
                allow_partial_ddl: req.allow_partial_ddl,
                staging_table_name: staging_name,
                is_resume: false,
            })
            .await
        {
            Ok(ctx) => ctx,
            Err(e) => {
                let _ = self
                    .checkpoints
                    .update_job_status(&job_id, JobStatus::Failed)
                    .await;
                if let Some(snap) = snapshot {
                    let _ = source.end_snapshot(snap).await;
                }
                return Err(e);
            }
        };

        // 7. Stream each partition batch-by-batch through bounded mpsc channel + MemoryBudget
        let budget = MemoryBudget::new(req.max_arrow_memory_bytes, req.writer_headroom_ratio)?;
        let mut total_rows_read: u64 = 0;
        let mut total_rows_written: u64 = 0;
        let mut total_bytes: u64 = 0;
        let mut parts_ok: u64 = 0;
        let mut parts_failed: u64 = 0;
        let mut run_error: Option<DataslipError> = None;
        let mut remaining_limit = req.row_limit;

        for partition in &partitions {
            if remaining_limit == Some(0) {
                break;
            }
            if cancel.is_cancelled() {
                run_error = Some(DataslipError::Cancelled("transfer cancelled".into()));
                break;
            }

            self.checkpoints
                .upsert_partition(PartitionRecord {
                    job_id: job_id.clone(),
                    partition_id: partition.id.clone(),
                    state: PartitionState::InProgress,
                    attempt_count: 1,
                    rows_written: 0,
                    last_error_code: None,
                    updated_at_epoch_ms: now_epoch_ms(),
                })
                .await?;

            // Reserve minimum initial writer handle (1 byte sentinel for stream setup;
            // each batch also acquires exact Arrow byte size inside the pump).
            let w_init = budget.acquire_writer(1).await?;

            let read_req = ReadPartitionRequest {
                table: req.source_table.clone(),
                columns: projected_columns.clone(),
                filters: req.filters.clone(),
                partition: partition.clone(),
                batch_target_rows: req.batch_target_rows,
                batch_target_bytes: req.batch_target_bytes,
                row_limit: remaining_limit,
                offset: req.offset,
            };
            let mut src_stream = match retry_with_backoff(&req.retry_policy, &cancel, |_attempt| {
                let source = source.clone();
                let read_req = read_req.clone();
                let snapshot = snapshot.as_ref();
                let cancel = cancel.clone();
                let budget = budget.clone();
                async move {
                    let mem = budget.acquire_reader(1).await?;
                    source
                        .read_partition(&read_req, snapshot, mem, cancel)
                        .await
                }
            })
            .await
            {
                Ok(s) => s,
                Err(e) => {
                    parts_failed += 1;
                    let _ = self
                        .checkpoints
                        .upsert_partition(PartitionRecord {
                            job_id: job_id.clone(),
                            partition_id: partition.id.clone(),
                            state: PartitionState::Failed,
                            attempt_count: 1,
                            rows_written: 0,
                            last_error_code: Some(format!("{e}")),
                            updated_at_epoch_ms: now_epoch_ms(),
                        })
                        .await;
                    run_error = Some(e);
                    break;
                }
            };

            let (tx, mut rx) = mpsc::channel(req.channel_capacity.max(1));
            let pump_budget = budget.clone();
            let pump_cancel = cancel.clone();
            let pump_transforms = req.transforms.clone();

            let reader_task = tokio::spawn(async move {
                let mut rows = 0u64;
                let mut bytes = 0u64;
                while let Some(item) = src_stream.next().await {
                    if pump_cancel.is_cancelled() {
                        return Err(DataslipError::Cancelled("transfer cancelled".into()));
                    }
                    let batch = item?;
                    let batch = if pump_transforms.is_empty() {
                        batch
                    } else {
                        apply_batch_transforms(&batch, &pump_transforms)?
                    };
                    let batch_bytes = batch.get_array_memory_size().max(1);
                    let permit = pump_budget.acquire_reader(batch_bytes).await?;
                    rows += batch.num_rows() as u64;
                    bytes += batch_bytes as u64;
                    if tx.send((batch, permit)).await.is_err() {
                        break;
                    }
                }
                Ok((rows, bytes))
            });

            let sink_stream = futures::stream::poll_fn(move |cx| match rx.poll_recv(cx) {
                std::task::Poll::Ready(Some((batch, _permit))) => {
                    std::task::Poll::Ready(Some(Ok(batch)))
                }
                std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
                std::task::Poll::Pending => std::task::Poll::Pending,
            });

            let write_res = sink
                .write_partition(
                    &target_ctx,
                    partition,
                    Box::pin(sink_stream),
                    w_init,
                    cancel.clone(),
                )
                .await;

            let read_res = reader_task
                .await
                .map_err(|e| DataslipError::Io(format!("reader task join error: {e}")))?;

            match (read_res, write_res) {
                (Ok((r_rows, r_bytes)), Ok(w_stats)) => {
                    total_rows_read += r_rows;
                    total_rows_written += w_stats.rows_written;
                    total_bytes += r_bytes;
                    parts_ok += 1;
                    if let Some(ref mut rem) = remaining_limit {
                        *rem = rem.saturating_sub(r_rows);
                    }
                    self.checkpoints
                        .upsert_partition(PartitionRecord {
                            job_id: job_id.clone(),
                            partition_id: partition.id.clone(),
                            state: PartitionState::Succeeded,
                            attempt_count: 1,
                            rows_written: w_stats.rows_written,
                            last_error_code: None,
                            updated_at_epoch_ms: now_epoch_ms(),
                        })
                        .await?;
                }
                (Err(e), _) | (_, Err(e)) => {
                    parts_failed += 1;
                    let _ = self
                        .checkpoints
                        .upsert_partition(PartitionRecord {
                            job_id: job_id.clone(),
                            partition_id: partition.id.clone(),
                            state: PartitionState::Failed,
                            attempt_count: 1,
                            rows_written: 0,
                            last_error_code: Some(format!("{e}")),
                            updated_at_epoch_ms: now_epoch_ms(),
                        })
                        .await;
                    run_error = Some(e);
                    break;
                }
            }
        }

        // 8. Finalize target & release snapshot
        let outcome = if run_error.is_none() {
            JobOutcome::Succeeded
        } else if cancel.is_cancelled() {
            JobOutcome::Cancelled
        } else {
            JobOutcome::Failed
        };

        if outcome == JobOutcome::Succeeded {
            self.checkpoints
                .update_job_status(&job_id, JobStatus::Finalizing)
                .await?;
        }
        let finalize_res = sink.finalize_target(&target_ctx, outcome).await;

        if let Some(snap) = snapshot {
            let _ = source.end_snapshot(snap).await;
        }

        if let Some(err) = run_error {
            let _ = self
                .checkpoints
                .update_job_status(&job_id, JobStatus::Failed)
                .await;
            return Err(err);
        }
        if let Err(e) = finalize_res {
            let _ = self
                .checkpoints
                .update_job_status(&job_id, JobStatus::Failed)
                .await;
            return Err(e);
        }

        self.checkpoints
            .update_job_status(&job_id, JobStatus::Committed)
            .await?;

        Ok(TransferReport {
            job_id,
            status: JobOutcome::Succeeded,
            delivery_guarantee,
            snapshot_consistency_used: snapshot_used,
            mixed_epoch_warning: false,
            rows_read: total_rows_read,
            rows_written: total_rows_written,
            bytes_transferred: total_bytes,
            peak_arrow_memory_bytes: budget.peak_used_bytes(),
            duration_ms: start.elapsed().as_millis() as u64,
            partitions_succeeded: parts_ok,
            partitions_failed: parts_failed,
            committed_watermark: None,
        })
    }

    /// Resume an interrupted job from `CheckpointStore`:
    /// - rejects `TruncateLoad` mid-run resume
    /// - verifies `job_contract_hash` matches (fails with `SchemaChangedOnResume` on drift)
    /// - flags `mixed_epoch_warning: true` if `BestEffort` resumes without `durable_time_travel`
    /// - skips `Succeeded` partitions and replays only `Pending`/`InProgress`/`Failed` ones
    pub async fn resume_full_load(
        &self,
        source: Arc<dyn SourceConnector>,
        sink: Arc<dyn SinkConnector>,
        req: &TransferRequest,
        resume_job_id: &str,
        cancel: CancellationToken,
    ) -> Result<TransferReport, DataslipError> {
        let start = Instant::now();

        if req.write_mode == WriteMode::TruncateLoad {
            return Err(DataslipError::CapabilityUnsupported(
                "mid-run --resume is disallowed for TruncateLoad; restart cleanly".into(),
            ));
        }

        let job = self
            .checkpoints
            .load_job(resume_job_id)
            .await?
            .ok_or_else(|| {
                DataslipError::CheckpointCorrupt(format!("job '{resume_job_id}' not found"))
            })?;

        let src_caps = source.capabilities();
        let tgt_caps = sink.capabilities();
        let delivery_guarantee = resolve_delivery_guarantee(req.write_mode, tgt_caps.transactions);

        let mixed_epoch_warning = if !src_caps.durable_time_travel && job.snapshot_epoch.is_some() {
            match req.snapshot_consistency {
                SnapshotConsistency::Required => {
                    return Err(DataslipError::CapabilityUnsupported(format!(
                        "source '{}' lacks durable_time_travel; cannot resume under Required snapshot consistency",
                        source.id()
                    )));
                }
                SnapshotConsistency::BestEffort | SnapshotConsistency::None => true,
            }
        } else {
            false
        };

        let full_schema = source.describe_table(&req.source_table).await?;
        let mut projected_columns: Vec<String> = if req.include_columns.is_empty() {
            full_schema.columns.iter().map(|c| c.name.clone()).collect()
        } else {
            for col in &req.include_columns {
                if !full_schema.columns.iter().any(|c| c.name == *col) {
                    return Err(DataslipError::SchemaMismatch(format!(
                        "requested column '{col}' does not exist in source table '{}'",
                        req.source_table.name
                    )));
                }
            }
            req.include_columns.clone()
        };

        // Pre-flight schema evolution validation against an existing target table.
        if let Ok(existing_tgt) = sink.describe_table(&req.target_table).await {
            if !existing_tgt.columns.is_empty() {
                match req.schema_evolution {
                    crate::schema::SchemaEvolutionPolicy::Strict => {
                        for sc in &full_schema.columns {
                            if !projected_columns.iter().any(|p| p == &sc.name) {
                                continue;
                            }
                            let Some(tc) = existing_tgt.columns.iter().find(|c| c.name == sc.name)
                            else {
                                return Err(DataslipError::SchemaMismatch(format!(
                                    "Strict schema policy rejected extra source column '{}' not present in target '{}'",
                                    sc.name, req.target_table.name
                                )));
                            };
                            if !sink.types_compatible(&tc.data_type, &sc.data_type) {
                                return Err(DataslipError::SchemaMismatch(format!(
                                    "type mismatch for column '{}': source={:?}, target={:?}",
                                    sc.name, sc.data_type, tc.data_type
                                )));
                            }
                        }
                        for tc in &existing_tgt.columns {
                            if !projected_columns.iter().any(|p| p == &tc.name) {
                                return Err(DataslipError::SchemaMismatch(format!(
                                    "Strict schema policy rejected missing source column '{}' required by target '{}'",
                                    tc.name, req.target_table.name
                                )));
                            }
                        }
                    }
                    crate::schema::SchemaEvolutionPolicy::IgnoreExtraSource => {
                        for tc in &existing_tgt.columns {
                            let Some(sc) = full_schema.columns.iter().find(|c| {
                                c.name == tc.name && projected_columns.iter().any(|p| p == &c.name)
                            }) else {
                                return Err(DataslipError::SchemaMismatch(format!(
                                    "target column '{}' is missing from source table '{}'",
                                    tc.name, req.source_table.name
                                )));
                            };
                            if tc.data_type != sc.data_type {
                                return Err(DataslipError::SchemaMismatch(format!(
                                    "type mismatch for column '{}': source={:?}, target={:?}",
                                    sc.name, sc.data_type, tc.data_type
                                )));
                            }
                        }
                        projected_columns
                            .retain(|col| existing_tgt.columns.iter().any(|tc| tc.name == *col));
                    }
                }
            }
        }
        let projected_schema = crate::schema::CanonicalSchema {
            columns: full_schema
                .columns
                .iter()
                .filter(|c| projected_columns.iter().any(|p| p == &c.name))
                .cloned()
                .collect(),
        };

        let primary_key: Vec<String> = projected_schema
            .primary_key_columns()
            .into_iter()
            .map(|c| c.name.clone())
            .collect();

        for col_name in req.transforms.keys() {
            validate_transform_target_column(col_name, &primary_key)?;
        }
        let target_schema = resolve_transformed_schema(&projected_schema, &req.transforms)?;

        let actual_hash = job_contract_hash(
            &projected_schema,
            &serde_json::json!({
                "mode": "full",
                "write_mode": req.write_mode,
                "filters": req.filters,
                "row_limit": req.row_limit,
                "schema_evolution": req.schema_evolution,
                "transforms": req.transforms,
            }),
        );

        if actual_hash != job.job_contract_hash {
            return Err(DataslipError::SchemaChangedOnResume {
                expected: job.job_contract_hash,
                actual: actual_hash,
            });
        }

        let existing_parts = self.checkpoints.list_partitions(resume_job_id).await?;
        let succeeded_ids: std::collections::HashSet<String> = existing_parts
            .iter()
            .filter(|p| p.state == PartitionState::Succeeded)
            .map(|p| p.partition_id.clone())
            .collect();

        let effective_read_par = req
            .read_parallelism
            .max(1)
            .min(src_caps.max_recommended_parallelism.max(1))
            .min(tgt_caps.max_recommended_parallelism.max(1));
        let partitions = source
            .plan_partitions(&ReadPlanRequest {
                table: req.source_table.clone(),
                columns: projected_columns.clone(),
                filters: req.filters.clone(),
                desired_partitions: effective_read_par,
            })
            .await?;

        let target_ctx = sink
            .prepare_target(&PrepareTargetRequest {
                table: req.target_table.clone(),
                schema: target_schema,
                write_mode: req.write_mode,
                primary_key,
                create_if_missing: req.create_if_missing,
                allow_partial_ddl: req.allow_partial_ddl,
                staging_table_name: job.active_staging_table.clone(),
                is_resume: true,
            })
            .await?;

        self.checkpoints
            .update_job_status(resume_job_id, JobStatus::Running)
            .await?;

        let budget = MemoryBudget::new(req.max_arrow_memory_bytes, req.writer_headroom_ratio)?;
        let mut total_rows_read = 0u64;
        let mut total_rows_written = 0u64;
        let mut total_bytes = 0u64;
        let mut parts_ok = succeeded_ids.len() as u64;
        // Subtract rows already committed in succeeded partitions so row_limit
        // is not reset on resume (D15).
        let already_committed: u64 = existing_parts
            .iter()
            .filter(|p| p.state == PartitionState::Succeeded)
            .map(|p| p.rows_written)
            .sum();
        let mut remaining_limit = req.row_limit.map(|l| l.saturating_sub(already_committed));

        for partition in &partitions {
            if remaining_limit == Some(0) {
                break;
            }
            if succeeded_ids.contains(&partition.id) {
                continue;
            }
            if cancel.is_cancelled() {
                let _ = sink
                    .finalize_target(&target_ctx, JobOutcome::Cancelled)
                    .await;
                let _ = self
                    .checkpoints
                    .update_job_status(resume_job_id, JobStatus::Failed)
                    .await;
                return Err(DataslipError::Cancelled("transfer cancelled".into()));
            }
            let r_init = budget.acquire_reader(1).await?;
            let w_init = budget.acquire_writer(1).await?;
            let mut src_stream = match source
                .read_partition(
                    &ReadPartitionRequest {
                        table: req.source_table.clone(),
                        columns: projected_columns.clone(),
                        filters: req.filters.clone(),
                        partition: partition.clone(),
                        batch_target_rows: req.batch_target_rows,
                        batch_target_bytes: req.batch_target_bytes,
                        row_limit: remaining_limit,
                        offset: req.offset,
                    },
                    None,
                    r_init,
                    cancel.clone(),
                )
                .await
            {
                Ok(s) => s,
                Err(e) => {
                    let _ = self
                        .checkpoints
                        .upsert_partition(PartitionRecord {
                            job_id: resume_job_id.to_string(),
                            partition_id: partition.id.clone(),
                            state: PartitionState::Failed,
                            attempt_count: 2,
                            rows_written: 0,
                            last_error_code: Some(format!("{e}")),
                            updated_at_epoch_ms: now_epoch_ms(),
                        })
                        .await;
                    let _ = self
                        .checkpoints
                        .update_job_status(resume_job_id, JobStatus::Failed)
                        .await;
                    let outcome = if cancel.is_cancelled() {
                        JobOutcome::Cancelled
                    } else {
                        JobOutcome::Failed
                    };
                    let _ = sink.finalize_target(&target_ctx, outcome).await;
                    return Err(e);
                }
            };

            let (tx, mut rx) = mpsc::channel(req.channel_capacity.max(1));
            let pump_budget = budget.clone();
            let pump_cancel = cancel.clone();
            let pump_transforms = req.transforms.clone();
            let reader_task = tokio::spawn(async move {
                let mut rows = 0u64;
                let mut bytes = 0u64;
                while let Some(item) = src_stream.next().await {
                    if pump_cancel.is_cancelled() {
                        return Err(DataslipError::Cancelled("transfer cancelled".into()));
                    }
                    let batch = item?;
                    let batch = if pump_transforms.is_empty() {
                        batch
                    } else {
                        apply_batch_transforms(&batch, &pump_transforms)?
                    };
                    let batch_bytes = batch.get_array_memory_size().max(1);
                    let permit = pump_budget.acquire_reader(batch_bytes).await?;
                    rows += batch.num_rows() as u64;
                    bytes += batch_bytes as u64;
                    if tx.send((batch, permit)).await.is_err() {
                        break;
                    }
                }
                Ok((rows, bytes))
            });

            let sink_stream = futures::stream::poll_fn(move |cx| match rx.poll_recv(cx) {
                std::task::Poll::Ready(Some((batch, _permit))) => {
                    std::task::Poll::Ready(Some(Ok(batch)))
                }
                std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
                std::task::Poll::Pending => std::task::Poll::Pending,
            });

            let write_res = sink
                .write_partition(
                    &target_ctx,
                    partition,
                    Box::pin(sink_stream),
                    w_init,
                    cancel.clone(),
                )
                .await;
            let read_res = reader_task
                .await
                .map_err(|e| DataslipError::Io(format!("reader task join error: {e}")));

            let (r_rows, r_bytes, w_stats) = match (read_res, write_res) {
                (Ok(Ok((r_rows, r_bytes))), Ok(w_stats)) => (r_rows, r_bytes, w_stats),
                (Ok(Err(e)), _) | (Err(e), _) | (_, Err(e)) => {
                    let _ = self
                        .checkpoints
                        .upsert_partition(PartitionRecord {
                            job_id: resume_job_id.to_string(),
                            partition_id: partition.id.clone(),
                            state: PartitionState::Failed,
                            attempt_count: 2,
                            rows_written: 0,
                            last_error_code: Some(format!("{e}")),
                            updated_at_epoch_ms: now_epoch_ms(),
                        })
                        .await;
                    let _ = self
                        .checkpoints
                        .update_job_status(resume_job_id, JobStatus::Failed)
                        .await;
                    let outcome = if cancel.is_cancelled() {
                        JobOutcome::Cancelled
                    } else {
                        JobOutcome::Failed
                    };
                    let _ = sink.finalize_target(&target_ctx, outcome).await;
                    return Err(e);
                }
            };

            total_rows_read += r_rows;
            total_rows_written += w_stats.rows_written;
            total_bytes += r_bytes;
            parts_ok += 1;
            if let Some(ref mut rem) = remaining_limit {
                *rem = rem.saturating_sub(r_rows);
            }
            self.checkpoints
                .upsert_partition(PartitionRecord {
                    job_id: resume_job_id.to_string(),
                    partition_id: partition.id.clone(),
                    state: PartitionState::Succeeded,
                    attempt_count: 2,
                    rows_written: w_stats.rows_written,
                    last_error_code: None,
                    updated_at_epoch_ms: now_epoch_ms(),
                })
                .await?;
        }

        self.checkpoints
            .update_job_status(resume_job_id, JobStatus::Finalizing)
            .await?;
        if let Err(e) = sink
            .finalize_target(&target_ctx, JobOutcome::Succeeded)
            .await
        {
            let _ = self
                .checkpoints
                .update_job_status(resume_job_id, JobStatus::Failed)
                .await;
            return Err(e);
        }
        self.checkpoints
            .update_job_status(resume_job_id, JobStatus::Committed)
            .await?;

        Ok(TransferReport {
            job_id: resume_job_id.to_string(),
            status: JobOutcome::Succeeded,
            delivery_guarantee,
            snapshot_consistency_used: if mixed_epoch_warning {
                SnapshotConsistency::None
            } else {
                req.snapshot_consistency
            },
            mixed_epoch_warning,
            rows_read: total_rows_read,
            rows_written: total_rows_written,
            bytes_transferred: total_bytes,
            peak_arrow_memory_bytes: budget.peak_used_bytes(),
            duration_ms: start.elapsed().as_millis() as u64,
            partitions_succeeded: parts_ok,
            partitions_failed: 0,
            committed_watermark: job.committed_watermark,
        })
    }

    /// Orchestrates an incremental watermark sync end-to-end:
    /// 1. Validates watermark configuration against source schema.
    /// 2. Reads prior `committed_watermark` from checkpoint (if `previous_job_id` given).
    /// 3. Queries bounded `upper_watermark` from source.
    /// 4. Injects structured `> last_wm` and `<= upper_wm` filter predicates.
    /// 5. Transfers via `execute_full_load` (e.g., `Upsert` / `Merge`).
    /// 6. Advances `committed_watermark` only after all partitions + finalize succeed.
    #[allow(clippy::too_many_arguments)]
    pub async fn execute_incremental(
        &self,
        source: Arc<dyn SourceConnector>,
        sink: Arc<dyn SinkConnector>,
        req: &TransferRequest,
        watermark_columns: &[WatermarkColumn],
        lookback_seconds: u64,
        allow_null_watermark: bool,
        previous_job_id: Option<&str>,
        cancel: CancellationToken,
    ) -> Result<TransferReport, DataslipError> {
        let schema = source.describe_table(&req.source_table).await?;
        validate_watermark_config(
            &schema,
            watermark_columns,
            lookback_seconds,
            allow_null_watermark,
        )?;

        if !req.transforms.is_empty() {
            let mut protected: Vec<String> = schema
                .primary_key_columns()
                .into_iter()
                .map(|c| c.name.clone())
                .collect();
            for wm_col in watermark_columns {
                protected.push(wm_col.name.clone());
            }
            for col_name in req.transforms.keys() {
                validate_transform_target_column(col_name, &protected)?;
            }
        }

        let prev_wm = match previous_job_id {
            Some(pid) => self
                .checkpoints
                .load_job(pid)
                .await?
                .and_then(|j| j.committed_watermark),
            None => None,
        };

        let upper_wm = source
            .fetch_max_watermark(&req.source_table, watermark_columns, &req.filters)
            .await?;

        let mut inc_req = req.clone();
        inc_req.filters.extend(build_watermark_filters(
            watermark_columns,
            prev_wm.as_ref(),
            &upper_wm,
            lookback_seconds,
        ));

        let mut report = self
            .execute_full_load(source, sink, &inc_req, cancel)
            .await?;

        if let Err(e) = self
            .checkpoints
            .commit_watermark(&report.job_id, upper_wm.clone())
            .await
        {
            let _ = self
                .checkpoints
                .update_job_status(&report.job_id, JobStatus::Failed)
                .await;
            return Err(e);
        }
        report.committed_watermark = Some(upper_wm);
        Ok(report)
    }
}
