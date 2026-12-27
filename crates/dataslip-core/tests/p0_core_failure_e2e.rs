//! P0 Core Orchestration, Memory & Checkpoint Failure-Mode E2E Tests
//!
//! Covers:
//! - Scenario 9:  Mid-transfer cancellation (mock source/sink + real SqliteCheckpointStore + real TransferEngine)
//! - Scenario 10: Process interruption & restart / resume_full_load (mock source/sink + real SqliteCheckpointStore)
//! - Scenario 11: Checkpoint corruption (real SqliteCheckpointStore + tempfile)
//! - Scenario 16: Simulated unwritable-path / OS I/O error (NOT literal full-disk; real SqliteCheckpointStore)
//! - Scenario 19: Memory reservation exhaustion (real MemoryBudget + real TransferEngine with mock source/sink)
//!
//! Note on Scenario 20 (comparison hash collisions): `dataslip-core` does not depend on
//! `dataslip-compare`; Scenario 20 is verified via `dataslip-compare`'s own unit tests and
//! static audit of `crates/dataslip-compare/src/lib.rs`.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use futures::StreamExt;
use rusqlite::Connection;
use tempfile::{NamedTempFile, TempDir};
use tokio_util::sync::CancellationToken;

use dataslip_core::{
    CanonicalColumn, CanonicalSchema, CanonicalType, CheckpointStore, Connector,
    ConnectorCapabilities, DataslipError, DialectQuoter, FilterOp, FilterPredicate, JobOutcome,
    JobStatus, MemoryBudget, MemoryReservationHandle, PartitionBounds, PartitionRecord,
    PartitionSpec, PartitionState, PrepareTargetRequest, ReadPartitionRequest, ReadPlanRequest,
    RecordBatchStream, SchemaEvolutionPolicy, SinkConnector, SnapshotConsistency, SnapshotHandle,
    SourceConnector, SqliteCheckpointStore, TableRef, TargetContext, TransactionLevel,
    TransferEngine, TransferRequest, WatermarkColumn, WatermarkValue, WriteMode, WriteStats,
    CHECKPOINT_SCHEMA_VERSION,
};

struct TestQuoter;
impl DialectQuoter for TestQuoter {
    fn quote_ident(&self, ident: &str) -> String {
        format!("\"{ident}\"")
    }
    fn placeholder(&self, index: usize) -> String {
        format!("${index}")
    }
}

fn default_caps(durable_time_travel: bool) -> ConnectorCapabilities {
    ConnectorCapabilities {
        bulk_read: true,
        bulk_write: true,
        streaming_read: true,
        arrow_native_wire: true,
        durable_time_travel,
        persistent_staging: true,
        transactions: TransactionLevel::MultiStatement,
        supported_write_modes: vec![
            WriteMode::Append,
            WriteMode::Upsert,
            WriteMode::Merge,
            WriteMode::TruncateLoad,
            WriteMode::StagingSwap,
        ],
        supported_schema_policies: vec![
            SchemaEvolutionPolicy::Strict,
            SchemaEvolutionPolicy::IgnoreExtraSource,
        ],
        range_partitioning: true,
        row_count_verification: true,
        max_recommended_parallelism: 4,
    }
}

fn id_schema() -> CanonicalSchema {
    CanonicalSchema {
        columns: vec![CanonicalColumn {
            name: "id".into(),
            data_type: CanonicalType::Int64,
            nullable: false,
            is_primary_key: true,
        }],
    }
}

fn id_batch(values: Vec<i64>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values))]).expect("record batch")
}

#[derive(Default)]
struct SourceBehavior {
    fail_partition: Option<(String, DataslipError)>,
    cancel_after_first_batch_in: Option<(String, CancellationToken)>,
    snapshot_epoch: Option<String>,
}

struct MockSource {
    schema: CanonicalSchema,
    batches_by_part: BTreeMap<String, Vec<RecordBatch>>,
    caps: ConnectorCapabilities,
    quoter: TestQuoter,
    behavior: Mutex<SourceBehavior>,
    read_calls: Arc<Mutex<Vec<String>>>,
    end_snapshot_calls: Arc<Mutex<u32>>,
}

impl MockSource {
    fn new(
        schema: CanonicalSchema,
        batches_by_part: BTreeMap<String, Vec<RecordBatch>>,
        durable_time_travel: bool,
        behavior: SourceBehavior,
    ) -> Self {
        Self {
            schema,
            batches_by_part,
            caps: default_caps(durable_time_travel),
            quoter: TestQuoter,
            behavior: Mutex::new(behavior),
            read_calls: Arc::new(Mutex::new(Vec::new())),
            end_snapshot_calls: Arc::new(Mutex::new(0)),
        }
    }
}

#[async_trait]
impl Connector for MockSource {
    fn id(&self) -> &str {
        "mock-src"
    }
    fn quoter(&self) -> &dyn DialectQuoter {
        &self.quoter
    }
    fn capabilities(&self) -> &ConnectorCapabilities {
        &self.caps
    }
    async fn health_check(&self) -> Result<(), DataslipError> {
        Ok(())
    }
    async fn describe_table(&self, _table: &TableRef) -> Result<CanonicalSchema, DataslipError> {
        Ok(self.schema.clone())
    }
    async fn close(&self) -> Result<(), DataslipError> {
        Ok(())
    }
}

#[async_trait]
impl SourceConnector for MockSource {
    async fn begin_snapshot(
        &self,
        _table: &TableRef,
    ) -> Result<Option<SnapshotHandle>, DataslipError> {
        let epoch = self.behavior.lock().unwrap().snapshot_epoch.clone();
        Ok(epoch.map(|e| SnapshotHandle { epoch: e }))
    }

    async fn end_snapshot(&self, _snapshot: SnapshotHandle) -> Result<(), DataslipError> {
        *self.end_snapshot_calls.lock().unwrap() += 1;
        Ok(())
    }

    async fn plan_partitions(
        &self,
        _req: &ReadPlanRequest,
    ) -> Result<Vec<PartitionSpec>, DataslipError> {
        Ok(self
            .batches_by_part
            .keys()
            .map(|id| PartitionSpec {
                id: id.clone(),
                bounds: PartitionBounds::FullScan,
                estimated_rows: None,
            })
            .collect())
    }

    async fn read_partition(
        &self,
        req: &ReadPartitionRequest,
        _snapshot: Option<&SnapshotHandle>,
        _mem: MemoryReservationHandle,
        _cancel: CancellationToken,
    ) -> Result<RecordBatchStream, DataslipError> {
        self.read_calls
            .lock()
            .unwrap()
            .push(req.partition.id.clone());

        let (fail_err, cancel_tok) = {
            let b = self.behavior.lock().unwrap();
            let fail = b
                .fail_partition
                .as_ref()
                .filter(|(p, _)| p == &req.partition.id)
                .map(|(_, e)| e.clone());
            let tok = b
                .cancel_after_first_batch_in
                .as_ref()
                .filter(|(p, _)| p == &req.partition.id)
                .map(|(_, t)| t.clone());
            (fail, tok)
        };

        if let Some(err) = fail_err {
            return Err(err);
        }

        let batches = self
            .batches_by_part
            .get(&req.partition.id)
            .cloned()
            .unwrap_or_default();

        if let Some(tok) = cancel_tok {
            let mut items: Vec<Result<RecordBatch, DataslipError>> = Vec::new();
            let total = batches.len();
            let stream =
                futures::stream::iter(batches.into_iter().enumerate().map(move |(i, b)| {
                    if i == 0 && total > 1 {
                        tok.cancel();
                    }
                    Ok(b)
                }));
            items.clear();
            return Ok(Box::pin(stream));
        }

        Ok(Box::pin(futures::stream::iter(batches.into_iter().map(Ok))))
    }

    async fn fetch_max_watermark(
        &self,
        _table: &TableRef,
        _columns: &[WatermarkColumn],
        _filters: &[FilterPredicate],
    ) -> Result<WatermarkValue, DataslipError> {
        unimplemented!("not used in full load tests")
    }
}

type WrittenBatches = Arc<Mutex<Vec<(String, Vec<i64>)>>>;

struct MockSink {
    caps: ConnectorCapabilities,
    quoter: TestQuoter,
    written_rows: WrittenBatches,
    finalize_outcomes: Arc<Mutex<Vec<JobOutcome>>>,
}

impl MockSink {
    fn new() -> Self {
        Self {
            caps: default_caps(false),
            quoter: TestQuoter,
            written_rows: Arc::new(Mutex::new(Vec::new())),
            finalize_outcomes: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

#[async_trait]
impl Connector for MockSink {
    fn id(&self) -> &str {
        "mock-sink"
    }
    fn quoter(&self) -> &dyn DialectQuoter {
        &self.quoter
    }
    fn capabilities(&self) -> &ConnectorCapabilities {
        &self.caps
    }
    async fn health_check(&self) -> Result<(), DataslipError> {
        Ok(())
    }
    async fn describe_table(&self, _table: &TableRef) -> Result<CanonicalSchema, DataslipError> {
        Ok(CanonicalSchema {
            columns: Vec::new(),
        })
    }
    async fn close(&self) -> Result<(), DataslipError> {
        Ok(())
    }
}

#[async_trait]
impl SinkConnector for MockSink {
    async fn prepare_target(
        &self,
        req: &PrepareTargetRequest,
    ) -> Result<TargetContext, DataslipError> {
        Ok(TargetContext {
            table: req.table.clone(),
            staging_table_name: req.staging_table_name.clone(),
            write_mode: req.write_mode,
            primary_key: req.primary_key.clone(),
        })
    }

    async fn write_partition(
        &self,
        _ctx: &TargetContext,
        partition: &PartitionSpec,
        mut stream: RecordBatchStream,
        _mem: MemoryReservationHandle,
        _cancel: CancellationToken,
    ) -> Result<WriteStats, DataslipError> {
        let mut rows = 0u64;
        let mut vals = Vec::new();
        while let Some(item) = stream.next().await {
            let batch = item?;
            rows += batch.num_rows() as u64;
            if let Some(arr) = batch.column(0).as_any().downcast_ref::<Int64Array>() {
                for i in 0..arr.len() {
                    vals.push(arr.value(i));
                }
            }
        }
        self.written_rows
            .lock()
            .unwrap()
            .push((partition.id.clone(), vals));
        Ok(WriteStats {
            rows_written: rows,
            bytes_written: rows * 8,
            duration_ms: 0,
        })
    }

    async fn finalize_target(
        &self,
        _ctx: &TargetContext,
        outcome: JobOutcome,
    ) -> Result<(), DataslipError> {
        self.finalize_outcomes.lock().unwrap().push(outcome);
        Ok(())
    }
}

fn base_req(job_id: &str) -> TransferRequest {
    TransferRequest {
        pipeline_name: "p0_audit".into(),
        job_id: Some(job_id.into()),
        source_table: TableRef {
            catalog: None,
            schema: None,
            name: "src_items".into(),
        },
        target_table: TableRef {
            catalog: None,
            schema: None,
            name: "tgt_items".into(),
        },
        write_mode: WriteMode::Append,
        schema_evolution: SchemaEvolutionPolicy::Strict,
        snapshot_consistency: SnapshotConsistency::BestEffort,
        max_arrow_memory_bytes: 1024 * 1024,
        writer_headroom_ratio: 0.25,
        retry_policy: dataslip_core::RetryPolicy {
            max_retries: 0,
            ..Default::default()
        },
        ..Default::default()
    }
}

// ---------------------------------------------------------------------------
// Scenario 9: Mid-transfer cancellation
// ---------------------------------------------------------------------------

#[tokio::test]
async fn s9_mid_transfer_cancellation_marks_failed_and_finalizes_cancelled() {
    // Mock-based source/sink + real SqliteCheckpointStore + real TransferEngine.
    let tmp = NamedTempFile::new().expect("temp sqlite");
    let store = Arc::new(SqliteCheckpointStore::open(tmp.path()).expect("open sqlite"));
    let engine = TransferEngine::new(store.clone());

    let cancel = CancellationToken::new();
    let mut parts = BTreeMap::new();
    parts.insert("p0".into(), vec![id_batch(vec![1, 2])]);
    parts.insert(
        "p1".into(),
        vec![id_batch(vec![3, 4]), id_batch(vec![5, 6])],
    );

    let source = Arc::new(MockSource::new(
        id_schema(),
        parts,
        false,
        SourceBehavior {
            cancel_after_first_batch_in: Some(("p1".into(), cancel.clone())),
            snapshot_epoch: Some("snap-cancel-1".into()),
            ..Default::default()
        },
    ));
    let sink = Arc::new(MockSink::new());

    let req = base_req("job_s9_cancel");
    let err = engine
        .execute_full_load(source.clone(), sink.clone(), &req, cancel)
        .await
        .expect_err("mid-stream cancellation must return error");

    assert_eq!(err, DataslipError::Cancelled("transfer cancelled".into()));
    assert!(!err.is_retryable());
    assert_eq!(err.exit_code(), 4);

    // Job must NOT be Committed.
    let job = store
        .load_job("job_s9_cancel")
        .await
        .expect("load job")
        .expect("job exists");
    assert_eq!(job.status, JobStatus::Failed);

    // p0 succeeded before cancellation; p1 marked Failed (no incorrect advancement).
    let recorded = store
        .list_partitions("job_s9_cancel")
        .await
        .expect("list partitions");
    assert_eq!(recorded.len(), 2);
    assert_eq!(recorded[0].partition_id, "p0");
    assert_eq!(recorded[0].state, PartitionState::Succeeded);
    assert_eq!(recorded[1].partition_id, "p1");
    assert_eq!(recorded[1].state, PartitionState::Failed);

    // Target finalized with Cancelled, snapshot released.
    assert_eq!(
        *sink.finalize_outcomes.lock().unwrap(),
        vec![JobOutcome::Cancelled]
    );
    assert_eq!(*source.end_snapshot_calls.lock().unwrap(), 1);
}

#[tokio::test]
async fn s9_pre_cancelled_resume_behavior() {
    // Probes resume_full_load when CancellationToken is already cancelled.
    let tmp = NamedTempFile::new().expect("temp sqlite");
    let store = Arc::new(SqliteCheckpointStore::open(tmp.path()).expect("open sqlite"));
    let engine = TransferEngine::new(store.clone());

    let mut parts = BTreeMap::new();
    parts.insert("p0".into(), vec![id_batch(vec![1, 2])]);
    parts.insert("p1".into(), vec![id_batch(vec![3, 4])]);

    let fail_src = Arc::new(MockSource::new(
        id_schema(),
        parts.clone(),
        false,
        SourceBehavior {
            fail_partition: Some((
                "p1".into(),
                DataslipError::TransientNetwork("simulated drop".into()),
            )),
            ..Default::default()
        },
    ));
    let sink1 = Arc::new(MockSink::new());
    let req = base_req("job_s9_resume_cancel");
    let _ = engine
        .execute_full_load(fail_src, sink1, &req, CancellationToken::new())
        .await
        .expect_err("initial run fails on p1");

    let cancelled_tok = CancellationToken::new();
    cancelled_tok.cancel();

    let resume_src = Arc::new(MockSource::new(
        id_schema(),
        parts,
        false,
        SourceBehavior::default(),
    ));
    let sink2 = Arc::new(MockSink::new());
    let res = engine
        .resume_full_load(
            resume_src.clone(),
            sink2.clone(),
            &req,
            "job_s9_resume_cancel",
            cancelled_tok,
        )
        .await;

    let read_calls = resume_src.read_calls.lock().unwrap().clone();
    let finalize_calls = sink2.finalize_outcomes.lock().unwrap().clone();
    println!(
        "s9_pre_cancelled_resume_behavior: res={res:?}, read_calls={read_calls:?}, finalize_calls={finalize_calls:?}"
    );
    assert!(
        matches!(
            res,
            Err(DataslipError::Cancelled(ref msg)) if msg == "transfer cancelled"
        ),
        "expected cancellation error, got {res:?}"
    );
    assert!(
        read_calls.is_empty(),
        "pre-cancelled resume must not call read_partition, got {read_calls:?}"
    );
    assert_eq!(
        finalize_calls,
        vec![JobOutcome::Cancelled],
        "pre-cancelled resume must finalize target with Cancelled"
    );
    let job = store
        .load_job("job_s9_resume_cancel")
        .await
        .expect("load")
        .expect("exists");
    assert_eq!(job.status, JobStatus::Failed);
}

// ---------------------------------------------------------------------------
// Scenario 10: Process interruption & restart (resume_full_load)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn s10_resume_skips_succeeded_partitions_and_commits() {
    // Mock-based source/sink + real SqliteCheckpointStore reopened across simulated restart.
    let tmp = NamedTempFile::new().expect("temp sqlite");
    let path = tmp.path().to_path_buf();

    let mut parts = BTreeMap::new();
    parts.insert("p0".into(), vec![id_batch(vec![1, 2])]);
    parts.insert("p1".into(), vec![id_batch(vec![3, 4])]);
    parts.insert("p2".into(), vec![id_batch(vec![5, 6])]);

    let req = base_req("job_s10_restart");

    // Process 1: p0 succeeds, p1 fails with transient error.
    {
        let store = Arc::new(SqliteCheckpointStore::open(&path).expect("open sqlite"));
        let engine = TransferEngine::new(store.clone());
        let src = Arc::new(MockSource::new(
            id_schema(),
            parts.clone(),
            true,
            SourceBehavior {
                fail_partition: Some((
                    "p1".into(),
                    DataslipError::TransientNetwork("connection reset".into()),
                )),
                snapshot_epoch: Some("snap-10".into()),
                ..Default::default()
            },
        ));
        let sink = Arc::new(MockSink::new());
        let err = engine
            .execute_full_load(src, sink, &req, CancellationToken::new())
            .await
            .expect_err("must fail on p1");
        assert!(err.is_retryable());
        let job = store
            .load_job("job_s10_restart")
            .await
            .expect("load")
            .expect("exists");
        assert_eq!(job.status, JobStatus::Failed);
    }

    // Process 2: reopen SQLite checkpoint DB and resume.
    let store2 = Arc::new(SqliteCheckpointStore::open(&path).expect("reopen sqlite"));
    let engine2 = TransferEngine::new(store2.clone());
    let src2 = Arc::new(MockSource::new(
        id_schema(),
        parts,
        true,
        SourceBehavior::default(),
    ));
    let sink2 = Arc::new(MockSink::new());
    let report = engine2
        .resume_full_load(
            src2.clone(),
            sink2.clone(),
            &req,
            "job_s10_restart",
            CancellationToken::new(),
        )
        .await
        .expect("resume succeeds");

    // p0 must be skipped; only p1 and p2 re-read and written.
    assert_eq!(*src2.read_calls.lock().unwrap(), vec!["p1", "p2"]);
    assert_eq!(report.partitions_succeeded, 3);
    assert_eq!(report.partitions_failed, 0);
    assert_eq!(report.rows_read, 4);
    assert_eq!(report.rows_written, 4);
    assert!(!report.mixed_epoch_warning);

    let job = store2
        .load_job("job_s10_restart")
        .await
        .expect("load")
        .expect("exists");
    assert_eq!(job.status, JobStatus::Committed);
}

#[tokio::test]
async fn s10_resume_rejects_contract_and_schema_drift() {
    let tmp = NamedTempFile::new().expect("temp sqlite");
    let store = Arc::new(SqliteCheckpointStore::open(tmp.path()).expect("open sqlite"));
    let engine = TransferEngine::new(store);

    let mut parts = BTreeMap::new();
    parts.insert("p0".into(), vec![id_batch(vec![1])]);
    let req = base_req("job_s10_drift");

    let fail_src = Arc::new(MockSource::new(
        id_schema(),
        parts.clone(),
        false,
        SourceBehavior {
            fail_partition: Some(("p0".into(), DataslipError::TransientNetwork("boom".into()))),
            ..Default::default()
        },
    ));
    let _ = engine
        .execute_full_load(
            fail_src,
            Arc::new(MockSink::new()),
            &req,
            CancellationToken::new(),
        )
        .await
        .expect_err("initial failure");

    // 1. Source schema drift (extra column).
    let mut drifted_schema = id_schema();
    drifted_schema.columns.push(CanonicalColumn {
        name: "extra".into(),
        data_type: CanonicalType::Utf8,
        nullable: true,
        is_primary_key: false,
    });
    let drift_src = Arc::new(MockSource::new(
        drifted_schema,
        parts.clone(),
        false,
        SourceBehavior::default(),
    ));
    let err = engine
        .resume_full_load(
            drift_src,
            Arc::new(MockSink::new()),
            &req,
            "job_s10_drift",
            CancellationToken::new(),
        )
        .await
        .expect_err("schema drift must be rejected");
    assert!(matches!(err, DataslipError::SchemaChangedOnResume { .. }));

    // 2. Request contract drift (added filter).
    let mut drifted_req = req.clone();
    drifted_req.filters.push(FilterPredicate {
        column: "id".into(),
        op: FilterOp::Gt,
        value: Some(serde_json::json!(10)),
    });
    let same_src = Arc::new(MockSource::new(
        id_schema(),
        parts,
        false,
        SourceBehavior::default(),
    ));
    let err = engine
        .resume_full_load(
            same_src,
            Arc::new(MockSink::new()),
            &drifted_req,
            "job_s10_drift",
            CancellationToken::new(),
        )
        .await
        .expect_err("contract filter drift must be rejected");
    assert!(matches!(err, DataslipError::SchemaChangedOnResume { .. }));
}

#[tokio::test]
async fn s10_resume_rejects_truncate_load() {
    let tmp = NamedTempFile::new().expect("temp sqlite");
    let store = Arc::new(SqliteCheckpointStore::open(tmp.path()).expect("open sqlite"));
    let engine = TransferEngine::new(store);

    let mut req = base_req("job_s10_trunc");
    req.write_mode = WriteMode::TruncateLoad;

    let src = Arc::new(MockSource::new(
        id_schema(),
        BTreeMap::new(),
        false,
        SourceBehavior::default(),
    ));
    let err = engine
        .resume_full_load(
            src,
            Arc::new(MockSink::new()),
            &req,
            "job_s10_trunc",
            CancellationToken::new(),
        )
        .await
        .expect_err("TruncateLoad resume must be rejected");
    assert!(matches!(err, DataslipError::CapabilityUnsupported(_)));
    assert_eq!(err.exit_code(), 2);
}

#[tokio::test]
async fn s10_resume_mixed_epoch_warning_and_required_rejection() {
    let tmp = NamedTempFile::new().expect("temp sqlite");
    let store = Arc::new(SqliteCheckpointStore::open(tmp.path()).expect("open sqlite"));
    let engine = TransferEngine::new(store);

    let mut parts = BTreeMap::new();
    parts.insert("p0".into(), vec![id_batch(vec![1])]);
    let req = base_req("job_s10_epoch");

    let fail_src = Arc::new(MockSource::new(
        id_schema(),
        parts.clone(),
        false,
        SourceBehavior {
            fail_partition: Some(("p0".into(), DataslipError::TransientNetwork("boom".into()))),
            snapshot_epoch: Some("snap-ephemeral".into()),
            ..Default::default()
        },
    ));
    let _ = engine
        .execute_full_load(
            fail_src,
            Arc::new(MockSink::new()),
            &req,
            CancellationToken::new(),
        )
        .await
        .expect_err("initial fail");

    let healthy_src = Arc::new(MockSource::new(
        id_schema(),
        parts,
        false,
        SourceBehavior::default(),
    ));

    // Under Required snapshot consistency without durable_time_travel -> rejected.
    let mut strict_req = req.clone();
    strict_req.snapshot_consistency = SnapshotConsistency::Required;
    let err = engine
        .resume_full_load(
            healthy_src.clone(),
            Arc::new(MockSink::new()),
            &strict_req,
            "job_s10_epoch",
            CancellationToken::new(),
        )
        .await
        .expect_err("Required resume without time travel must fail");
    assert!(matches!(err, DataslipError::CapabilityUnsupported(_)));

    // Under BestEffort -> succeeds with mixed_epoch_warning: true.
    let report = engine
        .resume_full_load(
            healthy_src,
            Arc::new(MockSink::new()),
            &req,
            "job_s10_epoch",
            CancellationToken::new(),
        )
        .await
        .expect("BestEffort resume succeeds");
    assert!(report.mixed_epoch_warning);
    assert_eq!(report.snapshot_consistency_used, SnapshotConsistency::None);
}

// ---------------------------------------------------------------------------
// Scenario 11: Checkpoint corruption
// ---------------------------------------------------------------------------

#[test]
fn s11_corrupt_sqlite_garbage_bytes_rejected() {
    // Real SqliteCheckpointStore + tempfile.
    let tmp = NamedTempFile::new().expect("temp file");
    std::fs::write(tmp.path(), b"this is definitely not a sqlite database!@#$%").expect("write");
    let err = SqliteCheckpointStore::open(tmp.path())
        .err()
        .expect("garbage bytes must fail open");
    assert!(matches!(err, DataslipError::CheckpointCorrupt(_)));
    assert!(!err.is_retryable());
    assert_eq!(err.exit_code(), 1);
}

#[tokio::test]
async fn s11_truncated_sqlite_db_rejected() {
    // Real SqliteCheckpointStore + tempfile.
    let tmp = NamedTempFile::new().expect("temp file");
    let path = tmp.path().to_path_buf();
    {
        let store = SqliteCheckpointStore::open(&path).expect("open valid");
        store
            .create_or_load_job(dataslip_core::JobRecord {
                checkpoint_schema_version: CHECKPOINT_SCHEMA_VERSION,
                job_id: "j_trunc".into(),
                pipeline_name: "p".into(),
                source_table: "s".into(),
                target_table: "t".into(),
                mode: "full".into(),
                status: JobStatus::Running,
                job_contract_hash: "h".into(),
                resolved_mapping_json: None,
                committed_watermark: None,
                upper_watermark: None,
                snapshot_epoch: None,
                active_staging_table: None,
                heartbeat_at_epoch_ms: 1,
            })
            .await
            .expect("insert");
    }
    // Truncate to partial header / first 100 bytes.
    let bytes = std::fs::read(&path).expect("read db");
    assert!(bytes.len() > 100);
    std::fs::write(&path, &bytes[..100]).expect("truncate");

    let err = SqliteCheckpointStore::open(&path)
        .err()
        .expect("truncated sqlite db must fail open");
    assert!(matches!(err, DataslipError::CheckpointCorrupt(_)));
}

#[tokio::test]
async fn s11_future_checkpoint_schema_version_rejected() {
    let tmp = NamedTempFile::new().expect("temp file");
    let path = tmp.path().to_path_buf();
    {
        let store = SqliteCheckpointStore::open(&path).expect("open");
        store
            .create_or_load_job(dataslip_core::JobRecord {
                checkpoint_schema_version: CHECKPOINT_SCHEMA_VERSION + 1,
                job_id: "future_v2".into(),
                pipeline_name: "p".into(),
                source_table: "s".into(),
                target_table: "t".into(),
                mode: "full".into(),
                status: JobStatus::Running,
                job_contract_hash: "h".into(),
                resolved_mapping_json: None,
                committed_watermark: None,
                upper_watermark: None,
                snapshot_epoch: None,
                active_staging_table: None,
                heartbeat_at_epoch_ms: 1,
            })
            .await
            .expect("insert future version row");
    }
    let reopened = SqliteCheckpointStore::open(&path).expect("reopen");
    let err = reopened
        .load_job("future_v2")
        .await
        .expect_err("must reject future version");
    assert!(matches!(err, DataslipError::CheckpointCorrupt(ref m) if m.contains("unsupported")));
}

#[tokio::test]
async fn s11_corrupt_status_and_watermark_json_rejected() {
    let tmp = NamedTempFile::new().expect("temp file");
    let path = tmp.path().to_path_buf();
    let store = SqliteCheckpointStore::open(&path).expect("open");
    store
        .create_or_load_job(dataslip_core::JobRecord {
            checkpoint_schema_version: CHECKPOINT_SCHEMA_VERSION,
            job_id: "bad_status".into(),
            pipeline_name: "p".into(),
            source_table: "s".into(),
            target_table: "t".into(),
            mode: "full".into(),
            status: JobStatus::Running,
            job_contract_hash: "h".into(),
            resolved_mapping_json: None,
            committed_watermark: None,
            upper_watermark: None,
            snapshot_epoch: None,
            active_staging_table: None,
            heartbeat_at_epoch_ms: 1,
        })
        .await
        .expect("insert");
    store
        .create_or_load_job(dataslip_core::JobRecord {
            checkpoint_schema_version: CHECKPOINT_SCHEMA_VERSION,
            job_id: "bad_wm".into(),
            pipeline_name: "p".into(),
            source_table: "s".into(),
            target_table: "t".into(),
            mode: "full".into(),
            status: JobStatus::Running,
            job_contract_hash: "h".into(),
            resolved_mapping_json: None,
            committed_watermark: None,
            upper_watermark: None,
            snapshot_epoch: None,
            active_staging_table: None,
            heartbeat_at_epoch_ms: 1,
        })
        .await
        .expect("insert");
    drop(store);

    let conn = Connection::open(&path).expect("raw open");
    conn.execute(
        "UPDATE dcs_jobs SET status = 'NotAValidStatus' WHERE job_id = 'bad_status'",
        [],
    )
    .expect("corrupt status");
    conn.execute(
        "UPDATE dcs_jobs SET committed_watermark_json = '{not json' WHERE job_id = 'bad_wm'",
        [],
    )
    .expect("corrupt wm");
    drop(conn);

    let reopened = SqliteCheckpointStore::open(&path).expect("reopen");
    assert!(matches!(
        reopened.load_job("bad_status").await,
        Err(DataslipError::CheckpointCorrupt(_))
    ));
    assert!(matches!(
        reopened.load_job("bad_wm").await,
        Err(DataslipError::CheckpointCorrupt(_))
    ));
    // Verify partition state corruption also returns CheckpointCorrupt.
    reopened
        .upsert_partition(PartitionRecord {
            job_id: "bad_status".into(),
            partition_id: "p0".into(),
            state: PartitionState::Succeeded,
            attempt_count: 1,
            rows_written: 1,
            last_error_code: None,
            updated_at_epoch_ms: 1,
        })
        .await
        .expect("upsert");
    drop(reopened);
    let conn = Connection::open(&path).expect("raw open");
    conn.execute(
        "UPDATE dcs_partitions SET state = 'CorruptState' WHERE job_id = 'bad_status'",
        [],
    )
    .expect("corrupt part state");
    drop(conn);
    let reopened = SqliteCheckpointStore::open(&path).expect("reopen");
    assert!(matches!(
        reopened.list_partitions("bad_status").await,
        Err(DataslipError::CheckpointCorrupt(_))
    ));
}

// ---------------------------------------------------------------------------
// Scenario 16: Simulated unwritable-path / OS I/O error (NOT literal full-disk)
// ---------------------------------------------------------------------------

#[test]
fn s16_simulated_unwritable_nonexistent_parent_dir() {
    // Simulated unwritable-path / OS I/O error (not a literal full-disk filesystem).
    let dir = TempDir::new().expect("tempdir");
    let bad_path = dir
        .path()
        .join("does_not_exist")
        .join("nested")
        .join("ckpt.db");
    let err = SqliteCheckpointStore::open(&bad_path)
        .err()
        .expect("opening inside non-existent parent dir must fail");
    assert!(matches!(err, DataslipError::Io(_)));
    assert!(!err.is_retryable());
    assert_eq!(err.exit_code(), 1);
}

#[test]
fn s16_simulated_unwritable_path_is_directory() {
    // Simulated unwritable-path / OS I/O error (opening an existing directory as a SQLite DB).
    let dir = TempDir::new().expect("tempdir");
    let err = SqliteCheckpointStore::open(dir.path())
        .err()
        .expect("opening directory as sqlite db must fail");
    assert!(matches!(err, DataslipError::Io(_)));
    assert!(!err.is_retryable());
    assert_eq!(err.exit_code(), 1);
}

// ---------------------------------------------------------------------------
// Scenario 19: Memory reservation exhaustion
// ---------------------------------------------------------------------------

#[tokio::test]
async fn s19_oversized_batch_fails_fast_in_transfer_engine() {
    // Real MemoryBudget + real TransferEngine + mock source/sink.
    let tmp = NamedTempFile::new().expect("temp sqlite");
    let store = Arc::new(SqliteCheckpointStore::open(tmp.path()).expect("open sqlite"));
    let engine = TransferEngine::new(store.clone());

    let big_batch = id_batch((0..100).collect());
    assert!(big_batch.get_array_memory_size() >= 800);

    let mut parts = BTreeMap::new();
    parts.insert("p0".into(), vec![big_batch]);

    let src = Arc::new(MockSource::new(
        id_schema(),
        parts,
        false,
        SourceBehavior::default(),
    ));
    let sink = Arc::new(MockSink::new());

    let mut req = base_req("job_s19_oversized");
    // reader_limit = 192, writer_limit = 64 -> batch >= 800 bytes must fail fast.
    req.max_arrow_memory_bytes = 256;
    req.writer_headroom_ratio = 0.25;

    let res = tokio::time::timeout(
        Duration::from_secs(5),
        engine.execute_full_load(src, sink.clone(), &req, CancellationToken::new()),
    )
    .await
    .expect("must fail fast without deadlocking");

    let err = res.expect_err("oversized batch must return error");
    assert!(
        matches!(err, DataslipError::OversizedBatch { batch_bytes, budget_bytes } if batch_bytes > budget_bytes && budget_bytes == 192),
        "unexpected error: {err:?}"
    );
    assert!(!err.is_retryable());

    let job = store
        .load_job("job_s19_oversized")
        .await
        .expect("load")
        .expect("exists");
    assert_eq!(job.status, JobStatus::Failed);
    assert_eq!(
        *sink.finalize_outcomes.lock().unwrap(),
        vec![JobOutcome::Failed]
    );
}

#[tokio::test]
async fn s19_reader_full_does_not_block_writer_headroom() {
    let budget = MemoryBudget::new(1000, 0.25).expect("budget");
    assert_eq!(budget.reader_limit(), 750);
    assert_eq!(budget.writer_limit(), 250);

    let _r = budget.acquire_reader(750).await.expect("fill reader");
    let _w = tokio::time::timeout(Duration::from_millis(200), budget.acquire_writer(250))
        .await
        .expect("writer must not deadlock when reader pool is full")
        .expect("writer acquires headroom");
    assert_eq!(budget.peak_used_bytes(), 1000);
}

#[tokio::test]
async fn s19_peak_memory_stays_bounded_across_batches() {
    let tmp = NamedTempFile::new().expect("temp sqlite");
    let store = Arc::new(SqliteCheckpointStore::open(tmp.path()).expect("open sqlite"));
    let engine = TransferEngine::new(store);

    let mut batches = Vec::new();
    for i in 0..8 {
        batches.push(id_batch((i * 10..i * 10 + 10).collect()));
    }
    let mut parts = BTreeMap::new();
    parts.insert("p0".into(), batches);

    let src = Arc::new(MockSource::new(
        id_schema(),
        parts,
        false,
        SourceBehavior::default(),
    ));
    let sink = Arc::new(MockSink::new());

    let mut req = base_req("job_s19_bounded");
    req.max_arrow_memory_bytes = 2048;
    req.writer_headroom_ratio = 0.25;
    req.channel_capacity = 2;

    let report = engine
        .execute_full_load(src, sink, &req, CancellationToken::new())
        .await
        .expect("bounded transfer succeeds");

    assert_eq!(report.rows_read, 80);
    assert_eq!(report.rows_written, 80);
    assert!(report.peak_arrow_memory_bytes > 0);
    assert!(
        report.peak_arrow_memory_bytes <= req.max_arrow_memory_bytes,
        "peak {} exceeded limit {}",
        report.peak_arrow_memory_bytes,
        req.max_arrow_memory_bytes
    );
}
