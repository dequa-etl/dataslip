use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use arrow_array::{Array, Int64Array, RecordBatch, TimestampMicrosecondArray};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use async_trait::async_trait;
use futures::StreamExt;
use tokio_util::sync::CancellationToken;

use dataslip_core::{
    apply_watermark_lookback, build_watermark_filters, CanonicalColumn, CanonicalSchema,
    CanonicalType, CheckpointStore, Connector, ConnectorCapabilities, DataslipError, DialectQuoter,
    EpochTarget, EpochTransformSpec, EpochUnit, FilterOp, FilterPredicate, InMemoryCheckpointStore,
    JobOutcome, MemoryReservationHandle, PartitionBounds, PartitionRecord, PartitionSpec,
    PartitionState, PrepareTargetRequest, ReadPartitionRequest, ReadPlanRequest, RecordBatchStream,
    SchemaEvolutionPolicy, SinkConnector, SourceConnector, TableRef, TargetContext,
    TransactionLevel, TransferEngine, TransferRequest, WatermarkColumn, WatermarkScalar,
    WatermarkValue, WriteMode, WriteStats,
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

fn test_caps() -> ConnectorCapabilities {
    ConnectorCapabilities {
        bulk_read: true,
        bulk_write: true,
        streaming_read: true,
        arrow_native_wire: true,
        durable_time_travel: false,
        persistent_staging: false,
        transactions: TransactionLevel::MultiStatement,
        supported_write_modes: vec![
            WriteMode::Append,
            WriteMode::Upsert,
            WriteMode::Merge,
            WriteMode::TruncateLoad,
            WriteMode::StagingSwap,
        ],
        supported_schema_policies: vec![SchemaEvolutionPolicy::Strict],
        range_partitioning: false,
        row_count_verification: false,
        max_recommended_parallelism: 2,
    }
}

struct MockSource {
    schema: CanonicalSchema,
    batches_by_part: BTreeMap<String, Vec<RecordBatch>>,
    caps: ConnectorCapabilities,
    quoter: TestQuoter,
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
        _snapshot: Option<&dataslip_core::SnapshotHandle>,
        _mem: MemoryReservationHandle,
        _cancel: CancellationToken,
    ) -> Result<RecordBatchStream, DataslipError> {
        let batches = self
            .batches_by_part
            .get(&req.partition.id)
            .cloned()
            .unwrap_or_default();
        Ok(Box::pin(futures::stream::iter(batches.into_iter().map(Ok))))
    }

    async fn fetch_max_watermark(
        &self,
        _table: &TableRef,
        _columns: &[WatermarkColumn],
        _filters: &[FilterPredicate],
    ) -> Result<WatermarkValue, DataslipError> {
        Ok(WatermarkValue {
            values: vec![WatermarkScalar::Int(1_735_134_700)],
        })
    }
}

struct RecordingSink {
    received: Arc<Mutex<Vec<RecordBatch>>>,
    caps: ConnectorCapabilities,
    quoter: TestQuoter,
}

#[async_trait]
impl Connector for RecordingSink {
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
        Ok(CanonicalSchema { columns: vec![] })
    }
    async fn close(&self) -> Result<(), DataslipError> {
        Ok(())
    }
}

#[async_trait]
impl SinkConnector for RecordingSink {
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
        _partition: &PartitionSpec,
        mut stream: RecordBatchStream,
        _mem: MemoryReservationHandle,
        _cancel: CancellationToken,
    ) -> Result<WriteStats, DataslipError> {
        let mut rows = 0u64;
        let mut bytes = 0u64;
        while let Some(item) = stream.next().await {
            let batch = item?;
            rows += batch.num_rows() as u64;
            bytes += batch.get_array_memory_size() as u64;
            self.received.lock().expect("lock").push(batch);
        }
        Ok(WriteStats {
            rows_written: rows,
            bytes_written: bytes,
            duration_ms: 0,
        })
    }

    async fn finalize_target(
        &self,
        _ctx: &TargetContext,
        _outcome: JobOutcome,
    ) -> Result<(), DataslipError> {
        Ok(())
    }
}

fn sample_schema() -> CanonicalSchema {
    CanonicalSchema {
        columns: vec![
            CanonicalColumn {
                name: "id".into(),
                data_type: CanonicalType::Int64,
                nullable: false,
                is_primary_key: true,
            },
            CanonicalColumn {
                name: "created_ts".into(),
                data_type: CanonicalType::Int64,
                nullable: true,
                is_primary_key: false,
            },
            CanonicalColumn {
                name: "updated_at".into(),
                data_type: CanonicalType::Int64,
                nullable: false,
                is_primary_key: false,
            },
        ],
    }
}

fn sample_batch(ids: Vec<i64>, created: Vec<Option<i64>>, updated: Vec<i64>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("created_ts", DataType::Int64, true),
        Field::new("updated_at", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(created)),
            Arc::new(Int64Array::from(updated)),
        ],
    )
    .expect("batch")
}

#[tokio::test]
async fn test_full_load_applies_transforms_to_sink_batches() {
    let mut parts = BTreeMap::new();
    parts.insert(
        "p0".into(),
        vec![sample_batch(
            vec![1, 2],
            vec![Some(1_735_134_672), None],
            vec![1_735_134_680, 1_735_134_690],
        )],
    );
    let source = Arc::new(MockSource {
        schema: sample_schema(),
        batches_by_part: parts,
        caps: test_caps(),
        quoter: TestQuoter,
    });
    let received = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::new(RecordingSink {
        received: Arc::clone(&received),
        caps: test_caps(),
        quoter: TestQuoter,
    });

    let mut transforms = BTreeMap::new();
    transforms.insert(
        "created_ts".to_string(),
        EpochTransformSpec {
            target_name: Some("created_at".to_string()),
            from: EpochUnit::Seconds,
            to: EpochTarget::TimestampMicrosUtc,
        },
    );

    let req = TransferRequest {
        job_id: Some("job-transform-full".into()),
        source_table: TableRef {
            catalog: None,
            schema: None,
            name: "events".into(),
        },
        target_table: TableRef {
            catalog: None,
            schema: None,
            name: "events_out".into(),
        },
        transforms,
        ..Default::default()
    };

    let engine = TransferEngine::new(Arc::new(InMemoryCheckpointStore::default()));
    let report = engine
        .execute_full_load(source, sink, &req, CancellationToken::new())
        .await
        .expect("full load succeeds");
    assert_eq!(report.rows_written, 2);

    let batches = received.lock().expect("lock");
    assert_eq!(batches.len(), 1);
    let out = &batches[0];
    assert_eq!(out.schema().field(1).name(), "created_at");
    assert_eq!(
        out.schema().field(1).data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    );
    let ts = out
        .column(1)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("TimestampMicrosecondArray");
    assert_eq!(ts.value(0), 1_735_134_672_000_000);
    assert!(ts.is_null(1));
}

#[tokio::test]
async fn test_resume_applies_transforms_and_detects_contract_drift() {
    let mut parts = BTreeMap::new();
    parts.insert(
        "p0".into(),
        vec![sample_batch(
            vec![1],
            vec![Some(1_735_134_672)],
            vec![1_735_134_680],
        )],
    );
    parts.insert(
        "p1".into(),
        vec![sample_batch(
            vec![2],
            vec![Some(1_735_134_700)],
            vec![1_735_134_710],
        )],
    );

    let source = Arc::new(MockSource {
        schema: sample_schema(),
        batches_by_part: parts,
        caps: test_caps(),
        quoter: TestQuoter,
    });
    let received = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::new(RecordingSink {
        received: Arc::clone(&received),
        caps: test_caps(),
        quoter: TestQuoter,
    });
    let checkpoints = Arc::new(InMemoryCheckpointStore::default());

    let mut transforms = BTreeMap::new();
    transforms.insert(
        "created_ts".to_string(),
        EpochTransformSpec {
            target_name: Some("created_at".to_string()),
            from: EpochUnit::Seconds,
            to: EpochTarget::TimestampMicrosUtc,
        },
    );

    let base_req = TransferRequest {
        job_id: Some("job-resume-tx".into()),
        source_table: TableRef {
            catalog: None,
            schema: None,
            name: "events".into(),
        },
        target_table: TableRef {
            catalog: None,
            schema: None,
            name: "events_out".into(),
        },
        transforms: transforms.clone(),
        ..Default::default()
    };

    let engine = TransferEngine::new(checkpoints.clone());
    engine
        .execute_full_load(
            source.clone(),
            sink.clone(),
            &base_req,
            CancellationToken::new(),
        )
        .await
        .expect("initial run");

    // Changing transforms on resume must fail with SchemaChangedOnResume.
    let mut drifted_req = base_req.clone();
    drifted_req.transforms.clear();
    let drift_err = engine
        .resume_full_load(
            source.clone(),
            sink.clone(),
            &drifted_req,
            "job-resume-tx",
            CancellationToken::new(),
        )
        .await
        .expect_err("transform change must drift contract hash");
    assert!(matches!(
        drift_err,
        DataslipError::SchemaChangedOnResume { .. }
    ));

    // Re-mark p1 as Failed and verify resume replays only p1 with transforms applied.
    received.lock().expect("lock").clear();
    checkpoints
        .upsert_partition(PartitionRecord {
            job_id: "job-resume-tx".into(),
            partition_id: "p1".into(),
            state: PartitionState::Failed,
            attempt_count: 1,
            rows_written: 0,
            last_error_code: Some("transient".into()),
            updated_at_epoch_ms: 0,
        })
        .await
        .expect("mark p1 failed");

    let resume_report = engine
        .resume_full_load(
            source,
            sink,
            &base_req,
            "job-resume-tx",
            CancellationToken::new(),
        )
        .await
        .expect("resume succeeds");
    assert_eq!(resume_report.rows_written, 1);

    let batches = received.lock().expect("lock");
    assert_eq!(batches.len(), 1);
    let out = &batches[0];
    assert_eq!(out.schema().field(1).name(), "created_at");
    let ts = out
        .column(1)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("TimestampMicrosecondArray");
    assert_eq!(ts.value(0), 1_735_134_700_000_000);
}

struct CapturingWatermarkSource {
    schema: CanonicalSchema,
    upper_wm: WatermarkValue,
    captured_filters: Arc<Mutex<Vec<FilterPredicate>>>,
    caps: ConnectorCapabilities,
    quoter: TestQuoter,
}

#[async_trait]
impl Connector for CapturingWatermarkSource {
    fn id(&self) -> &str {
        "capturing-src"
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
impl SourceConnector for CapturingWatermarkSource {
    async fn plan_partitions(
        &self,
        req: &ReadPlanRequest,
    ) -> Result<Vec<PartitionSpec>, DataslipError> {
        *self.captured_filters.lock().expect("lock") = req.filters.clone();
        Ok(vec![])
    }

    async fn read_partition(
        &self,
        _req: &ReadPartitionRequest,
        _snapshot: Option<&dataslip_core::SnapshotHandle>,
        _mem: MemoryReservationHandle,
        _cancel: CancellationToken,
    ) -> Result<RecordBatchStream, DataslipError> {
        Ok(Box::pin(futures::stream::empty()))
    }

    async fn fetch_max_watermark(
        &self,
        _table: &TableRef,
        _columns: &[WatermarkColumn],
        _filters: &[FilterPredicate],
    ) -> Result<WatermarkValue, DataslipError> {
        Ok(self.upper_wm.clone())
    }
}

#[tokio::test]
async fn test_composite_watermark_and_lookback_in_execute_incremental() {
    // Unit-level checks on lookback subtraction and tie-breaker reset.
    let prev = WatermarkValue {
        values: vec![
            WatermarkScalar::TimestampMicros(100_000_000),
            WatermarkScalar::Int(42),
        ],
    };
    let (adjusted, applied) = apply_watermark_lookback(&prev, 30);
    assert!(applied);
    assert_eq!(
        adjusted,
        WatermarkValue {
            values: vec![
                WatermarkScalar::TimestampMicros(70_000_000),
                WatermarkScalar::Null,
            ],
        }
    );

    // Single column without lookback uses strict Gt + Lte.
    let single_filters = build_watermark_filters(
        &[WatermarkColumn {
            name: "updated_at".into(),
            is_temporal: true,
        }],
        Some(&WatermarkValue {
            values: vec![WatermarkScalar::TimestampMicros(100_000_000)],
        }),
        &WatermarkValue {
            values: vec![WatermarkScalar::TimestampMicros(200_000_000)],
        },
        0,
    );
    assert_eq!(single_filters.len(), 2);
    assert_eq!(single_filters[0].op, FilterOp::Gt);
    assert_eq!(
        single_filters[0].value,
        Some(serde_json::json!(100_000_000))
    );
    assert_eq!(single_filters[1].op, FilterOp::Lte);
    assert_eq!(
        single_filters[1].value,
        Some(serde_json::json!(200_000_000))
    );

    // End-to-end composite watermark + lookback_seconds via execute_incremental.
    let schema = CanonicalSchema {
        columns: vec![
            CanonicalColumn {
                name: "id".into(),
                data_type: CanonicalType::Int64,
                nullable: false,
                is_primary_key: true,
            },
            CanonicalColumn {
                name: "updated_at".into(),
                data_type: CanonicalType::TimestampMicrosUtc,
                nullable: false,
                is_primary_key: false,
            },
            CanonicalColumn {
                name: "seq".into(),
                data_type: CanonicalType::Int64,
                nullable: false,
                is_primary_key: false,
            },
        ],
    };
    let wm_cols = vec![
        WatermarkColumn {
            name: "updated_at".into(),
            is_temporal: true,
        },
        WatermarkColumn {
            name: "seq".into(),
            is_temporal: false,
        },
    ];
    let captured_filters = Arc::new(Mutex::new(Vec::new()));
    let upper = WatermarkValue {
        values: vec![
            WatermarkScalar::TimestampMicros(200_000_000),
            WatermarkScalar::Int(99),
        ],
    };
    let source = Arc::new(CapturingWatermarkSource {
        schema,
        upper_wm: upper.clone(),
        captured_filters: Arc::clone(&captured_filters),
        caps: test_caps(),
        quoter: TestQuoter,
    });
    let sink = Arc::new(RecordingSink {
        received: Arc::new(Mutex::new(Vec::new())),
        caps: test_caps(),
        quoter: TestQuoter,
    });
    let checkpoints = Arc::new(InMemoryCheckpointStore::default());
    let engine = TransferEngine::new(checkpoints.clone());

    let req = TransferRequest {
        job_id: Some("inc-comp-1".into()),
        source_table: TableRef {
            catalog: None,
            schema: None,
            name: "events".into(),
        },
        target_table: TableRef {
            catalog: None,
            schema: None,
            name: "events_out".into(),
        },
        ..Default::default()
    };

    // Run 1 commits full composite watermark (200s, 99).
    let r1 = engine
        .execute_incremental(
            source.clone(),
            sink.clone(),
            &req,
            &wm_cols,
            30,
            false,
            None,
            CancellationToken::new(),
        )
        .await
        .expect("run 1");
    assert_eq!(r1.committed_watermark, Some(upper.clone()));

    // Run 2 with lookback_seconds=30 must emit updated_at >= 170_000_000 AND updated_at <= 200_000_000
    // (no unsound `seq` AND predicate).
    let req2 = TransferRequest {
        job_id: Some("inc-comp-2".into()),
        ..req
    };
    let r2 = engine
        .execute_incremental(
            source,
            sink,
            &req2,
            &wm_cols,
            30,
            false,
            Some("inc-comp-1"),
            CancellationToken::new(),
        )
        .await
        .expect("run 2");
    assert_eq!(r2.committed_watermark, Some(upper));

    let filters = captured_filters.lock().expect("lock").clone();
    assert_eq!(filters.len(), 2);
    assert_eq!(filters[0].column, "updated_at");
    assert_eq!(filters[0].op, FilterOp::Gte);
    assert_eq!(filters[0].value, Some(serde_json::json!(170_000_000)));
    assert_eq!(filters[1].column, "updated_at");
    assert_eq!(filters[1].op, FilterOp::Lte);
    assert_eq!(filters[1].value, Some(serde_json::json!(200_000_000)));
}

#[tokio::test]
async fn test_rejects_transform_on_primary_key_and_watermark_column() {
    let source = Arc::new(MockSource {
        schema: sample_schema(),
        batches_by_part: BTreeMap::new(),
        caps: test_caps(),
        quoter: TestQuoter,
    });
    let sink = Arc::new(RecordingSink {
        received: Arc::new(Mutex::new(Vec::new())),
        caps: test_caps(),
        quoter: TestQuoter,
    });
    let engine = TransferEngine::new(Arc::new(InMemoryCheckpointStore::default()));

    // 1. Primary key rejected in full load
    let mut pk_transforms = BTreeMap::new();
    pk_transforms.insert(
        "id".to_string(),
        EpochTransformSpec {
            target_name: None,
            from: EpochUnit::Seconds,
            to: EpochTarget::TimestampMicrosUtc,
        },
    );
    let pk_req = TransferRequest {
        source_table: TableRef {
            catalog: None,
            schema: None,
            name: "events".into(),
        },
        target_table: TableRef {
            catalog: None,
            schema: None,
            name: "events_out".into(),
        },
        transforms: pk_transforms,
        ..Default::default()
    };
    let err = engine
        .execute_full_load(
            source.clone(),
            sink.clone(),
            &pk_req,
            CancellationToken::new(),
        )
        .await
        .expect_err("must reject transform on primary key");
    assert!(matches!(err, DataslipError::ConfigInvalid(_)));

    // 2. Watermark column rejected in incremental load
    let mut wm_transforms = BTreeMap::new();
    wm_transforms.insert(
        "updated_at".to_string(),
        EpochTransformSpec {
            target_name: None,
            from: EpochUnit::Seconds,
            to: EpochTarget::TimestampMicrosUtc,
        },
    );
    let wm_req = TransferRequest {
        source_table: TableRef {
            catalog: None,
            schema: None,
            name: "events".into(),
        },
        target_table: TableRef {
            catalog: None,
            schema: None,
            name: "events_out".into(),
        },
        transforms: wm_transforms,
        ..Default::default()
    };
    let err = engine
        .execute_incremental(
            source,
            sink,
            &wm_req,
            &[WatermarkColumn {
                name: "updated_at".into(),
                is_temporal: false,
            }],
            60,
            false,
            None,
            CancellationToken::new(),
        )
        .await
        .expect_err("must reject transform on watermark column");
    assert!(matches!(err, DataslipError::ConfigInvalid(_)));
}
