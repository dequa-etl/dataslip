//! P0 Database, Write-Mode, and Connection Failure E2E Audit Tests
//!
//! Coverage classification:
//! - Scenarios 12, 13, 14: **Real SQLite integration** (using `tempfile` SQLite DBs + `TransferEngine`).
//! - Scenario 15: **Real SQLite + simulated mid-stream reader failure** (verifies live table untouched
//!   and `_dataslip_stage_*` table cleaned up).
//! - Scenario 17: **Real `PostgresConnector` URI / TCP connection failure** (no Docker required;
//!   verifies secret redaction and error classification/fail-fast behavior).
//! - Scenario 18: Audited via code inspection of `crates/dataslip-connectors/src/postgres.rs`
//!   (Docker daemon stopped in this environment, so live PG tx rollback is external-infra-blocked).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use dataslip_connectors::{PostgresConnector, SqliteConnector};
use dataslip_core::{
    CanonicalSchema, Connector, ConnectorCapabilities, DataslipError, DialectQuoter,
    InMemoryCheckpointStore, MemoryReservationHandle, PartitionBounds, PartitionSpec,
    ReadPartitionRequest, ReadPlanRequest, RecordBatchStream, SecretValue, SourceConnector,
    TableRef, TransferEngine, TransferRequest, WriteMode,
};
use rusqlite::Connection;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

/// In-memory Arrow source that emits prebuilt `RecordBatch`es (optionally injecting an error
/// on a specific batch index) for deterministic testing of duplicate PKs and mid-stream failures.
struct SyntheticSource {
    id: String,
    inner: Arc<SqliteConnector>,
    batches: Vec<RecordBatch>,
    fail_on_batch: Option<usize>,
    emitted: AtomicUsize,
}

impl SyntheticSource {
    fn new(
        id: &str,
        inner: Arc<SqliteConnector>,
        batches: Vec<RecordBatch>,
        fail_on_batch: Option<usize>,
    ) -> Self {
        Self {
            id: id.to_string(),
            inner,
            batches,
            fail_on_batch,
            emitted: AtomicUsize::new(0),
        }
    }
}

#[async_trait]
impl Connector for SyntheticSource {
    fn id(&self) -> &str {
        &self.id
    }

    fn quoter(&self) -> &dyn DialectQuoter {
        self.inner.quoter()
    }

    fn capabilities(&self) -> &ConnectorCapabilities {
        self.inner.capabilities()
    }

    async fn health_check(&self) -> Result<(), DataslipError> {
        Ok(())
    }

    async fn describe_table(&self, table: &TableRef) -> Result<CanonicalSchema, DataslipError> {
        self.inner.describe_table(table).await
    }

    async fn close(&self) -> Result<(), DataslipError> {
        Ok(())
    }
}

#[async_trait]
impl SourceConnector for SyntheticSource {
    async fn plan_partitions(
        &self,
        _req: &ReadPlanRequest,
    ) -> Result<Vec<PartitionSpec>, DataslipError> {
        Ok(vec![PartitionSpec {
            id: "p0".into(),
            bounds: PartitionBounds::FullScan,
            estimated_rows: None,
        }])
    }

    async fn read_partition(
        &self,
        _req: &ReadPartitionRequest,
        _snapshot: Option<&dataslip_core::SnapshotHandle>,
        _mem: MemoryReservationHandle,
        _cancel: CancellationToken,
    ) -> Result<RecordBatchStream, DataslipError> {
        let batches = self.batches.clone();
        let fail_on = self.fail_on_batch;
        let idx = self.emitted.fetch_add(1, Ordering::SeqCst);
        let _ = idx;
        let stream = futures::stream::iter(batches.into_iter().enumerate().map(move |(i, b)| {
            if fail_on == Some(i) {
                Err(DataslipError::Io(
                    "simulated mid-stream read failure".into(),
                ))
            } else {
                Ok(b)
            }
        }));
        Ok(Box::pin(stream))
    }

    async fn fetch_max_watermark(
        &self,
        _table: &TableRef,
        _columns: &[dataslip_core::WatermarkColumn],
        _filters: &[dataslip_core::FilterPredicate],
    ) -> Result<dataslip_core::WatermarkValue, DataslipError> {
        Err(DataslipError::CapabilityUnsupported(
            "SyntheticSource does not support watermark fetch".into(),
        ))
    }
}

fn make_items_batch(ids: &[i64], names: &[&str]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(
                names.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
            )),
        ],
    )
    .expect("valid RecordBatch")
}

fn create_items_table(path: &std::path::Path, rows: &[(i64, &str)]) {
    let conn = Connection::open(path).expect("open sqlite");
    conn.execute_batch(
        "CREATE TABLE items (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL
        );",
    )
    .expect("create items");
    let mut stmt = conn
        .prepare("INSERT INTO items (id, name) VALUES (?1, ?2)")
        .expect("prepare insert");
    for (id, name) in rows {
        stmt.execute(rusqlite::params![id, name])
            .expect("insert row");
    }
}

fn read_items(path: &std::path::Path, table: &str) -> Vec<(i64, String)> {
    let conn = Connection::open(path).expect("open sqlite");
    let sql = format!("SELECT id, name FROM \"{table}\" ORDER BY id ASC");
    let mut stmt = conn.prepare(&sql).expect("prepare select");
    stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .expect("query")
        .map(|r| r.expect("row"))
        .collect()
}

fn list_tables(path: &std::path::Path) -> Vec<String> {
    let conn = Connection::open(path).expect("open sqlite");
    let mut stmt = conn
        .prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
        .expect("prepare");
    stmt.query_map([], |r| r.get::<_, String>(0))
        .expect("query")
        .map(|r| r.expect("name"))
        .collect()
}

fn list_staging_tables(path: &std::path::Path) -> Vec<String> {
    list_tables(path)
        .into_iter()
        .filter(|t| t.starts_with("_dataslip_stage_"))
        .collect()
}

fn items_req(mode: WriteMode, create_if_missing: bool) -> TransferRequest {
    TransferRequest {
        pipeline_name: "p0_db_audit".into(),
        source_table: TableRef {
            catalog: None,
            schema: None,
            name: "items".into(),
        },
        target_table: TableRef {
            catalog: None,
            schema: None,
            name: "items".into(),
        },
        write_mode: mode,
        create_if_missing,
        batch_target_rows: 100,
        read_parallelism: 1,
        ..Default::default()
    }
}

// ---------------------------------------------------------------------------
// Scenario 12: Duplicate primary keys in source batch (Append vs Upsert vs Merge)
// Classification: Real SQLite integration + SyntheticSource for duplicate PKs
// ---------------------------------------------------------------------------
#[tokio::test]
async fn scenario_12_duplicate_primary_keys_sqlite_modes() {
    let dir = TempDir::new().expect("tempdir");
    let src_schema_db = dir.path().join("src_schema.db");
    create_items_table(&src_schema_db, &[]);
    let schema_conn = Arc::new(SqliteConnector::new("src_schema", &src_schema_db));

    let dup_batch = make_items_batch(&[1, 2, 1], &["first", "two", "second"]);

    // 12a: Append must fail with DataConstraintViolation and roll back the batch.
    {
        let tgt_db = dir.path().join("tgt_append.db");
        create_items_table(&tgt_db, &[]);
        let source = Arc::new(SyntheticSource::new(
            "dup_src",
            schema_conn.clone(),
            vec![dup_batch.clone()],
            None,
        ));
        let sink = Arc::new(SqliteConnector::new("tgt", &tgt_db));
        let engine = TransferEngine::new(Arc::new(InMemoryCheckpointStore::default()));
        let err = engine
            .execute_full_load(
                source,
                sink,
                &items_req(WriteMode::Append, false),
                CancellationToken::new(),
            )
            .await
            .expect_err("Append with duplicate PK in source batch must fail");
        assert!(
            matches!(err, DataslipError::DataConstraintViolation(_)),
            "expected DataConstraintViolation, got: {err:?}"
        );
        assert!(
            read_items(&tgt_db, "items").is_empty(),
            "failed Append batch must roll back completely"
        );
    }

    // 12b: Upsert deduplicates duplicate PKs in source batch (last-row-wins).
    {
        let tgt_db = dir.path().join("tgt_upsert.db");
        create_items_table(&tgt_db, &[]);
        let source = Arc::new(SyntheticSource::new(
            "dup_src",
            schema_conn.clone(),
            vec![dup_batch.clone()],
            None,
        ));
        let sink = Arc::new(SqliteConnector::new("tgt", &tgt_db));
        let engine = TransferEngine::new(Arc::new(InMemoryCheckpointStore::default()));
        let report = engine
            .execute_full_load(
                source,
                sink,
                &items_req(WriteMode::Upsert, false),
                CancellationToken::new(),
            )
            .await
            .expect("Upsert with duplicate PK should succeed idempotently");
        assert_eq!(report.rows_read, 3);
        let rows = read_items(&tgt_db, "items");
        assert_eq!(
            rows,
            vec![(1, "second".to_string()), (2, "two".to_string())]
        );
    }

    // 12c: Merge deduplicates duplicate PKs via staging table and commits cleanly.
    {
        let tgt_db = dir.path().join("tgt_merge.db");
        create_items_table(&tgt_db, &[(99, "untouched")]);
        let source = Arc::new(SyntheticSource::new(
            "dup_src",
            schema_conn,
            vec![dup_batch],
            None,
        ));
        let sink = Arc::new(SqliteConnector::new("tgt", &tgt_db));
        let engine = TransferEngine::new(Arc::new(InMemoryCheckpointStore::default()));
        engine
            .execute_full_load(
                source,
                sink,
                &items_req(WriteMode::Merge, false),
                CancellationToken::new(),
            )
            .await
            .expect("Merge with duplicate PK should succeed idempotently");
        let rows = read_items(&tgt_db, "items");
        assert_eq!(
            rows,
            vec![
                (1, "second".to_string()),
                (2, "two".to_string()),
                (99, "untouched".to_string()),
            ]
        );
        assert!(
            list_staging_tables(&tgt_db).is_empty(),
            "Merge must drop staging table after commit"
        );
    }
}

// ---------------------------------------------------------------------------
// Scenario 13: Upsert conflicts & idempotency
// Classification: Real SQLite integration
// ---------------------------------------------------------------------------
#[tokio::test]
async fn scenario_13_upsert_idempotent_conflict_resolution() {
    let dir = TempDir::new().expect("tempdir");
    let src_db = dir.path().join("src.db");
    let tgt_db = dir.path().join("tgt.db");

    create_items_table(&src_db, &[(1, "alpha_v2"), (2, "beta_v2")]);
    create_items_table(&tgt_db, &[(1, "alpha_v1"), (3, "gamma_keep")]);

    let source = Arc::new(SqliteConnector::new("src", &src_db));
    let sink = Arc::new(SqliteConnector::new("tgt", &tgt_db));
    let engine = TransferEngine::new(Arc::new(InMemoryCheckpointStore::default()));

    // First Upsert
    engine
        .execute_full_load(
            source.clone(),
            sink.clone(),
            &items_req(WriteMode::Upsert, false),
            CancellationToken::new(),
        )
        .await
        .expect("first upsert");

    let after_first = read_items(&tgt_db, "items");
    assert_eq!(
        after_first,
        vec![
            (1, "alpha_v2".to_string()),
            (2, "beta_v2".to_string()),
            (3, "gamma_keep".to_string()),
        ]
    );

    // Second Upsert (re-run) must be completely idempotent
    engine
        .execute_full_load(
            source,
            sink,
            &items_req(WriteMode::Upsert, false),
            CancellationToken::new(),
        )
        .await
        .expect("second upsert");

    let after_second = read_items(&tgt_db, "items");
    assert_eq!(after_second, after_first);
}

// ---------------------------------------------------------------------------
// Scenario 14: Merge failures (missing PK, schema mismatch, mid-batch failure)
// Classification: Real SQLite integration + simulated mid-stream failure
// ---------------------------------------------------------------------------
#[tokio::test]
async fn scenario_14_merge_failures_rollback_and_cleanup() {
    let dir = TempDir::new().expect("tempdir");

    // 14a: Missing PK on source table -> ConfigInvalid (exit_code = 2)
    {
        let src_db = dir.path().join("src_nopk.db");
        let tgt_db = dir.path().join("tgt_nopk.db");
        {
            let c = Connection::open(&src_db).expect("open");
            c.execute_batch(
                "CREATE TABLE items (id INTEGER, name TEXT); INSERT INTO items VALUES (1, 'a');",
            )
            .expect("seed src");
            let t = Connection::open(&tgt_db).expect("open");
            t.execute_batch(
                "CREATE TABLE items (id INTEGER, name TEXT); INSERT INTO items VALUES (9, 'keep');",
            )
            .expect("seed tgt");
        }
        let source = Arc::new(SqliteConnector::new("src", &src_db));
        let sink = Arc::new(SqliteConnector::new("tgt", &tgt_db));
        let engine = TransferEngine::new(Arc::new(InMemoryCheckpointStore::default()));
        let err = engine
            .execute_full_load(
                source,
                sink,
                &items_req(WriteMode::Merge, false),
                CancellationToken::new(),
            )
            .await
            .expect_err("Merge without PK must fail");
        assert!(
            matches!(err, DataslipError::ConfigInvalid(_)),
            "expected ConfigInvalid, got: {err:?}"
        );
        assert_eq!(err.exit_code(), 2);
        assert_eq!(read_items(&tgt_db, "items"), vec![(9, "keep".to_string())]);
        assert!(list_staging_tables(&tgt_db).is_empty());
    }

    // 14b: Schema mismatch under Strict policy -> SchemaMismatch (exit_code = 2)
    {
        let src_db = dir.path().join("src_mismatch.db");
        let tgt_db = dir.path().join("tgt_mismatch.db");
        create_items_table(&src_db, &[(1, "a")]);
        {
            let t = Connection::open(&tgt_db).expect("open");
            t.execute_batch(
                "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL, extra TEXT);
                 INSERT INTO items VALUES (9, 'keep', 'x');",
            )
            .expect("seed tgt");
        }
        let source = Arc::new(SqliteConnector::new("src", &src_db));
        let sink = Arc::new(SqliteConnector::new("tgt", &tgt_db));
        let engine = TransferEngine::new(Arc::new(InMemoryCheckpointStore::default()));
        let err = engine
            .execute_full_load(
                source,
                sink,
                &items_req(WriteMode::Merge, false),
                CancellationToken::new(),
            )
            .await
            .expect_err("Merge with schema mismatch must fail");
        assert!(
            matches!(err, DataslipError::SchemaMismatch(_)),
            "expected SchemaMismatch, got: {err:?}"
        );
        assert_eq!(err.exit_code(), 2);
        assert_eq!(read_items(&tgt_db, "items"), vec![(9, "keep".to_string())]);
        assert!(list_staging_tables(&tgt_db).is_empty());
    }

    // 14c: Mid-stream failure during Merge -> live target untouched & staging table dropped
    {
        let src_db = dir.path().join("src_midfail.db");
        let tgt_db = dir.path().join("tgt_midfail.db");
        create_items_table(&src_db, &[]);
        create_items_table(&tgt_db, &[(10, "original")]);

        let b0 = make_items_batch(&[1, 2], &["new1", "new2"]);
        let b1 = make_items_batch(&[3], &["never"]);
        let schema_conn = Arc::new(SqliteConnector::new("src", &src_db));
        let source = Arc::new(SyntheticSource::new(
            "midfail_src",
            schema_conn,
            vec![b0, b1],
            Some(1),
        ));
        let sink = Arc::new(SqliteConnector::new("tgt", &tgt_db));
        let engine = TransferEngine::new(Arc::new(InMemoryCheckpointStore::default()));
        let err = engine
            .execute_full_load(
                source,
                sink,
                &items_req(WriteMode::Merge, false),
                CancellationToken::new(),
            )
            .await
            .expect_err("mid-stream Merge failure must return Err");
        assert!(matches!(err, DataslipError::Io(_)));
        assert_eq!(
            read_items(&tgt_db, "items"),
            vec![(10, "original".to_string())],
            "live target must remain untouched after mid-stream Merge failure"
        );
        assert!(
            list_staging_tables(&tgt_db).is_empty(),
            "no leaked _dataslip_stage_* table allowed after failed Merge"
        );
    }
}

// ---------------------------------------------------------------------------
// Scenario 15: StagingSwap rollback on mid-stream failure
// Classification: Real SQLite + simulated mid-stream failure
// ---------------------------------------------------------------------------
#[tokio::test]
async fn scenario_15_staging_swap_rollback_no_leaked_stage_table() {
    let dir = TempDir::new().expect("tempdir");
    let src_db = dir.path().join("src.db");
    let tgt_db = dir.path().join("tgt.db");
    create_items_table(&src_db, &[]);
    create_items_table(&tgt_db, &[(1, "live_one"), (2, "live_two")]);

    let b0 = make_items_batch(&[100, 101], &["staged_a", "staged_b"]);
    let b1 = make_items_batch(&[102], &["staged_c"]);

    let schema_conn = Arc::new(SqliteConnector::new("src", &src_db));
    let source = Arc::new(SyntheticSource::new(
        "swap_fail_src",
        schema_conn,
        vec![b0, b1],
        Some(1),
    ));
    let sink = Arc::new(SqliteConnector::new("tgt", &tgt_db));
    let engine = TransferEngine::new(Arc::new(InMemoryCheckpointStore::default()));

    let err = engine
        .execute_full_load(
            source,
            sink,
            &items_req(WriteMode::StagingSwap, false),
            CancellationToken::new(),
        )
        .await
        .expect_err("StagingSwap must fail when stream errors mid-flight");

    assert!(
        matches!(err, DataslipError::Io(_)),
        "expected Io error, got: {err:?}"
    );
    assert_eq!(
        read_items(&tgt_db, "items"),
        vec![(1, "live_one".to_string()), (2, "live_two".to_string())],
        "live target table must remain completely untouched"
    );
    assert!(
        list_staging_tables(&tgt_db).is_empty(),
        "leaked _dataslip_stage_* table found: {:?}",
        list_staging_tables(&tgt_db)
    );
}

// ---------------------------------------------------------------------------
// Scenario 17: Database connection failures (secret redaction + fail-fast)
// Classification: Real PostgresConnector URI/TCP failure (no Docker required)
// ---------------------------------------------------------------------------
#[tokio::test]
async fn scenario_17_postgres_malformed_uri_redacts_password_and_unreachable_fails_fast() {
    let secret_pw = "SUPER_SECRET_PASSWORD_9f8e7d6c";

    // 17a: Malformed Postgres URI containing a secret password must NOT leak password in error.
    let bad_uri = format!("postgres://admin:{secret_pw}@not a valid host:abc/db?sslmode=disable");
    let pg_bad = PostgresConnector::new("pg_bad", SecretValue::new(bad_uri))
        .with_connect_timeout(Duration::from_secs(2));
    let err = pg_bad
        .health_check()
        .await
        .expect_err("malformed Postgres URI must fail");
    let msg = format!("{err}");
    assert!(
        !msg.contains(secret_pw),
        "SECRET LEAK in PostgresConnector error message: {msg}"
    );
    assert!(
        matches!(err, DataslipError::ConfigInvalid(_)),
        "expected ConfigInvalid for malformed URI, got: {err:?}"
    );
    assert_eq!(err.exit_code(), 2);
    assert!(!err.is_retryable());
    println!(
        "Scenario 17a (malformed URI) error={err:?} exit_code={} retryable={}",
        err.exit_code(),
        err.is_retryable()
    );

    // 17b: Unreachable host/port (closed localhost port) must fail fast and not leak password.
    let unreachable_uri =
        format!("postgres://admin:{secret_pw}@127.0.0.1:1/dataslip_nonexistent?sslmode=disable");
    let pg_down = PostgresConnector::new("pg_down", SecretValue::new(unreachable_uri))
        .with_connect_timeout(Duration::from_secs(2));
    let start = std::time::Instant::now();
    let err = pg_down
        .health_check()
        .await
        .expect_err("unreachable Postgres port must fail");
    let elapsed = start.elapsed();
    let msg = format!("{err}");
    assert!(
        !msg.contains(secret_pw),
        "SECRET LEAK in unreachable PostgresConnector error message: {msg}"
    );
    assert!(
        matches!(err, DataslipError::TransientNetwork(_)),
        "expected TransientNetwork for unreachable port, got: {err:?}"
    );
    assert_eq!(err.exit_code(), 1);
    assert!(err.is_retryable());
    assert!(
        elapsed < Duration::from_secs(5),
        "unreachable port did not fail fast: took {elapsed:?}"
    );
    println!(
        "Scenario 17b (unreachable port) elapsed={elapsed:?} error={err:?} exit_code={} retryable={}",
        err.exit_code(),
        err.is_retryable()
    );
}
