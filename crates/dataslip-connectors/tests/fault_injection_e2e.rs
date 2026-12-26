use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use dataslip_connectors::{PostgresConnector, SqliteConnector};
use dataslip_core::{
    CheckpointStore, Connector, DataslipError, JobOutcome, JobRecord, JobStatus, PartitionRecord,
    PartitionState, SchemaEvolutionPolicy, SecretValue, SqliteCheckpointStore, TableRef,
    TransferEngine, TransferRequest, WatermarkColumn, WatermarkValue, WriteMode,
};
use rusqlite::Connection;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

/// Wrapper around `SqliteCheckpointStore` that simulates a hard crash immediately
/// after a partition commits to the target, right before persisting `Succeeded`.
struct CrashAfterCommitCheckpointStore {
    inner: Arc<SqliteCheckpointStore>,
    should_crash: AtomicBool,
}

impl CrashAfterCommitCheckpointStore {
    fn new(inner: Arc<SqliteCheckpointStore>) -> Self {
        Self {
            inner,
            should_crash: AtomicBool::new(true),
        }
    }
}

#[async_trait]
impl CheckpointStore for CrashAfterCommitCheckpointStore {
    async fn create_or_load_job(&self, record: JobRecord) -> Result<JobRecord, DataslipError> {
        self.inner.create_or_load_job(record).await
    }

    async fn load_job(&self, job_id: &str) -> Result<Option<JobRecord>, DataslipError> {
        self.inner.load_job(job_id).await
    }

    async fn update_job_status(
        &self,
        job_id: &str,
        status: JobStatus,
    ) -> Result<(), DataslipError> {
        self.inner.update_job_status(job_id, status).await
    }

    async fn upsert_partition(&self, record: PartitionRecord) -> Result<(), DataslipError> {
        if record.state == PartitionState::Succeeded
            && self.should_crash.swap(false, Ordering::SeqCst)
        {
            return Err(DataslipError::Io(
                "simulated crash between target commit and checkpoint persist".into(),
            ));
        }
        self.inner.upsert_partition(record).await
    }

    async fn list_partitions(&self, job_id: &str) -> Result<Vec<PartitionRecord>, DataslipError> {
        self.inner.list_partitions(job_id).await
    }

    async fn commit_watermark(
        &self,
        job_id: &str,
        watermark: WatermarkValue,
    ) -> Result<(), DataslipError> {
        self.inner.commit_watermark(job_id, watermark).await
    }

    async fn touch_heartbeat(&self, job_id: &str, epoch_ms: i64) -> Result<(), DataslipError> {
        self.inner.touch_heartbeat(job_id, epoch_ms).await
    }

    async fn clear_active_staging_table(&self, job_id: &str) -> Result<(), DataslipError> {
        self.inner.clear_active_staging_table(job_id).await
    }

    async fn find_stale_staging_tables(
        &self,
        stale_before_epoch_ms: i64,
    ) -> Result<Vec<(String, String)>, DataslipError> {
        self.inner
            .find_stale_staging_tables(stale_before_epoch_ms)
            .await
    }
}

fn seed_orders_db(path: &std::path::Path, rows: usize) {
    let conn = Connection::open(path).expect("open sqlite");
    conn.execute_batch(
        "CREATE TABLE orders (
            id INTEGER PRIMARY KEY,
            customer TEXT NOT NULL,
            amount REAL NOT NULL
        );",
    )
    .expect("create orders");
    let mut stmt = conn
        .prepare("INSERT INTO orders (id, customer, amount) VALUES (?1, ?2, ?3)")
        .expect("prepare insert");
    for i in 1..=rows {
        stmt.execute(rusqlite::params![
            i as i64,
            format!("cust_{i}"),
            (i as f64) * 1.25
        ])
        .expect("insert row");
    }
}

fn read_all_orders(path: &std::path::Path) -> Vec<(i64, String, f64)> {
    let conn = Connection::open(path).expect("open sqlite");
    let mut stmt = conn
        .prepare("SELECT id, customer, amount FROM orders ORDER BY id ASC")
        .expect("prepare select");
    stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .expect("query")
        .map(|r| r.expect("row"))
        .collect()
}

#[tokio::test]
async fn test_crash_between_commit_and_checkpoint_upsert_and_staging_swap() {
    for mode in [WriteMode::Upsert, WriteMode::StagingSwap] {
        let dir = TempDir::new().expect("tempdir");
        let src_path = dir.path().join("src.db");
        let tgt_path = dir.path().join("tgt.db");
        let ckpt_path = dir.path().join("ckpt.db");
        let total_rows = 40usize;

        seed_orders_db(&src_path, total_rows);

        let source = Arc::new(SqliteConnector::new("src", &src_path));
        let sink = Arc::new(SqliteConnector::new("tgt", &tgt_path));
        let real_ckpt = Arc::new(SqliteCheckpointStore::open(&ckpt_path).expect("open ckpt"));
        let crashing_ckpt = Arc::new(CrashAfterCommitCheckpointStore::new(real_ckpt.clone()));

        let tbl = TableRef {
            catalog: None,
            schema: None,
            name: "orders".into(),
        };
        let req = TransferRequest {
            pipeline_name: format!("crash_test_{mode:?}"),
            job_id: Some("job_crash_1".into()),
            source_table: tbl.clone(),
            target_table: tbl.clone(),
            write_mode: mode,
            create_if_missing: true,
            batch_target_rows: 10,
            read_parallelism: 2,
            ..Default::default()
        };

        // Run 1: crashes right after target commit, before marking partition Succeeded.
        let crash_engine = TransferEngine::new(crashing_ckpt);
        let err = crash_engine
            .execute_full_load(source.clone(), sink.clone(), &req, CancellationToken::new())
            .await
            .expect_err("first run must simulate crash after commit");
        assert!(
            err.to_string().contains("simulated crash"),
            "unexpected error for {mode:?}: {err}"
        );

        // Run 2: resume using the real checkpoint store.
        let resume_engine = TransferEngine::new(real_ckpt.clone());
        let report = resume_engine
            .resume_full_load(
                source.clone(),
                sink.clone(),
                &req,
                "job_crash_1",
                CancellationToken::new(),
            )
            .await
            .unwrap_or_else(|e| panic!("resume failed for {mode:?}: {e}"));
        assert_eq!(report.status, JobOutcome::Succeeded, "mode={mode:?}");

        let src_rows = read_all_orders(&src_path);
        let tgt_rows = read_all_orders(&tgt_path);
        assert_eq!(
            tgt_rows.len(),
            total_rows,
            "mode={mode:?}: row count mismatch (lost or duplicated rows)"
        );
        assert_eq!(
            tgt_rows, src_rows,
            "mode={mode:?}: target contents must match source exactly"
        );
    }
}

#[tokio::test]
async fn test_late_arriving_and_tied_composite_watermark_incremental_stress() {
    let dir = TempDir::new().expect("tempdir");
    let src_path = dir.path().join("src.db");
    let tgt_path = dir.path().join("tgt.db");
    let ckpt_path = dir.path().join("ckpt.db");

    {
        let conn = Connection::open(&src_path).expect("open src");
        conn.execute_batch(
            "CREATE TABLE events (
                id INTEGER PRIMARY KEY,
                payload TEXT NOT NULL,
                updated_at INTEGER NOT NULL
            );
            -- Initial batch: ties at updated_at = 100
            INSERT INTO events (id, payload, updated_at) VALUES
                (10, 'init_10', 100),
                (5,  'init_5',  100),
                (20, 'init_20', 100),
                (15, 'init_15', 95);",
        )
        .expect("seed src");
    }

    let source = Arc::new(SqliteConnector::new("src", &src_path));
    let sink = Arc::new(SqliteConnector::new("tgt", &tgt_path));
    let ckpt = Arc::new(SqliteCheckpointStore::open(&ckpt_path).expect("open ckpt"));
    let engine = TransferEngine::new(ckpt.clone());

    let tbl = TableRef {
        catalog: None,
        schema: None,
        name: "events".into(),
    };
    let wm_cols = vec![
        WatermarkColumn {
            name: "updated_at".into(),
            is_temporal: true,
        },
        WatermarkColumn {
            name: "id".into(),
            is_temporal: false,
        },
    ];
    let req = TransferRequest {
        pipeline_name: "events_late_tie_stress".into(),
        job_id: Some("wm_run_1".into()),
        source_table: tbl.clone(),
        target_table: tbl.clone(),
        write_mode: WriteMode::Upsert,
        create_if_missing: true,
        batch_target_rows: 10,
        read_parallelism: 1,
        ..Default::default()
    };

    // Run 1: initial sync commits composite watermark (100, 20).
    let r1 = engine
        .execute_incremental(
            source.clone(),
            sink.clone(),
            &req,
            &wm_cols,
            0,
            false,
            None,
            CancellationToken::new(),
        )
        .await
        .expect("run 1");
    assert_eq!(r1.status, JobOutcome::Succeeded);
    assert_eq!(r1.rows_written, 4);

    // Mutate source:
    // - Tied-timestamp row at updated_at = 100 with smaller id (2) and larger id (99)
    // - Update existing tied row (id = 10) in place without bumping updated_at
    // - New row beyond watermark (updated_at = 105, id = 3)
    {
        let conn = Connection::open(&src_path).expect("open src");
        conn.execute_batch(
            "INSERT INTO events (id, payload, updated_at) VALUES
                (2,  'tie_low',  100),
                (99, 'tie_high', 100),
                (3,  'new_105',  105);
             UPDATE events SET payload = 'init_10_updated' WHERE id = 10;",
        )
        .expect("mutate src");
    }

    let req2 = TransferRequest {
        job_id: Some("wm_run_2".into()),
        ..req.clone()
    };
    let r2 = engine
        .execute_incremental(
            source.clone(),
            sink.clone(),
            &req2,
            &wm_cols,
            0,
            false,
            Some("wm_run_1"),
            CancellationToken::new(),
        )
        .await
        .expect("run 2");
    assert_eq!(r2.status, JobOutcome::Succeeded);

    // Compare full source vs target contents.
    let read_events = |p: &std::path::Path| -> Vec<(i64, String, i64)> {
        let c = Connection::open(p).expect("open");
        let mut s = c
            .prepare("SELECT id, payload, updated_at FROM events ORDER BY id ASC")
            .expect("prep");
        s.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .expect("query")
            .map(|r| r.expect("row"))
            .collect()
    };

    let src_rows = read_events(&src_path);
    let tgt_rows = read_events(&tgt_path);
    assert_eq!(
        tgt_rows.len(),
        7,
        "expected all 7 distinct rows with zero dupes"
    );
    assert_eq!(
        tgt_rows, src_rows,
        "tied and in-place updated rows must match 100%"
    );
}

#[tokio::test]
async fn test_driver_error_never_leaks_secret_password() {
    let sentinel = "SUPER_SECRET_DCS_PW_9x7z42!";
    let bad_uri = format!(
        "postgres://dataslip_user:{sentinel}@127.0.0.1:1/nonexistent?sslmode=disable&connect_timeout=1"
    );
    let secret = SecretValue::new(bad_uri);
    assert!(!format!("{secret:?}").contains(sentinel));
    assert!(!format!("{secret}").contains(sentinel));

    let pg = PostgresConnector::new("pg_secret_test", secret);
    let err = pg
        .health_check()
        .await
        .expect_err("unreachable port must fail");
    let display = format!("{err}");
    let debug = format!("{err:?}");
    assert!(
        !display.contains(sentinel),
        "DataslipError Display leaked password: {display}"
    );
    assert!(
        !debug.contains(sentinel),
        "DataslipError Debug leaked password: {debug}"
    );

    let malformed = SecretValue::new(format!("not-a-valid-uri://{sentinel}@:::bad"));
    let pg_bad = PostgresConnector::new("pg_malformed_test", malformed);
    let err_bad = pg_bad
        .health_check()
        .await
        .expect_err("malformed URI must fail");
    let display_bad = format!("{err_bad}");
    let debug_bad = format!("{err_bad:?}");
    assert!(
        !display_bad.contains(sentinel),
        "Malformed URI Display leaked password: {display_bad}"
    );
    assert!(
        !debug_bad.contains(sentinel),
        "Malformed URI Debug leaked password: {debug_bad}"
    );
}

#[tokio::test]
async fn test_schema_drift_matrix_strict_ignore_extra_and_resume() {
    let dir = TempDir::new().expect("tempdir");
    let src_path = dir.path().join("src.db");
    let tgt_path = dir.path().join("tgt.db");
    let ckpt_path = dir.path().join("ckpt.db");

    {
        let c = Connection::open(&src_path).expect("open src");
        c.execute_batch(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL, extra_col TEXT);
             INSERT INTO items VALUES (1, 'widget', 'ignored_val');",
        )
        .expect("seed src");
    }
    {
        let c = Connection::open(&tgt_path).expect("open tgt");
        c.execute_batch("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL);")
            .expect("seed tgt");
    }

    let source = Arc::new(SqliteConnector::new("src", &src_path));
    let sink = Arc::new(SqliteConnector::new("tgt", &tgt_path));
    let ckpt = Arc::new(SqliteCheckpointStore::open(&ckpt_path).expect("open ckpt"));
    let engine = TransferEngine::new(ckpt.clone());
    let tbl = TableRef {
        catalog: None,
        schema: None,
        name: "items".into(),
    };

    // 1. Strict policy rejects extra source column.
    let strict_err = engine
        .execute_full_load(
            source.clone(),
            sink.clone(),
            &TransferRequest {
                pipeline_name: "drift_strict".into(),
                job_id: Some("drift_strict_1".into()),
                source_table: tbl.clone(),
                target_table: tbl.clone(),
                schema_evolution: SchemaEvolutionPolicy::Strict,
                write_mode: WriteMode::Upsert,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect_err("Strict must reject extra column in source");
    assert!(
        matches!(strict_err, DataslipError::SchemaMismatch(_)),
        "expected SchemaMismatch, got {strict_err:?}"
    );

    // 2. IgnoreExtraSource succeeds when target has matching subset.
    let ok = engine
        .execute_full_load(
            source.clone(),
            sink.clone(),
            &TransferRequest {
                pipeline_name: "drift_ignore_extra".into(),
                job_id: Some("drift_ok_1".into()),
                source_table: tbl.clone(),
                target_table: tbl.clone(),
                schema_evolution: SchemaEvolutionPolicy::IgnoreExtraSource,
                write_mode: WriteMode::Upsert,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect("IgnoreExtraSource should succeed");
    assert_eq!(ok.status, JobOutcome::Succeeded);
    assert_eq!(ok.rows_written, 1);

    // 3a. Under IgnoreExtraSource, an added extra source column stays ignored on resume.
    {
        let c = Connection::open(&src_path).expect("open src");
        c.execute_batch("ALTER TABLE items ADD COLUMN added_later INTEGER;")
            .expect("alter src");
    }
    let resume_ignore_ok = engine
        .resume_full_load(
            source.clone(),
            sink.clone(),
            &TransferRequest {
                pipeline_name: "drift_ignore_extra".into(),
                job_id: Some("drift_ok_1".into()),
                source_table: tbl.clone(),
                target_table: tbl.clone(),
                schema_evolution: SchemaEvolutionPolicy::IgnoreExtraSource,
                write_mode: WriteMode::Upsert,
                ..Default::default()
            },
            "drift_ok_1",
            CancellationToken::new(),
        )
        .await
        .expect("IgnoreExtraSource resume must allow newly added extra source column");
    assert_eq!(resume_ignore_ok.status, JobOutcome::Succeeded);

    // 3b. Under Strict, the same added column MUST be rejected on resume.
    let resume_strict_err = engine
        .resume_full_load(
            source.clone(),
            sink.clone(),
            &TransferRequest {
                pipeline_name: "drift_ignore_extra".into(),
                job_id: Some("drift_ok_1".into()),
                source_table: tbl.clone(),
                target_table: tbl.clone(),
                schema_evolution: SchemaEvolutionPolicy::Strict,
                write_mode: WriteMode::Upsert,
                ..Default::default()
            },
            "drift_ok_1",
            CancellationToken::new(),
        )
        .await
        .expect_err("Strict resume must detect added source column");
    assert!(
        matches!(
            resume_strict_err,
            DataslipError::SchemaChangedOnResume { .. } | DataslipError::SchemaMismatch(_)
        ),
        "expected SchemaChangedOnResume/SchemaMismatch, got {resume_strict_err:?}"
    );

    // 4. Retyped column (INTEGER -> TEXT) rejected under Strict.
    let tgt_retyped = dir.path().join("tgt_retyped.db");
    {
        let c = Connection::open(&tgt_retyped).expect("open tgt_retyped");
        c.execute_batch("CREATE TABLE items (id TEXT PRIMARY KEY, name TEXT NOT NULL);")
            .expect("create retyped");
    }
    let sink_retyped = Arc::new(SqliteConnector::new("tgt_retyped", &tgt_retyped));
    let retype_err = engine
        .execute_full_load(
            source.clone(),
            sink_retyped,
            &TransferRequest {
                pipeline_name: "drift_retype".into(),
                job_id: Some("drift_retype_1".into()),
                source_table: tbl.clone(),
                target_table: tbl.clone(),
                schema_evolution: SchemaEvolutionPolicy::Strict,
                write_mode: WriteMode::Upsert,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect_err("retyped PK column must fail under Strict");
    assert!(
        matches!(retype_err, DataslipError::SchemaMismatch(_)),
        "expected SchemaMismatch, got {retype_err:?}"
    );
}

#[tokio::test]
async fn test_sqlite_merge_composite_keys_nulls_empty_cancel_and_crash_resume() {
    let dir = TempDir::new().expect("tempdir");
    let src_path = dir.path().join("src_merge.db");
    let tgt_path = dir.path().join("tgt_merge.db");
    let ckpt_path = dir.path().join("ckpt_merge.db");

    {
        let c = Connection::open(&tgt_path).expect("open tgt");
        c.execute_batch(
            "CREATE TABLE ledger (
                tenant_id INTEGER NOT NULL,
                order_id INTEGER NOT NULL,
                note TEXT,
                amount REAL,
                PRIMARY KEY (tenant_id, order_id)
            );
            INSERT INTO ledger VALUES
                (1, 1, 'keep_untouched', 10.0),
                (1, 2, 'will_update',    20.0),
                (1, 3, 'will_null',      30.0);",
        )
        .expect("seed tgt");
    }
    {
        let c = Connection::open(&src_path).expect("open src");
        c.execute_batch(
            "CREATE TABLE ledger (
                tenant_id INTEGER NOT NULL,
                order_id INTEGER NOT NULL,
                note TEXT,
                amount REAL,
                PRIMARY KEY (tenant_id, order_id)
            );
            INSERT INTO ledger VALUES
                (1, 2, 'updated_val', 25.5),
                (1, 3, NULL,          NULL),
                (2, 1, 'new_tenant',  99.0);",
        )
        .expect("seed src");
    }

    let source = Arc::new(SqliteConnector::new("src", &src_path));
    let sink = Arc::new(SqliteConnector::new("tgt", &tgt_path));
    let real_ckpt = Arc::new(SqliteCheckpointStore::open(&ckpt_path).expect("open ckpt"));
    let tbl = TableRef {
        catalog: None,
        schema: None,
        name: "ledger".into(),
    };
    let req = TransferRequest {
        pipeline_name: "sqlite_merge_test".into(),
        job_id: Some("merge_job_1".into()),
        source_table: tbl.clone(),
        target_table: tbl.clone(),
        write_mode: WriteMode::Merge,
        create_if_missing: true,
        batch_target_rows: 2,
        read_parallelism: 1,
        ..Default::default()
    };

    // 1. Pre-cancelled run must leave target completely untouched.
    let pre_cancel = CancellationToken::new();
    pre_cancel.cancel();
    let cancel_err = TransferEngine::new(real_ckpt.clone())
        .execute_full_load(
            source.clone(),
            sink.clone(),
            &TransferRequest {
                job_id: Some("merge_cancelled".into()),
                ..req.clone()
            },
            pre_cancel,
        )
        .await;
    assert!(cancel_err.is_err(), "cancelled merge must error");

    let read_ledger = |p: &std::path::Path| -> Vec<(i64, i64, Option<String>, Option<f64>)> {
        let c = Connection::open(p).expect("open");
        let mut s = c
            .prepare(
                "SELECT tenant_id, order_id, note, amount FROM ledger ORDER BY tenant_id, order_id",
            )
            .expect("prep");
        s.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .expect("query")
            .map(|r| r.expect("row"))
            .collect()
    };
    assert_eq!(
        read_ledger(&tgt_path).len(),
        3,
        "cancelled merge must not modify target"
    );

    // 2. Crash after staging commit, before checkpoint persist -> resume cleanly.
    let crashing = Arc::new(CrashAfterCommitCheckpointStore::new(real_ckpt.clone()));
    let crash_err = TransferEngine::new(crashing)
        .execute_full_load(source.clone(), sink.clone(), &req, CancellationToken::new())
        .await
        .expect_err("must simulate crash after staging commit");
    assert!(crash_err.to_string().contains("simulated crash"));

    let resume_engine = TransferEngine::new(real_ckpt.clone());
    let report = resume_engine
        .resume_full_load(
            source.clone(),
            sink.clone(),
            &req,
            "merge_job_1",
            CancellationToken::new(),
        )
        .await
        .expect("resume merge must succeed");
    assert_eq!(report.status, JobOutcome::Succeeded);

    // Repeated resume is a safe no-op.
    let repeat = resume_engine
        .resume_full_load(
            source.clone(),
            sink.clone(),
            &req,
            "merge_job_1",
            CancellationToken::new(),
        )
        .await
        .expect("repeated resume merge must succeed");
    assert_eq!(repeat.status, JobOutcome::Succeeded);

    assert_eq!(
        read_ledger(&tgt_path),
        vec![
            (1, 1, Some("keep_untouched".into()), Some(10.0)),
            (1, 2, Some("updated_val".into()), Some(25.5)),
            (1, 3, None, None),
            (2, 1, Some("new_tenant".into()), Some(99.0)),
        ]
    );

    // 3. Empty source Merge leaves existing target untouched.
    {
        let c = Connection::open(&src_path).expect("open src");
        c.execute_batch("DELETE FROM ledger;").expect("clear src");
    }
    let empty_report = resume_engine
        .execute_full_load(
            source.clone(),
            sink.clone(),
            &TransferRequest {
                job_id: Some("merge_empty".into()),
                ..req.clone()
            },
            CancellationToken::new(),
        )
        .await
        .expect("empty merge must succeed");
    assert_eq!(empty_report.status, JobOutcome::Succeeded);
    assert_eq!(read_ledger(&tgt_path).len(), 4);

    // 4. Schema mismatch under Strict fails pre-flight.
    {
        let c = Connection::open(&src_path).expect("open src");
        c.execute_batch("ALTER TABLE ledger ADD COLUMN extra_col TEXT;")
            .expect("alter src");
    }
    let drift_err = resume_engine
        .execute_full_load(
            source,
            sink,
            &TransferRequest {
                job_id: Some("merge_drift".into()),
                ..req
            },
            CancellationToken::new(),
        )
        .await
        .expect_err("Strict merge must reject extra column");
    assert!(matches!(drift_err, DataslipError::SchemaMismatch(_)));

    // 5. Duplicate source keys inside a single batch are deduplicated cleanly in staging.
    let dup_ctx = dataslip_core::TargetContext {
        table: tbl.clone(),
        staging_table_name: Some("_dataslip_stage_dup_merge".into()),
        write_mode: WriteMode::Merge,
        primary_key: vec!["tenant_id".into(), "order_id".into()],
    };
    let dup_sink = SqliteConnector::new("dup_tgt", &tgt_path);
    let schema = dataslip_core::CanonicalSchema {
        columns: vec![
            dataslip_core::CanonicalColumn {
                name: "tenant_id".into(),
                data_type: dataslip_core::CanonicalType::Int64,
                nullable: false,
                is_primary_key: true,
            },
            dataslip_core::CanonicalColumn {
                name: "order_id".into(),
                data_type: dataslip_core::CanonicalType::Int64,
                nullable: false,
                is_primary_key: true,
            },
            dataslip_core::CanonicalColumn {
                name: "note".into(),
                data_type: dataslip_core::CanonicalType::Utf8,
                nullable: true,
                is_primary_key: false,
            },
            dataslip_core::CanonicalColumn {
                name: "amount".into(),
                data_type: dataslip_core::CanonicalType::Float64,
                nullable: true,
                is_primary_key: false,
            },
        ],
    };
    use dataslip_core::SinkConnector;
    dup_sink
        .prepare_target(&dataslip_core::PrepareTargetRequest {
            table: tbl,
            schema: schema.clone(),
            primary_key: vec!["tenant_id".into(), "order_id".into()],
            write_mode: WriteMode::Merge,
            create_if_missing: true,
            allow_partial_ddl: false,
            is_resume: false,
            staging_table_name: Some("_dataslip_stage_dup_merge".into()),
        })
        .await
        .expect("prepare dup merge");
    let arrow_schema = dataslip_connectors::canonical_schema_to_arrow(&schema);
    let batch = arrow_array::RecordBatch::try_new(
        arrow_schema,
        vec![
            Arc::new(arrow_array::Int64Array::from(vec![3, 3])),
            Arc::new(arrow_array::Int64Array::from(vec![1, 1])),
            Arc::new(arrow_array::StringArray::from(vec![
                Some("first"),
                Some("last_wins"),
            ])),
            Arc::new(arrow_array::Float64Array::from(vec![Some(1.0), Some(2.0)])),
        ],
    )
    .expect("batch");
    let budget = dataslip_core::MemoryBudget::new(1024 * 1024, 0.25).expect("budget");
    let mem = budget.acquire_writer(1024).await.expect("mem");
    let st = Box::pin(futures::stream::iter(vec![Ok(batch)]));
    dup_sink
        .write_partition(
            &dup_ctx,
            &dataslip_core::PartitionSpec {
                id: "p0".into(),
                bounds: dataslip_core::PartitionBounds::FullScan,
                estimated_rows: None,
            },
            st,
            mem,
            CancellationToken::new(),
        )
        .await
        .expect("write dup batch into staging");
    dup_sink
        .finalize_target(&dup_ctx, JobOutcome::Succeeded)
        .await
        .expect("finalize dup merge");
    let final_rows = read_ledger(&tgt_path);
    assert_eq!(final_rows.len(), 5);
    assert_eq!(
        final_rows.last().unwrap(),
        &(3, 1, Some("last_wins".into()), Some(2.0))
    );
}

#[tokio::test]
async fn test_sqlite_staging_swap_rejects_fks_triggers_and_preserves_secondary_indexes() {
    let dir = TempDir::new().expect("tempdir");
    let src_path = dir.path().join("src_swap_safe.db");
    let tgt_path = dir.path().join("tgt_swap_safe.db");
    let ckpt_path = dir.path().join("ckpt_swap_safe.db");

    {
        let c = Connection::open(&src_path).expect("open src");
        c.execute_batch(
            "CREATE TABLE accounts (id INTEGER PRIMARY KEY, email TEXT NOT NULL, tier TEXT NOT NULL);
             INSERT INTO accounts VALUES (1, 'a@example.com', 'gold'), (2, 'b@example.com', 'silver');",
        )
        .expect("seed src");
    }

    let source = Arc::new(SqliteConnector::new("src", &src_path));
    let ckpt = Arc::new(SqliteCheckpointStore::open(&ckpt_path).expect("open ckpt"));
    let engine = TransferEngine::new(ckpt);
    let tbl = TableRef {
        catalog: None,
        schema: None,
        name: "accounts".into(),
    };
    let req = |job_id: &str| TransferRequest {
        pipeline_name: "sqlite_swap_safety".into(),
        job_id: Some(job_id.into()),
        source_table: tbl.clone(),
        target_table: tbl.clone(),
        write_mode: WriteMode::StagingSwap,
        create_if_missing: false,
        allow_partial_ddl: false,
        batch_target_rows: 10,
        read_parallelism: 1,
        ..Default::default()
    };

    // 1. Safe table WITH explicit non-unique + UNIQUE secondary indexes -> preserved after swap.
    {
        let c = Connection::open(&tgt_path).expect("open tgt");
        c.execute_batch(
            "CREATE TABLE accounts (id INTEGER PRIMARY KEY, email TEXT NOT NULL, tier TEXT NOT NULL);
             CREATE UNIQUE INDEX idx_accounts_email ON accounts (email);
             CREATE INDEX idx_accounts_tier ON accounts (tier);
             INSERT INTO accounts VALUES (99, 'old@example.com', 'bronze');",
        )
        .expect("seed safe tgt");
    }
    let sink = Arc::new(SqliteConnector::new("tgt", &tgt_path));
    let report = engine
        .execute_full_load(
            source.clone(),
            sink.clone(),
            &req("swap_safe_idx"),
            CancellationToken::new(),
        )
        .await
        .expect("safe swap with indexes must succeed");
    assert_eq!(report.status, JobOutcome::Succeeded);

    let indexes: Vec<String> = {
        let c = Connection::open(&tgt_path).expect("reopen tgt");
        let mut s = c
            .prepare("SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='accounts' AND sql IS NOT NULL ORDER BY name")
            .expect("prep");
        s.query_map([], |r| r.get(0))
            .expect("query")
            .map(|r| r.expect("idx"))
            .collect()
    };
    assert_eq!(indexes, vec!["idx_accounts_email", "idx_accounts_tier"]);

    // 2. Outbound FK -> rejected before modifying target.
    let fk_out_db = dir.path().join("fk_out.db");
    {
        let c = Connection::open(&fk_out_db).expect("open fk_out");
        c.execute_batch(
            "CREATE TABLE parent (id INTEGER PRIMARY KEY);
             CREATE TABLE accounts (id INTEGER PRIMARY KEY, email TEXT NOT NULL, tier TEXT NOT NULL, FOREIGN KEY(id) REFERENCES parent(id));",
        )
        .expect("seed fk_out");
    }
    let err = engine
        .execute_full_load(
            source.clone(),
            Arc::new(SqliteConnector::new("fk_out", &fk_out_db)),
            &req("swap_fk_out"),
            CancellationToken::new(),
        )
        .await
        .expect_err("outbound FK must block StagingSwap");
    assert!(
        matches!(err, DataslipError::SchemaMismatch(_))
            && err.to_string().contains("outbound_fks=1"),
        "unexpected error: {err}"
    );

    // 3. Inbound FK -> rejected before modifying target.
    let fk_in_db = dir.path().join("fk_in.db");
    {
        let c = Connection::open(&fk_in_db).expect("open fk_in");
        c.execute_batch(
            "CREATE TABLE accounts (id INTEGER PRIMARY KEY, email TEXT NOT NULL, tier TEXT NOT NULL);
             CREATE TABLE child (id INTEGER PRIMARY KEY, account_id INTEGER REFERENCES accounts(id));",
        )
        .expect("seed fk_in");
    }
    let err = engine
        .execute_full_load(
            source.clone(),
            Arc::new(SqliteConnector::new("fk_in", &fk_in_db)),
            &req("swap_fk_in"),
            CancellationToken::new(),
        )
        .await
        .expect_err("inbound FK must block StagingSwap");
    assert!(
        matches!(err, DataslipError::SchemaMismatch(_))
            && err.to_string().contains("inbound_fks=1"),
        "unexpected error: {err}"
    );

    // 4. Trigger -> rejected before modifying target.
    let trig_db = dir.path().join("trig.db");
    {
        let c = Connection::open(&trig_db).expect("open trig");
        c.execute_batch(
            "CREATE TABLE accounts (id INTEGER PRIMARY KEY, email TEXT NOT NULL, tier TEXT NOT NULL);
             CREATE TABLE audit (msg TEXT);
             CREATE TRIGGER trg_accounts_ins AFTER INSERT ON accounts BEGIN INSERT INTO audit VALUES ('ins'); END;",
        )
        .expect("seed trig");
    }
    let err = engine
        .execute_full_load(
            source,
            Arc::new(SqliteConnector::new("trig", &trig_db)),
            &req("swap_trig"),
            CancellationToken::new(),
        )
        .await
        .expect_err("trigger must block StagingSwap");
    assert!(
        matches!(err, DataslipError::SchemaMismatch(_)) && err.to_string().contains("triggers=1"),
        "unexpected error: {err}"
    );
    let _ = sink.health_check().await;
}
