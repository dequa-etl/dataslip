use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use dcs_connectors::{PostgresConnector, SqliteConnector};
use dcs_core::{
    CheckpointStore, Connector, DcsError, JobOutcome, JobRecord, JobStatus, PartitionRecord,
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
    async fn create_or_load_job(&self, record: JobRecord) -> Result<JobRecord, DcsError> {
        self.inner.create_or_load_job(record).await
    }

    async fn load_job(&self, job_id: &str) -> Result<Option<JobRecord>, DcsError> {
        self.inner.load_job(job_id).await
    }

    async fn update_job_status(&self, job_id: &str, status: JobStatus) -> Result<(), DcsError> {
        self.inner.update_job_status(job_id, status).await
    }

    async fn upsert_partition(&self, record: PartitionRecord) -> Result<(), DcsError> {
        if record.state == PartitionState::Succeeded
            && self.should_crash.swap(false, Ordering::SeqCst)
        {
            return Err(DcsError::Io(
                "simulated crash between target commit and checkpoint persist".into(),
            ));
        }
        self.inner.upsert_partition(record).await
    }

    async fn list_partitions(&self, job_id: &str) -> Result<Vec<PartitionRecord>, DcsError> {
        self.inner.list_partitions(job_id).await
    }

    async fn commit_watermark(
        &self,
        job_id: &str,
        watermark: WatermarkValue,
    ) -> Result<(), DcsError> {
        self.inner.commit_watermark(job_id, watermark).await
    }

    async fn touch_heartbeat(&self, job_id: &str, epoch_ms: i64) -> Result<(), DcsError> {
        self.inner.touch_heartbeat(job_id, epoch_ms).await
    }

    async fn clear_active_staging_table(&self, job_id: &str) -> Result<(), DcsError> {
        self.inner.clear_active_staging_table(job_id).await
    }

    async fn find_stale_staging_tables(
        &self,
        stale_before_epoch_ms: i64,
    ) -> Result<Vec<(String, String)>, DcsError> {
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
        "postgres://dcs_user:{sentinel}@127.0.0.1:1/nonexistent?sslmode=disable&connect_timeout=1"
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
        "DcsError Display leaked password: {display}"
    );
    assert!(
        !debug.contains(sentinel),
        "DcsError Debug leaked password: {debug}"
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
        matches!(strict_err, DcsError::SchemaMismatch(_)),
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
            DcsError::SchemaChangedOnResume { .. } | DcsError::SchemaMismatch(_)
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
        matches!(retype_err, DcsError::SchemaMismatch(_)),
        "expected SchemaMismatch, got {retype_err:?}"
    );
}
