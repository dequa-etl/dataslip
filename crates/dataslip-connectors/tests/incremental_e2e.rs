use std::sync::Arc;

use dataslip_connectors::SqliteConnector;
use dataslip_core::{
    CheckpointStore, FilterOp, FilterPredicate, JobOutcome, SourceConnector, SqliteCheckpointStore,
    TableRef, TransferEngine, TransferRequest, WatermarkColumn, WatermarkScalar, WatermarkValue,
    WriteMode,
};
use rusqlite::Connection;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn test_incremental_watermark_and_idempotent_upsert() {
    let dir = TempDir::new().expect("tempdir");
    let src_path = dir.path().join("src.db");
    let tgt_path = dir.path().join("tgt.db");
    let ckpt_path = dir.path().join("ckpt.db");

    {
        let conn = Connection::open(&src_path).expect("open src");
        conn.execute_batch(
            "CREATE TABLE events (id INTEGER PRIMARY KEY, name TEXT NOT NULL, updated_seq INTEGER NOT NULL);
             INSERT INTO events VALUES (1, 'alpha', 10), (2, 'beta', 20);",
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
    let wm_cols = vec![WatermarkColumn {
        name: "updated_seq".into(),
        is_temporal: false,
    }];

    // Run 1: initial full sync using Upsert
    let max1 = source
        .fetch_max_watermark(&tbl, &wm_cols, &[])
        .await
        .expect("fetch max1");
    assert_eq!(
        max1,
        WatermarkValue {
            values: vec![WatermarkScalar::Int(20)]
        }
    );

    let r1 = engine
        .execute_full_load(
            source.clone(),
            sink.clone(),
            &TransferRequest {
                pipeline_name: "events_inc".into(),
                job_id: Some("inc_run_1".into()),
                source_table: tbl.clone(),
                target_table: tbl.clone(),
                write_mode: WriteMode::Upsert,
                create_if_missing: true,
                batch_target_rows: 100,
                read_parallelism: 1,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect("run 1");
    assert_eq!(r1.status, JobOutcome::Succeeded);
    assert_eq!(r1.rows_written, 2);

    // Mutate source: update id=2, insert id=3
    {
        let conn = Connection::open(&src_path).expect("open src");
        conn.execute_batch(
            "UPDATE events SET name='beta_v2', updated_seq=25 WHERE id=2;
             INSERT INTO events VALUES (3, 'gamma', 30);",
        )
        .expect("mutate src");
    }

    // Run 2: incremental window (updated_seq > 20) via Upsert
    let r2 = engine
        .execute_full_load(
            source.clone(),
            sink.clone(),
            &TransferRequest {
                pipeline_name: "events_inc".into(),
                job_id: Some("inc_run_2".into()),
                source_table: tbl.clone(),
                target_table: tbl.clone(),
                filters: vec![FilterPredicate {
                    column: "updated_seq".into(),
                    op: FilterOp::Gt,
                    value: Some(serde_json::json!(20)),
                }],
                write_mode: WriteMode::Upsert,
                batch_target_rows: 100,
                read_parallelism: 1,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect("run 2");
    assert_eq!(r2.rows_written, 2);

    // Re-running same incremental window is idempotent (no duplicates!)
    let r2_replay = engine
        .execute_full_load(
            source.clone(),
            sink.clone(),
            &TransferRequest {
                pipeline_name: "events_inc".into(),
                job_id: Some("inc_run_2_replay".into()),
                source_table: tbl.clone(),
                target_table: tbl.clone(),
                filters: vec![FilterPredicate {
                    column: "updated_seq".into(),
                    op: FilterOp::Gt,
                    value: Some(serde_json::json!(20)),
                }],
                write_mode: WriteMode::Upsert,
                batch_target_rows: 100,
                read_parallelism: 1,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect("run 2 replay");
    assert_eq!(r2_replay.rows_written, 2);

    let max2 = source
        .fetch_max_watermark(&tbl, &wm_cols, &[])
        .await
        .expect("fetch max2");
    ckpt.commit_watermark("inc_run_2", max2.clone())
        .await
        .expect("commit wm");

    let conn = Connection::open(&tgt_path).expect("open tgt");
    let count: i64 = conn
        .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
        .expect("count");
    let beta_name: String = conn
        .query_row("SELECT name FROM events WHERE id=2", [], |r| r.get(0))
        .expect("beta name");
    assert_eq!(count, 3);
    assert_eq!(beta_name, "beta_v2");
}

#[tokio::test]
async fn test_resume_skips_succeeded_and_rejects_drift_and_truncate_load() {
    let dir = TempDir::new().expect("tempdir");
    let src_path = dir.path().join("src.db");
    let tgt_path = dir.path().join("tgt.db");
    let ckpt_path = dir.path().join("ckpt.db");

    {
        let conn = Connection::open(&src_path).expect("open src");
        conn.execute_batch(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL);
             INSERT INTO items VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd');",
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
        name: "items".into(),
    };
    let req = TransferRequest {
        pipeline_name: "items_sync".into(),
        job_id: Some("job_resume_1".into()),
        source_table: tbl.clone(),
        target_table: tbl.clone(),
        write_mode: WriteMode::Upsert,
        create_if_missing: true,
        read_parallelism: 2,
        batch_target_rows: 100,
        ..Default::default()
    };

    // Initial run creates checkpoint with valid job_contract_hash
    let _ = engine
        .execute_full_load(source.clone(), sink.clone(), &req, CancellationToken::new())
        .await
        .expect("initial run");

    // 1. TruncateLoad resume must be rejected
    let mut trunc_req = req.clone();
    trunc_req.write_mode = WriteMode::TruncateLoad;
    let trunc_err = engine
        .resume_full_load(
            source.clone(),
            sink.clone(),
            &trunc_req,
            "job_resume_1",
            CancellationToken::new(),
        )
        .await
        .expect_err("must reject TruncateLoad resume");
    assert!(matches!(
        trunc_err,
        dataslip_core::DataslipError::CapabilityUnsupported(_)
    ));

    // 2. Contract drift (changed filter) must fail with SchemaChangedOnResume
    let mut drifted_req = req.clone();
    drifted_req.filters = vec![FilterPredicate {
        column: "id".into(),
        op: FilterOp::Gt,
        value: Some(serde_json::json!(1)),
    }];
    let drift_err = engine
        .resume_full_load(
            source.clone(),
            sink.clone(),
            &drifted_req,
            "job_resume_1",
            CancellationToken::new(),
        )
        .await
        .expect_err("must reject contract drift on resume");
    assert!(matches!(
        drift_err,
        dataslip_core::DataslipError::SchemaChangedOnResume { .. }
    ));

    // 3. Matching contract resumes cleanly and skips already-Succeeded partitions
    let resumed = engine
        .resume_full_load(source, sink, &req, "job_resume_1", CancellationToken::new())
        .await
        .expect("valid resume succeeds");
    assert_eq!(resumed.status, JobOutcome::Succeeded);
    assert_eq!(resumed.rows_written, 0);
}

#[tokio::test]
async fn test_execute_incremental_end_to_end_watermark_handoff() {
    let dir = TempDir::new().expect("tempdir");
    let src_path = dir.path().join("src.db");
    let tgt_path = dir.path().join("tgt.db");
    let ckpt_path = dir.path().join("ckpt.db");

    {
        let conn = Connection::open(&src_path).expect("open src");
        conn.execute_batch(
            "CREATE TABLE ledger (id INTEGER PRIMARY KEY, val TEXT NOT NULL, rev INTEGER NOT NULL);
             INSERT INTO ledger VALUES (1, 'v1', 100), (2, 'v2', 200);",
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
        name: "ledger".into(),
    };
    let wm_cols = vec![WatermarkColumn {
        name: "rev".into(),
        is_temporal: false,
    }];
    let req = TransferRequest {
        pipeline_name: "ledger_pipe".into(),
        source_table: tbl.clone(),
        target_table: tbl.clone(),
        write_mode: WriteMode::Upsert,
        create_if_missing: true,
        read_parallelism: 1,
        batch_target_rows: 100,
        ..Default::default()
    };

    // Run 1: full initial incremental window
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
    assert_eq!(r1.rows_written, 2);
    assert_eq!(
        r1.committed_watermark,
        Some(WatermarkValue {
            values: vec![WatermarkScalar::Int(200)]
        })
    );

    // Mutate source: update id=1 and insert id=3
    {
        let conn = Connection::open(&src_path).expect("open src");
        conn.execute_batch(
            "UPDATE ledger SET val='v1_new', rev=250 WHERE id=1;
             INSERT INTO ledger VALUES (3, 'v3', 300);",
        )
        .expect("mutate src");
    }

    // Run 2: automatic delta (rev > 200 AND rev <= 300) — only 2 rows transferred!
    let r2 = engine
        .execute_incremental(
            source,
            sink,
            &req,
            &wm_cols,
            0,
            false,
            Some(&r1.job_id),
            CancellationToken::new(),
        )
        .await
        .expect("run 2");
    assert_eq!(r2.rows_written, 2);
    assert_eq!(
        r2.committed_watermark,
        Some(WatermarkValue {
            values: vec![WatermarkScalar::Int(300)]
        })
    );

    let conn = Connection::open(&tgt_path).expect("open tgt");
    let total: i64 = conn
        .query_row("SELECT COUNT(*) FROM ledger", [], |r| r.get(0))
        .expect("count");
    let val1: String = conn
        .query_row("SELECT val FROM ledger WHERE id=1", [], |r| r.get(0))
        .expect("val1");
    assert_eq!(total, 3);
    assert_eq!(val1, "v1_new");
}
