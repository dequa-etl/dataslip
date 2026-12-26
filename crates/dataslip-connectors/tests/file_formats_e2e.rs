use std::sync::Arc;

use dataslip_connectors::{CsvConnector, NdjsonConnector, SqliteConnector};
use dataslip_core::{
    InMemoryCheckpointStore, JobOutcome, TableRef, TransferEngine, TransferRequest, WriteMode,
};
use rusqlite::Connection;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn test_sqlite_to_csv_to_ndjson_to_sqlite_roundtrip() {
    let dir = TempDir::new().expect("tempdir");
    let src_db = dir.path().join("src.db");
    let csv_path = dir.path().join("data.csv");
    let ndjson_path = dir.path().join("data.ndjson");
    let dst_db = dir.path().join("dst.db");

    {
        let conn = Connection::open(&src_db).expect("open src");
        conn.execute_batch(
            "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, note TEXT);
             INSERT INTO users VALUES (1, 'Alice, A.', 'hello \"world\"'), (2, 'Bob', NULL), (3, 'Carol', 'ok');",
        )
        .expect("seed src");
    }

    let engine = TransferEngine::new(Arc::new(InMemoryCheckpointStore::default()));

    // SQLite -> CSV
    let r1 = engine
        .execute_full_load(
            Arc::new(SqliteConnector::new("sq", &src_db)),
            Arc::new(CsvConnector::new("csv", &csv_path)),
            &TransferRequest {
                pipeline_name: "sq_to_csv".into(),
                source_table: TableRef {
                    catalog: None,
                    schema: None,
                    name: "users".into(),
                },
                target_table: TableRef {
                    catalog: None,
                    schema: None,
                    name: "data.csv".into(),
                },
                write_mode: WriteMode::TruncateLoad,
                batch_target_rows: 2,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect("sqlite->csv");
    assert_eq!(r1.status, JobOutcome::Succeeded);
    assert_eq!(r1.rows_written, 3);

    // CSV -> NDJSON
    let r2 = engine
        .execute_full_load(
            Arc::new(CsvConnector::new("csv", &csv_path)),
            Arc::new(NdjsonConnector::new("ndj", &ndjson_path)),
            &TransferRequest {
                pipeline_name: "csv_to_ndj".into(),
                source_table: TableRef {
                    catalog: None,
                    schema: None,
                    name: "data.csv".into(),
                },
                target_table: TableRef {
                    catalog: None,
                    schema: None,
                    name: "data.ndjson".into(),
                },
                write_mode: WriteMode::TruncateLoad,
                batch_target_rows: 2,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect("csv->ndjson");
    assert_eq!(r2.status, JobOutcome::Succeeded);
    assert_eq!(r2.rows_written, 3);

    // NDJSON -> SQLite
    let r3 = engine
        .execute_full_load(
            Arc::new(NdjsonConnector::new("ndj", &ndjson_path)),
            Arc::new(SqliteConnector::new("dst", &dst_db)),
            &TransferRequest {
                pipeline_name: "ndj_to_sq".into(),
                source_table: TableRef {
                    catalog: None,
                    schema: None,
                    name: "data.ndjson".into(),
                },
                target_table: TableRef {
                    catalog: None,
                    schema: None,
                    name: "users_out".into(),
                },
                write_mode: WriteMode::StagingSwap,
                create_if_missing: true,
                batch_target_rows: 2,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect("ndjson->sqlite");
    assert_eq!(r3.status, JobOutcome::Succeeded);
    assert_eq!(r3.rows_written, 3);

    let conn = Connection::open(&dst_db).expect("open dst");
    let count: i64 = conn
        .query_row("SELECT COUNT(*) FROM users_out", [], |r| r.get(0))
        .expect("count");
    assert_eq!(count, 3);
}

#[tokio::test]
async fn test_csv_multiline_quoted_fields_roundtrip() {
    let dir = TempDir::new().expect("tempdir");
    let csv_in = dir.path().join("multiline.csv");
    let ndjson_out = dir.path().join("multiline.ndjson");

    std::fs::write(
        &csv_in,
        "id,note\n1,\"line1\nline2\"\n2,\"hello \"\"quoted\"\"\"\n",
    )
    .expect("write multiline csv");

    let engine = TransferEngine::new(Arc::new(InMemoryCheckpointStore::default()));
    let r = engine
        .execute_full_load(
            Arc::new(CsvConnector::new("csv", &csv_in)),
            Arc::new(NdjsonConnector::new("ndj", &ndjson_out)),
            &TransferRequest {
                pipeline_name: "multiline_csv".into(),
                source_table: TableRef {
                    catalog: None,
                    schema: None,
                    name: "multiline.csv".into(),
                },
                target_table: TableRef {
                    catalog: None,
                    schema: None,
                    name: "multiline.ndjson".into(),
                },
                write_mode: WriteMode::TruncateLoad,
                batch_target_rows: 10,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect("multiline csv transfer");
    assert_eq!(r.rows_written, 2);
}
