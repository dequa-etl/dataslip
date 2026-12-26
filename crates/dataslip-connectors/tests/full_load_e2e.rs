use std::sync::Arc;
use std::time::Instant;

use dataslip_connectors::{ParquetCompression, ParquetConnector, SqliteConnector};
use dataslip_core::{
    FilterOp, FilterPredicate, InMemoryCheckpointStore, JobOutcome, SnapshotConsistency, TableRef,
    TransferEngine, TransferRequest, WriteMode,
};
use rusqlite::Connection;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

fn seed_sqlite(path: &std::path::Path, rows: usize) {
    let mut conn = Connection::open(path).expect("open sqlite");
    conn.execute_batch(
        "CREATE TABLE orders (
            order_id INTEGER PRIMARY KEY,
            customer TEXT NOT NULL,
            amount REAL NOT NULL,
            is_active INTEGER NOT NULL
        );",
    )
    .expect("create orders");
    let tx = conn.transaction().expect("tx");
    {
        let mut stmt = tx
            .prepare("INSERT INTO orders (order_id, customer, amount, is_active) VALUES (?1, ?2, ?3, ?4)")
            .expect("prepare");
        for i in 1..=rows {
            stmt.execute(rusqlite::params![
                i as i64,
                format!("customer_{i}"),
                (i as f64) * 1.25,
                if i % 2 == 0 { 1 } else { 0 }
            ])
            .expect("insert");
        }
    }
    tx.commit().expect("commit");
}

#[tokio::test]
async fn test_sqlite_to_sqlite_staging_swap_and_filter() {
    let dir = TempDir::new().expect("tempdir");
    let src_path = dir.path().join("src.db");
    let tgt_path = dir.path().join("tgt.db");
    seed_sqlite(&src_path, 2_000);

    let source = Arc::new(SqliteConnector::new("src", &src_path));
    let sink = Arc::new(SqliteConnector::new("tgt", &tgt_path));
    let engine = TransferEngine::new(Arc::new(InMemoryCheckpointStore::default()));

    let req = TransferRequest {
        pipeline_name: "orders_full".into(),
        source_table: TableRef {
            catalog: None,
            schema: None,
            name: "orders".into(),
        },
        target_table: TableRef {
            catalog: None,
            schema: None,
            name: "orders_copy".into(),
        },
        include_columns: vec!["order_id".into(), "customer".into(), "amount".into()],
        filters: vec![FilterPredicate {
            column: "is_active".into(),
            op: FilterOp::Eq,
            value: Some(serde_json::json!(1)),
        }],
        write_mode: WriteMode::StagingSwap,
        create_if_missing: true,
        batch_target_rows: 250,
        read_parallelism: 4,
        max_arrow_memory_bytes: 16 * 1024 * 1024,
        snapshot_consistency: SnapshotConsistency::BestEffort,
        ..Default::default()
    };

    let report = engine
        .execute_full_load(source, sink, &req, CancellationToken::new())
        .await
        .expect("transfer succeeds");

    assert_eq!(report.status, JobOutcome::Succeeded);
    assert_eq!(report.rows_read, 1_000);
    assert_eq!(report.rows_written, 1_000);
    assert!(report.peak_arrow_memory_bytes <= req.max_arrow_memory_bytes);

    let tgt_conn = Connection::open(&tgt_path).expect("open tgt");
    let count: i64 = tgt_conn
        .query_row("SELECT COUNT(*) FROM orders_copy", [], |r| r.get(0))
        .expect("count");
    assert_eq!(count, 1_000);
}

#[tokio::test]
async fn test_sqlite_to_parquet_to_sqlite_roundtrip() {
    let dir = TempDir::new().expect("tempdir");
    let src_path = dir.path().join("src.db");
    let pq_path = dir.path().join("orders.parquet");
    let dst_path = dir.path().join("dst.db");
    seed_sqlite(&src_path, 5_000);

    let engine = TransferEngine::new(Arc::new(InMemoryCheckpointStore::default()));

    // SQLite -> Parquet (zstd)
    let r1 = engine
        .execute_full_load(
            Arc::new(SqliteConnector::new("src", &src_path)),
            Arc::new(ParquetConnector::new(
                "pq",
                &pq_path,
                ParquetCompression::Zstd,
            )),
            &TransferRequest {
                pipeline_name: "sq_to_pq".into(),
                source_table: TableRef {
                    catalog: None,
                    schema: None,
                    name: "orders".into(),
                },
                target_table: TableRef {
                    catalog: None,
                    schema: None,
                    name: "orders.parquet".into(),
                },
                write_mode: WriteMode::TruncateLoad,
                batch_target_rows: 1_000,
                read_parallelism: 1,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect("sqlite->parquet succeeds");
    assert_eq!(r1.rows_written, 5_000);
    assert!(pq_path.exists());

    // Parquet -> SQLite
    let r2 = engine
        .execute_full_load(
            Arc::new(ParquetConnector::new(
                "pq",
                &pq_path,
                ParquetCompression::Zstd,
            )),
            Arc::new(SqliteConnector::new("dst", &dst_path)),
            &TransferRequest {
                pipeline_name: "pq_to_sq".into(),
                source_table: TableRef {
                    catalog: None,
                    schema: None,
                    name: "orders.parquet".into(),
                },
                target_table: TableRef {
                    catalog: None,
                    schema: None,
                    name: "orders_restored".into(),
                },
                write_mode: WriteMode::StagingSwap,
                create_if_missing: true,
                batch_target_rows: 1_000,
                read_parallelism: 1,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect("parquet->sqlite succeeds");
    assert_eq!(r2.rows_written, 5_000);

    let dst_conn = Connection::open(&dst_path).expect("open dst");
    let count: i64 = dst_conn
        .query_row("SELECT COUNT(*) FROM orders_restored", [], |r| r.get(0))
        .expect("count");
    assert_eq!(count, 5_000);
}

#[tokio::test]
async fn test_benchmark_100k_rows_batch_streaming_sqlite_to_parquet() {
    let dir = TempDir::new().expect("tempdir");
    let src_path = dir.path().join("bench_src.db");
    let pq_path = dir.path().join("bench.parquet");
    let n = 100_000usize;
    seed_sqlite(&src_path, n);

    let engine = TransferEngine::new(Arc::new(InMemoryCheckpointStore::default()));
    let start = Instant::now();
    let report = engine
        .execute_full_load(
            Arc::new(SqliteConnector::new("src", &src_path)),
            Arc::new(ParquetConnector::new(
                "pq",
                &pq_path,
                ParquetCompression::Zstd,
            )),
            &TransferRequest {
                pipeline_name: "bench_100k".into(),
                source_table: TableRef {
                    catalog: None,
                    schema: None,
                    name: "orders".into(),
                },
                target_table: TableRef {
                    catalog: None,
                    schema: None,
                    name: "bench.parquet".into(),
                },
                write_mode: WriteMode::TruncateLoad,
                batch_target_rows: 10_000,
                read_parallelism: 1,
                max_arrow_memory_bytes: 32 * 1024 * 1024,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect("bench transfer succeeds");
    let elapsed_s = start.elapsed().as_secs_f64().max(0.001);
    let rows_per_s = report.rows_written as f64 / elapsed_s;
    let mb_per_s = (report.bytes_transferred as f64 / (1024.0 * 1024.0)) / elapsed_s;

    println!(
        "BENCH 100K SQLite->Parquet(zstd): rows={} elapsed={:.3}s rows/s={:.0} MB/s={:.1} peak_arrow_mem={}B",
        report.rows_written, elapsed_s, rows_per_s, mb_per_s, report.peak_arrow_memory_bytes
    );

    assert_eq!(report.rows_written, n as u64);
    assert!(report.peak_arrow_memory_bytes <= 32 * 1024 * 1024);
}
