//! Live PostgreSQL end-to-end integration tests.
//!
//! All tests are `#[ignore]` so regular `cargo test` passes with Docker Desktop off.
//! To run against the local Compose stack:
//! ```powershell
//! docker compose -f docker-compose.test.yml up -d --wait
//! cargo test -p dataslip-connectors --test postgres_live_e2e -- --ignored --test-threads=1
//! ```
//!
//! Defaults match `docker-compose.test.yml`. Override with `DATASLIP_PG_SOURCE_URL` and
//! `DATASLIP_PG_TARGET_URL`.

use std::sync::Arc;

use arrow_array::{
    Array, BooleanArray, Date32Array, FixedSizeBinaryArray, Float32Array, Float64Array, Int16Array,
    Int32Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema};
use chrono::{DateTime, Datelike, NaiveDate, Utc};
use dataslip_connectors::PostgresConnector;
use dataslip_core::{
    CanonicalColumn, CanonicalSchema, CanonicalType, CheckpointStore, Connector, FilterOp,
    FilterPredicate, InMemoryCheckpointStore, JobOutcome, MemoryBudget, PartitionBounds,
    PartitionSpec, PrepareTargetRequest, ReadPartitionRequest, SecretValue, SinkConnector,
    SourceConnector, TableRef, TransferEngine, TransferRequest, WatermarkColumn, WatermarkScalar,
    WatermarkValue, WriteMode,
};
use futures::StreamExt;
use tokio_postgres::NoTls;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const DEFAULT_SOURCE_URL: &str =
    "postgres://dataslip:dataslip_test_password@127.0.0.1:55432/dataslip_src?sslmode=disable";
const DEFAULT_TARGET_URL: &str =
    "postgres://dataslip:dataslip_test_password@127.0.0.1:55433/dataslip_tgt?sslmode=disable";
const UNIX_EPOCH_CE_DAYS: i32 = 719_163;

fn source_url() -> String {
    std::env::var("DATASLIP_PG_SOURCE_URL").unwrap_or_else(|_| DEFAULT_SOURCE_URL.to_string())
}

fn target_url() -> String {
    std::env::var("DATASLIP_PG_TARGET_URL").unwrap_or_else(|_| DEFAULT_TARGET_URL.to_string())
}

fn table_ref(name: &str) -> TableRef {
    TableRef {
        catalog: None,
        schema: Some("public".into()),
        name: name.into(),
    }
}

async fn connect_admin(url: &str) -> tokio_postgres::Client {
    let (client, connection) = tokio_postgres::connect(url, NoTls)
        .await
        .expect("connect to live postgres");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

fn test_budget() -> MemoryBudget {
    MemoryBudget::new(16 * 1024 * 1024, 0.25).expect("memory budget")
}

#[tokio::test]
#[ignore = "requires live PostgreSQL instances (docker compose -f docker-compose.test.yml up -d)"]
async fn test_pg_schema_describe_and_exact_wire_roundtrip() {
    let src_url = source_url();
    let tgt_url = target_url();
    let src_admin = connect_admin(&src_url).await;
    let tgt_admin = connect_admin(&tgt_url).await;

    let src_tbl_name = "dataslip_e2e_wire_src";
    let tgt_tbl_name = "dataslip_e2e_wire_tgt";

    src_admin
        .batch_execute(&format!(
            "DROP TABLE IF EXISTS public.{src_tbl_name};
             CREATE TABLE public.{src_tbl_name} (
                 id BIGINT PRIMARY KEY,
                 c_int2 SMALLINT,
                 c_int4 INTEGER,
                 c_int8 BIGINT,
                 c_float4 REAL,
                 c_float8 DOUBLE PRECISION,
                 c_bool BOOLEAN,
                 c_text TEXT,
                 c_uuid UUID,
                 c_date DATE,
                 c_ts TIMESTAMPTZ,
                 c_json JSONB
             );"
        ))
        .await
        .expect("create src table");
    tgt_admin
        .batch_execute(&format!("DROP TABLE IF EXISTS public.{tgt_tbl_name};"))
        .await
        .expect("drop tgt table");

    let expected_uuid = Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
    let expected_date = NaiveDate::from_ymd_opt(2025, 6, 15).unwrap();
    let expected_ts = DateTime::parse_from_rfc3339("2025-06-15T12:34:56.789012Z")
        .unwrap()
        .with_timezone(&Utc);
    let expected_json = serde_json::json!({"nested": [1, true, "ok"], "key": "value"});

    src_admin
        .execute(
            &format!(
                "INSERT INTO public.{src_tbl_name}
                 (id, c_int2, c_int4, c_int8, c_float4, c_float8, c_bool, c_text, c_uuid, c_date, c_ts, c_json)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)"
            ),
            &[
                &1i64,
                &(-42i16),
                &123_456i32,
                &9_000_000_000_123i64,
                &3.25f32,
                &12345.678901f64,
                &true,
                &"hello \"quoted\", world",
                &expected_uuid,
                &expected_date,
                &expected_ts,
                &expected_json,
            ],
        )
        .await
        .expect("insert non-null row");

    src_admin
        .execute(
            &format!(
                "INSERT INTO public.{src_tbl_name}
                 (id, c_int2, c_int4, c_int8, c_float4, c_float8, c_bool, c_text, c_uuid, c_date, c_ts, c_json)
                 VALUES (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)"
            ),
            &[],
        )
        .await
        .expect("insert null row");

    let source = Arc::new(PostgresConnector::new("pg_src", SecretValue::new(src_url)));
    let sink = Arc::new(PostgresConnector::new("pg_tgt", SecretValue::new(tgt_url)));

    source.health_check().await.expect("source health check");
    sink.health_check().await.expect("target health check");

    let schema = source
        .describe_table(&table_ref(src_tbl_name))
        .await
        .expect("describe_table");
    let col_types: Vec<(&str, CanonicalType, bool, bool)> = schema
        .columns
        .iter()
        .map(|c| {
            (
                c.name.as_str(),
                c.data_type.clone(),
                c.nullable,
                c.is_primary_key,
            )
        })
        .collect();
    assert_eq!(
        col_types,
        vec![
            ("id", CanonicalType::Int64, false, true),
            ("c_int2", CanonicalType::Int16, true, false),
            ("c_int4", CanonicalType::Int32, true, false),
            ("c_int8", CanonicalType::Int64, true, false),
            ("c_float4", CanonicalType::Float32, true, false),
            ("c_float8", CanonicalType::Float64, true, false),
            ("c_bool", CanonicalType::Boolean, true, false),
            ("c_text", CanonicalType::Utf8, true, false),
            ("c_uuid", CanonicalType::Uuid, true, false),
            ("c_date", CanonicalType::Date32, true, false),
            ("c_ts", CanonicalType::TimestampMicrosUtc, true, false),
            ("c_json", CanonicalType::Json, true, false),
        ]
    );

    let engine = TransferEngine::new(Arc::new(InMemoryCheckpointStore::default()));
    let report = engine
        .execute_full_load(
            source.clone(),
            sink.clone(),
            &TransferRequest {
                pipeline_name: "pg_wire_roundtrip".into(),
                source_table: table_ref(src_tbl_name),
                target_table: table_ref(tgt_tbl_name),
                write_mode: WriteMode::StagingSwap,
                create_if_missing: true,
                batch_target_rows: 10,
                read_parallelism: 1,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect("transfer succeeds");
    assert_eq!(report.status, JobOutcome::Succeeded);
    assert_eq!(report.rows_read, 2);
    assert_eq!(report.rows_written, 2);

    // Read back from target via PostgresConnector and verify exact wire values
    let columns: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
    let budget = test_budget();
    let mem = budget.acquire_reader(1024 * 1024).await.expect("mem");
    let mut stream = sink
        .read_partition(
            &ReadPartitionRequest {
                table: table_ref(tgt_tbl_name),
                columns,
                filters: vec![],
                partition: PartitionSpec {
                    id: "p0".into(),
                    bounds: PartitionBounds::FullScan,
                    estimated_rows: None,
                },
                batch_target_rows: 10,
                batch_target_bytes: 1024 * 1024,
                row_limit: None,
                offset: 0,
            },
            None,
            mem,
            CancellationToken::new(),
        )
        .await
        .expect("read target back");

    let mut rows_seen = 0usize;
    while let Some(batch_res) = stream.next().await {
        let batch = batch_res.expect("batch ok");
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let c_int2 = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int16Array>()
            .unwrap();
        let c_int4 = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let c_int8 = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let c_float4 = batch
            .column(4)
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        let c_float8 = batch
            .column(5)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let c_bool = batch
            .column(6)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        let c_text = batch
            .column(7)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let c_uuid = batch
            .column(8)
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .unwrap();
        let c_date = batch
            .column(9)
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap();
        let c_ts = batch
            .column(10)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        let c_json = batch
            .column(11)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        for i in 0..batch.num_rows() {
            rows_seen += 1;
            match ids.value(i) {
                1 => {
                    assert_eq!(c_int2.value(i), -42);
                    assert_eq!(c_int4.value(i), 123_456);
                    assert_eq!(c_int8.value(i), 9_000_000_000_123);
                    assert_eq!(c_float4.value(i), 3.25);
                    assert!((c_float8.value(i) - 12345.678901).abs() < 1e-9);
                    assert!(c_bool.value(i));
                    assert_eq!(c_text.value(i), "hello \"quoted\", world");
                    assert_eq!(c_uuid.value(i), expected_uuid.as_bytes());
                    assert_eq!(
                        c_date.value(i),
                        expected_date.num_days_from_ce() - UNIX_EPOCH_CE_DAYS
                    );
                    assert_eq!(c_ts.value(i), expected_ts.timestamp_micros());
                    let actual_json: serde_json::Value =
                        serde_json::from_str(c_json.value(i)).expect("parse jsonb");
                    assert_eq!(actual_json, expected_json);
                }
                2 => {
                    for c in 1..batch.num_columns() {
                        assert!(
                            batch.column(c).is_null(i),
                            "column {c} should be NULL for id=2"
                        );
                    }
                }
                other => panic!("unexpected id {other}"),
            }
        }
    }
    assert_eq!(rows_seen, 2);

    src_admin
        .batch_execute(&format!("DROP TABLE IF EXISTS public.{src_tbl_name};"))
        .await
        .ok();
    tgt_admin
        .batch_execute(&format!("DROP TABLE IF EXISTS public.{tgt_tbl_name};"))
        .await
        .ok();
}

#[tokio::test]
#[ignore = "requires live PostgreSQL instances (docker compose -f docker-compose.test.yml up -d)"]
async fn test_pg_snapshot_isolation_and_streaming_batches() {
    let src_url = source_url();
    let admin = connect_admin(&src_url).await;
    let tbl_name = "dataslip_e2e_snapshot";

    admin
        .batch_execute(&format!(
            "DROP TABLE IF EXISTS public.{tbl_name};
             CREATE TABLE public.{tbl_name} (id BIGINT PRIMARY KEY, label TEXT NOT NULL);
             INSERT INTO public.{tbl_name} (id, label)
             SELECT g, 'row_' || g FROM generate_series(1, 25) AS g;"
        ))
        .await
        .expect("seed snapshot table");

    let source = PostgresConnector::new("pg_src", SecretValue::new(src_url));
    let tbl = table_ref(tbl_name);

    let snap = source
        .begin_snapshot(&tbl)
        .await
        .expect("begin_snapshot")
        .expect("postgres returns snapshot handle");

    // Mutate table after snapshot is exported; snapshot reader must NOT see id=26.
    admin
        .execute(
            &format!("INSERT INTO public.{tbl_name} (id, label) VALUES (26, 'after_snap')"),
            &[],
        )
        .await
        .expect("insert post-snapshot row");

    let budget = test_budget();
    let mem = budget.acquire_reader(1024 * 1024).await.expect("mem");
    let mut stream = source
        .read_partition(
            &ReadPartitionRequest {
                table: tbl.clone(),
                columns: vec!["id".into(), "label".into()],
                filters: vec![],
                partition: PartitionSpec {
                    id: "p0".into(),
                    bounds: PartitionBounds::FullScan,
                    estimated_rows: None,
                },
                batch_target_rows: 10,
                batch_target_bytes: 1024 * 1024,
                row_limit: None,
                offset: 0,
            },
            Some(&snap),
            mem,
            CancellationToken::new(),
        )
        .await
        .expect("read_partition with snapshot");

    let mut batch_sizes = Vec::new();
    let mut total_rows = 0usize;
    while let Some(batch_res) = stream.next().await {
        let batch = batch_res.expect("batch ok");
        batch_sizes.push(batch.num_rows());
        total_rows += batch.num_rows();
    }

    source.end_snapshot(snap).await.expect("end_snapshot");

    assert_eq!(total_rows, 25, "snapshot must exclude post-snapshot insert");
    assert_eq!(
        batch_sizes,
        vec![10, 10, 5],
        "expected streaming batch splits"
    );

    admin
        .batch_execute(&format!("DROP TABLE IF EXISTS public.{tbl_name};"))
        .await
        .ok();
}

#[tokio::test]
#[ignore = "requires live PostgreSQL instances (docker compose -f docker-compose.test.yml up -d)"]
async fn test_pg_copy_upsert_and_staging_swap_with_resume() {
    let tgt_url = target_url();
    let admin = connect_admin(&tgt_url).await;
    let tbl_name = "dataslip_e2e_write_modes";
    let stage_name = "dataslip_e2e_write_modes__stage";

    admin
        .batch_execute(&format!(
            "DROP TABLE IF EXISTS public.{tbl_name};
             DROP TABLE IF EXISTS public.{stage_name};"
        ))
        .await
        .expect("cleanup");

    let sink = PostgresConnector::new("pg_tgt", SecretValue::new(tgt_url));
    let tbl = table_ref(tbl_name);
    let schema = CanonicalSchema {
        columns: vec![
            CanonicalColumn {
                name: "id".into(),
                data_type: CanonicalType::Int64,
                nullable: false,
                is_primary_key: true,
            },
            CanonicalColumn {
                name: "note".into(),
                data_type: CanonicalType::Utf8,
                nullable: true,
                is_primary_key: false,
            },
        ],
    };
    let arrow_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("note", DataType::Utf8, true),
    ]));
    let p0 = PartitionSpec {
        id: "p0".into(),
        bounds: PartitionBounds::FullScan,
        estimated_rows: None,
    };
    let budget = test_budget();

    let make_stream = |ids: Vec<i64>, notes: Vec<Option<&str>>| {
        let batch = RecordBatch::try_new(
            Arc::clone(&arrow_schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(notes)),
            ],
        )
        .expect("record batch");
        Box::pin(futures::stream::iter(vec![Ok(batch)]))
    };

    // 1. COPY FROM STDIN via StagingSwap (initial run: is_resume = false)
    let ctx1 = sink
        .prepare_target(&PrepareTargetRequest {
            table: tbl.clone(),
            schema: schema.clone(),
            write_mode: WriteMode::StagingSwap,
            allow_partial_ddl: false,
            primary_key: vec!["id".into()],
            staging_table_name: Some(stage_name.into()),
            create_if_missing: true,
            is_resume: false,
        })
        .await
        .expect("prepare staging (fresh)");

    let w1 = sink
        .write_partition(
            &ctx1,
            &p0,
            make_stream(vec![1, 2], vec![Some("first"), None]),
            budget.acquire_writer(1024 * 1024).await.unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("write initial staging batch");
    assert_eq!(w1.rows_written, 2);

    // 2. Resume StagingSwap (is_resume = true): must NOT drop/recreate staging table
    let ctx2 = sink
        .prepare_target(&PrepareTargetRequest {
            table: tbl.clone(),
            schema: schema.clone(),
            write_mode: WriteMode::StagingSwap,
            allow_partial_ddl: false,
            primary_key: vec!["id".into()],
            staging_table_name: Some(stage_name.into()),
            create_if_missing: true,
            is_resume: true,
        })
        .await
        .expect("prepare staging (resume)");

    let w2 = sink
        .write_partition(
            &ctx2,
            &p0,
            make_stream(vec![3], vec![Some("resumed")]),
            budget.acquire_writer(1024 * 1024).await.unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("write resumed staging batch");
    assert_eq!(w2.rows_written, 1);

    sink.finalize_target(&ctx2, JobOutcome::Succeeded)
        .await
        .expect("finalize staging swap");

    let count: i64 = admin
        .query_one(&format!("SELECT COUNT(*) FROM public.{tbl_name}"), &[])
        .await
        .expect("count after swap")
        .get(0);
    assert_eq!(
        count, 3,
        "is_resume must preserve rows 1..2 and swap in row 3"
    );

    // 3. Upsert: update id=2 (was NULL -> "updated"), insert id=4
    let ctx_upsert = sink
        .prepare_target(&PrepareTargetRequest {
            table: tbl.clone(),
            schema,
            write_mode: WriteMode::Upsert,
            allow_partial_ddl: false,
            primary_key: vec!["id".into()],
            staging_table_name: None,
            create_if_missing: false,
            is_resume: false,
        })
        .await
        .expect("prepare upsert");

    let w3 = sink
        .write_partition(
            &ctx_upsert,
            &p0,
            make_stream(vec![2, 4], vec![Some("updated"), None]),
            budget.acquire_writer(1024 * 1024).await.unwrap(),
            CancellationToken::new(),
        )
        .await
        .expect("upsert write");
    assert_eq!(w3.rows_written, 2);

    let rows = admin
        .query(
            &format!("SELECT id, note FROM public.{tbl_name} ORDER BY id"),
            &[],
        )
        .await
        .expect("verify upsert rows");
    let actual: Vec<(i64, Option<String>)> =
        rows.into_iter().map(|r| (r.get(0), r.get(1))).collect();
    assert_eq!(
        actual,
        vec![
            (1, Some("first".into())),
            (2, Some("updated".into())),
            (3, Some("resumed".into())),
            (4, None),
        ]
    );

    admin
        .batch_execute(&format!(
            "DROP TABLE IF EXISTS public.{tbl_name};
             DROP TABLE IF EXISTS public.{stage_name};"
        ))
        .await
        .ok();
}

#[tokio::test]
#[ignore = "requires live PostgreSQL instances (docker compose -f docker-compose.test.yml up -d)"]
async fn test_pg_fetch_max_watermark_and_incremental_sync() {
    let src_url = source_url();
    let tgt_url = target_url();
    let src_admin = connect_admin(&src_url).await;
    let tgt_admin = connect_admin(&tgt_url).await;
    let tbl_name = "dataslip_e2e_incremental";

    src_admin
        .batch_execute(&format!(
            "DROP TABLE IF EXISTS public.{tbl_name};
             CREATE TABLE public.{tbl_name} (
                 id BIGINT PRIMARY KEY,
                 name TEXT NOT NULL,
                 updated_seq BIGINT NOT NULL
             );
             INSERT INTO public.{tbl_name} VALUES (1, 'alpha', 10), (2, 'beta', 20);"
        ))
        .await
        .expect("seed src incremental");
    tgt_admin
        .batch_execute(&format!("DROP TABLE IF EXISTS public.{tbl_name};"))
        .await
        .expect("drop tgt incremental");

    let source = Arc::new(PostgresConnector::new("pg_src", SecretValue::new(src_url)));
    let sink = Arc::new(PostgresConnector::new("pg_tgt", SecretValue::new(tgt_url)));
    let ckpt = Arc::new(InMemoryCheckpointStore::default());
    let engine = TransferEngine::new(ckpt.clone());
    let tbl = table_ref(tbl_name);
    let wm_cols = vec![WatermarkColumn {
        name: "updated_seq".into(),
        is_temporal: false,
    }];

    // Initial watermark & full sync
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
                pipeline_name: "pg_inc".into(),
                job_id: Some("pg_inc_1".into()),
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
        .expect("initial load");
    assert_eq!(r1.rows_written, 2);

    // Mutate source: update id=2 and insert id=3
    src_admin
        .batch_execute(&format!(
            "UPDATE public.{tbl_name} SET name = 'beta_v2', updated_seq = 25 WHERE id = 2;
             INSERT INTO public.{tbl_name} VALUES (3, 'gamma', 30);"
        ))
        .await
        .expect("mutate src");

    let max2 = source
        .fetch_max_watermark(&tbl, &wm_cols, &[])
        .await
        .expect("fetch max2");
    assert_eq!(
        max2,
        WatermarkValue {
            values: vec![WatermarkScalar::Int(30)]
        }
    );

    // Incremental window: updated_seq > 20
    let r2 = engine
        .execute_full_load(
            source.clone(),
            sink.clone(),
            &TransferRequest {
                pipeline_name: "pg_inc".into(),
                job_id: Some("pg_inc_2".into()),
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
        .expect("incremental sync");
    assert_eq!(r2.rows_written, 2);

    // Replay same window to verify idempotency
    let r2_replay = engine
        .execute_full_load(
            source.clone(),
            sink.clone(),
            &TransferRequest {
                pipeline_name: "pg_inc".into(),
                job_id: Some("pg_inc_2_replay".into()),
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
        .expect("incremental replay");
    assert_eq!(r2_replay.rows_written, 2);

    ckpt.commit_watermark("pg_inc_2", max2)
        .await
        .expect("commit watermark");

    let rows = tgt_admin
        .query(
            &format!("SELECT id, name, updated_seq FROM public.{tbl_name} ORDER BY id"),
            &[],
        )
        .await
        .expect("verify incremental target");
    let actual: Vec<(i64, String, i64)> = rows
        .into_iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();
    assert_eq!(
        actual,
        vec![
            (1, "alpha".into(), 10),
            (2, "beta_v2".into(), 25),
            (3, "gamma".into(), 30),
        ]
    );

    src_admin
        .batch_execute(&format!("DROP TABLE IF EXISTS public.{tbl_name};"))
        .await
        .ok();
    tgt_admin
        .batch_execute(&format!("DROP TABLE IF EXISTS public.{tbl_name};"))
        .await
        .ok();
}

struct PgCrashAfterCommitStore {
    inner: Arc<dataslip_core::SqliteCheckpointStore>,
    should_crash: std::sync::atomic::AtomicBool,
}

impl PgCrashAfterCommitStore {
    fn new(inner: Arc<dataslip_core::SqliteCheckpointStore>) -> Self {
        Self {
            inner,
            should_crash: std::sync::atomic::AtomicBool::new(true),
        }
    }
}

#[async_trait::async_trait]
impl CheckpointStore for PgCrashAfterCommitStore {
    async fn create_or_load_job(
        &self,
        record: dataslip_core::JobRecord,
    ) -> Result<dataslip_core::JobRecord, dataslip_core::DataslipError> {
        self.inner.create_or_load_job(record).await
    }

    async fn load_job(
        &self,
        job_id: &str,
    ) -> Result<Option<dataslip_core::JobRecord>, dataslip_core::DataslipError> {
        self.inner.load_job(job_id).await
    }

    async fn update_job_status(
        &self,
        job_id: &str,
        status: dataslip_core::JobStatus,
    ) -> Result<(), dataslip_core::DataslipError> {
        self.inner.update_job_status(job_id, status).await
    }

    async fn upsert_partition(
        &self,
        record: dataslip_core::PartitionRecord,
    ) -> Result<(), dataslip_core::DataslipError> {
        if record.state == dataslip_core::PartitionState::Succeeded
            && self
                .should_crash
                .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(dataslip_core::DataslipError::Io(
                "simulated PG crash between target commit and checkpoint persist".into(),
            ));
        }
        self.inner.upsert_partition(record).await
    }

    async fn list_partitions(
        &self,
        job_id: &str,
    ) -> Result<Vec<dataslip_core::PartitionRecord>, dataslip_core::DataslipError> {
        self.inner.list_partitions(job_id).await
    }

    async fn commit_watermark(
        &self,
        job_id: &str,
        watermark: WatermarkValue,
    ) -> Result<(), dataslip_core::DataslipError> {
        self.inner.commit_watermark(job_id, watermark).await
    }

    async fn touch_heartbeat(
        &self,
        job_id: &str,
        epoch_ms: i64,
    ) -> Result<(), dataslip_core::DataslipError> {
        self.inner.touch_heartbeat(job_id, epoch_ms).await
    }

    async fn clear_active_staging_table(
        &self,
        job_id: &str,
    ) -> Result<(), dataslip_core::DataslipError> {
        self.inner.clear_active_staging_table(job_id).await
    }

    async fn find_stale_staging_tables(
        &self,
        stale_before_epoch_ms: i64,
    ) -> Result<Vec<(String, String)>, dataslip_core::DataslipError> {
        self.inner
            .find_stale_staging_tables(stale_before_epoch_ms)
            .await
    }
}

#[tokio::test]
#[ignore = "requires live PostgreSQL instances (docker compose -f docker-compose.test.yml up -d)"]
async fn test_pg_crash_between_commit_and_checkpoint_upsert_and_staging_swap() {
    let src_url = source_url();
    let tgt_url = target_url();
    let src_admin = connect_admin(&src_url).await;
    let tgt_admin = connect_admin(&tgt_url).await;
    let total_rows = 40i64;

    for (idx, mode) in [WriteMode::Upsert, WriteMode::StagingSwap]
        .into_iter()
        .enumerate()
    {
        let tbl_name = format!("dataslip_e2e_crash_{idx}");
        let job_id = format!("pg_crash_job_{idx}");
        src_admin
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS public.{tbl_name};
                 CREATE TABLE public.{tbl_name} (id BIGINT PRIMARY KEY, customer TEXT NOT NULL, amount DOUBLE PRECISION NOT NULL);
                 INSERT INTO public.{tbl_name} (id, customer, amount)
                 SELECT g, 'cust_' || g, g * 1.25 FROM generate_series(1, {total_rows}) AS g;"
            ))
            .await
            .expect("seed crash src");
        tgt_admin
            .batch_execute(&format!("DROP TABLE IF EXISTS public.{tbl_name};"))
            .await
            .ok();

        let dir = tempfile::TempDir::new().expect("tempdir");
        let ckpt_path = dir.path().join("ckpt.db");
        let real_ckpt =
            Arc::new(dataslip_core::SqliteCheckpointStore::open(&ckpt_path).expect("open ckpt"));
        let crash_ckpt = Arc::new(PgCrashAfterCommitStore::new(real_ckpt.clone()));

        let source = Arc::new(PostgresConnector::new(
            "pg_src",
            SecretValue::new(src_url.clone()),
        ));
        let sink = Arc::new(PostgresConnector::new(
            "pg_tgt",
            SecretValue::new(tgt_url.clone()),
        ));
        let tbl = table_ref(&tbl_name);
        let req = TransferRequest {
            pipeline_name: format!("pg_crash_{mode:?}"),
            job_id: Some(job_id.clone()),
            source_table: tbl.clone(),
            target_table: tbl.clone(),
            write_mode: mode,
            create_if_missing: true,
            batch_target_rows: 10,
            read_parallelism: 2,
            ..Default::default()
        };

        // Run 1: crashes immediately after PG commits partition, before checkpoint write.
        let crash_engine = TransferEngine::new(crash_ckpt);
        let err = crash_engine
            .execute_full_load(source.clone(), sink.clone(), &req, CancellationToken::new())
            .await
            .expect_err("first run must simulate crash after commit");
        assert!(
            err.to_string().contains("simulated PG crash"),
            "unexpected error for {mode:?}: {err}"
        );

        // Run 2: resume using real checkpoint store.
        let resume_engine = TransferEngine::new(real_ckpt.clone());
        let report = resume_engine
            .resume_full_load(
                source.clone(),
                sink.clone(),
                &req,
                &job_id,
                CancellationToken::new(),
            )
            .await
            .unwrap_or_else(|e| panic!("PG resume failed for {mode:?}: {e}"));
        assert_eq!(report.status, JobOutcome::Succeeded, "mode={mode:?}");

        let actual_rows = tgt_admin
            .query(
                &format!("SELECT id, customer, amount FROM public.{tbl_name} ORDER BY id"),
                &[],
            )
            .await
            .expect("query PG target");
        assert_eq!(
            actual_rows.len() as i64,
            total_rows,
            "mode={mode:?}: row count mismatch (lost or duplicated rows)"
        );
        for (i, r) in actual_rows.iter().enumerate() {
            let expected_id = (i + 1) as i64;
            let got_id: i64 = r.get(0);
            let got_cust: String = r.get(1);
            let got_amt: f64 = r.get(2);
            assert_eq!(got_id, expected_id, "mode={mode:?}");
            assert_eq!(got_cust, format!("cust_{expected_id}"), "mode={mode:?}");
            assert!(
                (got_amt - (expected_id as f64) * 1.25).abs() < 1e-9,
                "mode={mode:?}"
            );
        }

        src_admin
            .batch_execute(&format!("DROP TABLE IF EXISTS public.{tbl_name};"))
            .await
            .ok();
        tgt_admin
            .batch_execute(&format!("DROP TABLE IF EXISTS public.{tbl_name};"))
            .await
            .ok();
    }
}

#[tokio::test]
#[ignore = "requires live PostgreSQL instances (docker compose -f docker-compose.test.yml up -d)"]
async fn test_pg_merge_composite_keys_nulls_empty_and_crash_resume() {
    let src_url = source_url();
    let tgt_url = target_url();
    let src_admin = connect_admin(&src_url).await;
    let tgt_admin = connect_admin(&tgt_url).await;
    let tbl_name = "dataslip_e2e_merge_ledger";
    let job_id = "pg_merge_job_1";

    tgt_admin
        .batch_execute(&format!(
            "DROP TABLE IF EXISTS public.{tbl_name};
             CREATE TABLE public.{tbl_name} (
                 tenant_id BIGINT NOT NULL,
                 order_id BIGINT NOT NULL,
                 note TEXT,
                 amount DOUBLE PRECISION,
                 PRIMARY KEY (tenant_id, order_id)
             );
             INSERT INTO public.{tbl_name} VALUES
                 (1, 1, 'keep_untouched', 10.0),
                 (1, 2, 'will_update',    20.0),
                 (1, 3, 'will_null',      30.0);"
        ))
        .await
        .expect("seed PG merge target");
    src_admin
        .batch_execute(&format!(
            "DROP TABLE IF EXISTS public.{tbl_name};
             CREATE TABLE public.{tbl_name} (
                 tenant_id BIGINT NOT NULL,
                 order_id BIGINT NOT NULL,
                 note TEXT,
                 amount DOUBLE PRECISION,
                 PRIMARY KEY (tenant_id, order_id)
             );
             INSERT INTO public.{tbl_name} VALUES
                 (1, 2, 'updated_val', 25.5),
                 (1, 3, NULL,          NULL),
                 (2, 1, 'new_tenant',  99.0);"
        ))
        .await
        .expect("seed PG merge source");

    let dir = tempfile::TempDir::new().expect("tempdir");
    let ckpt_path = dir.path().join("ckpt.db");
    let real_ckpt =
        Arc::new(dataslip_core::SqliteCheckpointStore::open(&ckpt_path).expect("open ckpt"));
    let crash_ckpt = Arc::new(PgCrashAfterCommitStore::new(real_ckpt.clone()));

    let source = Arc::new(PostgresConnector::new("pg_src", SecretValue::new(src_url)));
    let sink = Arc::new(PostgresConnector::new("pg_tgt", SecretValue::new(tgt_url)));
    let tbl = table_ref(tbl_name);
    let req = TransferRequest {
        pipeline_name: "pg_merge_test".into(),
        job_id: Some(job_id.into()),
        source_table: tbl.clone(),
        target_table: tbl.clone(),
        write_mode: WriteMode::Merge,
        create_if_missing: true,
        batch_target_rows: 2,
        read_parallelism: 1,
        ..Default::default()
    };

    // 1. Crash after staging commit, before checkpoint persist -> resume must succeed.
    let crash_err = TransferEngine::new(crash_ckpt)
        .execute_full_load(source.clone(), sink.clone(), &req, CancellationToken::new())
        .await
        .expect_err("must simulate PG crash after staging commit");
    assert!(crash_err.to_string().contains("simulated PG crash"));

    let resume_engine = TransferEngine::new(real_ckpt.clone());
    let report = resume_engine
        .resume_full_load(
            source.clone(),
            sink.clone(),
            &req,
            job_id,
            CancellationToken::new(),
        )
        .await
        .expect("PG merge resume must succeed");
    assert_eq!(report.status, JobOutcome::Succeeded);

    let rows = tgt_admin
        .query(
            &format!(
                "SELECT tenant_id, order_id, note, amount FROM public.{tbl_name} ORDER BY tenant_id, order_id"
            ),
            &[],
        )
        .await
        .expect("query PG merged target");
    let actual: Vec<(i64, i64, Option<String>, Option<f64>)> = rows
        .into_iter()
        .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
        .collect();
    assert_eq!(
        actual,
        vec![
            (1, 1, Some("keep_untouched".into()), Some(10.0)),
            (1, 2, Some("updated_val".into()), Some(25.5)),
            (1, 3, None, None),
            (2, 1, Some("new_tenant".into()), Some(99.0)),
        ]
    );

    // 2. Empty source Merge leaves target untouched.
    src_admin
        .batch_execute(&format!("DELETE FROM public.{tbl_name};"))
        .await
        .expect("clear PG merge src");
    let empty_report = resume_engine
        .execute_full_load(
            source,
            sink,
            &TransferRequest {
                job_id: Some("pg_merge_empty".into()),
                ..req
            },
            CancellationToken::new(),
        )
        .await
        .expect("PG empty merge must succeed");
    assert_eq!(empty_report.status, JobOutcome::Succeeded);

    let count: i64 = tgt_admin
        .query_one(&format!("SELECT COUNT(*) FROM public.{tbl_name}"), &[])
        .await
        .expect("count")
        .get(0);
    assert_eq!(count, 4);

    src_admin
        .batch_execute(&format!("DROP TABLE IF EXISTS public.{tbl_name};"))
        .await
        .ok();
    tgt_admin
        .batch_execute(&format!("DROP TABLE IF EXISTS public.{tbl_name};"))
        .await
        .ok();
}

#[tokio::test]
#[ignore = "requires live PostgreSQL instances (docker compose -f docker-compose.test.yml up -d)"]
async fn test_pg_staging_swap_rejects_fks_triggers_and_preserves_secondary_indexes() {
    let src_url = source_url();
    let tgt_url = target_url();
    let src_admin = connect_admin(&src_url).await;
    let tgt_admin = connect_admin(&tgt_url).await;
    let tbl_name = "dataslip_e2e_swap_safe_accounts";

    src_admin
        .batch_execute(&format!(
            "DROP TABLE IF EXISTS public.{tbl_name};
             CREATE TABLE public.{tbl_name} (id BIGINT PRIMARY KEY, email TEXT NOT NULL, tier TEXT NOT NULL);
             INSERT INTO public.{tbl_name} VALUES (1, 'a@example.com', 'gold'), (2, 'b@example.com', 'silver');"
        ))
        .await
        .expect("seed PG src");

    let dir = tempfile::TempDir::new().expect("tempdir");
    let ckpt = Arc::new(
        dataslip_core::SqliteCheckpointStore::open(&dir.path().join("ckpt.db")).expect("open ckpt"),
    );
    let engine = TransferEngine::new(ckpt);
    let source = Arc::new(PostgresConnector::new("pg_src", SecretValue::new(src_url)));
    let sink = Arc::new(PostgresConnector::new("pg_tgt", SecretValue::new(tgt_url)));
    let tbl = table_ref(tbl_name);
    let req = |job_id: &str| TransferRequest {
        pipeline_name: "pg_swap_safety".into(),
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

    // 1. Safe table WITH explicit UNIQUE + non-unique secondary indexes -> preserved after swap.
    tgt_admin
        .batch_execute(&format!(
            "DROP TABLE IF EXISTS public.{tbl_name}_child;
             DROP TABLE IF EXISTS public.{tbl_name}_parent;
             DROP TABLE IF EXISTS public.{tbl_name}_audit;
             DROP TABLE IF EXISTS public.{tbl_name};
             CREATE TABLE public.{tbl_name} (id BIGINT PRIMARY KEY, email TEXT NOT NULL, tier TEXT NOT NULL);
             CREATE UNIQUE INDEX idx_pg_acc_email ON public.{tbl_name} (email);
             CREATE INDEX idx_pg_acc_tier ON public.{tbl_name} (tier);
             INSERT INTO public.{tbl_name} VALUES (99, 'old@example.com', 'bronze');"
        ))
        .await
        .expect("seed safe PG tgt");
    let report = engine
        .execute_full_load(
            source.clone(),
            sink.clone(),
            &req("pg_swap_safe_idx"),
            CancellationToken::new(),
        )
        .await
        .expect("PG safe swap with secondary indexes must succeed");
    assert_eq!(report.status, JobOutcome::Succeeded);

    let idx_rows = tgt_admin
        .query(
            "SELECT i.relname FROM pg_index ix \
             JOIN pg_class t ON t.oid = ix.indrelid \
             JOIN pg_class i ON i.oid = ix.indexrelid \
             JOIN pg_namespace n ON n.oid = t.relnamespace \
             WHERE n.nspname = 'public' AND t.relname = $1 AND NOT ix.indisprimary \
             ORDER BY i.relname",
            &[&tbl_name],
        )
        .await
        .expect("query PG indexes");
    let idx_names: Vec<String> = idx_rows.into_iter().map(|r| r.get(0)).collect();
    assert_eq!(idx_names, vec!["idx_pg_acc_email", "idx_pg_acc_tier"]);

    // 2. Inbound FK -> rejected before modifying target.
    tgt_admin
        .batch_execute(&format!(
            "CREATE TABLE public.{tbl_name}_child (id BIGINT PRIMARY KEY, account_id BIGINT REFERENCES public.{tbl_name}(id));"
        ))
        .await
        .expect("add inbound FK");
    let err_in = engine
        .execute_full_load(
            source.clone(),
            sink.clone(),
            &req("pg_swap_fk_in"),
            CancellationToken::new(),
        )
        .await
        .expect_err("inbound FK must block PG StagingSwap");
    assert!(
        err_in.to_string().contains("inbound_fks=1"),
        "unexpected inbound FK err: {err_in}"
    );
    tgt_admin
        .batch_execute(&format!("DROP TABLE public.{tbl_name}_child;"))
        .await
        .expect("drop child");

    // 3. Outbound FK -> rejected before modifying target.
    tgt_admin
        .batch_execute(&format!(
            "CREATE TABLE public.{tbl_name}_parent (id BIGINT PRIMARY KEY);
             INSERT INTO public.{tbl_name}_parent VALUES (1), (2);
             ALTER TABLE public.{tbl_name} ADD CONSTRAINT fk_out FOREIGN KEY (id) REFERENCES public.{tbl_name}_parent(id);"
        ))
        .await
        .expect("add outbound FK");
    let err_out = engine
        .execute_full_load(
            source.clone(),
            sink.clone(),
            &req("pg_swap_fk_out"),
            CancellationToken::new(),
        )
        .await
        .expect_err("outbound FK must block PG StagingSwap");
    assert!(
        err_out.to_string().contains("outbound_fks=1"),
        "unexpected outbound FK err: {err_out}"
    );
    tgt_admin
        .batch_execute(&format!(
            "ALTER TABLE public.{tbl_name} DROP CONSTRAINT fk_out;
             DROP TABLE public.{tbl_name}_parent;"
        ))
        .await
        .expect("drop outbound FK");

    // 4. Trigger -> rejected before modifying target.
    tgt_admin
        .batch_execute(&format!(
            "CREATE TABLE public.{tbl_name}_audit (msg TEXT);
             CREATE OR REPLACE FUNCTION public.{tbl_name}_fn() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO public.{tbl_name}_audit VALUES ('ins'); RETURN NEW; END; $$;
             CREATE TRIGGER trg_{tbl_name}_ins AFTER INSERT ON public.{tbl_name} FOR EACH ROW EXECUTE FUNCTION public.{tbl_name}_fn();"
        ))
        .await
        .expect("add trigger");
    let err_trig = engine
        .execute_full_load(source, sink, &req("pg_swap_trig"), CancellationToken::new())
        .await
        .expect_err("trigger must block PG StagingSwap");
    assert!(
        err_trig.to_string().contains("triggers=1"),
        "unexpected trigger err: {err_trig}"
    );

    // Cleanup
    tgt_admin
        .batch_execute(&format!(
            "DROP TABLE IF EXISTS public.{tbl_name};
             DROP TABLE IF EXISTS public.{tbl_name}_audit;
             DROP FUNCTION IF EXISTS public.{tbl_name}_fn();"
        ))
        .await
        .ok();
    src_admin
        .batch_execute(&format!("DROP TABLE IF EXISTS public.{tbl_name};"))
        .await
        .ok();
}
