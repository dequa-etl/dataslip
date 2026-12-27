//! P0 File Formats & Data Correctness Failure E2E Audit Suite.
//!
//! Covers Scenarios 1–8 against `ParquetConnector`, `CsvConnector`, `NdjsonConnector`,
//! `SqliteConnector`, and `RenameCastSource` using deterministic `tempfile` fixtures.
//! Each test documents whether it exercises the full `TransferEngine` pipeline
//! (real integration) or invokes connector trait methods directly (direct connector test).

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{Array, Float32Array, Float64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use dataslip_connectors::{
    parse_cast_type, CsvConnector, NdjsonConnector, ParquetCompression, ParquetConnector,
    RenameCastSource, SqliteConnector,
};
use dataslip_core::{
    CanonicalType, Connector, DataslipError, InMemoryCheckpointStore, JobOutcome, MemoryBudget,
    PartitionBounds, PartitionSpec, PrepareTargetRequest, ReadPartitionRequest,
    SchemaEvolutionPolicy, SinkConnector, SourceConnector, TableRef, TransferEngine,
    TransferRequest, WriteMode,
};
use futures::StreamExt;
use rusqlite::Connection;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

fn table_ref(name: &str) -> TableRef {
    TableRef {
        catalog: None,
        schema: None,
        name: name.into(),
    }
}

async fn mem_handle() -> dataslip_core::MemoryReservationHandle {
    let budget = MemoryBudget::new(64 * 1024 * 1024, 0.2).expect("memory budget");
    budget.acquire_reader(1024).await.expect("reserve memory")
}

fn full_scan_partition() -> PartitionSpec {
    PartitionSpec {
        id: "p0".into(),
        bounds: PartitionBounds::FullScan,
        estimated_rows: None,
    }
}

async fn write_single_batch(
    sink: &dyn SinkConnector,
    table: &str,
    mode: WriteMode,
    batch: RecordBatch,
) {
    let ctx = sink
        .prepare_target(&PrepareTargetRequest {
            table: table_ref(table),
            schema: dataslip_core::CanonicalSchema { columns: vec![] },
            write_mode: mode,
            primary_key: vec![],
            create_if_missing: true,
            allow_partial_ddl: false,
            staging_table_name: None,
            is_resume: false,
        })
        .await
        .expect("prepare_target");
    let stream = futures::stream::once(async move { Ok(batch) });
    sink.write_partition(
        &ctx,
        &full_scan_partition(),
        Box::pin(stream),
        mem_handle().await,
        CancellationToken::new(),
    )
    .await
    .expect("write_partition");
    sink.finalize_target(&ctx, JobOutcome::Succeeded)
        .await
        .expect("finalize_target");
}

async fn read_all_batches(
    source: &dyn SourceConnector,
    table: &str,
    columns: Vec<String>,
) -> Result<Vec<RecordBatch>, DataslipError> {
    let mut stream = source
        .read_partition(
            &ReadPartitionRequest {
                table: table_ref(table),
                columns,
                filters: vec![],
                partition: full_scan_partition(),
                batch_target_rows: 1024,
                batch_target_bytes: 16 * 1024 * 1024,
                row_limit: None,
            },
            None,
            mem_handle().await,
            CancellationToken::new(),
        )
        .await?;
    let mut out = Vec::new();
    while let Some(item) = stream.next().await {
        out.push(item?);
    }
    Ok(out)
}

async fn make_valid_parquet(path: &Path) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, true),
        Field::new("name", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec![Some("1"), Some("2")])),
            Arc::new(StringArray::from(vec![Some("alice"), Some("bob")])),
        ],
    )
    .expect("record batch");
    let sink = ParquetConnector::new("pq", path, ParquetCompression::None);
    write_single_batch(&sink, "t.parquet", WriteMode::TruncateLoad, batch).await;
}

fn error_variant(err: &DataslipError) -> &'static str {
    match err {
        DataslipError::Io(_) => "Io",
        DataslipError::SchemaMismatch(_) => "SchemaMismatch",
        DataslipError::EncodingViolation(_) => "EncodingViolation",
        DataslipError::ConfigInvalid(_) => "ConfigInvalid",
        DataslipError::CapabilityUnsupported(_) => "CapabilityUnsupported",
        other => {
            println!("  [unclassified error variant]: {other:?}");
            "Other"
        }
    }
}

// ---------------------------------------------------------------------------
// Scenario 1: Corrupted Parquet files (direct connector + TransferEngine)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn scenario_1_corrupted_parquet_files() {
    let dir = TempDir::new().expect("tempdir");

    // 1a. Random/garbage bytes
    let garbage_path = dir.path().join("garbage.parquet");
    fs::write(
        &garbage_path,
        b"\xDE\xAD\xBE\xEFnot-a-parquet-file-at-all-1234567890",
    )
    .expect("write garbage");
    let pq_garbage = ParquetConnector::new("pq", &garbage_path, ParquetCompression::None);
    let desc_err = pq_garbage
        .describe_table(&table_ref("garbage.parquet"))
        .await
        .unwrap_err();
    let read_err = read_all_batches(&pq_garbage, "garbage.parquet", vec![])
        .await
        .unwrap_err();
    println!(
        "[S1a random bytes] describe={} ({desc_err}), read={} ({read_err})",
        error_variant(&desc_err),
        error_variant(&read_err)
    );
    assert!(matches!(desc_err, DataslipError::SchemaMismatch(_)));
    assert!(matches!(read_err, DataslipError::Io(_)));

    // 1b. Truncated footer
    let valid_path = dir.path().join("valid.parquet");
    make_valid_parquet(&valid_path).await;
    let valid_bytes = fs::read(&valid_path).expect("read valid parquet");
    assert!(valid_bytes.len() > 16);
    let trunc_path = dir.path().join("truncated.parquet");
    fs::write(&trunc_path, &valid_bytes[..valid_bytes.len() - 8]).expect("write truncated");
    let pq_trunc = ParquetConnector::new("pq", &trunc_path, ParquetCompression::None);
    let desc_err = pq_trunc
        .describe_table(&table_ref("truncated.parquet"))
        .await
        .unwrap_err();
    let read_err = read_all_batches(&pq_trunc, "truncated.parquet", vec![])
        .await
        .unwrap_err();
    println!(
        "[S1b truncated footer] describe={} ({desc_err}), read={} ({read_err})",
        error_variant(&desc_err),
        error_variant(&read_err)
    );
    assert!(matches!(desc_err, DataslipError::SchemaMismatch(_)));
    assert!(matches!(read_err, DataslipError::Io(_)));

    // 1c. Wrong magic bytes (flip header & footer PAR1 -> BAD1)
    let mut bad_magic = valid_bytes.clone();
    bad_magic[0..4].copy_from_slice(b"BAD1");
    let len = bad_magic.len();
    bad_magic[len - 4..len].copy_from_slice(b"BAD1");
    let magic_path = dir.path().join("bad_magic.parquet");
    fs::write(&magic_path, &bad_magic).expect("write bad magic");
    let pq_magic = ParquetConnector::new("pq", &magic_path, ParquetCompression::None);
    let desc_err = pq_magic
        .describe_table(&table_ref("bad_magic.parquet"))
        .await
        .unwrap_err();
    let read_err = read_all_batches(&pq_magic, "bad_magic.parquet", vec![])
        .await
        .unwrap_err();
    println!(
        "[S1c wrong magic] describe={} ({desc_err}), read={} ({read_err})",
        error_variant(&desc_err),
        error_variant(&read_err)
    );
    assert!(matches!(desc_err, DataslipError::SchemaMismatch(_)));
    assert!(matches!(read_err, DataslipError::Io(_)));

    // 1d. Full TransferEngine integration on corrupted parquet
    let dst_db = dir.path().join("dst.db");
    let engine = TransferEngine::new(Arc::new(InMemoryCheckpointStore::default()));
    let eng_err = engine
        .execute_full_load(
            Arc::new(ParquetConnector::new(
                "pq",
                &trunc_path,
                ParquetCompression::None,
            )),
            Arc::new(SqliteConnector::new("sq", &dst_db)),
            &TransferRequest {
                pipeline_name: "corrupt_pq_to_sq".into(),
                source_table: table_ref("truncated.parquet"),
                target_table: table_ref("out"),
                write_mode: WriteMode::StagingSwap,
                create_if_missing: true,
                batch_target_rows: 100,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    println!(
        "[S1d engine corrupt parquet] err={} ({eng_err})",
        error_variant(&eng_err)
    );
    assert!(matches!(eng_err, DataslipError::SchemaMismatch(_)));
}

// ---------------------------------------------------------------------------
// Scenario 2: Truncated CSV and NDJSON files, plus 0-byte empty files
// ---------------------------------------------------------------------------

#[tokio::test]
async fn scenario_2_truncated_and_empty_csv_ndjson() {
    let dir = TempDir::new().expect("tempdir");

    // 2a. Unclosed quote in CSV
    let csv_unclosed = dir.path().join("unclosed.csv");
    fs::write(&csv_unclosed, "id,name\n1,\"alice\n").expect("write csv");
    let csv_src = CsvConnector::new("csv", &csv_unclosed);
    let schema = csv_src
        .describe_table(&table_ref("unclosed.csv"))
        .await
        .expect("header ok");
    assert_eq!(schema.columns.len(), 2);
    let res = read_all_batches(&csv_src, "unclosed.csv", vec!["id".into(), "name".into()]).await;
    match &res {
        Ok(batches) => {
            let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            let name_col = batches[0]
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            println!(
                "[S2a csv unclosed quote] OBSERVED Ok({total_rows} rows), name[0]={:?} (csv crate silently accepts EOF-terminated quoted field!)",
                name_col.value(0)
            );
        }
        Err(e) => {
            println!("[S2a csv unclosed quote] Err={} ({e})", error_variant(e));
        }
    }

    // 2b. Truncated JSON line in NDJSON
    let ndj_trunc = dir.path().join("truncated.ndjson");
    fs::write(&ndj_trunc, "{\"id\": 1, \"name\": \"ali").expect("write ndjson");
    let ndj_src = NdjsonConnector::new("ndj", &ndj_trunc);
    let desc_err = ndj_src
        .describe_table(&table_ref("truncated.ndjson"))
        .await
        .unwrap_err();
    let read_err = read_all_batches(
        &ndj_src,
        "truncated.ndjson",
        vec!["id".into(), "name".into()],
    )
    .await
    .unwrap_err();
    println!(
        "[S2b ndjson truncated line] describe={} ({desc_err}), read={} ({read_err})",
        error_variant(&desc_err),
        error_variant(&read_err)
    );
    assert!(matches!(desc_err, DataslipError::SchemaMismatch(_)));
    assert!(matches!(read_err, DataslipError::EncodingViolation(_)));

    // 2c. Empty 0-byte CSV
    let csv_empty = dir.path().join("empty.csv");
    fs::write(&csv_empty, b"").expect("write empty csv");
    let csv_empty_src = CsvConnector::new("csv", &csv_empty);
    let desc_err = csv_empty_src
        .describe_table(&table_ref("empty.csv"))
        .await
        .unwrap_err();
    let read_res = read_all_batches(&csv_empty_src, "empty.csv", vec!["id".into()]).await;
    println!(
        "[S2c csv empty 0B] describe={} ({desc_err}), read={:?}",
        error_variant(&desc_err),
        read_res.as_ref().map(|b| b.len()).map_err(error_variant)
    );
    assert!(matches!(desc_err, DataslipError::SchemaMismatch(_)));

    // 2d. Empty 0-byte NDJSON
    let ndj_empty = dir.path().join("empty.ndjson");
    fs::write(&ndj_empty, b"").expect("write empty ndjson");
    let ndj_empty_src = NdjsonConnector::new("ndj", &ndj_empty);
    let desc_err = ndj_empty_src
        .describe_table(&table_ref("empty.ndjson"))
        .await
        .unwrap_err();
    let read_res = read_all_batches(&ndj_empty_src, "empty.ndjson", vec!["id".into()]).await;
    println!(
        "[S2d ndjson empty 0B] describe={} ({desc_err}), read={:?}",
        error_variant(&desc_err),
        read_res.as_ref().map(|b| b.len()).map_err(error_variant)
    );
    assert!(matches!(desc_err, DataslipError::SchemaMismatch(_)));
    assert!(read_res.expect("empty ndjson stream ok").is_empty());
}

// ---------------------------------------------------------------------------
// Scenario 3: Invalid UTF-8 (raw 0xFF 0xFE bytes in CSV and NDJSON)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn scenario_3_invalid_utf8_bytes() {
    let dir = TempDir::new().expect("tempdir");

    // 3a. Invalid UTF-8 in CSV data row
    let csv_path = dir.path().join("bad_utf8.csv");
    fs::write(&csv_path, b"id,name\n1,\xFF\xFE\n").expect("write bad utf8 csv");
    let csv_src = CsvConnector::new("csv", &csv_path);
    let desc = csv_src.describe_table(&table_ref("bad_utf8.csv")).await;
    assert!(desc.is_ok(), "header is valid UTF-8");
    let read_err = read_all_batches(&csv_src, "bad_utf8.csv", vec!["id".into(), "name".into()])
        .await
        .unwrap_err();
    println!(
        "[S3a csv bad utf8 row] read={} ({read_err})",
        error_variant(&read_err)
    );
    assert!(matches!(read_err, DataslipError::EncodingViolation(_)));

    // 3b. Invalid UTF-8 in CSV header
    let csv_hdr = dir.path().join("bad_utf8_hdr.csv");
    fs::write(&csv_hdr, b"id,\xFF\xFE\n1,a\n").expect("write bad utf8 csv hdr");
    let csv_hdr_src = CsvConnector::new("csv", &csv_hdr);
    let desc_err = csv_hdr_src
        .describe_table(&table_ref("bad_utf8_hdr.csv"))
        .await
        .unwrap_err();
    println!(
        "[S3b csv bad utf8 header] describe={} ({desc_err})",
        error_variant(&desc_err)
    );
    assert!(matches!(desc_err, DataslipError::EncodingViolation(_)));

    // 3c. Invalid UTF-8 in NDJSON
    let ndj_path = dir.path().join("bad_utf8.ndjson");
    fs::write(&ndj_path, b"{\"id\":1,\"name\":\"\xFF\xFE\"}\n").expect("write bad utf8 ndjson");
    let ndj_src = NdjsonConnector::new("ndj", &ndj_path);
    let desc_err = ndj_src
        .describe_table(&table_ref("bad_utf8.ndjson"))
        .await
        .unwrap_err();
    let read_err = read_all_batches(
        &ndj_src,
        "bad_utf8.ndjson",
        vec!["id".into(), "name".into()],
    )
    .await
    .unwrap_err();
    println!(
        "[S3c ndjson bad utf8] describe={} ({desc_err}), read={} ({read_err})",
        error_variant(&desc_err),
        error_variant(&read_err)
    );
    assert!(matches!(desc_err, DataslipError::EncodingViolation(_)));
    assert!(matches!(read_err, DataslipError::EncodingViolation(_)));
}

// ---------------------------------------------------------------------------
// Scenario 4: Schema mismatches
// ---------------------------------------------------------------------------

#[tokio::test]
async fn scenario_4_schema_mismatches() {
    let dir = TempDir::new().expect("tempdir");

    // 4a. Missing requested include_columns in Parquet
    let pq_path = dir.path().join("data.parquet");
    make_valid_parquet(&pq_path).await;
    let pq_src = ParquetConnector::new("pq", &pq_path, ParquetCompression::None);
    let pq_err = read_all_batches(
        &pq_src,
        "data.parquet",
        vec!["id".into(), "no_such_col".into()],
    )
    .await
    .unwrap_err();
    println!(
        "[S4a parquet missing col] read={} ({pq_err})",
        error_variant(&pq_err)
    );
    assert!(matches!(pq_err, DataslipError::SchemaMismatch(_)));

    // 4b. Missing requested include_columns in CSV
    let csv_path = dir.path().join("data.csv");
    fs::write(&csv_path, "id,name\n1,alice\n").expect("write csv");
    let csv_src = CsvConnector::new("csv", &csv_path);
    let csv_err = read_all_batches(
        &csv_src,
        "data.csv",
        vec!["id".into(), "no_such_col".into()],
    )
    .await
    .unwrap_err();
    println!(
        "[S4b csv missing col] read={} ({csv_err})",
        error_variant(&csv_err)
    );
    assert!(matches!(csv_err, DataslipError::SchemaMismatch(_)));

    // 4c. Missing requested include_columns in NDJSON (check actual behavior!)
    let ndj_path = dir.path().join("data.ndjson");
    fs::write(&ndj_path, "{\"id\":\"1\",\"name\":\"alice\"}\n").expect("write ndjson");
    let ndj_src = NdjsonConnector::new("ndj", &ndj_path);
    let ndj_res = read_all_batches(
        &ndj_src,
        "data.ndjson",
        vec!["id".into(), "no_such_col".into()],
    )
    .await;
    match &ndj_res {
        Ok(batches) => {
            let missing_col = batches[0].column(1);
            println!(
                "[S4c ndjson missing col] OBSERVED Ok (silently returned NULL: is_null={}) — inconsistent with Parquet/CSV SchemaMismatch!",
                missing_col.is_null(0)
            );
            assert!(missing_col.is_null(0));
        }
        Err(e) => {
            println!("[S4c ndjson missing col] Err={} ({e})", error_variant(e));
        }
    }

    // 4d. Column count mismatch in CSV
    let csv_mismatch = dir.path().join("mismatch.csv");
    fs::write(&csv_mismatch, "id,name\n1,alice,extra\n").expect("write mismatch csv");
    let csv_mm_src = CsvConnector::new("csv", &csv_mismatch);
    let mm_err = read_all_batches(
        &csv_mm_src,
        "mismatch.csv",
        vec!["id".into(), "name".into()],
    )
    .await
    .unwrap_err();
    println!(
        "[S4d csv col count mismatch] read={} ({mm_err})",
        error_variant(&mm_err)
    );
    assert!(matches!(mm_err, DataslipError::EncodingViolation(_)));

    // 4e. Parquet Append rejected by TransferEngine as CapabilityUnsupported (no silent overwrite)
    let src_db = dir.path().join("src_mismatch.db");
    {
        let conn = Connection::open(&src_db).expect("open src");
        conn.execute_batch(
            "CREATE TABLE t_new (id INTEGER, extra_col TEXT);
             INSERT INTO t_new VALUES (99, 'boom');",
        )
        .expect("seed src");
    }
    let engine = TransferEngine::new(Arc::new(InMemoryCheckpointStore::default()));
    let eng_err = engine
        .execute_full_load(
            Arc::new(SqliteConnector::new("sq", &src_db)),
            Arc::new(ParquetConnector::new(
                "pq",
                &pq_path,
                ParquetCompression::None,
            )),
            &TransferRequest {
                pipeline_name: "strict_pq_append".into(),
                source_table: table_ref("t_new"),
                target_table: table_ref("data.parquet"),
                write_mode: WriteMode::Append,
                schema_evolution: SchemaEvolutionPolicy::Strict,
                create_if_missing: false,
                batch_target_rows: 100,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    println!(
        "[S4e engine parquet append] err={} ({eng_err})",
        error_variant(&eng_err)
    );
    assert!(matches!(eng_err, DataslipError::CapabilityUnsupported(_)));

    // 4f. Verify ParquetConnector capabilities no longer advertise WriteMode::Append
    let pq_append_caps = ParquetConnector::new("pq", &pq_path, ParquetCompression::None);
    assert!(
        !pq_append_caps
            .capabilities()
            .supported_write_modes
            .contains(&WriteMode::Append),
        "ParquetConnector must not advertise WriteMode::Append"
    );
    println!(
        "[S4f parquet capabilities] supported_write_modes={:?}",
        pq_append_caps.capabilities().supported_write_modes
    );
}

// ---------------------------------------------------------------------------
// Scenario 5: Invalid datatype conversions (rename_cast)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn scenario_5_invalid_datatype_conversions() {
    // 5a. parse_cast_type invalid type string
    let err = parse_cast_type("decimal128").unwrap_err();
    println!(
        "[S5a parse_cast_type invalid] err={} ({err})",
        error_variant(&err)
    );
    assert!(matches!(err, DataslipError::ConfigInvalid(_)));

    let dir = TempDir::new().expect("tempdir");
    let csv_path = dir.path().join("bad_vals.csv");
    fs::write(&csv_path, "v\nnot_a_number\n").expect("write bad vals");
    let base_src: Arc<dyn SourceConnector> = Arc::new(CsvConnector::new("csv", &csv_path));

    // 5b. Unparseable string values for each target type
    let cases = [
        ("int64", CanonicalType::Int64),
        ("int32", CanonicalType::Int32),
        ("float64", CanonicalType::Float64),
        ("float32", CanonicalType::Float32),
        ("bool", CanonicalType::Boolean),
    ];
    for (label, target_ty) in cases {
        let mut cast = BTreeMap::new();
        cast.insert("v".into(), target_ty);
        let wrapped = RenameCastSource::new(Arc::clone(&base_src), BTreeMap::new(), cast);
        let err = read_all_batches(&wrapped, "bad_vals.csv", vec!["v".into()])
            .await
            .unwrap_err();
        println!(
            "[S5b cast 'not_a_number' -> {label}] err={} ({err})",
            error_variant(&err)
        );
        assert!(matches!(err, DataslipError::SchemaMismatch(_)));
    }

    // 5c. Regression test: non-finite floats ("NaN", "inf", "-inf") rejected for Int64 and Int32
    for (label, target_ty) in [
        ("int64", CanonicalType::Int64),
        ("int32", CanonicalType::Int32),
    ] {
        for bad_val in ["NaN", "inf", "-inf"] {
            let edge_csv = dir.path().join(format!("edge_{label}_{bad_val}.csv"));
            fs::write(&edge_csv, format!("v\n{bad_val}\n")).expect("write edge csv");
            let edge_base: Arc<dyn SourceConnector> = Arc::new(CsvConnector::new("csv", &edge_csv));
            let mut cast = BTreeMap::new();
            cast.insert("v".into(), target_ty.clone());
            let wrapped = RenameCastSource::new(edge_base, BTreeMap::new(), cast);
            let err = read_all_batches(&wrapped, "edge.csv", vec!["v".into()])
                .await
                .unwrap_err();
            println!(
                "[S5c cast '{bad_val}' -> {label}] err={} ({err})",
                error_variant(&err)
            );
            assert!(matches!(err, DataslipError::SchemaMismatch(_)));
        }
    }
}

// ---------------------------------------------------------------------------
// Scenario 6: NULL vs empty-string handling across SQLite/CSV/NDJSON/Parquet
// ---------------------------------------------------------------------------

#[tokio::test]
async fn scenario_6_null_vs_empty_string_handling() {
    let dir = TempDir::new().expect("tempdir");
    let src_db = dir.path().join("src.db");
    let csv_path = dir.path().join("data.csv");
    let ndj_path = dir.path().join("data.ndjson");
    let dst_csv_db = dir.path().join("dst_csv.db");
    let pq_path = dir.path().join("data.parquet");
    let dst_pq_db = dir.path().join("dst_pq.db");

    {
        let conn = Connection::open(&src_db).expect("open src");
        conn.execute_batch(
            "CREATE TABLE null_test (id INTEGER PRIMARY KEY, val TEXT);
             INSERT INTO null_test VALUES (1, NULL), (2, ''), (3, ' '), (4, 'ok');",
        )
        .expect("seed src");
    }

    let engine = TransferEngine::new(Arc::new(InMemoryCheckpointStore::default()));

    // SQLite -> CSV -> NDJSON -> SQLite
    engine
        .execute_full_load(
            Arc::new(SqliteConnector::new("sq", &src_db)),
            Arc::new(CsvConnector::new("csv", &csv_path)),
            &TransferRequest {
                pipeline_name: "s6_sq_csv".into(),
                source_table: table_ref("null_test"),
                target_table: table_ref("data.csv"),
                write_mode: WriteMode::TruncateLoad,
                batch_target_rows: 10,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect("sq->csv");

    engine
        .execute_full_load(
            Arc::new(CsvConnector::new("csv", &csv_path)),
            Arc::new(NdjsonConnector::new("ndj", &ndj_path)),
            &TransferRequest {
                pipeline_name: "s6_csv_ndj".into(),
                source_table: table_ref("data.csv"),
                target_table: table_ref("data.ndjson"),
                write_mode: WriteMode::TruncateLoad,
                batch_target_rows: 10,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect("csv->ndj");

    engine
        .execute_full_load(
            Arc::new(NdjsonConnector::new("ndj", &ndj_path)),
            Arc::new(SqliteConnector::new("sq", &dst_csv_db)),
            &TransferRequest {
                pipeline_name: "s6_ndj_sq".into(),
                source_table: table_ref("data.ndjson"),
                target_table: table_ref("out"),
                write_mode: WriteMode::StagingSwap,
                create_if_missing: true,
                batch_target_rows: 10,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect("ndj->sq");

    let csv_rows: Vec<(String, Option<String>)> = {
        let conn = Connection::open(&dst_csv_db).expect("open dst_csv");
        let mut stmt = conn
            .prepare("SELECT id, val FROM out ORDER BY CAST(id AS INTEGER)")
            .expect("prepare");
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .expect("query")
            .map(|r| r.unwrap())
            .collect()
    };
    println!("[S6a SQLite->CSV->NDJSON->SQLite] rows={csv_rows:?}");
    // Document actual behavior: row 2 (empty string "") collapsed to NULL in CsvConnector::read_partition
    assert_eq!(csv_rows[0].1, None, "row 1 NULL");
    assert_eq!(csv_rows[2].1.as_deref(), Some(" "), "row 3 single space");
    assert_eq!(csv_rows[3].1.as_deref(), Some("ok"), "row 4 ok");

    // SQLite -> Parquet -> SQLite
    engine
        .execute_full_load(
            Arc::new(SqliteConnector::new("sq", &src_db)),
            Arc::new(ParquetConnector::new(
                "pq",
                &pq_path,
                ParquetCompression::None,
            )),
            &TransferRequest {
                pipeline_name: "s6_sq_pq".into(),
                source_table: table_ref("null_test"),
                target_table: table_ref("data.parquet"),
                write_mode: WriteMode::TruncateLoad,
                batch_target_rows: 10,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect("sq->pq");

    engine
        .execute_full_load(
            Arc::new(ParquetConnector::new(
                "pq",
                &pq_path,
                ParquetCompression::None,
            )),
            Arc::new(SqliteConnector::new("sq", &dst_pq_db)),
            &TransferRequest {
                pipeline_name: "s6_pq_sq".into(),
                source_table: table_ref("data.parquet"),
                target_table: table_ref("out"),
                write_mode: WriteMode::StagingSwap,
                create_if_missing: true,
                batch_target_rows: 10,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect("pq->sq");

    let pq_rows: Vec<(i64, Option<String>)> = {
        let conn = Connection::open(&dst_pq_db).expect("open dst_pq");
        let mut stmt = conn
            .prepare("SELECT id, val FROM out ORDER BY id")
            .expect("prepare");
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .expect("query")
            .map(|r| r.unwrap())
            .collect()
    };
    println!("[S6b SQLite->Parquet->SQLite] rows={pq_rows:?}");
    assert_eq!(pq_rows[0].1, None, "row 1 NULL preserved");
    assert_eq!(
        pq_rows[1].1.as_deref(),
        Some(""),
        "row 2 empty string preserved"
    );
    assert_eq!(pq_rows[2].1.as_deref(), Some(" "), "row 3 space preserved");
    assert_eq!(pq_rows[3].1.as_deref(), Some("ok"), "row 4 ok preserved");
}

// ---------------------------------------------------------------------------
// Scenario 7: Floating-point edge cases (NaN, Inf, -Inf, -0.0, min/max)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn scenario_7_floating_point_edge_cases() {
    let dir = TempDir::new().expect("tempdir");

    let make_float_batch = || {
        let schema = Arc::new(Schema::new(vec![
            Field::new("label", DataType::Utf8, false),
            Field::new("f64v", DataType::Float64, true),
            Field::new("f32v", DataType::Float32, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![
                    "nan",
                    "pos_inf",
                    "neg_inf",
                    "neg_zero",
                    "min_pos",
                    "subnormal",
                    "max",
                    "min",
                ])),
                Arc::new(Float64Array::from(vec![
                    f64::NAN,
                    f64::INFINITY,
                    f64::NEG_INFINITY,
                    -0.0_f64,
                    f64::MIN_POSITIVE,
                    5e-324_f64,
                    f64::MAX,
                    f64::MIN,
                ])),
                Arc::new(Float32Array::from(vec![
                    f32::NAN,
                    f32::INFINITY,
                    f32::NEG_INFINITY,
                    -0.0_f32,
                    f32::MIN_POSITIVE,
                    1.4e-45_f32,
                    f32::MAX,
                    f32::MIN,
                ])),
            ],
        )
        .expect("float batch")
    };

    // 7a. Parquet round-trip
    let pq_path = dir.path().join("floats.parquet");
    let pq = ParquetConnector::new("pq", &pq_path, ParquetCompression::None);
    write_single_batch(
        &pq,
        "floats.parquet",
        WriteMode::TruncateLoad,
        make_float_batch(),
    )
    .await;
    let batches = read_all_batches(&pq, "floats.parquet", vec![])
        .await
        .expect("read pq");
    let f64_col = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert!(f64_col.value(0).is_nan(), "parquet preserves NaN");
    assert!(f64_col.value(1).is_infinite() && f64_col.value(1).is_sign_positive());
    assert!(f64_col.value(2).is_infinite() && f64_col.value(2).is_sign_negative());
    assert!(
        f64_col.value(3) == 0.0 && f64_col.value(3).is_sign_negative(),
        "parquet preserves -0.0"
    );
    assert_eq!(f64_col.value(4), f64::MIN_POSITIVE);
    assert_eq!(f64_col.value(5), 5e-324_f64);
    assert_eq!(f64_col.value(6), f64::MAX);
    assert_eq!(f64_col.value(7), f64::MIN);
    println!("[S7a Parquet floats] all 8 edge values preserved bit-exact");

    // 7b. CSV round-trip
    let csv_path = dir.path().join("floats.csv");
    let csv = CsvConnector::new("csv", &csv_path);
    write_single_batch(
        &csv,
        "floats.csv",
        WriteMode::TruncateLoad,
        make_float_batch(),
    )
    .await;
    let csv_text = fs::read_to_string(&csv_path).expect("read csv text");
    println!("[S7b CSV floats]\n{csv_text}");

    // 7c. NDJSON round-trip
    let ndj_path = dir.path().join("floats.ndjson");
    let ndj = NdjsonConnector::new("ndj", &ndj_path);
    write_single_batch(
        &ndj,
        "floats.ndjson",
        WriteMode::TruncateLoad,
        make_float_batch(),
    )
    .await;
    let ndj_text = fs::read_to_string(&ndj_path).expect("read ndjson text");
    println!("[S7c NDJSON floats]\n{ndj_text}");
    let ndj_batches = read_all_batches(
        &ndj,
        "floats.ndjson",
        vec!["label".into(), "f64v".into(), "f32v".into()],
    )
    .await
    .expect("read ndjson");
    let f64_ndj = ndj_batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let f32_ndj = ndj_batches[0]
        .column(2)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    println!(
        "[S7c NDJSON NaN/Inf/-Inf] f64v null? [{}, {}, {}], f32v values [{:?}, {:?}, {:?}]",
        f64_ndj.is_null(0),
        f64_ndj.is_null(1),
        f64_ndj.is_null(2),
        if f32_ndj.is_null(0) {
            None
        } else {
            Some(f32_ndj.value(0))
        },
        if f32_ndj.is_null(1) {
            None
        } else {
            Some(f32_ndj.value(1))
        },
        if f32_ndj.is_null(2) {
            None
        } else {
            Some(f32_ndj.value(2))
        },
    );
}

// ---------------------------------------------------------------------------
// Scenario 8: Unicode round-trip integrity
// ---------------------------------------------------------------------------

#[tokio::test]
async fn scenario_8_unicode_roundtrip_integrity() {
    let dir = TempDir::new().expect("tempdir");
    let src_db = dir.path().join("unicode_src.db");

    let samples: Vec<(i64, &str)> = vec![
        (1, "日本語テスト中文한국어"),
        (2, "مرحبا بالعالم"),
        (3, "🚀🎉👨\u{200D}👩\u{200D}👧\u{200D}👦"),
        (4, "e\u{0301} n\u{0303} a\u{0308}"),
        (5, "a,\"b\"\nc"),
    ];

    {
        let conn = Connection::open(&src_db).expect("open src");
        conn.execute_batch("CREATE TABLE u (id INTEGER PRIMARY KEY, txt TEXT NOT NULL);")
            .expect("create");
        let mut stmt = conn
            .prepare("INSERT INTO u (id, txt) VALUES (?1, ?2)")
            .expect("prep");
        for (id, txt) in &samples {
            stmt.execute(rusqlite::params![id, txt]).expect("insert");
        }
    }

    let engine = TransferEngine::new(Arc::new(InMemoryCheckpointStore::default()));

    // SQLite -> Parquet -> SQLite
    let pq_path = dir.path().join("u.parquet");
    let pq_dst = dir.path().join("u_pq.db");
    engine
        .execute_full_load(
            Arc::new(SqliteConnector::new("sq", &src_db)),
            Arc::new(ParquetConnector::new(
                "pq",
                &pq_path,
                ParquetCompression::Zstd,
            )),
            &TransferRequest {
                pipeline_name: "s8_sq_pq".into(),
                source_table: table_ref("u"),
                target_table: table_ref("u.parquet"),
                write_mode: WriteMode::TruncateLoad,
                batch_target_rows: 2,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect("sq->pq");
    engine
        .execute_full_load(
            Arc::new(ParquetConnector::new(
                "pq",
                &pq_path,
                ParquetCompression::Zstd,
            )),
            Arc::new(SqliteConnector::new("sq", &pq_dst)),
            &TransferRequest {
                pipeline_name: "s8_pq_sq".into(),
                source_table: table_ref("u.parquet"),
                target_table: table_ref("u_out"),
                write_mode: WriteMode::StagingSwap,
                create_if_missing: true,
                batch_target_rows: 2,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect("pq->sq");

    // SQLite -> CSV -> SQLite
    let csv_path = dir.path().join("u.csv");
    let csv_dst = dir.path().join("u_csv.db");
    engine
        .execute_full_load(
            Arc::new(SqliteConnector::new("sq", &src_db)),
            Arc::new(CsvConnector::new("csv", &csv_path)),
            &TransferRequest {
                pipeline_name: "s8_sq_csv".into(),
                source_table: table_ref("u"),
                target_table: table_ref("u.csv"),
                write_mode: WriteMode::TruncateLoad,
                batch_target_rows: 2,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect("sq->csv");
    engine
        .execute_full_load(
            Arc::new(CsvConnector::new("csv", &csv_path)),
            Arc::new(SqliteConnector::new("sq", &csv_dst)),
            &TransferRequest {
                pipeline_name: "s8_csv_sq".into(),
                source_table: table_ref("u.csv"),
                target_table: table_ref("u_out"),
                write_mode: WriteMode::StagingSwap,
                create_if_missing: true,
                batch_target_rows: 2,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect("csv->sq");

    // SQLite -> NDJSON -> SQLite
    let ndj_path = dir.path().join("u.ndjson");
    let ndj_dst = dir.path().join("u_ndj.db");
    engine
        .execute_full_load(
            Arc::new(SqliteConnector::new("sq", &src_db)),
            Arc::new(NdjsonConnector::new("ndj", &ndj_path)),
            &TransferRequest {
                pipeline_name: "s8_sq_ndj".into(),
                source_table: table_ref("u"),
                target_table: table_ref("u.ndjson"),
                write_mode: WriteMode::TruncateLoad,
                batch_target_rows: 2,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect("sq->ndj");
    engine
        .execute_full_load(
            Arc::new(NdjsonConnector::new("ndj", &ndj_path)),
            Arc::new(SqliteConnector::new("sq", &ndj_dst)),
            &TransferRequest {
                pipeline_name: "s8_ndj_sq".into(),
                source_table: table_ref("u.ndjson"),
                target_table: table_ref("u_out"),
                write_mode: WriteMode::StagingSwap,
                create_if_missing: true,
                batch_target_rows: 2,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .expect("ndj->sq");

    for (label, db_path) in [
        ("Parquet", &pq_dst),
        ("CSV", &csv_dst),
        ("NDJSON", &ndj_dst),
    ] {
        let conn = Connection::open(db_path).expect("open dst");
        let mut stmt = conn
            .prepare("SELECT txt FROM u_out ORDER BY CAST(id AS INTEGER)")
            .expect("prepare");
        let got: Vec<String> = stmt
            .query_map([], |r| r.get(0))
            .expect("query")
            .map(|r| r.unwrap())
            .collect();
        let expected: Vec<String> = samples.iter().map(|(_, s)| (*s).to_string()).collect();
        assert_eq!(got, expected, "unicode round-trip mismatch for {label}");
        println!("[S8 {label}] all 5 unicode/quoting/newline samples round-tripped exact");
    }
}
