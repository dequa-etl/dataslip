use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::Mutex;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, FixedSizeBinaryBuilder, Float32Builder,
    Float64Builder, Int16Builder, Int32Builder, Int64Builder, StringBuilder,
    TimestampMicrosecondBuilder, TimestampNanosecondBuilder,
};
use arrow_array::{
    Array, BinaryArray, BooleanArray, Date32Array, FixedSizeBinaryArray, Float32Array,
    Float64Array, Int16Array, Int32Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray, TimestampNanosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use async_trait::async_trait;
use chrono::{DateTime, NaiveDate, Utc};
use futures::{SinkExt, StreamExt};
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::NoTls;
use tokio_postgres_rustls::MakeRustlsConnect;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const UNIX_EPOCH_CE_DAYS: i32 = 719_163;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SslMode {
    Disable,
    Prefer,
    Require,
}

fn parse_ssl_mode(uri: &str) -> SslMode {
    let Some((_, query)) = uri.split_once('?') else {
        return SslMode::Prefer;
    };
    let query = query.split('#').next().unwrap_or(query);
    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            if k.eq_ignore_ascii_case("sslmode") {
                return match v.to_ascii_lowercase().as_str() {
                    "disable" => SslMode::Disable,
                    "allow" | "prefer" => SslMode::Prefer,
                    "require" | "verify-ca" | "verify-full" => SslMode::Require,
                    _ => SslMode::Prefer,
                };
            }
        }
    }
    SslMode::Prefer
}

fn classify_pg_connect_error(err_msg: &str, prefix: &str) -> DataslipError {
    let lower = err_msg.to_ascii_lowercase();
    let formatted = format!("{prefix}: {err_msg}");
    if lower.contains("invalid connection string")
        || lower.contains("unexpected eof")
        || lower.contains("invalid configuration")
        || lower.contains("invalid percent")
        || lower.contains("invalid port")
        || lower.contains("missing host")
    {
        DataslipError::ConfigInvalid(formatted)
    } else if lower.contains("password authentication failed")
        || lower.contains("authentication failed")
        || lower.contains("sasl")
        || lower.contains("auth")
        || lower.contains("no pg_hba.conf entry")
        || lower.contains("permission denied")
        || lower.contains("role ") && lower.contains("does not exist")
    {
        DataslipError::AuthFailed(formatted)
    } else {
        DataslipError::TransientNetwork(formatted)
    }
}

fn build_rustls_connector() -> Result<MakeRustlsConnect, DataslipError> {
    let mut root_store = rustls::RootCertStore::empty();
    root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    // Intentionally retain `ring` instead of `aws-lc-rs`: `aws-lc-rs` requires CMake/NASM
    // toolchains on Windows MSVC, whereas `ring` builds out of the box with pure Rust + MSVC.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| DataslipError::ConfigInvalid(format!("rustls protocol config failed: {e}")))?
        .with_root_certificates(root_store)
        .with_no_client_auth();
    Ok(MakeRustlsConnect::new(config))
}

use dataslip_core::{
    CanonicalColumn, CanonicalSchema, CanonicalType, Connector, ConnectorCapabilities,
    DataslipError, DialectQuoter, FilterOp, FilterPredicate, JobOutcome, MemoryReservationHandle,
    PartitionBounds, PartitionSpec, PrepareTargetRequest, ReadPartitionRequest, ReadPlanRequest,
    RecordBatchStream, SchemaEvolutionPolicy, SecretValue, SinkConnector, SnapshotHandle,
    SourceConnector, TableRef, TargetContext, TransactionLevel, WriteMode, WriteStats,
};

struct PostgresQuoter;

impl DialectQuoter for PostgresQuoter {
    fn quote_ident(&self, ident: &str) -> String {
        format!("\"{}\"", ident.replace('"', "\"\""))
    }

    fn placeholder(&self, index: usize) -> String {
        format!("${}", index + 1)
    }
}

/// Native PostgreSQL connector (`tokio-postgres`).
/// Note: wraps connection URI in `SecretValue` so credentials are never logged or persisted.
pub struct PostgresConnector {
    id: String,
    uri: SecretValue,
    connect_timeout: Duration,
    quoter: PostgresQuoter,
    caps: ConnectorCapabilities,
    snapshots: Arc<Mutex<HashMap<String, tokio_postgres::Client>>>,
}

impl PostgresConnector {
    pub fn new(id: impl Into<String>, uri: SecretValue) -> Self {
        Self {
            id: id.into(),
            uri,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            quoter: PostgresQuoter,
            snapshots: Arc::new(Mutex::new(HashMap::new())),
            caps: ConnectorCapabilities {
                bulk_read: true,
                bulk_write: true,
                streaming_read: true,
                arrow_native_wire: false,
                durable_time_travel: false,
                persistent_staging: true,
                transactions: TransactionLevel::AtomicTableSwap,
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
                max_recommended_parallelism: 8,
            },
        }
    }

    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    async fn connect_no_tls(&self, raw: &str) -> Result<tokio_postgres::Client, DataslipError> {
        let (client, connection) =
            tokio::time::timeout(self.connect_timeout, tokio_postgres::connect(raw, NoTls))
                .await
                .map_err(|_| {
                    DataslipError::TransientNetwork(format!(
                        "postgres connect timed out after {}ms",
                        self.connect_timeout.as_millis()
                    ))
                })?
                .map_err(|e| {
                    classify_pg_connect_error(&e.to_string(), "postgres connect failed")
                })?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        Ok(client)
    }

    async fn connect_tls(&self, raw: &str) -> Result<tokio_postgres::Client, DataslipError> {
        let tls = build_rustls_connector()?;
        let (client, connection) =
            tokio::time::timeout(self.connect_timeout, tokio_postgres::connect(raw, tls))
                .await
                .map_err(|_| {
                    DataslipError::TransientNetwork(format!(
                        "postgres TLS connect timed out after {}ms",
                        self.connect_timeout.as_millis()
                    ))
                })?
                .map_err(|e| {
                    classify_pg_connect_error(&e.to_string(), "postgres TLS connect failed")
                })?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        Ok(client)
    }

    async fn connect(&self) -> Result<tokio_postgres::Client, DataslipError> {
        let raw = self.uri.expose_secret();
        match parse_ssl_mode(raw) {
            SslMode::Disable => self.connect_no_tls(raw).await,
            SslMode::Require => self.connect_tls(raw).await,
            SslMode::Prefer => match self.connect_tls(raw).await {
                Ok(client) => Ok(client),
                Err(e) => {
                    // Only fall back to NoTls on transient network errors (TLS handshake,
                    // connection refused). AuthFailed/ConfigInvalid errors indicate the
                    // server is reachable but rejects the connection—falling back to NoTls
                    // would not help and would mask the real error.
                    if matches!(e, DataslipError::TransientNetwork(_)) {
                        self.connect_no_tls(raw).await
                    } else {
                        Err(e)
                    }
                }
            },
        }
    }

    fn qualified_table(&self, table: &TableRef) -> String {
        match &table.schema {
            Some(s) => format!(
                "{}.{}",
                self.quoter.quote_ident(s),
                self.quoter.quote_ident(&table.name)
            ),
            None => self.quoter.quote_ident(&table.name),
        }
    }

    fn map_pg_type(pg_type: &str) -> CanonicalType {
        match pg_type.to_ascii_lowercase().as_str() {
            "smallint" | "int2" => CanonicalType::Int16,
            "integer" | "int4" => CanonicalType::Int32,
            "bigint" | "int8" => CanonicalType::Int64,
            "real" | "float4" => CanonicalType::Float32,
            "double precision" | "float8" => CanonicalType::Float64,
            "boolean" | "bool" => CanonicalType::Boolean,
            "bytea" => CanonicalType::Binary,
            "uuid" => CanonicalType::Uuid,
            "date" => CanonicalType::Date32,
            "timestamp with time zone" | "timestamptz" => CanonicalType::TimestampMicrosUtc,
            "json" | "jsonb" => CanonicalType::Json,
            _ => CanonicalType::Utf8,
        }
    }

    fn pg_ddl_type(t: &CanonicalType) -> &'static str {
        match t {
            CanonicalType::Int8 | CanonicalType::Int16 => "SMALLINT",
            CanonicalType::Int32 | CanonicalType::UInt16 => "INTEGER",
            CanonicalType::Int64
            | CanonicalType::UInt32
            | CanonicalType::UInt64
            | CanonicalType::UInt8 => "BIGINT",
            CanonicalType::Float32 => "REAL",
            CanonicalType::Float64 => "DOUBLE PRECISION",
            CanonicalType::Boolean => "BOOLEAN",
            CanonicalType::Binary | CanonicalType::LargeBinary => "BYTEA",
            CanonicalType::Uuid => "UUID",
            CanonicalType::Date32 => "DATE",
            CanonicalType::TimestampMicrosUtc | CanonicalType::TimestampNanosUtc => "TIMESTAMPTZ",
            CanonicalType::Json => "JSONB",
            _ => "TEXT",
        }
    }

    fn build_where_sql(
        &self,
        filters: &[FilterPredicate],
        bounds: Option<&PartitionBounds>,
    ) -> Result<String, DataslipError> {
        let mut clauses = Vec::new();
        let mut idx = 1usize;
        for f in filters {
            let qc = self.quoter.quote_ident(&f.column);
            match f.op {
                FilterOp::IsNull => clauses.push(format!("{qc} IS NULL")),
                FilterOp::IsNotNull => clauses.push(format!("{qc} IS NOT NULL")),
                FilterOp::Eq
                | FilterOp::Ne
                | FilterOp::Lt
                | FilterOp::Lte
                | FilterOp::Gt
                | FilterOp::Gte => {
                    let op = match f.op {
                        FilterOp::Eq => "=",
                        FilterOp::Ne => "!=",
                        FilterOp::Lt => "<",
                        FilterOp::Lte => "<=",
                        FilterOp::Gt => ">",
                        FilterOp::Gte => ">=",
                        _ => unreachable!(),
                    };
                    clauses.push(format!("{qc} {op} ${idx}"));
                    idx += 1;
                }
                FilterOp::In => {
                    let arr = f.value.as_ref().and_then(|v| v.as_array()).ok_or_else(|| {
                        DataslipError::ConfigInvalid(format!(
                            "IN filter on '{}' requires array",
                            f.column
                        ))
                    })?;
                    let marks: Vec<String> = arr
                        .iter()
                        .map(|_| {
                            let p = format!("${idx}");
                            idx += 1;
                            p
                        })
                        .collect();
                    clauses.push(format!("{qc} IN ({})", marks.join(", ")));
                }
            }
        }
        if let Some(PartitionBounds::Range {
            column,
            lower_inclusive,
            upper_exclusive,
        }) = bounds
        {
            let qc = self.quoter.quote_ident(column);
            if lower_inclusive.is_some() {
                clauses.push(format!("{qc} >= ${idx}"));
                idx += 1;
            }
            if upper_exclusive.is_some() {
                clauses.push(format!("{qc} < ${idx}"));
            }
        }
        if clauses.is_empty() {
            Ok(String::new())
        } else {
            Ok(format!(" WHERE {}", clauses.join(" AND ")))
        }
    }
}

enum PgColBuilder {
    Int16(Int16Builder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    Float32(Float32Builder),
    Float64(Float64Builder),
    Boolean(BooleanBuilder),
    Utf8(StringBuilder),
    Binary(BinaryBuilder),
    Uuid(FixedSizeBinaryBuilder),
    Date32(Date32Builder),
    TimestampMicros(TimestampMicrosecondBuilder),
    TimestampNanos(TimestampNanosecondBuilder),
}

impl PgColBuilder {
    fn new(dt: &DataType, cap: usize) -> Self {
        match dt {
            DataType::Int8 | DataType::Int16 => Self::Int16(Int16Builder::with_capacity(cap)),
            DataType::Int32 => Self::Int32(Int32Builder::with_capacity(cap)),
            DataType::Int64 => Self::Int64(Int64Builder::with_capacity(cap)),
            DataType::Float32 => Self::Float32(Float32Builder::with_capacity(cap)),
            DataType::Float64 => Self::Float64(Float64Builder::with_capacity(cap)),
            DataType::Boolean => Self::Boolean(BooleanBuilder::with_capacity(cap)),
            DataType::Binary => Self::Binary(BinaryBuilder::with_capacity(cap, cap * 16)),
            DataType::FixedSizeBinary(16) => {
                Self::Uuid(FixedSizeBinaryBuilder::with_capacity(cap, 16))
            }
            DataType::Date32 => Self::Date32(Date32Builder::with_capacity(cap)),
            DataType::Timestamp(TimeUnit::Microsecond, _) => Self::TimestampMicros(
                TimestampMicrosecondBuilder::with_capacity(cap).with_timezone("UTC"),
            ),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => Self::TimestampNanos(
                TimestampNanosecondBuilder::with_capacity(cap).with_timezone("UTC"),
            ),
            _ => Self::Utf8(StringBuilder::with_capacity(cap, cap * 16)),
        }
    }

    fn append_row(&mut self, row: &tokio_postgres::Row, idx: usize) -> Result<(), DataslipError> {
        let col_type = row.columns()[idx].type_();
        match self {
            Self::Int16(b) => {
                let v: Option<i16> = row
                    .try_get(idx)
                    .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
                b.append_option(v);
            }
            Self::Int32(b) => {
                let v: Option<i32> = row
                    .try_get(idx)
                    .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
                b.append_option(v);
            }
            Self::Int64(b) => {
                let v: Option<i64> = row
                    .try_get(idx)
                    .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
                b.append_option(v);
            }
            Self::Float32(b) => {
                let v: Option<f32> = row
                    .try_get(idx)
                    .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
                b.append_option(v);
            }
            Self::Float64(b) => {
                let v: Option<f64> = row
                    .try_get(idx)
                    .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
                b.append_option(v);
            }
            Self::Boolean(b) => {
                let v: Option<bool> = row
                    .try_get(idx)
                    .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
                b.append_option(v);
            }
            Self::Utf8(b) => {
                if *col_type == Type::JSON || *col_type == Type::JSONB {
                    let v: Option<serde_json::Value> = row
                        .try_get(idx)
                        .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
                    match v {
                        Some(j) => {
                            let s = serde_json::to_string(&j)
                                .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
                            b.append_value(s);
                        }
                        None => b.append_null(),
                    }
                } else {
                    let v: Option<String> = row
                        .try_get(idx)
                        .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
                    b.append_option(v);
                }
            }
            Self::Binary(b) => {
                let v: Option<Vec<u8>> = row
                    .try_get(idx)
                    .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
                b.append_option(v);
            }
            Self::Uuid(b) => {
                let v: Option<Uuid> = row
                    .try_get(idx)
                    .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
                match v {
                    Some(u) => b
                        .append_value(u.as_bytes())
                        .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?,
                    None => b.append_null(),
                }
            }
            Self::Date32(b) => {
                let v: Option<NaiveDate> = row
                    .try_get(idx)
                    .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
                match v {
                    Some(d) => {
                        use chrono::Datelike;
                        b.append_value(d.num_days_from_ce() - UNIX_EPOCH_CE_DAYS);
                    }
                    None => b.append_null(),
                }
            }
            Self::TimestampMicros(b) => {
                let v: Option<DateTime<Utc>> = row
                    .try_get(idx)
                    .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
                b.append_option(v.map(|dt| dt.timestamp_micros()));
            }
            Self::TimestampNanos(b) => {
                let v: Option<DateTime<Utc>> = row
                    .try_get(idx)
                    .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
                match v {
                    Some(dt) => {
                        let nanos = dt.timestamp_nanos_opt().ok_or_else(|| {
                            DataslipError::DataConstraintViolation(format!(
                                "timestamp '{dt}' overflows i64 nanoseconds"
                            ))
                        })?;
                        b.append_value(nanos);
                    }
                    None => b.append_null(),
                }
            }
        }
        Ok(())
    }

    fn finish(self) -> Arc<dyn Array> {
        match self {
            Self::Int16(mut b) => Arc::new(b.finish()),
            Self::Int32(mut b) => Arc::new(b.finish()),
            Self::Int64(mut b) => Arc::new(b.finish()),
            Self::Float32(mut b) => Arc::new(b.finish()),
            Self::Float64(mut b) => Arc::new(b.finish()),
            Self::Boolean(mut b) => Arc::new(b.finish()),
            Self::Utf8(mut b) => Arc::new(b.finish()),
            Self::Binary(mut b) => Arc::new(b.finish()),
            Self::Uuid(mut b) => Arc::new(b.finish()),
            Self::Date32(mut b) => Arc::new(b.finish()),
            Self::TimestampMicros(mut b) => Arc::new(b.finish()),
            Self::TimestampNanos(mut b) => Arc::new(b.finish()),
        }
    }
}

fn json_param_box(v: &serde_json::Value) -> Result<Box<dyn ToSql + Sync + Send>, DataslipError> {
    match v {
        serde_json::Value::Bool(b) => Ok(Box::new(*b)),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(Box::new(i))
            } else if let Some(f) = n.as_f64() {
                Ok(Box::new(f))
            } else {
                Err(DataslipError::ConfigInvalid(
                    "unsupported numeric filter".into(),
                ))
            }
        }
        serde_json::Value::String(s) => Ok(Box::new(s.clone())),
        other => Err(DataslipError::ConfigInvalid(format!(
            "unsupported filter value: {other}"
        ))),
    }
}

#[async_trait]
impl Connector for PostgresConnector {
    fn id(&self) -> &str {
        &self.id
    }

    fn quoter(&self) -> &dyn DialectQuoter {
        &self.quoter
    }

    fn capabilities(&self) -> &ConnectorCapabilities {
        &self.caps
    }

    async fn health_check(&self) -> Result<(), DataslipError> {
        let client = self.connect().await?;
        client
            .simple_query("SELECT 1")
            .await
            .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
        Ok(())
    }

    async fn describe_table(&self, table: &TableRef) -> Result<CanonicalSchema, DataslipError> {
        let client = self.connect().await?;
        let schema_name = table.schema.as_deref().unwrap_or("public");
        let rows = client
            .query(
                "SELECT c.column_name, c.data_type, c.is_nullable = 'YES',
                        EXISTS (
                            SELECT 1 FROM information_schema.table_constraints tc
                            JOIN information_schema.key_column_usage kcu
                              ON tc.constraint_name = kcu.constraint_name
                             AND tc.table_schema = kcu.table_schema
                            WHERE tc.constraint_type = 'PRIMARY KEY'
                              AND tc.table_schema = c.table_schema
                              AND tc.table_name = c.table_name
                              AND kcu.column_name = c.column_name
                        ) AS is_pk
                 FROM information_schema.columns c
                 WHERE c.table_schema = $1 AND c.table_name = $2
                 ORDER BY c.ordinal_position",
                &[&schema_name, &table.name],
            )
            .await
            .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;

        if rows.is_empty() {
            return Err(DataslipError::SchemaMismatch(format!(
                "postgres table '{schema_name}.{}' not found",
                table.name
            )));
        }

        let columns = rows
            .into_iter()
            .map(|r| CanonicalColumn {
                name: r.get(0),
                data_type: Self::map_pg_type(r.get::<_, String>(1).as_str()),
                nullable: r.get(2),
                is_primary_key: r.get(3),
            })
            .collect();
        Ok(CanonicalSchema { columns })
    }

    async fn close(&self) -> Result<(), DataslipError> {
        // Roll back and drop all snapshot clients.
        let mut snapshots = self.snapshots.lock().await;
        for (_epoch, client) in snapshots.drain() {
            let _ = client.batch_execute("ROLLBACK;").await;
        }
        Ok(())
    }
}

#[async_trait]
impl SourceConnector for PostgresConnector {
    async fn begin_snapshot(
        &self,
        _table: &TableRef,
    ) -> Result<Option<SnapshotHandle>, DataslipError> {
        let client = self.connect().await?;
        client
            .batch_execute("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;")
            .await
            .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
        let row = client
            .query_one("SELECT pg_export_snapshot()", &[])
            .await
            .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
        let epoch: String = row.get(0);
        self.snapshots.lock().await.insert(epoch.clone(), client);
        Ok(Some(SnapshotHandle { epoch }))
    }

    async fn end_snapshot(&self, snapshot: SnapshotHandle) -> Result<(), DataslipError> {
        if let Some(client) = self.snapshots.lock().await.remove(&snapshot.epoch) {
            let _ = client.batch_execute("COMMIT;").await;
        }
        Ok(())
    }

    async fn plan_partitions(
        &self,
        req: &ReadPlanRequest,
    ) -> Result<Vec<PartitionSpec>, DataslipError> {
        let schema = self.describe_table(&req.table).await?;
        let desired = req.desired_partitions.max(1);
        let pk_int = schema.columns.iter().find(|c| {
            c.is_primary_key && matches!(c.data_type, CanonicalType::Int64 | CanonicalType::Int32)
        });
        if desired == 1 || pk_int.is_none() {
            return Ok(vec![PartitionSpec {
                id: "p0".into(),
                bounds: PartitionBounds::FullScan,
                estimated_rows: None,
            }]);
        }

        let split_col = &pk_int.unwrap().name;
        let client = self.connect().await?;
        let qt = self.qualified_table(&req.table);
        let qc = self.quoter.quote_ident(split_col);
        let where_sql = self.build_where_sql(&req.filters, None)?;
        let mut owned_params: Vec<Box<dyn ToSql + Sync + Send>> = Vec::new();
        for f in &req.filters {
            if let Some(ref v) = f.value {
                if f.op == FilterOp::In {
                    if let Some(arr) = v.as_array() {
                        for item in arr {
                            owned_params.push(json_param_box(item)?);
                        }
                    }
                } else if !matches!(f.op, FilterOp::IsNull | FilterOp::IsNotNull) {
                    owned_params.push(json_param_box(v)?);
                }
            }
        }
        let param_refs: Vec<&(dyn ToSql + Sync)> = owned_params
            .iter()
            .map(|p| p.as_ref() as &(dyn ToSql + Sync))
            .collect();
        let sql =
            format!("SELECT MIN({qc})::BIGINT, MAX({qc})::BIGINT, COUNT(*) FROM {qt}{where_sql}");
        let row = client
            .query_one(&sql, &param_refs)
            .await
            .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
        let min_v: Option<i64> = row.get(0);
        let max_v: Option<i64> = row.get(1);
        let cnt: i64 = row.get(2);

        let (Some(min_id), Some(max_id)) = (min_v, max_v) else {
            return Ok(vec![PartitionSpec {
                id: "p0".into(),
                bounds: PartitionBounds::FullScan,
                estimated_rows: Some(0),
            }]);
        };

        let span = max_id.saturating_sub(min_id).saturating_add(1);
        if span <= desired as i64 {
            return Ok(vec![PartitionSpec {
                id: "p0".into(),
                bounds: PartitionBounds::FullScan,
                estimated_rows: Some(cnt as u64),
            }]);
        }

        let step = (span as u64).div_ceil(desired as u64) as i64;
        let mut out = Vec::new();
        let mut cur = min_id;
        let mut idx = 0usize;
        while cur <= max_id {
            let next = cur.saturating_add(step);
            let upper = if next > max_id {
                None
            } else {
                Some(serde_json::json!(next))
            };
            out.push(PartitionSpec {
                id: format!("p{idx}"),
                bounds: PartitionBounds::Range {
                    column: split_col.clone(),
                    lower_inclusive: if idx == 0 {
                        None
                    } else {
                        Some(serde_json::json!(cur))
                    },
                    upper_exclusive: upper,
                },
                estimated_rows: Some((cnt as u64).div_ceil(desired as u64)),
            });
            cur = next;
            idx += 1;
        }
        Ok(out)
    }

    async fn read_partition(
        &self,
        req: &ReadPartitionRequest,
        snapshot: Option<&SnapshotHandle>,
        _mem: MemoryReservationHandle,
        cancel: CancellationToken,
    ) -> Result<RecordBatchStream, DataslipError> {
        let full_schema = self.describe_table(&req.table).await?;
        let fields: Vec<Field> = req
            .columns
            .iter()
            .map(|name| {
                let c = full_schema
                    .columns
                    .iter()
                    .find(|sc| &sc.name == name)
                    .ok_or_else(|| {
                        DataslipError::SchemaMismatch(format!("column '{name}' not found"))
                    })?;
                Ok(Field::new(
                    &c.name,
                    crate::canonical_to_arrow(&c.data_type),
                    c.nullable,
                ))
            })
            .collect::<Result<Vec<_>, DataslipError>>()?;
        let arrow_schema = Arc::new(Schema::new(fields));

        let client = self.connect().await?;
        if let Some(snap) = snapshot {
            if snap.epoch.is_empty()
                || !snap
                    .epoch
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() || b == b'-')
            {
                return Err(DataslipError::ConfigInvalid(format!(
                    "invalid PostgreSQL snapshot epoch '{}'",
                    snap.epoch
                )));
            }
            client
                .batch_execute(&format!(
                    "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY; SET TRANSACTION SNAPSHOT '{}';",
                    snap.epoch
                ))
                .await
                .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
        } else {
            client
                .batch_execute("BEGIN TRANSACTION READ ONLY;")
                .await
                .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
        }

        let col_list = req
            .columns
            .iter()
            .map(|c| self.quoter.quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let qt = self.qualified_table(&req.table);
        let where_sql = self.build_where_sql(&req.filters, Some(&req.partition.bounds))?;
        let limit_sql = req
            .row_limit
            .map(|l| format!(" LIMIT {l}"))
            .unwrap_or_default();
        let sql = format!("SELECT {col_list} FROM {qt}{where_sql}{limit_sql}");

        let mut owned_params: Vec<Box<dyn ToSql + Sync + Send>> = Vec::new();
        for f in &req.filters {
            if let Some(ref v) = f.value {
                if f.op == FilterOp::In {
                    if let Some(arr) = v.as_array() {
                        for item in arr {
                            owned_params.push(json_param_box(item)?);
                        }
                    }
                } else if !matches!(f.op, FilterOp::IsNull | FilterOp::IsNotNull) {
                    owned_params.push(json_param_box(v)?);
                }
            }
        }
        if let PartitionBounds::Range {
            lower_inclusive,
            upper_exclusive,
            ..
        } = &req.partition.bounds
        {
            if let Some(lo) = lower_inclusive {
                owned_params.push(json_param_box(lo)?);
            }
            if let Some(hi) = upper_exclusive {
                owned_params.push(json_param_box(hi)?);
            }
        }
        let batch_rows = req.batch_target_rows.max(1);
        let (tx, rx) = tokio::sync::mpsc::channel(4);

        // Stream rows incrementally with `query_raw` (never buffering full partition in RAM)
        let row_stream = client
            .query_raw(
                &sql,
                owned_params
                    .iter()
                    .map(|p| p.as_ref() as &(dyn ToSql + Sync)),
            )
            .await
            .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;

        tokio::spawn(async move {
            let mut row_stream = std::pin::pin!(row_stream);
            let mut builders: Vec<PgColBuilder> = arrow_schema
                .fields()
                .iter()
                .map(|f| PgColBuilder::new(f.data_type(), batch_rows))
                .collect();
            let mut count = 0usize;

            while let Some(row_res) = row_stream.next().await {
                if cancel.is_cancelled() {
                    let _ = tx
                        .send(Err(DataslipError::Io("postgres read cancelled".into())))
                        .await;
                    return;
                }
                let row = match row_res {
                    Ok(r) => r,
                    Err(e) => {
                        let _ = tx
                            .send(Err(DataslipError::TransientNetwork(e.to_string())))
                            .await;
                        return;
                    }
                };
                for (i, b) in builders.iter_mut().enumerate() {
                    if let Err(e) = b.append_row(&row, i) {
                        let _ = tx.send(Err(e)).await;
                        return;
                    }
                }
                count += 1;
                if count >= batch_rows {
                    let arrays: Vec<Arc<dyn Array>> =
                        builders.into_iter().map(PgColBuilder::finish).collect();
                    match RecordBatch::try_new(Arc::clone(&arrow_schema), arrays) {
                        Ok(batch) => {
                            if tx.send(Ok(batch)).await.is_err() {
                                return;
                            }
                        }
                        Err(e) => {
                            let _ = tx
                                .send(Err(DataslipError::SchemaMismatch(e.to_string())))
                                .await;
                            return;
                        }
                    }
                    builders = arrow_schema
                        .fields()
                        .iter()
                        .map(|f| PgColBuilder::new(f.data_type(), batch_rows))
                        .collect();
                    count = 0;
                }
            }

            if count > 0 {
                let arrays: Vec<Arc<dyn Array>> =
                    builders.into_iter().map(PgColBuilder::finish).collect();
                match RecordBatch::try_new(Arc::clone(&arrow_schema), arrays) {
                    Ok(batch) => {
                        let _ = tx.send(Ok(batch)).await;
                    }
                    Err(e) => {
                        let _ = tx
                            .send(Err(DataslipError::SchemaMismatch(e.to_string())))
                            .await;
                    }
                }
            }
            let _ = client.batch_execute("COMMIT;").await;
        });

        let stream = futures::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        Ok(Box::pin(stream))
    }

    async fn fetch_max_watermark(
        &self,
        table: &TableRef,
        columns: &[dataslip_core::WatermarkColumn],
        filters: &[FilterPredicate],
    ) -> Result<dataslip_core::WatermarkValue, DataslipError> {
        if columns.is_empty() {
            return Err(DataslipError::ConfigInvalid(
                "watermark_columns must not be empty".into(),
            ));
        }
        let client = self.connect().await?;
        let qt = self.qualified_table(table);
        let col_list = columns
            .iter()
            .map(|c| self.quoter.quote_ident(&c.name))
            .collect::<Vec<_>>()
            .join(", ");
        let order_by = columns
            .iter()
            .map(|c| format!("{} DESC", self.quoter.quote_ident(&c.name)))
            .collect::<Vec<_>>()
            .join(", ");
        let where_sql = self.build_where_sql(filters, None)?;
        let mut owned_params: Vec<Box<dyn ToSql + Sync + Send>> = Vec::new();
        for f in filters {
            if let Some(ref v) = f.value {
                if f.op == FilterOp::In {
                    if let Some(arr) = v.as_array() {
                        for item in arr {
                            owned_params.push(json_param_box(item)?);
                        }
                    }
                } else if !matches!(f.op, FilterOp::IsNull | FilterOp::IsNotNull) {
                    owned_params.push(json_param_box(v)?);
                }
            }
        }
        let param_refs: Vec<&(dyn ToSql + Sync)> = owned_params
            .iter()
            .map(|p| p.as_ref() as &(dyn ToSql + Sync))
            .collect();
        let sql = format!("SELECT {col_list} FROM {qt}{where_sql} ORDER BY {order_by} LIMIT 1");
        let row = client
            .query_opt(&sql, &param_refs)
            .await
            .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?
            .ok_or_else(|| {
                DataslipError::DataConstraintViolation(
                    "cannot fetch max watermark from empty table".into(),
                )
            })?;
        let mut values = Vec::with_capacity(columns.len());
        for i in 0..columns.len() {
            if let Ok(Some(n)) = row.try_get::<_, Option<i64>>(i) {
                values.push(dataslip_core::WatermarkScalar::Int(n));
            } else if let Ok(Some(s)) = row.try_get::<_, Option<String>>(i) {
                values.push(dataslip_core::WatermarkScalar::Text(s));
            } else {
                values.push(dataslip_core::WatermarkScalar::Null);
            }
        }
        Ok(dataslip_core::WatermarkValue { values })
    }
}

#[async_trait]
impl SinkConnector for PostgresConnector {
    async fn prepare_target(
        &self,
        req: &PrepareTargetRequest,
    ) -> Result<TargetContext, DataslipError> {
        let client = self.connect().await?;
        let qt = self.qualified_table(&req.table);
        let schema_name = req.table.schema.as_deref().unwrap_or("public");
        let exists: bool = client
            .query_one(
                "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema=$1 AND table_name=$2)",
                &[&schema_name, &req.table.name],
            )
            .await
            .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?
            .get(0);

        let build_create = |full_name: &str| {
            let mut defs: Vec<String> = req
                .schema
                .columns
                .iter()
                .map(|c| {
                    let null_sql = if c.nullable { "" } else { " NOT NULL" };
                    format!(
                        "{} {}{}",
                        self.quoter.quote_ident(&c.name),
                        Self::pg_ddl_type(&c.data_type),
                        null_sql
                    )
                })
                .collect();
            if !req.primary_key.is_empty() {
                let pks = req
                    .primary_key
                    .iter()
                    .map(|p| self.quoter.quote_ident(p))
                    .collect::<Vec<_>>()
                    .join(", ");
                defs.push(format!("PRIMARY KEY ({pks})"));
            }
            format!("CREATE TABLE {full_name} ({})", defs.join(", "))
        };

        if !exists && !req.create_if_missing {
            return Err(DataslipError::SchemaMismatch(format!(
                "target postgres table '{schema_name}.{}' does not exist (pass --create-table)",
                req.table.name
            )));
        }
        if !exists && req.create_if_missing {
            client
                .batch_execute(&build_create(&qt))
                .await
                .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
        }

        match req.write_mode {
            WriteMode::StagingSwap | WriteMode::Merge => {
                if req.write_mode == WriteMode::Merge && req.primary_key.is_empty() {
                    return Err(DataslipError::ConfigInvalid(
                        "Merge requires at least one primary_key column".into(),
                    ));
                }
                if req.write_mode == WriteMode::StagingSwap && exists && !req.is_resume {
                    let outbound_fks: i64 = client
                        .query_one(
                            "SELECT COUNT(*) FROM pg_constraint c \
                             JOIN pg_class t ON t.oid = c.conrelid \
                             JOIN pg_namespace n ON n.oid = t.relnamespace \
                             WHERE c.contype = 'f' AND n.nspname = $1 AND t.relname = $2",
                            &[&schema_name, &req.table.name],
                        )
                        .await
                        .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?
                        .get(0);
                    let inbound_fks: i64 = client
                        .query_one(
                            "SELECT COUNT(*) FROM pg_constraint c \
                             JOIN pg_class t ON t.oid = c.confrelid \
                             JOIN pg_namespace n ON n.oid = t.relnamespace \
                             WHERE c.contype = 'f' AND n.nspname = $1 AND t.relname = $2",
                            &[&schema_name, &req.table.name],
                        )
                        .await
                        .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?
                        .get(0);
                    let trigger_count: i64 = client
                        .query_one(
                            "SELECT COUNT(*) FROM pg_trigger tg \
                             JOIN pg_class t ON t.oid = tg.tgrelid \
                             JOIN pg_namespace n ON n.oid = t.relnamespace \
                             WHERE NOT tg.tgisinternal AND n.nspname = $1 AND t.relname = $2",
                            &[&schema_name, &req.table.name],
                        )
                        .await
                        .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?
                        .get(0);
                    if (outbound_fks > 0 || inbound_fks > 0 || trigger_count > 0)
                        && !req.allow_partial_ddl
                    {
                        return Err(DataslipError::SchemaMismatch(format!(
                            "unsafe StagingSwap on PostgreSQL table '{schema_name}.{}': outbound_fks={outbound_fks}, inbound_fks={inbound_fks}, triggers={trigger_count} (pass --allow-partial-ddl to override)",
                            req.table.name
                        )));
                    }
                }
                let stage = req.staging_table_name.as_deref().ok_or_else(|| {
                    DataslipError::ConfigInvalid("missing staging_table_name".into())
                })?;
                if !req.is_resume {
                    let stage_ref = TableRef {
                        catalog: req.table.catalog.clone(),
                        schema: req.table.schema.clone(),
                        name: stage.to_string(),
                    };
                    let qs = self.qualified_table(&stage_ref);
                    client
                        .batch_execute(&format!("DROP TABLE IF EXISTS {qs}; {}", build_create(&qs)))
                        .await
                        .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
                }
            }
            WriteMode::TruncateLoad => {
                client
                    .batch_execute(&format!("TRUNCATE TABLE {qt};"))
                    .await
                    .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
            }
            WriteMode::Append => {}
            WriteMode::Upsert => {
                if req.primary_key.is_empty() {
                    return Err(DataslipError::ConfigInvalid(
                        "Upsert requires at least one primary_key column".into(),
                    ));
                }
            }
        }

        Ok(TargetContext {
            table: req.table.clone(),
            staging_table_name: req.staging_table_name.clone(),
            write_mode: req.write_mode,
            primary_key: req.primary_key.clone(),
        })
    }

    async fn write_partition(
        &self,
        ctx: &TargetContext,
        _partition: &PartitionSpec,
        mut stream: RecordBatchStream,
        _mem: MemoryReservationHandle,
        cancel: CancellationToken,
    ) -> Result<WriteStats, DataslipError> {
        let start = Instant::now();
        let write_ref = TableRef {
            catalog: ctx.table.catalog.clone(),
            schema: ctx.table.schema.clone(),
            name: ctx
                .staging_table_name
                .clone()
                .unwrap_or_else(|| ctx.table.name.clone()),
        };
        let qt = self.qualified_table(&write_ref);
        let mut client = self.connect().await?;
        let mut rows_written = 0u64;
        let mut bytes_written = 0u64;

        while let Some(item) = stream.next().await {
            if cancel.is_cancelled() {
                return Err(DataslipError::Io("postgres write cancelled".into()));
            }
            let batch = item?;
            if batch.num_rows() == 0 {
                continue;
            }
            let schema = batch.schema();
            let col_names = schema
                .fields()
                .iter()
                .map(|f| self.quoter.quote_ident(f.name()))
                .collect::<Vec<_>>()
                .join(", ");

            if matches!(
                ctx.write_mode,
                WriteMode::Upsert | WriteMode::StagingSwap | WriteMode::Merge
            ) && !ctx.primary_key.is_empty()
            {
                let placeholders = (1..=batch.num_columns())
                    .map(|i| format!("${i}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let pks = ctx
                    .primary_key
                    .iter()
                    .map(|p| self.quoter.quote_ident(p))
                    .collect::<Vec<_>>()
                    .join(", ");
                let updates: Vec<String> = schema
                    .fields()
                    .iter()
                    .filter(|f| !ctx.primary_key.iter().any(|p| p == f.name()))
                    .map(|f| {
                        let qc = self.quoter.quote_ident(f.name());
                        format!("{qc} = EXCLUDED.{qc}")
                    })
                    .collect();
                let sql = if updates.is_empty() {
                    format!("INSERT INTO {qt} ({col_names}) VALUES ({placeholders}) ON CONFLICT ({pks}) DO NOTHING")
                } else {
                    format!(
                        "INSERT INTO {qt} ({col_names}) VALUES ({placeholders}) ON CONFLICT ({pks}) DO UPDATE SET {}",
                        updates.join(", ")
                    )
                };
                // Wrap the upsert batch in an explicit BEGIN/COMMIT so a mid-batch
                // failure never leaves partial rows committed (D9).
                let tx = client
                    .transaction()
                    .await
                    .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
                let stmt = tx
                    .prepare(&sql)
                    .await
                    .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
                let param_types = stmt.params();

                for r in 0..batch.num_rows() {
                    let mut owned: Vec<Box<dyn ToSql + Sync + Send>> =
                        Vec::with_capacity(batch.num_columns());
                    for c in 0..batch.num_columns() {
                        let col = batch.column(c);
                        let pg_type = param_types.get(c);
                        if col.is_null(r) {
                            let null_box: Box<dyn ToSql + Sync + Send> = match pg_type {
                                Some(t) if *t == Type::INT2 => Box::new(Option::<i16>::None),
                                Some(t) if *t == Type::INT4 => Box::new(Option::<i32>::None),
                                Some(t) if *t == Type::INT8 => Box::new(Option::<i64>::None),
                                Some(t) if *t == Type::FLOAT4 => Box::new(Option::<f32>::None),
                                Some(t) if *t == Type::FLOAT8 => Box::new(Option::<f64>::None),
                                Some(t) if *t == Type::BOOL => Box::new(Option::<bool>::None),
                                Some(t) if *t == Type::BYTEA => Box::new(Option::<Vec<u8>>::None),
                                Some(t) if *t == Type::UUID => Box::new(Option::<Uuid>::None),
                                Some(t) if *t == Type::DATE => Box::new(Option::<NaiveDate>::None),
                                Some(t) if *t == Type::TIMESTAMPTZ => {
                                    Box::new(Option::<DateTime<Utc>>::None)
                                }
                                Some(t) if *t == Type::JSON || *t == Type::JSONB => {
                                    Box::new(Option::<serde_json::Value>::None)
                                }
                                _ => match col.data_type() {
                                    DataType::Int16 => Box::new(Option::<i16>::None),
                                    DataType::Int32 => Box::new(Option::<i32>::None),
                                    DataType::Int64 => Box::new(Option::<i64>::None),
                                    DataType::Float32 => Box::new(Option::<f32>::None),
                                    DataType::Float64 => Box::new(Option::<f64>::None),
                                    DataType::Boolean => Box::new(Option::<bool>::None),
                                    DataType::Binary => Box::new(Option::<Vec<u8>>::None),
                                    DataType::FixedSizeBinary(16) => Box::new(Option::<Uuid>::None),
                                    DataType::Date32 => Box::new(Option::<NaiveDate>::None),
                                    DataType::Timestamp(_, _) => {
                                        Box::new(Option::<DateTime<Utc>>::None)
                                    }
                                    _ => Box::new(Option::<String>::None),
                                },
                            };
                            owned.push(null_box);
                            continue;
                        }
                        match col.data_type() {
                            DataType::Int16 => {
                                let a = col.as_any().downcast_ref::<Int16Array>().unwrap();
                                owned.push(Box::new(a.value(r)));
                            }
                            DataType::Int32 => {
                                let a = col.as_any().downcast_ref::<Int32Array>().unwrap();
                                owned.push(Box::new(a.value(r)));
                            }
                            DataType::Int64 => {
                                let a = col.as_any().downcast_ref::<Int64Array>().unwrap();
                                owned.push(Box::new(a.value(r)));
                            }
                            DataType::Float32 => {
                                let a = col.as_any().downcast_ref::<Float32Array>().unwrap();
                                owned.push(Box::new(a.value(r)));
                            }
                            DataType::Float64 => {
                                let a = col.as_any().downcast_ref::<Float64Array>().unwrap();
                                owned.push(Box::new(a.value(r)));
                            }
                            DataType::Boolean => {
                                let a = col.as_any().downcast_ref::<BooleanArray>().unwrap();
                                owned.push(Box::new(a.value(r)));
                            }
                            DataType::Utf8 => {
                                let a = col.as_any().downcast_ref::<StringArray>().unwrap();
                                let s = a.value(r);
                                if s.contains('\0') {
                                    return Err(DataslipError::EncodingViolation(
                                        "embedded NUL byte rejected by PostgreSQL TEXT".into(),
                                    ));
                                }
                                if matches!(pg_type, Some(t) if *t == Type::JSON || *t == Type::JSONB)
                                {
                                    let j: serde_json::Value = serde_json::from_str(s).map_err(|e| {
                                        DataslipError::DataConstraintViolation(format!(
                                            "invalid JSON payload for PostgreSQL JSON/JSONB column: {e}"
                                        ))
                                    })?;
                                    owned.push(Box::new(j));
                                } else {
                                    owned.push(Box::new(s.to_string()));
                                }
                            }
                            DataType::Binary => {
                                let a = col.as_any().downcast_ref::<BinaryArray>().unwrap();
                                owned.push(Box::new(a.value(r).to_vec()));
                            }
                            DataType::FixedSizeBinary(16) => {
                                let a =
                                    col.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap();
                                let u = Uuid::from_slice(a.value(r)).map_err(|e| {
                                    DataslipError::EncodingViolation(format!(
                                        "invalid UUID bytes: {e}"
                                    ))
                                })?;
                                owned.push(Box::new(u));
                            }
                            DataType::Date32 => {
                                let a = col.as_any().downcast_ref::<Date32Array>().unwrap();
                                let days = a.value(r) + UNIX_EPOCH_CE_DAYS;
                                let d = NaiveDate::from_num_days_from_ce_opt(days).ok_or_else(
                                    || {
                                        DataslipError::DataConstraintViolation(format!(
                                            "date32 value {} out of range",
                                            a.value(r)
                                        ))
                                    },
                                )?;
                                owned.push(Box::new(d));
                            }
                            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                                let a = col
                                    .as_any()
                                    .downcast_ref::<TimestampMicrosecondArray>()
                                    .unwrap();
                                let dt = DateTime::<Utc>::from_timestamp_micros(a.value(r))
                                    .ok_or_else(|| {
                                        DataslipError::DataConstraintViolation(format!(
                                            "timestamp micros {} out of range",
                                            a.value(r)
                                        ))
                                    })?;
                                owned.push(Box::new(dt));
                            }
                            DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                                let a = col
                                    .as_any()
                                    .downcast_ref::<TimestampNanosecondArray>()
                                    .unwrap();
                                let dt = DateTime::<Utc>::from_timestamp_nanos(a.value(r));
                                owned.push(Box::new(dt));
                            }
                            other => {
                                return Err(DataslipError::SchemaMismatch(format!(
                                    "unsupported Arrow type for PostgreSQL write: {other:?}"
                                )))
                            }
                        }
                    }
                    let refs: Vec<&(dyn ToSql + Sync)> = owned
                        .iter()
                        .map(|p| p.as_ref() as &(dyn ToSql + Sync))
                        .collect();
                    tx.execute(&stmt, &refs)
                        .await
                        .map_err(|e| DataslipError::DataConstraintViolation(e.to_string()))?;
                }
                tx.commit()
                    .await
                    .map_err(|e| DataslipError::Io(e.to_string()))?;
            } else {
                // Fast streaming COPY FROM STDIN path (single wire stream per batch)
                let copy_sql = format!("COPY {qt} ({col_names}) FROM STDIN WITH (FORMAT csv)");
                let sink = client
                    .copy_in(&copy_sql)
                    .await
                    .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
                futures::pin_mut!(sink);

                let mut buf = String::with_capacity(batch.num_rows().saturating_mul(64));
                for r in 0..batch.num_rows() {
                    for c in 0..batch.num_columns() {
                        if c > 0 {
                            buf.push(',');
                        }
                        let col = batch.column(c);
                        if col.is_null(r) {
                            continue;
                        }
                        match col.data_type() {
                            DataType::Int16 => {
                                let a = col.as_any().downcast_ref::<Int16Array>().unwrap();
                                buf.push_str(&a.value(r).to_string());
                            }
                            DataType::Int32 => {
                                let a = col.as_any().downcast_ref::<Int32Array>().unwrap();
                                buf.push_str(&a.value(r).to_string());
                            }
                            DataType::Int64 => {
                                let a = col.as_any().downcast_ref::<Int64Array>().unwrap();
                                buf.push_str(&a.value(r).to_string());
                            }
                            DataType::Float32 => {
                                let a = col.as_any().downcast_ref::<Float32Array>().unwrap();
                                let f = a.value(r);
                                if !f.is_finite() {
                                    return Err(DataslipError::EncodingViolation(
                                        "non-finite float rejected in COPY stream".into(),
                                    ));
                                }
                                buf.push_str(&f.to_string());
                            }
                            DataType::Float64 => {
                                let a = col.as_any().downcast_ref::<Float64Array>().unwrap();
                                let f = a.value(r);
                                if !f.is_finite() {
                                    return Err(DataslipError::EncodingViolation(
                                        "non-finite float rejected in COPY stream".into(),
                                    ));
                                }
                                buf.push_str(&f.to_string());
                            }
                            DataType::Boolean => {
                                let a = col.as_any().downcast_ref::<BooleanArray>().unwrap();
                                buf.push_str(if a.value(r) { "t" } else { "f" });
                            }
                            DataType::Utf8 => {
                                let a = col.as_any().downcast_ref::<StringArray>().unwrap();
                                let s = a.value(r);
                                if s.contains('\0') {
                                    return Err(DataslipError::EncodingViolation(
                                        "embedded NUL byte rejected by PostgreSQL TEXT".into(),
                                    ));
                                }
                                buf.push('"');
                                for ch in s.chars() {
                                    if ch == '"' {
                                        buf.push('"');
                                    }
                                    buf.push(ch);
                                }
                                buf.push('"');
                            }
                            DataType::Binary => {
                                let a = col.as_any().downcast_ref::<BinaryArray>().unwrap();
                                buf.push_str("\\x");
                                for b in a.value(r) {
                                    use std::fmt::Write;
                                    let _ = write!(buf, "{b:02x}");
                                }
                            }
                            DataType::FixedSizeBinary(16) => {
                                let a =
                                    col.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap();
                                let u = Uuid::from_slice(a.value(r)).map_err(|e| {
                                    DataslipError::EncodingViolation(format!(
                                        "invalid UUID bytes: {e}"
                                    ))
                                })?;
                                buf.push_str(&u.to_string());
                            }
                            DataType::Date32 => {
                                let a = col.as_any().downcast_ref::<Date32Array>().unwrap();
                                let days = a.value(r) + UNIX_EPOCH_CE_DAYS;
                                let d = NaiveDate::from_num_days_from_ce_opt(days).ok_or_else(
                                    || {
                                        DataslipError::DataConstraintViolation(format!(
                                            "date32 value {} out of range",
                                            a.value(r)
                                        ))
                                    },
                                )?;
                                buf.push_str(&d.format("%Y-%m-%d").to_string());
                            }
                            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                                let a = col
                                    .as_any()
                                    .downcast_ref::<TimestampMicrosecondArray>()
                                    .unwrap();
                                let dt = DateTime::<Utc>::from_timestamp_micros(a.value(r))
                                    .ok_or_else(|| {
                                        DataslipError::DataConstraintViolation(format!(
                                            "timestamp micros {} out of range",
                                            a.value(r)
                                        ))
                                    })?;
                                buf.push_str(&dt.to_rfc3339());
                            }
                            DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                                let a = col
                                    .as_any()
                                    .downcast_ref::<TimestampNanosecondArray>()
                                    .unwrap();
                                let dt = DateTime::<Utc>::from_timestamp_nanos(a.value(r));
                                buf.push_str(&dt.to_rfc3339());
                            }
                            other => {
                                return Err(DataslipError::SchemaMismatch(format!(
                                    "unsupported Arrow type for PostgreSQL COPY: {other:?}"
                                )))
                            }
                        }
                    }
                    buf.push('\n');
                }
                sink.send(std::io::Cursor::new(buf.into_bytes()))
                    .await
                    .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
                sink.close()
                    .await
                    .map_err(|e| DataslipError::DataConstraintViolation(e.to_string()))?;
            }

            rows_written += batch.num_rows() as u64;
            bytes_written += batch.get_array_memory_size() as u64;
        }

        Ok(WriteStats {
            rows_written,
            bytes_written,
            duration_ms: start.elapsed().as_millis() as u64,
        })
    }

    async fn finalize_target(
        &self,
        ctx: &TargetContext,
        outcome: JobOutcome,
    ) -> Result<(), DataslipError> {
        let client = self.connect().await?;
        if let Some(ref stage) = ctx.staging_table_name {
            let stage_ref = TableRef {
                catalog: ctx.table.catalog.clone(),
                schema: ctx.table.schema.clone(),
                name: stage.clone(),
            };
            let qs = self.qualified_table(&stage_ref);
            let qt = self.qualified_table(&ctx.table);
            let bare_tgt = self.quoter.quote_ident(&ctx.table.name);
            if outcome == JobOutcome::Succeeded {
                if ctx.write_mode == WriteMode::Merge {
                    let schema_name = ctx.table.schema.as_deref().unwrap_or("public");
                    let col_rows = client
                        .query(
                            "SELECT column_name FROM information_schema.columns \
                             WHERE table_schema = $1 AND table_name = $2 \
                             ORDER BY ordinal_position",
                            &[&schema_name, stage],
                        )
                        .await
                        .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
                    let cols: Vec<String> = col_rows.into_iter().map(|r| r.get(0)).collect();
                    if cols.is_empty() {
                        // Staging table was already merged and dropped by a prior finalize call;
                        // treat repeated resume finalize as idempotent no-op.
                        return Ok(());
                    }
                    let col_list = cols
                        .iter()
                        .map(|c| self.quoter.quote_ident(c))
                        .collect::<Vec<_>>()
                        .join(", ");
                    let src_vals = cols
                        .iter()
                        .map(|c| format!("src.{}", self.quoter.quote_ident(c)))
                        .collect::<Vec<_>>()
                        .join(", ");
                    let pk_match = ctx
                        .primary_key
                        .iter()
                        .map(|p| {
                            let qp = self.quoter.quote_ident(p);
                            format!("tgt.{qp} = src.{qp}")
                        })
                        .collect::<Vec<_>>()
                        .join(" AND ");
                    let updates: Vec<String> = cols
                        .iter()
                        .filter(|c| !ctx.primary_key.iter().any(|p| p == *c))
                        .map(|c| {
                            let qc = self.quoter.quote_ident(c);
                            format!("{qc} = src.{qc}")
                        })
                        .collect();
                    let matched_clause = if updates.is_empty() {
                        String::new()
                    } else {
                        format!("WHEN MATCHED THEN UPDATE SET {} ", updates.join(", "))
                    };
                    let merge_sql = format!(
                        "BEGIN; MERGE INTO {qt} AS tgt USING {qs} AS src ON {pk_match} \
                         {matched_clause}\
                         WHEN NOT MATCHED THEN INSERT ({col_list}) VALUES ({src_vals}); \
                         DROP TABLE IF EXISTS {qs}; COMMIT;"
                    );
                    client
                        .batch_execute(&merge_sql)
                        .await
                        .map_err(|e| DataslipError::DataConstraintViolation(e.to_string()))?;
                } else {
                    // Capture explicit non-primary-key secondary indexes so they are
                    // recreated with their exact original names inside the swap transaction.
                    let schema_name = ctx.table.schema.as_deref().unwrap_or("public");
                    let idx_rows = client
                        .query(
                            "SELECT pg_get_indexdef(i.indexrelid) \
                             FROM pg_index i \
                             JOIN pg_class t ON t.oid = i.indrelid \
                             JOIN pg_namespace n ON n.oid = t.relnamespace \
                             WHERE n.nspname = $1 AND t.relname = $2 AND NOT i.indisprimary",
                            &[&schema_name, &ctx.table.name],
                        )
                        .await
                        .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
                    let mut swap_sql = format!(
                        "BEGIN; DROP TABLE IF EXISTS {qt}; ALTER TABLE {qs} RENAME TO {bare_tgt};"
                    );
                    for row in idx_rows {
                        let ddl: String = row.get(0);
                        swap_sql.push(' ');
                        swap_sql.push_str(ddl.trim_end_matches(';'));
                        swap_sql.push(';');
                    }
                    swap_sql.push_str(" COMMIT;");

                    client
                        .batch_execute(&swap_sql)
                        .await
                        .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
                }
            } else {
                client
                    .batch_execute(&format!("DROP TABLE IF EXISTS {qs};"))
                    .await
                    .map_err(|e| DataslipError::TransientNetwork(e.to_string()))?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_ssl_mode() {
        assert_eq!(
            parse_ssl_mode("postgres://u:p@host:5432/db"),
            SslMode::Prefer
        );
        assert_eq!(
            parse_ssl_mode("postgres://u:p@host:5432/db?sslmode=disable"),
            SslMode::Disable
        );
        assert_eq!(
            parse_ssl_mode("postgres://u:p@host:5432/db?application_name=dcs&sslmode=require"),
            SslMode::Require
        );
        assert_eq!(
            parse_ssl_mode("postgres://u:p@host:5432/db?sslmode=verify-full#frag"),
            SslMode::Require
        );
        assert_eq!(
            parse_ssl_mode("postgres://u:p@host:5432/db?sslmode=prefer"),
            SslMode::Prefer
        );
    }

    #[test]
    fn test_pg_type_mapping_covers_exact_wire_types() {
        assert_eq!(PostgresConnector::map_pg_type("int2"), CanonicalType::Int16);
        assert_eq!(
            PostgresConnector::map_pg_type("integer"),
            CanonicalType::Int32
        );
        assert_eq!(
            PostgresConnector::map_pg_type("bigint"),
            CanonicalType::Int64
        );
        assert_eq!(
            PostgresConnector::map_pg_type("float4"),
            CanonicalType::Float32
        );
        assert_eq!(
            PostgresConnector::map_pg_type("double precision"),
            CanonicalType::Float64
        );
        assert_eq!(
            PostgresConnector::map_pg_type("bool"),
            CanonicalType::Boolean
        );
        assert_eq!(PostgresConnector::map_pg_type("uuid"), CanonicalType::Uuid);
        assert_eq!(
            PostgresConnector::map_pg_type("date"),
            CanonicalType::Date32
        );
        assert_eq!(
            PostgresConnector::map_pg_type("timestamptz"),
            CanonicalType::TimestampMicrosUtc
        );
        assert_eq!(PostgresConnector::map_pg_type("jsonb"), CanonicalType::Json);
    }

    #[test]
    fn test_build_rustls_connector_succeeds() {
        assert!(build_rustls_connector().is_ok());
    }
}
