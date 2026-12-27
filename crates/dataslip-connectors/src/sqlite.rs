use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Float64Builder, Int64Builder, StringBuilder,
};
use arrow_array::{
    Array, BinaryArray, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use futures::StreamExt;
use rusqlite::types::{Value, ValueRef};
use rusqlite::Connection;
use tokio_util::sync::CancellationToken;

use dataslip_core::{
    CanonicalColumn, CanonicalSchema, CanonicalType, Connector, ConnectorCapabilities,
    DataslipError, DialectQuoter, FilterOp, FilterPredicate, JobOutcome, MemoryReservationHandle,
    PartitionBounds, PartitionSpec, PrepareTargetRequest, ReadPartitionRequest, ReadPlanRequest,
    RecordBatchStream, SchemaEvolutionPolicy, SinkConnector, SourceConnector, TableRef,
    TargetContext, TransactionLevel, WriteMode, WriteStats,
};

struct SqliteQuoter;

impl DialectQuoter for SqliteQuoter {
    fn quote_ident(&self, ident: &str) -> String {
        format!("\"{}\"", ident.replace('"', "\"\""))
    }

    fn placeholder(&self, index: usize) -> String {
        format!("?{}", index + 1)
    }
}

/// Native SQLite connector backed by `rusqlite`.
pub struct SqliteConnector {
    id: String,
    path: PathBuf,
    quoter: SqliteQuoter,
    caps: ConnectorCapabilities,
}

impl SqliteConnector {
    pub fn new(id: impl Into<String>, path: impl AsRef<Path>) -> Self {
        Self {
            id: id.into(),
            path: path.as_ref().to_path_buf(),
            quoter: SqliteQuoter,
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
                max_recommended_parallelism: 4,
            },
        }
    }

    fn open_conn(&self) -> Result<Connection, DataslipError> {
        let conn = Connection::open(&self.path).map_err(|e| DataslipError::Io(e.to_string()))?;
        conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 5000;")
            .map_err(|e| DataslipError::Io(e.to_string()))?;
        Ok(conn)
    }

    fn map_sqlite_type(decl: &str) -> CanonicalType {
        let u = decl.to_ascii_uppercase();
        if u.contains("INT") {
            CanonicalType::Int64
        } else if u.contains("REAL") || u.contains("FLOA") || u.contains("DOUB") {
            CanonicalType::Float64
        } else if u.contains("BLOB") {
            CanonicalType::Binary
        } else if u.contains("BOOL") {
            CanonicalType::Boolean
        } else {
            CanonicalType::Utf8
        }
    }

    fn sqlite_ddl_type(t: &CanonicalType) -> &'static str {
        match t {
            CanonicalType::Int8
            | CanonicalType::Int16
            | CanonicalType::Int32
            | CanonicalType::Int64
            | CanonicalType::UInt8
            | CanonicalType::UInt16
            | CanonicalType::UInt32
            | CanonicalType::UInt64
            | CanonicalType::Boolean => "INTEGER",
            CanonicalType::Float32 | CanonicalType::Float64 => "REAL",
            CanonicalType::Binary | CanonicalType::LargeBinary | CanonicalType::Uuid => "BLOB",
            _ => "TEXT",
        }
    }

    fn build_where_clause(
        &self,
        filters: &[FilterPredicate],
        params: &mut Vec<Value>,
    ) -> Result<String, DataslipError> {
        if filters.is_empty() {
            return Ok(String::new());
        }
        let mut clauses = Vec::with_capacity(filters.len());
        for f in filters {
            let col = self.quoter.quote_ident(&f.column);
            match f.op {
                FilterOp::IsNull => clauses.push(format!("{col} IS NULL")),
                FilterOp::IsNotNull => clauses.push(format!("{col} IS NOT NULL")),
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
                    let val = f.value.as_ref().ok_or_else(|| {
                        DataslipError::ConfigInvalid(format!(
                            "filter on '{}' requires a value",
                            f.column
                        ))
                    })?;
                    params.push(json_to_sqlite(val)?);
                    clauses.push(format!("{col} {op} ?"));
                }
                FilterOp::In => {
                    let arr = f.value.as_ref().and_then(|v| v.as_array()).ok_or_else(|| {
                        DataslipError::ConfigInvalid(format!(
                            "IN filter on '{}' requires an array value",
                            f.column
                        ))
                    })?;
                    let marks: Vec<&str> = arr.iter().map(|_| "?").collect();
                    for item in arr {
                        params.push(json_to_sqlite(item)?);
                    }
                    clauses.push(format!("{col} IN ({})", marks.join(", ")));
                }
            }
        }
        Ok(format!(" WHERE {}", clauses.join(" AND ")))
    }
}

fn json_to_sqlite(v: &serde_json::Value) -> Result<Value, DataslipError> {
    match v {
        serde_json::Value::Null => Ok(Value::Null),
        serde_json::Value::Bool(b) => Ok(Value::Integer(if *b { 1 } else { 0 })),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(Value::Integer(i))
            } else if let Some(f) = n.as_f64() {
                Ok(Value::Real(f))
            } else {
                Err(DataslipError::ConfigInvalid(
                    "unsupported numeric filter".into(),
                ))
            }
        }
        serde_json::Value::String(s) => Ok(Value::Text(s.clone())),
        other => Err(DataslipError::ConfigInvalid(format!(
            "unsupported filter value: {other}"
        ))),
    }
}

fn arrow_value_to_sqlite(col: &dyn Array, row: usize) -> Result<Value, DataslipError> {
    if col.is_null(row) {
        return Ok(Value::Null);
    }
    match col.data_type() {
        DataType::Int8 => Ok(Value::Integer(
            col.as_any()
                .downcast_ref::<arrow_array::Int8Array>()
                .unwrap()
                .value(row) as i64,
        )),
        DataType::Int16 => Ok(Value::Integer(
            col.as_any()
                .downcast_ref::<arrow_array::Int16Array>()
                .unwrap()
                .value(row) as i64,
        )),
        DataType::Int32 => Ok(Value::Integer(
            col.as_any()
                .downcast_ref::<arrow_array::Int32Array>()
                .unwrap()
                .value(row) as i64,
        )),
        DataType::Int64 => {
            let a = col.as_any().downcast_ref::<Int64Array>().unwrap();
            Ok(Value::Integer(a.value(row)))
        }
        DataType::UInt8 => Ok(Value::Integer(
            col.as_any()
                .downcast_ref::<arrow_array::UInt8Array>()
                .unwrap()
                .value(row) as i64,
        )),
        DataType::UInt16 => Ok(Value::Integer(
            col.as_any()
                .downcast_ref::<arrow_array::UInt16Array>()
                .unwrap()
                .value(row) as i64,
        )),
        DataType::UInt32 => Ok(Value::Integer(
            col.as_any()
                .downcast_ref::<arrow_array::UInt32Array>()
                .unwrap()
                .value(row) as i64,
        )),
        DataType::Float32 => Ok(Value::Real(
            col.as_any()
                .downcast_ref::<arrow_array::Float32Array>()
                .unwrap()
                .value(row) as f64,
        )),
        DataType::Float64 => {
            let a = col.as_any().downcast_ref::<Float64Array>().unwrap();
            Ok(Value::Real(a.value(row)))
        }
        DataType::Boolean => {
            let a = col.as_any().downcast_ref::<BooleanArray>().unwrap();
            Ok(Value::Integer(if a.value(row) { 1 } else { 0 }))
        }
        DataType::Utf8 => {
            let a = col.as_any().downcast_ref::<StringArray>().unwrap();
            Ok(Value::Text(a.value(row).to_string()))
        }
        DataType::LargeUtf8 => Ok(Value::Text(
            col.as_any()
                .downcast_ref::<arrow_array::LargeStringArray>()
                .unwrap()
                .value(row)
                .to_string(),
        )),
        DataType::Binary => {
            let a = col.as_any().downcast_ref::<BinaryArray>().unwrap();
            Ok(Value::Blob(a.value(row).to_vec()))
        }
        DataType::LargeBinary => Ok(Value::Blob(
            col.as_any()
                .downcast_ref::<arrow_array::LargeBinaryArray>()
                .unwrap()
                .value(row)
                .to_vec(),
        )),
        DataType::Dictionary(_, _)
        | DataType::Date32
        | DataType::Date64
        | DataType::Timestamp(_, _)
        | DataType::Decimal128(_, _) => {
            Ok(Value::Text(crate::csv_file::format_arrow_cell(col, row)?))
        }
        other => Err(DataslipError::SchemaMismatch(format!(
            "unsupported Arrow type for SQLite write: {other:?}"
        ))),
    }
}

enum ColBuilder {
    Int64(Int64Builder),
    Float64(Float64Builder),
    Boolean(BooleanBuilder),
    Utf8(StringBuilder),
    Binary(BinaryBuilder),
}

impl ColBuilder {
    fn new(dt: &DataType, cap: usize) -> Self {
        match dt {
            DataType::Int64 => Self::Int64(Int64Builder::with_capacity(cap)),
            DataType::Float64 => Self::Float64(Float64Builder::with_capacity(cap)),
            DataType::Boolean => Self::Boolean(BooleanBuilder::with_capacity(cap)),
            DataType::Binary => Self::Binary(BinaryBuilder::with_capacity(cap, cap * 16)),
            _ => Self::Utf8(StringBuilder::with_capacity(cap, cap * 16)),
        }
    }

    fn append(&mut self, val: ValueRef<'_>) -> Result<(), DataslipError> {
        match self {
            Self::Int64(b) => match val {
                ValueRef::Null => b.append_null(),
                ValueRef::Integer(i) => b.append_value(i),
                ValueRef::Real(f) => b.append_value(f as i64),
                ValueRef::Text(bytes) => {
                    let s = std::str::from_utf8(bytes)
                        .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
                    let i = s
                        .parse::<i64>()
                        .map_err(|e| DataslipError::DataConstraintViolation(e.to_string()))?;
                    b.append_value(i);
                }
                ValueRef::Blob(_) => {
                    return Err(DataslipError::EncodingViolation(
                        "cannot decode BLOB into Int64".into(),
                    ))
                }
            },
            Self::Float64(b) => match val {
                ValueRef::Null => b.append_null(),
                ValueRef::Real(f) => b.append_value(f),
                ValueRef::Integer(i) => b.append_value(i as f64),
                _ => {
                    return Err(DataslipError::EncodingViolation(
                        "cannot decode value into Float64".into(),
                    ))
                }
            },
            Self::Boolean(b) => match val {
                ValueRef::Null => b.append_null(),
                ValueRef::Integer(i) => b.append_value(i != 0),
                _ => {
                    return Err(DataslipError::EncodingViolation(
                        "cannot decode value into Boolean".into(),
                    ))
                }
            },
            Self::Utf8(b) => match val {
                ValueRef::Null => b.append_null(),
                ValueRef::Text(bytes) => {
                    let s = std::str::from_utf8(bytes)
                        .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
                    b.append_value(s);
                }
                ValueRef::Integer(i) => b.append_value(i.to_string()),
                ValueRef::Real(f) => b.append_value(f.to_string()),
                ValueRef::Blob(_) => {
                    return Err(DataslipError::EncodingViolation(
                        "cannot decode BLOB into Utf8".into(),
                    ))
                }
            },
            Self::Binary(b) => match val {
                ValueRef::Null => b.append_null(),
                ValueRef::Blob(bytes) => b.append_value(bytes),
                ValueRef::Text(bytes) => b.append_value(bytes),
                _ => {
                    return Err(DataslipError::EncodingViolation(
                        "cannot decode value into Binary".into(),
                    ))
                }
            },
        }
        Ok(())
    }

    fn finish(self) -> Arc<dyn Array> {
        match self {
            Self::Int64(mut b) => Arc::new(b.finish()),
            Self::Float64(mut b) => Arc::new(b.finish()),
            Self::Boolean(mut b) => Arc::new(b.finish()),
            Self::Utf8(mut b) => Arc::new(b.finish()),
            Self::Binary(mut b) => Arc::new(b.finish()),
        }
    }
}

#[async_trait]
impl Connector for SqliteConnector {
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
        let conn = self.open_conn()?;
        conn.query_row("SELECT 1", [], |row| row.get::<_, i32>(0))
            .map_err(|e| DataslipError::Io(e.to_string()))?;
        Ok(())
    }

    async fn describe_table(&self, table: &TableRef) -> Result<CanonicalSchema, DataslipError> {
        let conn = self.open_conn()?;
        let qt = self.quoter.quote_ident(&table.name);
        let mut stmt = conn
            .prepare(&format!("PRAGMA table_info({qt})"))
            .map_err(|e| DataslipError::Io(e.to_string()))?;
        let rows = stmt
            .query_map([], |row| {
                let name: String = row.get(1)?;
                let decl_type: String = row.get(2)?;
                let not_null: i32 = row.get(3)?;
                let pk: i32 = row.get(5)?;
                Ok(CanonicalColumn {
                    name,
                    data_type: Self::map_sqlite_type(&decl_type),
                    nullable: not_null == 0 && pk == 0,
                    is_primary_key: pk > 0,
                })
            })
            .map_err(|e| DataslipError::Io(e.to_string()))?;
        let mut columns = Vec::new();
        for r in rows {
            columns.push(r.map_err(|e| DataslipError::Io(e.to_string()))?);
        }
        if columns.is_empty() {
            return Err(DataslipError::SchemaMismatch(format!(
                "SQLite table '{}' not found or has no columns",
                table.name
            )));
        }
        Ok(CanonicalSchema { columns })
    }

    async fn close(&self) -> Result<(), DataslipError> {
        Ok(())
    }
}

#[async_trait]
impl SourceConnector for SqliteConnector {
    async fn plan_partitions(
        &self,
        req: &ReadPlanRequest,
    ) -> Result<Vec<PartitionSpec>, DataslipError> {
        let schema = self.describe_table(&req.table).await?;
        let desired = req.desired_partitions.max(1);
        let pk_int = schema
            .columns
            .iter()
            .find(|c| c.is_primary_key && c.data_type == CanonicalType::Int64);

        if desired == 1 || pk_int.is_none() {
            return Ok(vec![PartitionSpec {
                id: "p0".into(),
                bounds: PartitionBounds::FullScan,
                estimated_rows: None,
            }]);
        }

        let split_col = &pk_int.unwrap().name;
        let conn = self.open_conn()?;
        let qt = self.quoter.quote_ident(&req.table.name);
        let qc = self.quoter.quote_ident(split_col);
        let mut params = Vec::new();
        let where_sql = self.build_where_clause(&req.filters, &mut params)?;
        let sql = format!("SELECT MIN({qc}), MAX({qc}), COUNT(*) FROM {qt}{where_sql}");

        let (min_v, max_v, cnt): (Option<i64>, Option<i64>, i64) = conn
            .query_row(&sql, rusqlite::params_from_iter(params.iter()), |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .map_err(|e| DataslipError::Io(e.to_string()))?;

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
        _snapshot: Option<&dataslip_core::SnapshotHandle>,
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

        let mut params = Vec::new();
        let mut clauses = Vec::new();
        let base_where = self.build_where_clause(&req.filters, &mut params)?;
        if !base_where.is_empty() {
            clauses.push(base_where.trim_start_matches(" WHERE ").to_string());
        }
        if let PartitionBounds::Range {
            column,
            lower_inclusive,
            upper_exclusive,
        } = &req.partition.bounds
        {
            let qc = self.quoter.quote_ident(column);
            if let Some(lo) = lower_inclusive {
                params.push(json_to_sqlite(lo)?);
                clauses.push(format!("{qc} >= ?"));
            }
            if let Some(hi) = upper_exclusive {
                params.push(json_to_sqlite(hi)?);
                clauses.push(format!("{qc} < ?"));
            }
        }
        let where_sql = if clauses.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", clauses.join(" AND "))
        };
        let col_list = req
            .columns
            .iter()
            .map(|c| self.quoter.quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let qt = self.quoter.quote_ident(&req.table.name);
        let limit_sql = req
            .row_limit
            .map(|l| format!(" LIMIT {l}"))
            .unwrap_or_default();
        let offset_sql = if req.offset > 0 {
            format!(" OFFSET {}", req.offset)
        } else {
            String::new()
        };
        let sql = format!("SELECT {col_list} FROM {qt}{where_sql}{limit_sql}{offset_sql}");

        let path = self.path.clone();
        let batch_rows = req.batch_target_rows.max(1);
        let (tx, rx) = tokio::sync::mpsc::channel(4);

        tokio::task::spawn_blocking(move || {
            let res = (|| -> Result<(), DataslipError> {
                let conn = Connection::open(&path).map_err(|e| DataslipError::Io(e.to_string()))?;
                let mut stmt = conn
                    .prepare(&sql)
                    .map_err(|e| DataslipError::Io(e.to_string()))?;
                let mut rows = stmt
                    .query(rusqlite::params_from_iter(params.iter()))
                    .map_err(|e| DataslipError::Io(e.to_string()))?;

                let mut builders: Vec<ColBuilder> = arrow_schema
                    .fields()
                    .iter()
                    .map(|f| ColBuilder::new(f.data_type(), batch_rows))
                    .collect();
                let mut count = 0usize;

                while let Some(row) = rows.next().map_err(|e| DataslipError::Io(e.to_string()))? {
                    if cancel.is_cancelled() {
                        return Err(DataslipError::Io("sqlite read cancelled".into()));
                    }
                    for (i, b) in builders.iter_mut().enumerate() {
                        let v = row
                            .get_ref(i)
                            .map_err(|e| DataslipError::Io(e.to_string()))?;
                        b.append(v)?;
                    }
                    count += 1;
                    if count >= batch_rows {
                        let arrays: Vec<Arc<dyn Array>> =
                            builders.into_iter().map(ColBuilder::finish).collect();
                        let batch = RecordBatch::try_new(Arc::clone(&arrow_schema), arrays)
                            .map_err(|e| DataslipError::SchemaMismatch(e.to_string()))?;
                        if tx.blocking_send(Ok(batch)).is_err() {
                            return Ok(());
                        }
                        builders = arrow_schema
                            .fields()
                            .iter()
                            .map(|f| ColBuilder::new(f.data_type(), batch_rows))
                            .collect();
                        count = 0;
                    }
                }

                if count > 0 {
                    let arrays: Vec<Arc<dyn Array>> =
                        builders.into_iter().map(ColBuilder::finish).collect();
                    let batch = RecordBatch::try_new(Arc::clone(&arrow_schema), arrays)
                        .map_err(|e| DataslipError::SchemaMismatch(e.to_string()))?;
                    let _ = tx.blocking_send(Ok(batch));
                }
                Ok(())
            })();
            if let Err(e) = res {
                let _ = tx.blocking_send(Err(e));
            }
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
        let conn = self.open_conn()?;
        let mut params = Vec::new();
        let where_sql = self.build_where_clause(filters, &mut params)?;
        let qt = self.quoter.quote_ident(&table.name);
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
        let sql = format!("SELECT {col_list} FROM {qt}{where_sql} ORDER BY {order_by} LIMIT 1");
        let mut stmt = conn
            .prepare(&sql)
            .map_err(|e| DataslipError::Io(e.to_string()))?;
        let mut rows = stmt
            .query(rusqlite::params_from_iter(params.iter()))
            .map_err(|e| DataslipError::Io(e.to_string()))?;
        let Some(row) = rows.next().map_err(|e| DataslipError::Io(e.to_string()))? else {
            return Err(DataslipError::DataConstraintViolation(
                "cannot fetch max watermark from empty table".into(),
            ));
        };
        let mut values = Vec::with_capacity(columns.len());
        for i in 0..columns.len() {
            let v = row
                .get_ref(i)
                .map_err(|e| DataslipError::Io(e.to_string()))?;
            let scalar = match v {
                ValueRef::Null => dataslip_core::WatermarkScalar::Null,
                ValueRef::Integer(n) => dataslip_core::WatermarkScalar::Int(n),
                ValueRef::Text(bytes) => {
                    let s = std::str::from_utf8(bytes)
                        .map_err(|e| DataslipError::EncodingViolation(e.to_string()))?;
                    dataslip_core::WatermarkScalar::Text(s.to_string())
                }
                ValueRef::Real(f) => dataslip_core::WatermarkScalar::Text(f.to_string()),
                ValueRef::Blob(_) => {
                    return Err(DataslipError::EncodingViolation(
                        "BLOB column cannot be used as watermark".into(),
                    ))
                }
            };
            values.push(scalar);
        }
        Ok(dataslip_core::WatermarkValue { values })
    }
}

#[async_trait]
impl SinkConnector for SqliteConnector {
    async fn prepare_target(
        &self,
        req: &PrepareTargetRequest,
    ) -> Result<TargetContext, DataslipError> {
        let conn = self.open_conn()?;
        let qt = self.quoter.quote_ident(&req.table.name);
        let exists: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
                [&req.table.name],
                |row| row.get(0),
            )
            .map_err(|e| DataslipError::Io(e.to_string()))?;

        let make_create_sql = |tbl_name: &str| {
            let cols = req
                .schema
                .columns
                .iter()
                .map(|c| {
                    let null_sql = if c.nullable { "" } else { " NOT NULL" };
                    format!(
                        "{} {}{}",
                        self.quoter.quote_ident(&c.name),
                        Self::sqlite_ddl_type(&c.data_type),
                        null_sql
                    )
                })
                .collect::<Vec<_>>();
            let mut defs = cols;
            if !req.primary_key.is_empty() {
                let pks = req
                    .primary_key
                    .iter()
                    .map(|p| self.quoter.quote_ident(p))
                    .collect::<Vec<_>>()
                    .join(", ");
                defs.push(format!("PRIMARY KEY ({pks})"));
            }
            format!(
                "CREATE TABLE {} ({})",
                self.quoter.quote_ident(tbl_name),
                defs.join(", ")
            )
        };

        if !exists && !req.create_if_missing {
            return Err(DataslipError::SchemaMismatch(format!(
                "target SQLite table '{}' does not exist (pass --create-table to create it)",
                req.table.name
            )));
        }

        if !exists && req.create_if_missing {
            conn.execute_batch(&make_create_sql(&req.table.name))
                .map_err(|e| DataslipError::Io(e.to_string()))?;
        }

        match req.write_mode {
            WriteMode::StagingSwap | WriteMode::Merge => {
                if req.write_mode == WriteMode::Merge && req.primary_key.is_empty() {
                    return Err(DataslipError::ConfigInvalid(
                        "Merge requires at least one primary_key column".into(),
                    ));
                }
                if req.write_mode == WriteMode::StagingSwap && exists && !req.is_resume {
                    // Reject unsafe swaps if target has outbound/inbound foreign keys or triggers
                    // unless caller explicitly opts in with allow_partial_ddl.
                    let outbound_fks: i64 = conn
                        .prepare(&format!("PRAGMA foreign_key_list({qt})"))
                        .map_err(|e| DataslipError::Io(e.to_string()))?
                        .query_map([], |_| Ok(1i64))
                        .map_err(|e| DataslipError::Io(e.to_string()))?
                        .count() as i64;
                    let inbound_fks: i64 = {
                        let mut tbl_stmt = conn
                            .prepare(
                                "SELECT name FROM sqlite_master WHERE type = 'table' AND name != ?1",
                            )
                            .map_err(|e| DataslipError::Io(e.to_string()))?;
                        let other_tables: Vec<String> = tbl_stmt
                            .query_map(rusqlite::params![req.table.name], |r| r.get::<_, String>(0))
                            .map_err(|e| DataslipError::Io(e.to_string()))?
                            .collect::<Result<Vec<_>, _>>()
                            .map_err(|e| DataslipError::Io(e.to_string()))?;
                        let mut count = 0i64;
                        for other in other_tables {
                            let qo = self.quoter.quote_ident(&other);
                            let mut fk_stmt = conn
                                .prepare(&format!("PRAGMA foreign_key_list({qo})"))
                                .map_err(|e| DataslipError::Io(e.to_string()))?;
                            let refs: Vec<String> = fk_stmt
                                .query_map([], |r| r.get::<_, String>(2))
                                .map_err(|e| DataslipError::Io(e.to_string()))?
                                .collect::<Result<Vec<_>, _>>()
                                .map_err(|e| DataslipError::Io(e.to_string()))?;
                            if refs.iter().any(|t| t == &req.table.name) {
                                count += 1;
                            }
                        }
                        count
                    };
                    let trigger_count: i64 = conn
                        .query_row(
                            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'trigger' AND tbl_name = ?1",
                            rusqlite::params![req.table.name],
                            |r| r.get(0),
                        )
                        .map_err(|e| DataslipError::Io(e.to_string()))?;
                    if (outbound_fks > 0 || inbound_fks > 0 || trigger_count > 0)
                        && !req.allow_partial_ddl
                    {
                        return Err(DataslipError::SchemaMismatch(format!(
                            "unsafe StagingSwap on SQLite table '{}': outbound_fks={outbound_fks}, inbound_fks={inbound_fks}, triggers={trigger_count} (pass --allow-partial-ddl to override)",
                            req.table.name
                        )));
                    }
                }
                let stage = req.staging_table_name.as_deref().ok_or_else(|| {
                    DataslipError::ConfigInvalid("missing staging_table_name".into())
                })?;
                if !req.is_resume {
                    let qs = self.quoter.quote_ident(stage);
                    conn.execute_batch(&format!("DROP TABLE IF EXISTS {qs};"))
                        .map_err(|e| DataslipError::Io(e.to_string()))?;
                    conn.execute_batch(&make_create_sql(stage))
                        .map_err(|e| DataslipError::Io(e.to_string()))?;
                }
            }
            WriteMode::TruncateLoad => {
                conn.execute(&format!("DELETE FROM {qt}"), [])
                    .map_err(|e| DataslipError::Io(e.to_string()))?;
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
        let target_name = ctx.staging_table_name.as_deref().unwrap_or(&ctx.table.name);
        let qt = self.quoter.quote_ident(target_name);
        let mut conn = self.open_conn()?;
        let mut rows_written = 0u64;
        let mut bytes_written = 0u64;

        while let Some(item) = stream.next().await {
            if cancel.is_cancelled() {
                return Err(DataslipError::Io("sqlite write cancelled".into()));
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
            let marks = (0..batch.num_columns())
                .map(|_| "?")
                .collect::<Vec<_>>()
                .join(", ");
            let sql = if matches!(
                ctx.write_mode,
                WriteMode::Upsert | WriteMode::StagingSwap | WriteMode::Merge
            ) && !ctx.primary_key.is_empty()
            {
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
                        format!("{qc} = excluded.{qc}")
                    })
                    .collect();
                if updates.is_empty() {
                    format!("INSERT INTO {qt} ({col_names}) VALUES ({marks}) ON CONFLICT({pks}) DO NOTHING")
                } else {
                    format!(
                        "INSERT INTO {qt} ({col_names}) VALUES ({marks}) ON CONFLICT({pks}) DO UPDATE SET {}",
                        updates.join(", ")
                    )
                }
            } else {
                format!("INSERT INTO {qt} ({col_names}) VALUES ({marks})")
            };

            let tx = conn
                .transaction()
                .map_err(|e| DataslipError::Io(e.to_string()))?;
            {
                let mut stmt = tx
                    .prepare_cached(&sql)
                    .map_err(|e| DataslipError::Io(e.to_string()))?;
                for r in 0..batch.num_rows() {
                    let mut vals = Vec::with_capacity(batch.num_columns());
                    for c in 0..batch.num_columns() {
                        vals.push(arrow_value_to_sqlite(batch.column(c).as_ref(), r)?);
                    }
                    stmt.execute(rusqlite::params_from_iter(vals.iter()))
                        .map_err(|e| DataslipError::DataConstraintViolation(e.to_string()))?;
                }
            }
            tx.commit().map_err(|e| DataslipError::Io(e.to_string()))?;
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
        let mut conn = self.open_conn()?;
        if let Some(ref stage) = ctx.staging_table_name {
            let qs = self.quoter.quote_ident(stage);
            let qt = self.quoter.quote_ident(&ctx.table.name);
            if outcome == JobOutcome::Succeeded {
                if ctx.write_mode == WriteMode::Merge {
                    let mut col_stmt = conn
                        .prepare(&format!("PRAGMA table_info({qs})"))
                        .map_err(|e| DataslipError::Io(e.to_string()))?;
                    let cols: Vec<String> = col_stmt
                        .query_map([], |r| r.get::<_, String>(1))
                        .map_err(|e| DataslipError::Io(e.to_string()))?
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|e| DataslipError::Io(e.to_string()))?;
                    drop(col_stmt);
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
                    let pks = ctx
                        .primary_key
                        .iter()
                        .map(|p| self.quoter.quote_ident(p))
                        .collect::<Vec<_>>()
                        .join(", ");
                    let updates: Vec<String> = cols
                        .iter()
                        .filter(|c| !ctx.primary_key.iter().any(|p| p == *c))
                        .map(|c| {
                            let qc = self.quoter.quote_ident(c);
                            format!("{qc} = excluded.{qc}")
                        })
                        .collect();
                    let merge_sql = if updates.is_empty() {
                        format!(
                            "INSERT INTO {qt} ({col_list}) SELECT {col_list} FROM {qs} WHERE true ON CONFLICT({pks}) DO NOTHING;"
                        )
                    } else {
                        format!(
                            "INSERT INTO {qt} ({col_list}) SELECT {col_list} FROM {qs} WHERE true ON CONFLICT({pks}) DO UPDATE SET {};",
                            updates.join(", ")
                        )
                    };
                    let tx = conn
                        .transaction()
                        .map_err(|e| DataslipError::Io(e.to_string()))?;
                    tx.execute_batch(&format!("{merge_sql} DROP TABLE IF EXISTS {qs};"))
                        .map_err(|e| DataslipError::DataConstraintViolation(e.to_string()))?;
                    tx.commit().map_err(|e| DataslipError::Io(e.to_string()))?;
                } else {
                    // Capture explicit secondary indexes (sql IS NOT NULL) so they are
                    // recreated with their exact original names inside the swap transaction.
                    let mut idx_stmt = conn
                        .prepare(
                            "SELECT sql FROM sqlite_master WHERE type = 'index' AND tbl_name = ?1 AND sql IS NOT NULL",
                        )
                        .map_err(|e| DataslipError::Io(e.to_string()))?;
                    let index_ddls: Vec<String> = idx_stmt
                        .query_map(rusqlite::params![ctx.table.name], |r| r.get::<_, String>(0))
                        .map_err(|e| DataslipError::Io(e.to_string()))?
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|e| DataslipError::Io(e.to_string()))?;
                    drop(idx_stmt);

                    let mut swap_sql =
                        format!("DROP TABLE IF EXISTS {qt}; ALTER TABLE {qs} RENAME TO {qt};");
                    for ddl in index_ddls {
                        swap_sql.push(' ');
                        swap_sql.push_str(ddl.trim_end_matches(';'));
                        swap_sql.push(';');
                    }

                    let tx = conn
                        .transaction()
                        .map_err(|e| DataslipError::Io(e.to_string()))?;
                    tx.execute_batch(&swap_sql)
                        .map_err(|e| DataslipError::Io(e.to_string()))?;
                    tx.commit().map_err(|e| DataslipError::Io(e.to_string()))?;
                }
            } else {
                conn.execute_batch(&format!("DROP TABLE IF EXISTS {qs};"))
                    .map_err(|e| DataslipError::Io(e.to_string()))?;
            }
        }
        Ok(())
    }

    fn types_compatible(&self, source: &CanonicalType, target: &CanonicalType) -> bool {
        if source == target {
            return true;
        }
        matches!(
            (source, target),
            (
                CanonicalType::Int8
                    | CanonicalType::Int16
                    | CanonicalType::Int32
                    | CanonicalType::UInt8
                    | CanonicalType::UInt16
                    | CanonicalType::UInt32
                    | CanonicalType::Boolean,
                CanonicalType::Int64,
            ) | (CanonicalType::Float32, CanonicalType::Float64)
                | (
                    CanonicalType::LargeUtf8
                        | CanonicalType::Date32
                        | CanonicalType::TimestampMicrosUtc
                        | CanonicalType::TimestampNanosUtc
                        | CanonicalType::Decimal128(_, _)
                        | CanonicalType::Json,
                    CanonicalType::Utf8,
                )
                | (CanonicalType::LargeBinary, CanonicalType::Binary)
        )
    }
}
