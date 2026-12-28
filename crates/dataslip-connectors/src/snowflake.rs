use std::sync::Arc;
use std::time::Instant;

use arrow_array::RecordBatch;
use async_trait::async_trait;
use futures::StreamExt;
use serde_json;
use snowflake_connector::SnowflakeConnector as SfConnector;
use tokio_util::sync::CancellationToken;

use dataslip_core::{
    CanonicalColumn, CanonicalSchema, CanonicalType, Connector, ConnectorCapabilities,
    DataslipError, DialectQuoter, FilterPredicate, JobOutcome, MemoryReservationHandle,
    PartitionBounds, PartitionSpec, PrepareTargetRequest, ReadPartitionRequest, ReadPlanRequest,
    RecordBatchStream, SchemaEvolutionPolicy, SinkConnector, SourceConnector, TableRef,
    TargetContext, TransactionLevel, WatermarkColumn, WatermarkValue, WriteMode, WriteStats,
};

/// Snowflake connector backed by the `snowflake-connector` crate (SQL API).
///
/// Accepts a connection URL such as:
/// `snowflake://user@account/database?public_key=...&private_key=...&warehouse=...&role=...`
///
/// Authentication uses Snowflake key-pair JWT authentication. The `public_key`
/// and `private_key` query parameters should contain the PEM-encoded keys.
pub struct SnowflakeConnector {
    id: String,
    user: String,
    account: String,
    database: String,
    public_key: String,
    private_key: String,
    quoter: SnowflakeQuoter,
    caps: ConnectorCapabilities,
}

struct SnowflakeQuoter;

impl DialectQuoter for SnowflakeQuoter {
    fn quote_ident(&self, ident: &str) -> String {
        format!("\"{}\"", ident.replace('"', "\"\""))
    }

    fn placeholder(&self, _index: usize) -> String {
        "?".to_string()
    }
}

impl SnowflakeConnector {
    pub fn new(id: impl Into<String>, url: impl Into<String>) -> Result<Self, DataslipError> {
        let url = url.into();
        let parsed = parse_snowflake_url(&url)?;
        Ok(Self {
            id: id.into(),
            user: parsed.user,
            account: parsed.account,
            database: parsed.database,
            public_key: parsed.public_key,
            private_key: parsed.private_key,
            quoter: SnowflakeQuoter,
            caps: ConnectorCapabilities {
                bulk_read: true,
                bulk_write: true,
                streaming_read: true,
                arrow_native_wire: false,
                durable_time_travel: false,
                persistent_staging: false,
                transactions: TransactionLevel::None,
                supported_write_modes: vec![
                    WriteMode::Append,
                    WriteMode::TruncateLoad,
                    WriteMode::Merge,
                ],
                supported_schema_policies: vec![
                    SchemaEvolutionPolicy::Strict,
                    SchemaEvolutionPolicy::IgnoreExtraSource,
                ],
                range_partitioning: false,
                row_count_verification: true,
                max_recommended_parallelism: 1,
            },
        })
    }

    async fn connect(&self) -> Result<SfConnector, DataslipError> {
        SfConnector::try_new(
            &self.public_key,
            &self.private_key,
            &self.account,
            &self.account,
            &self.user,
        )
        .map_err(|e| DataslipError::ConfigInvalid(format!("snowflake connect: {e}")))
    }

    /// Map a Snowflake column type string to a CanonicalType.
    fn map_snowflake_type(decl: &str) -> CanonicalType {
        let u = decl.to_ascii_uppercase();
        if u.contains("BIGINT") || u.contains("INT") {
            CanonicalType::Int64
        } else if u.contains("DECIMAL") || u.contains("NUMERIC") || u.contains("NUMBER") {
            CanonicalType::Decimal128(38, 10)
        } else if u.contains("FLOAT") || u.contains("DOUBLE") || u.contains("REAL") {
            CanonicalType::Float64
        } else if u.contains("BOOLEAN") || u.contains("BOOL") {
            CanonicalType::Boolean
        } else if u.contains("DATE")
            || u.contains("DATETIME")
            || u.contains("TIMESTAMP")
            || u.contains("TIME")
        {
            CanonicalType::TimestampMicrosUtc
        } else if u.contains("BINARY") || u.contains("VARBINARY") {
            CanonicalType::Binary
        } else if u.contains("VARCHAR")
            || u.contains("CHAR")
            || u.contains("TEXT")
            || u.contains("STRING")
        {
            CanonicalType::Utf8
        } else if u.contains("OBJECT") || u.contains("VARIANT") || u.contains("JSON") {
            CanonicalType::Json
        } else {
            CanonicalType::Utf8
        }
    }

    /// Map a CanonicalType to a Snowflake DDL type string.
    fn snowflake_ddl_type(t: &CanonicalType) -> &'static str {
        match t {
            CanonicalType::Int8 => "NUMBER(3,0)",
            CanonicalType::Int16 => "NUMBER(5,0)",
            CanonicalType::Int32 | CanonicalType::UInt8 | CanonicalType::UInt16 => "NUMBER(10,0)",
            CanonicalType::Int64 | CanonicalType::UInt32 | CanonicalType::UInt64 => "NUMBER(19,0)",
            CanonicalType::Float32 => "FLOAT",
            CanonicalType::Float64 => "FLOAT",
            CanonicalType::Decimal128(_, _) | CanonicalType::Decimal256(_, _) => "NUMBER(38,10)",
            CanonicalType::DecimalString => "VARCHAR(255)",
            CanonicalType::Boolean => "BOOLEAN",
            CanonicalType::Utf8 | CanonicalType::LargeUtf8 => "VARCHAR(16777216)",
            CanonicalType::Json => "VARIANT",
            CanonicalType::Binary | CanonicalType::LargeBinary => "BINARY",
            CanonicalType::Uuid => "VARCHAR(36)",
            CanonicalType::Date32 => "DATE",
            CanonicalType::TimestampMicrosUtc | CanonicalType::TimestampNanosUtc => "TIMESTAMP_NTZ",
            CanonicalType::Time64Micros => "TIME",
        }
    }

    async fn execute_sql(
        &self,
        sql: &str,
    ) -> Result<snowflake_connector::SnowflakeSQLResponse, DataslipError> {
        let sf = self.connect().await?;
        let text = sf
            .execute(&self.database)
            .sql(sql)
            .text()
            .await
            .map_err(|e| DataslipError::TransientNetwork(format!("snowflake query: {e}")))?;
        let response: snowflake_connector::SnowflakeSQLResponse = serde_json::from_str(&text)
            .map_err(|e| DataslipError::SchemaMismatch(e.to_string()))?;
        Ok(response)
    }
}

#[derive(Debug)]
struct SnowflakeUrlParts {
    user: String,
    account: String,
    database: String,
    public_key: String,
    private_key: String,
}

fn parse_snowflake_url(url: &str) -> Result<SnowflakeUrlParts, DataslipError> {
    let url = url.strip_prefix("snowflake://").ok_or_else(|| {
        DataslipError::ConfigInvalid(format!(
            "invalid Snowflake URL (expected snowflake:// scheme): {url}"
        ))
    })?;

    // Split off query string
    let (base, query) = match url.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (url, None),
    };

    // Split user@account/database
    let (user_part, rest) = base.split_once('@').ok_or_else(|| {
        DataslipError::ConfigInvalid(format!(
            "invalid Snowflake URL (expected user@account/database): {url}"
        ))
    })?;

    let (account_part, database) = rest.split_once('/').ok_or_else(|| {
        DataslipError::ConfigInvalid(format!("invalid Snowflake URL (missing /database): {url}"))
    })?;

    // Parse query parameters
    let mut public_key = String::new();
    let mut private_key = String::new();

    if let Some(q) = query {
        for pair in q.split('&').filter(|s| !s.is_empty()) {
            if let Some((k, v)) = pair.split_once('=') {
                match k {
                    "public_key" => public_key = v.to_string(),
                    "private_key" => private_key = v.to_string(),
                    _ => {}
                }
            }
        }
    }

    if public_key.is_empty() || private_key.is_empty() {
        return Err(DataslipError::ConfigInvalid(
            "Snowflake URL requires public_key and private_key query parameters".into(),
        ));
    }

    Ok(SnowflakeUrlParts {
        user: user_part.to_string(),
        account: account_part.to_string(),
        database: database.to_string(),
        public_key,
        private_key,
    })
}

#[async_trait]
impl Connector for SnowflakeConnector {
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
        self.execute_sql("SELECT 1").await?;
        Ok(())
    }

    async fn describe_table(&self, table: &TableRef) -> Result<CanonicalSchema, DataslipError> {
        let schema = table.schema.as_deref().unwrap_or("PUBLIC");
        let qname = self.quoter.quote_ident(&table.name);
        let qschema = self.quoter.quote_ident(schema);
        let sql = format!(
            "SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = {qschema} AND TABLE_NAME = {qname} \
             ORDER BY ORDINAL_POSITION"
        );
        let response = self.execute_sql(&sql).await?;
        let mut columns = Vec::new();
        for row in &response.data {
            if row.len() < 3 {
                continue;
            }
            let col_name = row[0].clone();
            let data_type = row[1].clone();
            let nullable = row[2].eq_ignore_ascii_case("YES");
            columns.push(CanonicalColumn {
                name: col_name,
                data_type: Self::map_snowflake_type(&data_type),
                nullable,
                is_primary_key: false,
            });
        }
        Ok(CanonicalSchema { columns })
    }

    async fn close(&self) -> Result<(), DataslipError> {
        Ok(())
    }
}

#[async_trait]
impl SourceConnector for SnowflakeConnector {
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
        req: &ReadPartitionRequest,
        _snapshot: Option<&dataslip_core::SnapshotHandle>,
        _mem: MemoryReservationHandle,
        cancel: CancellationToken,
    ) -> Result<RecordBatchStream, DataslipError> {
        let user = self.user.clone();
        let account = self.account.clone();
        let database = self.database.clone();
        let public_key = self.public_key.clone();
        let private_key = self.private_key.clone();
        let table = req.table.name.clone();
        let schema = req
            .table
            .schema
            .clone()
            .unwrap_or_else(|| "PUBLIC".to_string());
        let columns = req.columns.clone();
        let batch_rows = req.batch_target_rows.max(1);
        let row_limit = req.row_limit;
        let offset = req.offset;
        let filters = req.filters.clone();
        let (tx, rx) = tokio::sync::mpsc::channel(4);

        tokio::spawn(async move {
            let sf =
                match SfConnector::try_new(&public_key, &private_key, &account, &account, &user) {
                    Ok(sf) => sf,
                    Err(e) => {
                        let _ = tx.blocking_send(Err(DataslipError::ConfigInvalid(format!(
                            "snowflake connect: {e}"
                        ))));
                        return;
                    }
                };

            let qtable = format!("\"{}\"", table);
            let qschema = format!("\"{}\"", schema);
            let col_list = if columns.is_empty() {
                "*".to_string()
            } else {
                columns
                    .iter()
                    .map(|c| format!("\"{}\"", c))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            let mut sql = format!("SELECT {col_list} FROM {qschema}.{qtable}");
            if !filters.is_empty() {
                let conditions: String = filters
                    .iter()
                    .map(|f| {
                        let qcol = format!("\"{}\"", f.column);
                        let val = match &f.value {
                            Some(v) => snowflake_value_to_sql_literal(v),
                            None => "NULL".to_string(),
                        };
                        match f.op {
                            dataslip_core::FilterOp::Eq => format!("{qcol} = {val}"),
                            dataslip_core::FilterOp::Ne => format!("{qcol} <> {val}"),
                            dataslip_core::FilterOp::Lt => format!("{qcol} < {val}"),
                            dataslip_core::FilterOp::Lte => format!("{qcol} <= {val}"),
                            dataslip_core::FilterOp::Gt => format!("{qcol} > {val}"),
                            dataslip_core::FilterOp::Gte => format!("{qcol} >= {val}"),
                            dataslip_core::FilterOp::In => format!("{qcol} IN ({val})"),
                            dataslip_core::FilterOp::IsNull => format!("{qcol} IS NULL"),
                            dataslip_core::FilterOp::IsNotNull => {
                                format!("{qcol} IS NOT NULL")
                            }
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(" AND ");
                sql.push_str(&format!(" WHERE {conditions}"));
            }
            sql.push_str(&format!(" LIMIT {batch_rows}"));
            if offset > 0 {
                sql.push_str(&format!(" OFFSET {offset}"));
            }

            let response = match sf.execute(&database).sql(&sql).text().await {
                Ok(t) => {
                    match serde_json::from_str::<snowflake_connector::SnowflakeSQLResponse>(&t) {
                        Ok(r) => r,
                        Err(e) => {
                            let _ =
                                tx.blocking_send(Err(DataslipError::SchemaMismatch(e.to_string())));
                            return;
                        }
                    }
                }
                Err(e) => {
                    let _ = tx.blocking_send(Err(DataslipError::TransientNetwork(format!(
                        "snowflake query: {e}"
                    ))));
                    return;
                }
            };

            let row_types = &response.result_set_meta_data.row_type;
            for (idx, row) in response.data.iter().enumerate() {
                if cancel.is_cancelled() {
                    let _ =
                        tx.blocking_send(Err(DataslipError::Io("snowflake read cancelled".into())));
                    return;
                }
                let batch = match snowflake_row_to_batch(row, row_types, &columns) {
                    Ok(b) => b,
                    Err(e) => {
                        let _ = tx.blocking_send(Err(e));
                        return;
                    }
                };
                let emitted = idx as u64 + 1;
                if tx.blocking_send(Ok(batch)).is_err() {
                    return;
                }
                if row_limit.is_some_and(|l| emitted >= l) {
                    break;
                }
            }
        });

        let stream = futures::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        Ok(Box::pin(stream))
    }

    async fn fetch_max_watermark(
        &self,
        _table: &TableRef,
        _columns: &[WatermarkColumn],
        _filters: &[FilterPredicate],
    ) -> Result<WatermarkValue, DataslipError> {
        Err(DataslipError::CapabilityUnsupported(
            "Snowflake watermark extraction arrives in Milestone 3".into(),
        ))
    }
}

#[async_trait]
impl SinkConnector for SnowflakeConnector {
    async fn prepare_target(
        &self,
        req: &PrepareTargetRequest,
    ) -> Result<TargetContext, DataslipError> {
        let _sf = self.connect().await?;
        let qname = self.quoter.quote_ident(&req.table.name);
        let qschema = self
            .quoter
            .quote_ident(req.table.schema.as_deref().unwrap_or("PUBLIC"));

        if req.create_if_missing {
            let col_defs: String = req
                .schema
                .columns
                .iter()
                .map(|c| {
                    let qc = self.quoter.quote_ident(&c.name);
                    let ddl = Self::snowflake_ddl_type(&c.data_type);
                    let null = if c.nullable { "NULL" } else { "NOT NULL" };
                    format!("{qc} {ddl} {null}")
                })
                .collect::<Vec<_>>()
                .join(", ");
            let pk_clause = if !req.primary_key.is_empty() {
                let pks: String = req
                    .primary_key
                    .iter()
                    .map(|p| self.quoter.quote_ident(p))
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(", PRIMARY KEY ({pks})")
            } else {
                String::new()
            };
            let sql =
                format!("CREATE TABLE IF NOT EXISTS {qschema}.{qname} ({col_defs}{pk_clause})");
            self.execute_sql(&sql).await?;
        }

        if req.write_mode == WriteMode::TruncateLoad {
            self.execute_sql(&format!("TRUNCATE TABLE {qschema}.{qname}"))
                .await?;
        }

        Ok(TargetContext {
            table: req.table.clone(),
            staging_table_name: None,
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
        let mut rows_written = 0u64;
        let mut bytes_written = 0u64;

        let qname = self.quoter.quote_ident(&ctx.table.name);
        let qschema = self
            .quoter
            .quote_ident(ctx.table.schema.as_deref().unwrap_or("PUBLIC"));

        while let Some(item) = stream.next().await {
            if cancel.is_cancelled() {
                return Err(DataslipError::Io("snowflake write cancelled".into()));
            }
            let batch = item?;
            let schema = batch.schema();
            let col_names: Vec<String> = schema
                .fields()
                .iter()
                .map(|f| f.name().to_string())
                .collect();
            let qcols: String = col_names
                .iter()
                .map(|c| self.quoter.quote_ident(c))
                .collect::<Vec<_>>()
                .join(", ");

            for r in 0..batch.num_rows() {
                let mut values: Vec<String> = Vec::with_capacity(batch.num_columns());
                for c in 0..batch.num_columns() {
                    let col = batch.column(c);
                    if col.is_null(r) {
                        values.push("NULL".to_string());
                        continue;
                    }
                    let s = match col.data_type() {
                        arrow_schema::DataType::Int64 => {
                            let a = col
                                .as_any()
                                .downcast_ref::<arrow_array::Int64Array>()
                                .unwrap();
                            a.value(r).to_string()
                        }
                        arrow_schema::DataType::Int32 => {
                            let a = col
                                .as_any()
                                .downcast_ref::<arrow_array::Int32Array>()
                                .unwrap();
                            a.value(r).to_string()
                        }
                        arrow_schema::DataType::Int16 => {
                            let a = col
                                .as_any()
                                .downcast_ref::<arrow_array::Int16Array>()
                                .unwrap();
                            a.value(r).to_string()
                        }
                        arrow_schema::DataType::Float64 => {
                            let a = col
                                .as_any()
                                .downcast_ref::<arrow_array::Float64Array>()
                                .unwrap();
                            a.value(r).to_string()
                        }
                        arrow_schema::DataType::Float32 => {
                            let a = col
                                .as_any()
                                .downcast_ref::<arrow_array::Float32Array>()
                                .unwrap();
                            a.value(r).to_string()
                        }
                        arrow_schema::DataType::Utf8 => {
                            let a = col
                                .as_any()
                                .downcast_ref::<arrow_array::StringArray>()
                                .unwrap();
                            format!("'{}'", a.value(r).replace('\'', "''"))
                        }
                        arrow_schema::DataType::Boolean => {
                            let a = col
                                .as_any()
                                .downcast_ref::<arrow_array::BooleanArray>()
                                .unwrap();
                            if a.value(r) {
                                "TRUE".to_string()
                            } else {
                                "FALSE".to_string()
                            }
                        }
                        _ => {
                            let s = col
                                .as_any()
                                .downcast_ref::<arrow_array::StringArray>()
                                .map(|a| a.value(r).to_string())
                                .unwrap_or_default();
                            format!("'{}'", s.replace('\'', "''"))
                        }
                    };
                    values.push(s);
                }
                let vals = values.join(", ");
                let sql = format!("INSERT INTO {qschema}.{qname} ({qcols}) VALUES ({vals})");
                self.execute_sql(&sql).await.map_err(|e| {
                    DataslipError::DataConstraintViolation(format!("snowflake insert: {e}"))
                })?;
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
        _ctx: &TargetContext,
        _outcome: JobOutcome,
    ) -> Result<(), DataslipError> {
        Ok(())
    }

    fn replaces_schema_on_truncate(&self) -> bool {
        true
    }

    fn is_untyped_file_sink(&self) -> bool {
        false
    }
}

fn snowflake_value_to_sql_literal(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::String(s) => format!("'{}'", s.replace('\'', "''")),
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::Bool(b) => if *b { "TRUE" } else { "FALSE" }.to_string(),
        serde_json::Value::Null => "NULL".to_string(),
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => {
            format!("'{}'", v.to_string().replace('\'', "''"))
        }
    }
}

fn snowflake_row_to_batch(
    row: &[String],
    _row_types: &[snowflake_connector::RowType],
    columns: &[String],
) -> Result<RecordBatch, DataslipError> {
    let schema_fields: Vec<arrow_schema::Field> = columns
        .iter()
        .map(|c| arrow_schema::Field::new(c, arrow_schema::DataType::Utf8, true))
        .collect();
    let schema = Arc::new(arrow_schema::Schema::new(schema_fields));
    let mut builders: Vec<arrow_array::builder::StringBuilder> = columns
        .iter()
        .map(|_| arrow_array::builder::StringBuilder::with_capacity(1, 16))
        .collect();

    for (i, c) in columns.iter().enumerate() {
        let _ = c;
        let val = row.get(i).cloned();
        builders[i].append_option(val.as_deref());
    }

    let arrays: Vec<Arc<dyn arrow_array::Array>> = builders
        .into_iter()
        .map(|mut b| Arc::new(b.finish()) as Arc<dyn arrow_array::Array>)
        .collect();
    let batch = arrow_array::RecordBatch::try_new(schema, arrays)
        .map_err(|e| DataslipError::SchemaMismatch(e.to_string()))?;
    Ok(batch)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_snowflake_type_mapping() {
        assert_eq!(
            SnowflakeConnector::map_snowflake_type("INT"),
            CanonicalType::Int64
        );
        assert_eq!(
            SnowflakeConnector::map_snowflake_type("BIGINT"),
            CanonicalType::Int64
        );
        assert_eq!(
            SnowflakeConnector::map_snowflake_type("VARCHAR"),
            CanonicalType::Utf8
        );
        assert_eq!(
            SnowflakeConnector::map_snowflake_type("TEXT"),
            CanonicalType::Utf8
        );
        assert_eq!(
            SnowflakeConnector::map_snowflake_type("FLOAT"),
            CanonicalType::Float64
        );
        assert_eq!(
            SnowflakeConnector::map_snowflake_type("BOOLEAN"),
            CanonicalType::Boolean
        );
        assert_eq!(
            SnowflakeConnector::map_snowflake_type("VARIANT"),
            CanonicalType::Json
        );
    }

    #[test]
    fn test_snowflake_ddl_type() {
        assert_eq!(
            SnowflakeConnector::snowflake_ddl_type(&CanonicalType::Int64),
            "NUMBER(19,0)"
        );
        assert_eq!(
            SnowflakeConnector::snowflake_ddl_type(&CanonicalType::Utf8),
            "VARCHAR(16777216)"
        );
        assert_eq!(
            SnowflakeConnector::snowflake_ddl_type(&CanonicalType::Float64),
            "FLOAT"
        );
    }
}
