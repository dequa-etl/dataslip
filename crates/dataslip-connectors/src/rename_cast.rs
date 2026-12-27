//! Shared `SourceConnector` wrapper applying column renames and Arrow datatype casts.
//! Reused by both `dataslip-cli` and `dataslip-python`.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::builder::{
    BooleanBuilder, Float32Builder, Float64Builder, Int32Builder, Int64Builder, StringBuilder,
};
use arrow_array::{
    Array, ArrayRef, BooleanArray, DictionaryArray, Float32Array, Float64Array, Int16Array,
    Int32Array, Int64Array, Int8Array, LargeStringArray, RecordBatch, StringArray, UInt16Array,
    UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use dataslip_core::{
    CanonicalSchema, CanonicalType, Connector, ConnectorCapabilities, DataslipError, DialectQuoter,
    FilterPredicate, MemoryReservationHandle, PartitionSpec, ReadPartitionRequest, ReadPlanRequest,
    RecordBatchStream, SnapshotHandle, SourceConnector, TableRef, WatermarkColumn, WatermarkValue,
};
use futures::StreamExt;
use tokio_util::sync::CancellationToken;

/// Parse a user-supplied cast type string into a `CanonicalType`.
pub fn parse_cast_type(raw: &str) -> Result<CanonicalType, DataslipError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "int64" | "i64" | "bigint" | "int" | "integer" => Ok(CanonicalType::Int64),
        "int32" | "i32" => Ok(CanonicalType::Int32),
        "float64" | "f64" | "double" | "float" => Ok(CanonicalType::Float64),
        "float32" | "f32" => Ok(CanonicalType::Float32),
        "utf8" | "str" | "string" | "text" => Ok(CanonicalType::Utf8),
        "bool" | "boolean" => Ok(CanonicalType::Boolean),
        other => Err(DataslipError::ConfigInvalid(format!(
            "unsupported cast target type '{other}' (expected int64|int32|float64|float32|utf8|bool)"
        ))),
    }
}

fn canonical_type_to_arrow(t: &CanonicalType) -> DataType {
    match t {
        CanonicalType::Int64 => DataType::Int64,
        CanonicalType::Int32 => DataType::Int32,
        CanonicalType::Float64 => DataType::Float64,
        CanonicalType::Float32 => DataType::Float32,
        CanonicalType::Boolean => DataType::Boolean,
        _ => DataType::Utf8,
    }
}

fn value_as_string(col: &dyn Array, row: usize) -> Option<String> {
    if col.is_null(row) {
        return None;
    }
    macro_rules! dict_str {
        ($key_ty:ty) => {{
            let d = col.as_any().downcast_ref::<DictionaryArray<$key_ty>>()?;
            let idx = d.keys().value(row) as usize;
            value_as_string(d.values().as_ref(), idx)
        }};
    }
    match col.data_type() {
        DataType::Int8 => col
            .as_any()
            .downcast_ref::<Int8Array>()
            .map(|a| a.value(row).to_string()),
        DataType::Int16 => col
            .as_any()
            .downcast_ref::<Int16Array>()
            .map(|a| a.value(row).to_string()),
        DataType::Int32 => col
            .as_any()
            .downcast_ref::<Int32Array>()
            .map(|a| a.value(row).to_string()),
        DataType::Int64 => col
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|a| a.value(row).to_string()),
        DataType::UInt8 => col
            .as_any()
            .downcast_ref::<UInt8Array>()
            .map(|a| a.value(row).to_string()),
        DataType::UInt16 => col
            .as_any()
            .downcast_ref::<UInt16Array>()
            .map(|a| a.value(row).to_string()),
        DataType::UInt32 => col
            .as_any()
            .downcast_ref::<UInt32Array>()
            .map(|a| a.value(row).to_string()),
        DataType::UInt64 => col
            .as_any()
            .downcast_ref::<UInt64Array>()
            .map(|a| a.value(row).to_string()),
        DataType::Float32 => col
            .as_any()
            .downcast_ref::<Float32Array>()
            .map(|a| a.value(row).to_string()),
        DataType::Float64 => col
            .as_any()
            .downcast_ref::<Float64Array>()
            .map(|a| a.value(row).to_string()),
        DataType::Boolean => col
            .as_any()
            .downcast_ref::<BooleanArray>()
            .map(|a| a.value(row).to_string()),
        DataType::Utf8 => col
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|a| a.value(row).to_string()),
        DataType::LargeUtf8 => col
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .map(|a| a.value(row).to_string()),
        DataType::Dictionary(k, _) => match k.as_ref() {
            DataType::Int8 => dict_str!(arrow_array::types::Int8Type),
            DataType::Int16 => dict_str!(arrow_array::types::Int16Type),
            DataType::Int32 => dict_str!(arrow_array::types::Int32Type),
            DataType::Int64 => dict_str!(arrow_array::types::Int64Type),
            DataType::UInt8 => dict_str!(arrow_array::types::UInt8Type),
            DataType::UInt16 => dict_str!(arrow_array::types::UInt16Type),
            DataType::UInt32 => dict_str!(arrow_array::types::UInt32Type),
            DataType::UInt64 => dict_str!(arrow_array::types::UInt64Type),
            _ => None,
        },
        _ => None,
    }
}

fn cast_arrow_array(
    col: &ArrayRef,
    col_name: &str,
    target: &CanonicalType,
) -> Result<ArrayRef, DataslipError> {
    let n = col.len();
    match target {
        CanonicalType::Int64 => {
            let mut b = Int64Builder::with_capacity(n);
            for i in 0..n {
                match value_as_string(col.as_ref(), i) {
                    None => b.append_null(),
                    Some(s) => {
                        let t = s.trim();
                        if t.is_empty() {
                            b.append_null();
                        } else if let Ok(v) = t.parse::<i64>() {
                            b.append_value(v);
                        } else if let Ok(f) = t.parse::<f64>() {
                            if !f.is_finite() {
                                return Err(DataslipError::SchemaMismatch(format!(
                                    "cannot cast column '{col_name}' non-finite value '{t}' to Int64"
                                )));
                            }
                            b.append_value(f as i64);
                        } else {
                            return Err(DataslipError::SchemaMismatch(format!(
                                "cannot cast column '{col_name}' value '{t}' to Int64"
                            )));
                        }
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        CanonicalType::Int32 => {
            let mut b = Int32Builder::with_capacity(n);
            for i in 0..n {
                match value_as_string(col.as_ref(), i) {
                    None => b.append_null(),
                    Some(s) => {
                        let t = s.trim();
                        if t.is_empty() {
                            b.append_null();
                        } else if let Ok(v) = t.parse::<i32>() {
                            b.append_value(v);
                        } else if let Ok(f) = t.parse::<f64>() {
                            if !f.is_finite() {
                                return Err(DataslipError::SchemaMismatch(format!(
                                    "cannot cast column '{col_name}' non-finite value '{t}' to Int32"
                                )));
                            }
                            b.append_value(f as i32);
                        } else {
                            return Err(DataslipError::SchemaMismatch(format!(
                                "cannot cast column '{col_name}' value '{t}' to Int32"
                            )));
                        }
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        CanonicalType::Float64 => {
            let mut b = Float64Builder::with_capacity(n);
            for i in 0..n {
                match value_as_string(col.as_ref(), i) {
                    None => b.append_null(),
                    Some(s) => {
                        let t = s.trim();
                        if t.is_empty() {
                            b.append_null();
                        } else if let Ok(v) = t.parse::<f64>() {
                            b.append_value(v);
                        } else {
                            return Err(DataslipError::SchemaMismatch(format!(
                                "cannot cast column '{col_name}' value '{t}' to Float64"
                            )));
                        }
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        CanonicalType::Float32 => {
            let mut b = Float32Builder::with_capacity(n);
            for i in 0..n {
                match value_as_string(col.as_ref(), i) {
                    None => b.append_null(),
                    Some(s) => {
                        let t = s.trim();
                        if t.is_empty() {
                            b.append_null();
                        } else if let Ok(v) = t.parse::<f32>() {
                            b.append_value(v);
                        } else {
                            return Err(DataslipError::SchemaMismatch(format!(
                                "cannot cast column '{col_name}' value '{t}' to Float32"
                            )));
                        }
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        CanonicalType::Boolean => {
            let mut b = BooleanBuilder::with_capacity(n);
            for i in 0..n {
                match value_as_string(col.as_ref(), i) {
                    None => b.append_null(),
                    Some(s) => match s.trim().to_ascii_lowercase().as_str() {
                        "" => b.append_null(),
                        "true" | "1" | "yes" | "y" | "t" => b.append_value(true),
                        "false" | "0" | "no" | "n" | "f" => b.append_value(false),
                        other => {
                            return Err(DataslipError::SchemaMismatch(format!(
                                "cannot cast column '{col_name}' value '{other}' to Boolean"
                            )));
                        }
                    },
                }
            }
            Ok(Arc::new(b.finish()))
        }
        _ => {
            let mut b = StringBuilder::new();
            for i in 0..n {
                match value_as_string(col.as_ref(), i) {
                    None => b.append_null(),
                    Some(s) => b.append_value(s),
                }
            }
            Ok(Arc::new(b.finish()))
        }
    }
}

/// Wraps any `SourceConnector` to apply per-column renames and datatype casts
/// on both `describe_table` and streamed `RecordBatch`es (zero-copy for untouched columns).
pub struct RenameCastSource {
    pub inner: Arc<dyn SourceConnector>,
    pub rename: BTreeMap<String, String>,
    pub cast: BTreeMap<String, CanonicalType>,
}

impl RenameCastSource {
    pub fn new(
        inner: Arc<dyn SourceConnector>,
        rename: BTreeMap<String, String>,
        cast: BTreeMap<String, CanonicalType>,
    ) -> Self {
        Self {
            inner,
            rename,
            cast,
        }
    }
}

#[async_trait]
impl Connector for RenameCastSource {
    fn id(&self) -> &str {
        self.inner.id()
    }

    fn quoter(&self) -> &dyn DialectQuoter {
        self.inner.quoter()
    }

    fn capabilities(&self) -> &ConnectorCapabilities {
        self.inner.capabilities()
    }

    async fn health_check(&self) -> Result<(), DataslipError> {
        self.inner.health_check().await
    }

    async fn describe_table(&self, table: &TableRef) -> Result<CanonicalSchema, DataslipError> {
        let mut schema = self.inner.describe_table(table).await?;
        for col in &mut schema.columns {
            let orig = col.name.clone();
            let new_name = self
                .rename
                .get(&orig)
                .cloned()
                .unwrap_or_else(|| orig.clone());
            if let Some(target_ty) = self.cast.get(&orig).or_else(|| self.cast.get(&new_name)) {
                col.data_type = target_ty.clone();
            }
            col.name = new_name;
        }
        Ok(schema)
    }

    async fn close(&self) -> Result<(), DataslipError> {
        self.inner.close().await
    }
}

#[async_trait]
impl SourceConnector for RenameCastSource {
    async fn begin_snapshot(
        &self,
        table: &TableRef,
    ) -> Result<Option<SnapshotHandle>, DataslipError> {
        self.inner.begin_snapshot(table).await
    }

    async fn end_snapshot(&self, snapshot: SnapshotHandle) -> Result<(), DataslipError> {
        self.inner.end_snapshot(snapshot).await
    }

    async fn plan_partitions(
        &self,
        req: &ReadPlanRequest,
    ) -> Result<Vec<PartitionSpec>, DataslipError> {
        self.inner.plan_partitions(req).await
    }

    async fn read_partition(
        &self,
        req: &ReadPartitionRequest,
        snapshot: Option<&SnapshotHandle>,
        mem: MemoryReservationHandle,
        cancel: CancellationToken,
    ) -> Result<RecordBatchStream, DataslipError> {
        let mut inner_req = req.clone();
        if !self.rename.is_empty() && !inner_req.columns.is_empty() {
            let rev: BTreeMap<&str, &str> = self
                .rename
                .iter()
                .map(|(k, v)| (v.as_str(), k.as_str()))
                .collect();
            inner_req.columns = inner_req
                .columns
                .iter()
                .map(|c| {
                    rev.get(c.as_str())
                        .copied()
                        .unwrap_or(c.as_str())
                        .to_string()
                })
                .collect();
        }
        let inner_stream = self
            .inner
            .read_partition(&inner_req, snapshot, mem, cancel)
            .await?;
        let rename = self.rename.clone();
        let cast = self.cast.clone();
        let mapped = inner_stream.map(move |item| {
            let batch = item?;
            let old_schema = batch.schema();
            let mut new_fields = Vec::with_capacity(batch.num_columns());
            let mut new_cols = Vec::with_capacity(batch.num_columns());
            for (i, field) in old_schema.fields().iter().enumerate() {
                let orig_name = field.name().as_str();
                let new_name = rename
                    .get(orig_name)
                    .map(|s| s.as_str())
                    .unwrap_or(orig_name);
                let col = batch.column(i);
                if let Some(target_ty) = cast.get(orig_name).or_else(|| cast.get(new_name)) {
                    let casted = cast_arrow_array(col, orig_name, target_ty)?;
                    new_fields.push(Field::new(
                        new_name,
                        canonical_type_to_arrow(target_ty),
                        field.is_nullable(),
                    ));
                    new_cols.push(casted);
                } else {
                    new_fields.push(Field::new(
                        new_name,
                        field.data_type().clone(),
                        field.is_nullable(),
                    ));
                    new_cols.push(Arc::clone(col));
                }
            }
            RecordBatch::try_new(Arc::new(Schema::new(new_fields)), new_cols)
                .map_err(|e| DataslipError::SchemaMismatch(e.to_string()))
        });
        Ok(Box::pin(mapped))
    }

    async fn fetch_max_watermark(
        &self,
        table: &TableRef,
        columns: &[WatermarkColumn],
        filters: &[FilterPredicate],
    ) -> Result<WatermarkValue, DataslipError> {
        self.inner
            .fetch_max_watermark(table, columns, filters)
            .await
    }
}
