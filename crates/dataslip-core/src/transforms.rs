use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{
    Array, Int64Array, RecordBatch, TimestampMicrosecondArray, TimestampNanosecondArray,
};
use arrow_schema::{Field, Schema};
use serde::{Deserialize, Serialize};

use crate::error::DataslipError;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpochTransformSpec {
    pub target_name: Option<String>,
    pub from: EpochUnit,
    pub to: EpochTarget,
}

/// Apply configured per-column Arrow transforms (and optional renames) to a `RecordBatch`.
/// Leaves unconfigured columns untouched (zero buffer copy).
pub fn apply_batch_transforms(
    batch: &RecordBatch,
    transforms: &BTreeMap<String, EpochTransformSpec>,
) -> Result<RecordBatch, DataslipError> {
    if transforms.is_empty() {
        return Ok(batch.clone());
    }
    let old_schema = batch.schema();
    let mut new_fields = Vec::with_capacity(batch.num_columns());
    let mut new_cols = Vec::with_capacity(batch.num_columns());

    for (i, field) in old_schema.fields().iter().enumerate() {
        let col = batch.column(i);
        if let Some(spec) = transforms.get(field.name()) {
            let ints = col.as_any().downcast_ref::<Int64Array>().ok_or_else(|| {
                DataslipError::SchemaMismatch(format!(
                    "epoch transform on '{}' requires Int64 source column, found {:?}",
                    field.name(),
                    field.data_type()
                ))
            })?;
            let converted = convert_epoch_array(ints, spec.from, spec.to)?;
            let out_name = spec
                .target_name
                .clone()
                .unwrap_or_else(|| field.name().clone());
            new_fields.push(Field::new(
                out_name,
                converted.data_type().clone(),
                field.is_nullable(),
            ));
            new_cols.push(converted);
        } else {
            new_fields.push(field.as_ref().clone());
            new_cols.push(Arc::clone(col));
        }
    }

    let new_schema = Arc::new(Schema::new(new_fields));
    RecordBatch::try_new(new_schema, new_cols)
        .map_err(|e| DataslipError::SchemaMismatch(e.to_string()))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EpochUnit {
    Seconds,
    Millis,
    Micros,
    Nanos,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EpochTarget {
    TimestampMicrosUtc,
    TimestampNanosUtc,
}

/// Validates transforms against `schema` (existence, `Int64` source type, no
/// duplicate target column collisions) and returns the resulting post-transform
/// `CanonicalSchema` to pass to `SinkConnector::prepare_target`.
pub fn resolve_transformed_schema(
    schema: &crate::schema::CanonicalSchema,
    transforms: &BTreeMap<String, EpochTransformSpec>,
) -> Result<crate::schema::CanonicalSchema, DataslipError> {
    if transforms.is_empty() {
        return Ok(schema.clone());
    }
    for src_name in transforms.keys() {
        let col = schema
            .columns
            .iter()
            .find(|c| &c.name == src_name)
            .ok_or_else(|| {
                DataslipError::ConfigInvalid(format!(
                    "transform source column '{src_name}' does not exist in projected schema"
                ))
            })?;
        if col.data_type != crate::schema::CanonicalType::Int64 {
            return Err(DataslipError::SchemaMismatch(format!(
                "epoch transform on '{src_name}' requires Int64 source column, found {:?}",
                col.data_type
            )));
        }
    }

    let mut out_cols = Vec::with_capacity(schema.columns.len());
    let mut seen_names = std::collections::HashSet::with_capacity(schema.columns.len());
    for col in &schema.columns {
        let mut next = col.clone();
        if let Some(spec) = transforms.get(&col.name) {
            if let Some(ref target_name) = spec.target_name {
                next.name = target_name.clone();
            }
            next.data_type = match spec.to {
                EpochTarget::TimestampMicrosUtc => crate::schema::CanonicalType::TimestampMicrosUtc,
                EpochTarget::TimestampNanosUtc => crate::schema::CanonicalType::TimestampNanosUtc,
            };
        }
        if !seen_names.insert(next.name.clone()) {
            return Err(DataslipError::SchemaMismatch(format!(
                "transform produces duplicate target column name '{}'",
                next.name
            )));
        }
        out_cols.push(next);
    }

    Ok(crate::schema::CanonicalSchema { columns: out_cols })
}

/// Validates that Phase 1 does not transform pushdown key/watermark/delete/split columns.
pub fn validate_transform_target_column(
    column: &str,
    protected_columns: &[String],
) -> Result<(), DataslipError> {
    if protected_columns.iter().any(|p| p == column) {
        return Err(DataslipError::ConfigInvalid(format!(
            "cannot apply schema.transforms to protected column '{column}' in Phase 1"
        )));
    }
    Ok(())
}

/// Vectorized conversion of an Arrow `Int64Array` epoch column to UTC timestamp
/// using checked arithmetic (fails loudly on overflow rather than wrapping).
pub fn convert_epoch_array(
    input: &Int64Array,
    unit: EpochUnit,
    target: EpochTarget,
) -> Result<Arc<dyn Array>, DataslipError> {
    match target {
        EpochTarget::TimestampMicrosUtc => {
            let mut out = Vec::with_capacity(input.len());
            for i in 0..input.len() {
                if input.is_null(i) {
                    out.push(None);
                } else {
                    let v = input.value(i);
                    let micros = match unit {
                        EpochUnit::Seconds => v.checked_mul(1_000_000),
                        EpochUnit::Millis => v.checked_mul(1_000),
                        EpochUnit::Micros => Some(v),
                        EpochUnit::Nanos => Some(v / 1_000),
                    }
                    .ok_or_else(|| {
                        DataslipError::DataConstraintViolation(format!(
                            "epoch value {v} ({unit:?}) overflows Timestamp(Microsecond, UTC)"
                        ))
                    })?;
                    out.push(Some(micros));
                }
            }
            Ok(Arc::new(
                TimestampMicrosecondArray::from(out).with_timezone("UTC"),
            ))
        }
        EpochTarget::TimestampNanosUtc => {
            let mut out = Vec::with_capacity(input.len());
            for i in 0..input.len() {
                if input.is_null(i) {
                    out.push(None);
                } else {
                    let v = input.value(i);
                    let nanos = match unit {
                        EpochUnit::Seconds => v.checked_mul(1_000_000_000),
                        EpochUnit::Millis => v.checked_mul(1_000_000),
                        EpochUnit::Micros => v.checked_mul(1_000),
                        EpochUnit::Nanos => Some(v),
                    }
                    .ok_or_else(|| {
                        DataslipError::DataConstraintViolation(format!(
                            "epoch value {v} ({unit:?}) overflows Timestamp(Nanosecond, UTC)"
                        ))
                    })?;
                    out.push(Some(nanos));
                }
            }
            Ok(Arc::new(
                TimestampNanosecondArray::from(out).with_timezone("UTC"),
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_epoch_seconds_to_micros_and_overflow_fails_loudly() {
        let arr = Int64Array::from(vec![Some(1_735_134_672), None, Some(0)]);
        let res = convert_epoch_array(&arr, EpochUnit::Seconds, EpochTarget::TimestampMicrosUtc)
            .expect("valid conversion");
        let ts = res
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("TimestampMicrosecondArray");
        assert_eq!(ts.value(0), 1_735_134_672_000_000);
        assert!(ts.is_null(1));
        assert_eq!(ts.value(2), 0);

        // Year 3000 in seconds overflows i64 nanoseconds (1677–2262)
        let overflow = Int64Array::from(vec![Some(32_503_680_000)]);
        let err = convert_epoch_array(
            &overflow,
            EpochUnit::Seconds,
            EpochTarget::TimestampNanosUtc,
        )
        .expect_err("must reject ns overflow");
        assert!(matches!(err, DataslipError::DataConstraintViolation(_)));
    }

    #[test]
    fn test_rejects_transform_on_protected_column() {
        let protected = vec!["order_id".to_string(), "updated_at".to_string()];
        assert!(validate_transform_target_column("amount", &protected).is_ok());
        assert!(matches!(
            validate_transform_target_column("updated_at", &protected),
            Err(DataslipError::ConfigInvalid(_))
        ));
    }

    #[test]
    fn test_apply_batch_transforms_converts_and_renames() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", arrow_schema::DataType::Int64, false),
            Field::new("created_ts", arrow_schema::DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(Int64Array::from(vec![Some(1_735_134_672), None])),
            ],
        )
        .expect("batch");

        let mut transforms = BTreeMap::new();
        transforms.insert(
            "created_ts".to_string(),
            EpochTransformSpec {
                target_name: Some("created_at".to_string()),
                from: EpochUnit::Seconds,
                to: EpochTarget::TimestampMicrosUtc,
            },
        );

        let out = apply_batch_transforms(&batch, &transforms).expect("transform succeeds");
        assert_eq!(out.schema().field(0).name(), "id");
        assert_eq!(out.schema().field(1).name(), "created_at");
        let ts = out
            .column(1)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .expect("TimestampMicrosecondArray");
        assert_eq!(ts.value(0), 1_735_134_672_000_000);
        assert!(ts.is_null(1));
    }
}
