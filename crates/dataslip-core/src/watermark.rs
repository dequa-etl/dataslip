use serde::{Deserialize, Serialize};

use crate::error::DataslipError;
use crate::schema::{CanonicalSchema, CanonicalType};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum WatermarkScalar {
    Int(i64),
    UInt(u64),
    TimestampMicros(i64),
    TimestampNanos(i64),
    Text(String),
    Null,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatermarkColumn {
    pub name: String,
    pub is_temporal: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct WatermarkValue {
    pub values: Vec<WatermarkScalar>,
}

/// Validates watermark configuration against the source schema:
/// - rejects empty column lists
/// - rejects missing columns
/// - rejects nullable watermark columns unless `allow_null_watermark` is `true`
/// - rejects `lookback_seconds > 0` when the leading column is non-temporal
pub fn validate_watermark_config(
    schema: &CanonicalSchema,
    columns: &[WatermarkColumn],
    lookback_seconds: u64,
    allow_null_watermark: bool,
) -> Result<(), DataslipError> {
    if columns.is_empty() {
        return Err(DataslipError::ConfigInvalid(
            "watermark_columns must not be empty for incremental mode".into(),
        ));
    }

    for (idx, wm_col) in columns.iter().enumerate() {
        let Some(schema_col) = schema.columns.iter().find(|c| c.name == wm_col.name) else {
            return Err(DataslipError::ConfigInvalid(format!(
                "watermark column '{}' does not exist in source schema",
                wm_col.name
            )));
        };

        if schema_col.nullable && !allow_null_watermark {
            return Err(DataslipError::ConfigInvalid(format!(
                "watermark column '{}' is nullable; set allow_null_watermark=true to opt in",
                wm_col.name
            )));
        }

        if idx == 0 && lookback_seconds > 0 {
            let is_schema_temporal = matches!(
                schema_col.data_type,
                CanonicalType::Date32
                    | CanonicalType::TimestampMicrosUtc
                    | CanonicalType::TimestampNanosUtc
            );
            if !(wm_col.is_temporal && is_schema_temporal) {
                return Err(DataslipError::ConfigInvalid(format!(
                    "lookback_seconds requires the leading watermark column '{}' to be temporal",
                    wm_col.name
                )));
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::CanonicalColumn;

    fn sample_schema() -> CanonicalSchema {
        CanonicalSchema {
            columns: vec![
                CanonicalColumn {
                    name: "id".into(),
                    data_type: CanonicalType::Int64,
                    nullable: false,
                    is_primary_key: true,
                },
                CanonicalColumn {
                    name: "updated_at".into(),
                    data_type: CanonicalType::TimestampMicrosUtc,
                    nullable: true,
                    is_primary_key: false,
                },
            ],
        }
    }

    #[test]
    fn test_rejects_nullable_watermark_by_default() {
        let schema = sample_schema();
        let cols = vec![WatermarkColumn {
            name: "updated_at".into(),
            is_temporal: true,
        }];
        let err = validate_watermark_config(&schema, &cols, 0, false)
            .expect_err("must reject nullable watermark");
        assert!(matches!(err, DataslipError::ConfigInvalid(_)));

        assert!(validate_watermark_config(&schema, &cols, 0, true).is_ok());
    }

    #[test]
    fn test_rejects_lookback_on_non_temporal_leading_column() {
        let schema = sample_schema();
        let cols = vec![
            WatermarkColumn {
                name: "id".into(),
                is_temporal: false,
            },
            WatermarkColumn {
                name: "updated_at".into(),
                is_temporal: true,
            },
        ];
        let err = validate_watermark_config(&schema, &cols, 60, true)
            .expect_err("must reject lookback on non-temporal leading column");
        assert!(matches!(err, DataslipError::ConfigInvalid(_)));
    }

    #[test]
    fn test_composite_watermark_ordering_and_serde_roundtrip() {
        let a = WatermarkValue {
            values: vec![WatermarkScalar::Int(100), WatermarkScalar::Int(2)],
        };
        let b = WatermarkValue {
            values: vec![WatermarkScalar::Int(100), WatermarkScalar::Int(1)],
        };
        let c = WatermarkValue {
            values: vec![WatermarkScalar::Int(101), WatermarkScalar::Int(0)],
        };
        assert!(a > b);
        assert!(c > a);

        let json = serde_json::to_string(&a).expect("serialize");
        let back: WatermarkValue = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(back, a);
    }
}
