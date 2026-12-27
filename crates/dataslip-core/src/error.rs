use thiserror::Error;

/// Canonical error taxonomy for `dataslip`.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum DataslipError {
    #[error("transient network error: {0}")]
    TransientNetwork(String),

    #[error("request throttled: {0}")]
    Throttled(String),

    #[error("serialization conflict: {0}")]
    SerializationConflict(String),

    #[error("authentication failed: {0}")]
    AuthFailed(String),

    #[error("schema mismatch: {0}")]
    SchemaMismatch(String),

    #[error("capability unsupported: {0}")]
    CapabilityUnsupported(String),

    #[error("oversized batch ({batch_bytes} bytes exceeds budget {budget_bytes} bytes)")]
    OversizedBatch {
        batch_bytes: usize,
        budget_bytes: usize,
    },

    #[error("checkpoint corrupt or incompatible: {0}")]
    CheckpointCorrupt(String),

    #[error("schema/contract changed on resume (expected {expected}, got {actual})")]
    SchemaChangedOnResume { expected: String, actual: String },

    #[error("data constraint violation: {0}")]
    DataConstraintViolation(String),

    #[error("encoding violation: {0}")]
    EncodingViolation(String),

    #[error("invalid configuration: {0}")]
    ConfigInvalid(String),

    #[error("I/O error: {0}")]
    Io(String),

    /// Operation was cancelled by the user (distinct from runtime errors).
    #[error("operation cancelled: {0}")]
    Cancelled(String),
}

impl DataslipError {
    /// Returns `true` only for transient errors safe to retry with backoff.
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::TransientNetwork(_) | Self::Throttled(_) | Self::SerializationConflict(_)
        )
    }

    /// Maps error categories to CLI process exit codes:
    /// - `4`: operation cancelled by user
    /// - `3`: auth error
    /// - `2`: config/capability/schema pre-flight error
    /// - `1`: runtime/transfer failure
    pub fn exit_code(&self) -> u8 {
        match self {
            Self::Cancelled(_) => 4,
            Self::AuthFailed(_) => 3,
            Self::ConfigInvalid(_) | Self::SchemaMismatch(_) | Self::CapabilityUnsupported(_) => 2,
            _ => 1,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_retryable_classification() {
        assert!(DataslipError::TransientNetwork("reset".into()).is_retryable());
        assert!(DataslipError::Throttled("429".into()).is_retryable());
        assert!(DataslipError::SerializationConflict("deadlock".into()).is_retryable());

        assert!(!DataslipError::AuthFailed("bad token".into()).is_retryable());
        assert!(!DataslipError::SchemaMismatch("col".into()).is_retryable());
        assert!(!DataslipError::CapabilityUnsupported("merge".into()).is_retryable());
        assert!(!DataslipError::OversizedBatch {
            batch_bytes: 200,
            budget_bytes: 100
        }
        .is_retryable());
        assert!(!DataslipError::CheckpointCorrupt("bad".into()).is_retryable());
        assert!(!DataslipError::SchemaChangedOnResume {
            expected: "a".into(),
            actual: "b".into()
        }
        .is_retryable());
        assert!(!DataslipError::DataConstraintViolation("pk".into()).is_retryable());
        assert!(!DataslipError::EncodingViolation("utf8".into()).is_retryable());
        assert!(!DataslipError::ConfigInvalid("missing".into()).is_retryable());
        assert!(!DataslipError::Io("disk".into()).is_retryable());
        assert!(!DataslipError::Cancelled("user".into()).is_retryable());
    }

    #[test]
    fn test_exit_codes() {
        assert_eq!(DataslipError::Cancelled("user".into()).exit_code(), 4);
        assert_eq!(DataslipError::AuthFailed("denied".into()).exit_code(), 3);
        assert_eq!(DataslipError::ConfigInvalid("bad".into()).exit_code(), 2);
        assert_eq!(DataslipError::SchemaMismatch("bad".into()).exit_code(), 2);
        assert_eq!(
            DataslipError::CapabilityUnsupported("no".into()).exit_code(),
            2
        );
        assert_eq!(
            DataslipError::TransientNetwork("drop".into()).exit_code(),
            1
        );
        assert_eq!(
            DataslipError::EncodingViolation("nul".into()).exit_code(),
            1
        );
        assert_eq!(DataslipError::Io("full".into()).exit_code(), 1);
    }
}
