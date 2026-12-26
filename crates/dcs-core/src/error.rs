use thiserror::Error;

/// Canonical error taxonomy for `Data_Compare_SDK`.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum DcsError {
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
}

impl DcsError {
    /// Returns `true` only for transient errors safe to retry with backoff.
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::TransientNetwork(_) | Self::Throttled(_) | Self::SerializationConflict(_)
        )
    }

    /// Maps error categories to CLI process exit codes:
    /// - `3`: auth error
    /// - `2`: config/capability/schema pre-flight error
    /// - `1`: runtime/transfer failure
    pub fn exit_code(&self) -> u8 {
        match self {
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
        assert!(DcsError::TransientNetwork("reset".into()).is_retryable());
        assert!(DcsError::Throttled("429".into()).is_retryable());
        assert!(DcsError::SerializationConflict("deadlock".into()).is_retryable());

        assert!(!DcsError::AuthFailed("bad token".into()).is_retryable());
        assert!(!DcsError::SchemaMismatch("col".into()).is_retryable());
        assert!(!DcsError::CapabilityUnsupported("merge".into()).is_retryable());
        assert!(!DcsError::OversizedBatch {
            batch_bytes: 200,
            budget_bytes: 100
        }
        .is_retryable());
        assert!(!DcsError::CheckpointCorrupt("bad".into()).is_retryable());
        assert!(!DcsError::SchemaChangedOnResume {
            expected: "a".into(),
            actual: "b".into()
        }
        .is_retryable());
        assert!(!DcsError::DataConstraintViolation("pk".into()).is_retryable());
        assert!(!DcsError::EncodingViolation("utf8".into()).is_retryable());
        assert!(!DcsError::ConfigInvalid("missing".into()).is_retryable());
        assert!(!DcsError::Io("disk".into()).is_retryable());
    }

    #[test]
    fn test_exit_codes() {
        assert_eq!(DcsError::AuthFailed("denied".into()).exit_code(), 3);
        assert_eq!(DcsError::ConfigInvalid("bad".into()).exit_code(), 2);
        assert_eq!(DcsError::SchemaMismatch("bad".into()).exit_code(), 2);
        assert_eq!(DcsError::CapabilityUnsupported("no".into()).exit_code(), 2);
        assert_eq!(DcsError::TransientNetwork("drop".into()).exit_code(), 1);
        assert_eq!(DcsError::EncodingViolation("nul".into()).exit_code(), 1);
        assert_eq!(DcsError::Io("full".into()).exit_code(), 1);
    }
}
