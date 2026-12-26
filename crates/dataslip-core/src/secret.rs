use std::fmt;

use crate::error::DataslipError;

/// Wrapper for sensitive values that intentionally redacts `Debug` and `Display`
/// output and does not implement `Serialize`.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretValue(String);

impl SecretValue {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// Explicitly access the underlying secret value.
    pub fn expose_secret(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SecretValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl fmt::Display for SecretValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

/// Pluggable secret lookup provider.
pub trait SecretProvider: Send + Sync {
    fn get_secret(&self, name: &str) -> Result<SecretValue, DataslipError>;
}

/// Reads secrets from process environment variables.
#[derive(Debug, Default, Clone, Copy)]
pub struct EnvSecretProvider;

impl SecretProvider for EnvSecretProvider {
    fn get_secret(&self, name: &str) -> Result<SecretValue, DataslipError> {
        std::env::var(name).map(SecretValue::new).map_err(|_| {
            DataslipError::AuthFailed(format!("environment secret '{name}' is not set"))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_secret_value_redacts_debug_and_display() {
        let secret = SecretValue::new("super-secret-password-123");
        assert_eq!(format!("{secret:?}"), "[REDACTED]");
        assert_eq!(format!("{secret}"), "[REDACTED]");
        assert!(!format!("{secret:?}").contains("super-secret"));
        assert!(!format!("{secret}").contains("super-secret"));
        assert_eq!(secret.expose_secret(), "super-secret-password-123");
    }

    #[test]
    fn test_env_secret_provider_reads_and_errors_on_missing() {
        let key = "DCS_TEST_SECRET_ENV_VAR_UNIT";
        std::env::set_var(key, "token-xyz");

        let provider = EnvSecretProvider;
        let val = provider.get_secret(key).expect("expected env secret");
        assert_eq!(val.expose_secret(), "token-xyz");

        std::env::remove_var(key);
        let err = provider
            .get_secret(key)
            .expect_err("expected missing error");
        assert!(matches!(err, DataslipError::AuthFailed(_)));
    }
}
