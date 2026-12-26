use std::future::Future;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use crate::error::DataslipError;

/// Bounded exponential backoff retry policy for transient connector errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetryPolicy {
    pub max_retries: u32,
    pub base_backoff_ms: u64,
    pub max_backoff_ms: u64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: 3,
            base_backoff_ms: 50,
            max_backoff_ms: 5_000,
        }
    }
}

impl RetryPolicy {
    /// Policy that performs no retries (useful for fail-fast tests or dry runs).
    pub fn none() -> Self {
        Self {
            max_retries: 0,
            base_backoff_ms: 0,
            max_backoff_ms: 0,
        }
    }

    /// Computes capped exponential backoff delay for zero-based retry `attempt`.
    pub fn backoff_delay(&self, attempt: u32) -> Duration {
        let shift = attempt.min(20);
        let mult = 1u64 << shift;
        let ms = self
            .base_backoff_ms
            .saturating_mul(mult)
            .min(self.max_backoff_ms);
        Duration::from_millis(ms)
    }
}

/// Runs an async operation, retrying only retryable `DataslipError` variants with
/// capped exponential backoff while honoring `CancellationToken`.
pub async fn retry_with_backoff<T, F, Fut>(
    policy: &RetryPolicy,
    cancel: &CancellationToken,
    mut op: F,
) -> Result<T, DataslipError>
where
    F: FnMut(u32) -> Fut,
    Fut: Future<Output = Result<T, DataslipError>>,
{
    let mut attempt = 0u32;
    loop {
        if cancel.is_cancelled() {
            return Err(DataslipError::Io("operation cancelled".into()));
        }
        match op(attempt).await {
            Ok(val) => return Ok(val),
            Err(err) => {
                if !err.is_retryable() || attempt >= policy.max_retries {
                    return Err(err);
                }
                let delay = policy.backoff_delay(attempt);
                attempt += 1;
                if !delay.is_zero() {
                    tokio::select! {
                        () = cancel.cancelled() => {
                            return Err(DataslipError::Io("operation cancelled during retry backoff".into()));
                        }
                        () = tokio::time::sleep(delay) => {}
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::Arc;

    #[test]
    fn test_backoff_delay_scales_and_caps() {
        let p = RetryPolicy {
            max_retries: 5,
            base_backoff_ms: 100,
            max_backoff_ms: 350,
        };
        assert_eq!(p.backoff_delay(0), Duration::from_millis(100));
        assert_eq!(p.backoff_delay(1), Duration::from_millis(200));
        assert_eq!(p.backoff_delay(2), Duration::from_millis(350));
        assert_eq!(p.backoff_delay(10), Duration::from_millis(350));
    }

    #[tokio::test]
    async fn test_retry_succeeds_after_transient_failures() {
        let calls = Arc::new(AtomicU32::new(0));
        let policy = RetryPolicy {
            max_retries: 3,
            base_backoff_ms: 1,
            max_backoff_ms: 10,
        };
        let res = retry_with_backoff(&policy, &CancellationToken::new(), |attempt| {
            let calls = calls.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                if attempt < 2 {
                    Err(DataslipError::TransientNetwork("reset by peer".into()))
                } else {
                    Ok(42)
                }
            }
        })
        .await
        .expect("should succeed on 3rd attempt");

        assert_eq!(res, 42);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn test_retry_does_not_retry_permanent_error() {
        let calls = Arc::new(AtomicU32::new(0));
        let policy = RetryPolicy {
            max_retries: 3,
            base_backoff_ms: 1,
            max_backoff_ms: 10,
        };
        let err = retry_with_backoff(&policy, &CancellationToken::new(), |_| {
            let calls = calls.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Err::<(), _>(DataslipError::SchemaMismatch("bad column".into()))
            }
        })
        .await
        .expect_err("permanent error must fail immediately");

        assert!(matches!(err, DataslipError::SchemaMismatch(_)));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_retry_returns_last_error_when_exhausted() {
        let calls = Arc::new(AtomicU32::new(0));
        let policy = RetryPolicy {
            max_retries: 2,
            base_backoff_ms: 1,
            max_backoff_ms: 5,
        };
        let err = retry_with_backoff(&policy, &CancellationToken::new(), |attempt| {
            let calls = calls.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Err::<(), _>(DataslipError::TransientNetwork(format!("fail #{attempt}")))
            }
        })
        .await
        .expect_err("must fail after exhausting retries");

        assert_eq!(calls.load(Ordering::SeqCst), 3); // initial + 2 retries
        assert!(err.to_string().contains("fail #2"));
    }

    #[tokio::test]
    async fn test_retry_aborts_immediately_on_cancel_during_backoff() {
        let cancel = CancellationToken::new();
        let cancel_clone = cancel.clone();
        let policy = RetryPolicy {
            max_retries: 3,
            base_backoff_ms: 5_000,
            max_backoff_ms: 5_000,
        };
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            cancel_clone.cancel();
        });
        let err = retry_with_backoff(&policy, &cancel, |_| async {
            Err::<(), _>(DataslipError::TransientNetwork("temporary".into()))
        })
        .await
        .expect_err("must abort on cancellation");
        assert!(err.to_string().contains("cancelled"));
    }
}
