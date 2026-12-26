use std::sync::{Arc, Mutex};

use tokio::sync::Notify;

use crate::error::DataslipError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PoolKind {
    Reader,
    Writer,
}

#[derive(Debug)]
struct BudgetState {
    reader_used: usize,
    writer_used: usize,
    peak_used: usize,
}

#[derive(Debug)]
struct BudgetInner {
    total_limit: usize,
    reader_limit: usize,
    writer_limit: usize,
    state: Mutex<BudgetState>,
    notify: Notify,
}

/// Shared Arrow memory budget with separate reader and writer headroom pools
/// so readers filling the budget cannot starve writers and deadlock.
#[derive(Clone, Debug)]
pub struct MemoryBudget {
    inner: Arc<BudgetInner>,
}

/// RAII handle that returns reserved bytes to `MemoryBudget` on drop.
#[derive(Debug)]
pub struct MemoryReservationHandle {
    inner: Arc<BudgetInner>,
    pool: PoolKind,
    bytes: usize,
}

impl Drop for MemoryReservationHandle {
    fn drop(&mut self) {
        if self.bytes == 0 {
            return;
        }
        let mut st = self
            .inner
            .state
            .lock()
            .expect("memory budget mutex poisoned");
        match self.pool {
            PoolKind::Reader => {
                st.reader_used = st.reader_used.saturating_sub(self.bytes);
            }
            PoolKind::Writer => {
                st.writer_used = st.writer_used.saturating_sub(self.bytes);
            }
        }
        drop(st);
        self.inner.notify.notify_waiters();
    }
}

impl MemoryBudget {
    pub fn new(total_bytes: usize, writer_headroom_ratio: f64) -> Result<Self, DataslipError> {
        if total_bytes == 0 {
            return Err(DataslipError::ConfigInvalid(
                "memory budget total_bytes must be > 0".into(),
            ));
        }
        if !(0.0 < writer_headroom_ratio && writer_headroom_ratio < 1.0) {
            return Err(DataslipError::ConfigInvalid(
                "writer_headroom_ratio must be strictly between 0.0 and 1.0".into(),
            ));
        }

        let writer_limit = ((total_bytes as f64) * writer_headroom_ratio).round() as usize;
        let writer_limit = writer_limit.max(1).min(total_bytes.saturating_sub(1));
        let reader_limit = total_bytes - writer_limit;

        Ok(Self {
            inner: Arc::new(BudgetInner {
                total_limit: total_bytes,
                reader_limit,
                writer_limit,
                state: Mutex::new(BudgetState {
                    reader_used: 0,
                    writer_used: 0,
                    peak_used: 0,
                }),
                notify: Notify::new(),
            }),
        })
    }

    pub fn total_limit(&self) -> usize {
        self.inner.total_limit
    }

    pub fn reader_limit(&self) -> usize {
        self.inner.reader_limit
    }

    pub fn writer_limit(&self) -> usize {
        self.inner.writer_limit
    }

    pub fn peak_used_bytes(&self) -> usize {
        self.inner
            .state
            .lock()
            .expect("memory budget mutex poisoned")
            .peak_used
    }

    pub async fn acquire_reader(
        &self,
        bytes: usize,
    ) -> Result<MemoryReservationHandle, DataslipError> {
        self.acquire(PoolKind::Reader, bytes).await
    }

    pub async fn acquire_writer(
        &self,
        bytes: usize,
    ) -> Result<MemoryReservationHandle, DataslipError> {
        self.acquire(PoolKind::Writer, bytes).await
    }

    async fn acquire(
        &self,
        pool: PoolKind,
        bytes: usize,
    ) -> Result<MemoryReservationHandle, DataslipError> {
        let pool_limit = match pool {
            PoolKind::Reader => self.inner.reader_limit,
            PoolKind::Writer => self.inner.writer_limit,
        };

        if bytes > pool_limit {
            return Err(DataslipError::OversizedBatch {
                batch_bytes: bytes,
                budget_bytes: pool_limit,
            });
        }

        loop {
            let notified = self.inner.notify.notified();
            {
                let mut st = self
                    .inner
                    .state
                    .lock()
                    .expect("memory budget mutex poisoned");
                let used = match pool {
                    PoolKind::Reader => st.reader_used,
                    PoolKind::Writer => st.writer_used,
                };
                if used + bytes <= pool_limit {
                    match pool {
                        PoolKind::Reader => st.reader_used += bytes,
                        PoolKind::Writer => st.writer_used += bytes,
                    }
                    let combined = st.reader_used + st.writer_used;
                    if combined > st.peak_used {
                        st.peak_used = combined;
                    }
                    return Ok(MemoryReservationHandle {
                        inner: Arc::clone(&self.inner),
                        pool,
                        bytes,
                    });
                }
            }
            notified.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn test_oversized_batch_fails_fast_instead_of_deadlocking() {
        let budget = MemoryBudget::new(100, 0.25).expect("valid budget");
        assert_eq!(budget.reader_limit(), 75);
        assert_eq!(budget.writer_limit(), 25);

        let err = budget
            .acquire_reader(76)
            .await
            .expect_err("must fail fast on oversized batch");
        assert_eq!(
            err,
            DataslipError::OversizedBatch {
                batch_bytes: 76,
                budget_bytes: 75,
            }
        );
    }

    #[tokio::test]
    async fn test_writer_can_acquire_headroom_when_reader_pool_full() {
        let budget = MemoryBudget::new(100, 0.25).expect("valid budget");
        let _r = budget.acquire_reader(75).await.expect("reader fills pool");
        let _w = tokio::time::timeout(Duration::from_millis(200), budget.acquire_writer(25))
            .await
            .expect("writer must not block on full reader pool")
            .expect("writer acquires headroom");
        assert_eq!(budget.peak_used_bytes(), 100);
    }

    #[tokio::test]
    async fn test_reader_blocks_until_handle_dropped() {
        let budget = MemoryBudget::new(100, 0.25).expect("valid budget");
        let r1 = budget.acquire_reader(75).await.expect("first reservation");
        let budget_clone = budget.clone();

        let waiter = tokio::spawn(async move {
            budget_clone
                .acquire_reader(50)
                .await
                .expect("second reservation succeeds after drop")
        });

        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiter.is_finished(), "second reader should still wait");

        drop(r1);
        let _r2 = tokio::time::timeout(Duration::from_millis(200), waiter)
            .await
            .expect("waiter should wake after drop")
            .expect("task succeeded");
        assert_eq!(budget.peak_used_bytes(), 75);
    }
}
