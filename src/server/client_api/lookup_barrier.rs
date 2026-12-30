//! One leader read for overlapping callers on this listener. There is no
//! positive-result cache. We close enrollment BEFORE starting ReadIndex.
use super::forwarding::{Barrier, read_barrier};
use crate::server::raft_types::Raft;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::OnceCell;

#[derive(Debug, Default)]
struct Batch {
    count: AtomicUsize,
    answer: OnceCell<Barrier>,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct LookupBarrier(Arc<Mutex<Weak<Batch>>>);

impl LookupBarrier {
    fn enter(&self) -> Arc<Batch> {
        let mut pending = self.0.lock().unwrap();
        let batch = pending.upgrade().unwrap_or_default();
        if batch.count.fetch_add(1, Ordering::Relaxed) + 1 >= 64 {
            *pending = Weak::new();
        } else {
            *pending = Arc::downgrade(&batch);
        }
        batch
    }

    fn seal(&self, batch: &Arc<Batch>) {
        let mut pending = self.0.lock().unwrap();
        if pending.ptr_eq(&Arc::downgrade(batch)) {
            *pending = Weak::new();
        }
    }

    async fn run<F>(&self, read: impl FnOnce() -> F) -> Barrier
    where
        F: Future<Output = Barrier>,
    {
        let current = self.enter();
        current
            .answer
            .get_or_init(|| async {
                // One scheduler yield, never a timed batching window. If this
                // future is dropped, another admitted waiter starts a fresh read.
                tokio::task::yield_now().await;
                self.seal(&current);
                tracing::debug!(
                    "rgproc_lookup_batch={}",
                    current.count.load(Ordering::Relaxed)
                );
                read().await
            })
            .await
            .clone()
    }

    pub(super) async fn confirm(&self, raft: &Raft) -> Barrier {
        self.run(|| read_barrier(raft)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::UnavailableReason;
    use tokio::sync::Notify;

    #[tokio::test]
    async fn only_calls_already_waiting_can_share_confirmation() {
        let gate = LookupBarrier::default();
        let calls = AtomicUsize::new(0);
        let read = || async {
            calls.fetch_add(1, Ordering::Relaxed);
            Barrier::Confirmed
        };
        let (a, b) = tokio::join!(gate.run(read), gate.run(read));
        assert_eq!((a, b), (Barrier::Confirmed, Barrier::Confirmed));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert_eq!(gate.run(read).await, Barrier::Confirmed);
        assert_eq!(calls.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn a_late_read_does_not_borrow_a_pre_partition_confirmation() {
        let gate = LookupBarrier::default();
        let entered = Notify::new();
        let finish = Notify::new();
        let old = gate.run(|| async {
            entered.notify_one();
            finish.notified().await;
            Barrier::Confirmed
        });
        let next = async {
            entered.notified().await;
            let denied = gate
                .run(|| async { Barrier::Unavailable(UnavailableReason::NoQuorum) })
                .await;
            finish.notify_one();
            denied
        };
        let (old, late) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            tokio::join!(old, next)
        })
        .await
        .unwrap();
        assert_eq!(old, Barrier::Confirmed);
        assert_eq!(late, Barrier::Unavailable(UnavailableReason::NoQuorum));
    }

    #[tokio::test]
    async fn cancelled_initializer_does_not_reopen_a_sealed_batch() {
        let gate = LookupBarrier::default();
        let first = gate.enter();
        gate.seal(&first);
        let next = gate.enter();
        gate.seal(&first);
        assert!(Arc::ptr_eq(&next, &gate.enter()));
        assert!(!Arc::ptr_eq(&first, &next));
        let other = gate.clone();
        let stuck = tokio::spawn(async move { other.run(std::future::pending).await });
        tokio::task::yield_now().await;
        stuck.abort();
        let _ = stuck.await;
        assert_eq!(
            gate.run(|| async { Barrier::Forward(None) }).await,
            Barrier::Forward(None)
        );
    }
}
