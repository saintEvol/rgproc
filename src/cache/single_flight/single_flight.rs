use std::collections::HashMap;
use std::future::Future;
use std::sync::Mutex;
use std::sync::PoisonError;

use tokio::sync::watch;

use crate::cache::filled::Filled;

use super::leading::Leading;

/// One fill of a key at a time.
///
/// Misses of the same key that overlap are one load of the key, not several: whoever
/// asks while one is under way waits for that one. A fill that is given up, because
/// its caller went away or failed, is waited for by no one and kept nowhere: the next
/// one who asks fills the key instead.
#[derive(Default)]
pub(crate) struct SingleFlight {
    running: Mutex<Underway>,
}

/// The fills under way, by key, each as its waiters see it.
pub(super) type Underway = HashMap<Vec<u8>, watch::Receiver<Option<Filled>>>;

impl SingleFlight {
    /// Fill `key` with `work`, or wait for the fill of it that is under way.
    pub(crate) async fn fill(
        &self,
        key: &[u8],
        work: impl Future<Output = Filled> + Send,
    ) -> Filled {
        loop {
            let (answer, under_way) = watch::channel(None);
            // Becoming the one that fills the key is one step with seeing whether
            // another does: two callers that find the fill before them given up do not
            // both fill the key.
            let waited = {
                let mut running = self.lock();
                match running.get(key) {
                    Some(under_way) if under_way.has_changed().is_ok_and(|changed| !changed) => {
                        Some(under_way.clone())
                    }
                    // No fill of the key is under way, or the one that was is over.
                    _ => {
                        running.insert(key.to_vec(), under_way);
                        None
                    }
                }
            };
            let Some(under_way) = waited else {
                return self.lead(key, answer, work).await;
            };
            match awaited(under_way).await {
                Some(filled) => return filled,
                // The fill under way was given up: this caller fills the key instead.
                None => continue,
            }
        }
    }

    /// Fill the key with `work`, as the one fill of it that is under way.
    ///
    /// The answer is sent to whoever waits. The fill is taken out before that, so that
    /// the next one who asks fills the key again rather than waits for one that is
    /// over. A fill that is given up is taken out too, by [`Leading`].
    async fn lead(
        &self,
        key: &[u8],
        answer: watch::Sender<Option<Filled>>,
        work: impl Future<Output = Filled> + Send,
    ) -> Filled {
        let _leading = Leading {
            running: &self.running,
            key: key.to_vec(),
            under_way: answer.subscribe(),
        };
        let filled = Box::pin(work).await;
        self.lock().remove(key);
        let _ = answer.send_replace(Some(filled.clone()));
        filled
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Underway> {
        self.running.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Wait for the fill under way, and give its answer. `None` when the one that fills
/// the key went away without one.
async fn awaited(mut under_way: watch::Receiver<Option<Filled>>) -> Option<Filled> {
    loop {
        if let Some(filled) = under_way.borrow_and_update().clone() {
            return Some(filled);
        }
        under_way.changed().await.ok()?;
    }
}

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    use tokio::task::yield_now;

    use crate::cache::filled::Filled;

    use super::SingleFlight;

    /// Wait until `so` is true, letting the runtime run in between.
    async fn until(so: impl Fn() -> bool) {
        for _ in 0..1000 {
            if so() {
                return;
            }
            yield_now().await;
        }
        panic!("not so, though the runtime ran a thousand times");
    }

    #[tokio::test]
    async fn a_fill_that_is_given_up_is_taken_out_of_the_fills_under_way() {
        let fills = Arc::new(SingleFlight::default());
        let begun = Arc::new(AtomicBool::new(false));
        let leading = tokio::spawn({
            let fills = Arc::clone(&fills);
            let begun = Arc::clone(&begun);
            async move {
                fills
                    .fill(b"k", async move {
                        begun.store(true, Ordering::Release);
                        pending::<Filled>().await
                    })
                    .await
            }
        });
        until(|| begun.load(Ordering::Acquire)).await;
        assert_eq!(fills.lock().len(), 1, "the fill is under way");

        // Its caller gives up. The fill is under way no longer, and kept nowhere.
        leading.abort();
        let _ = leading.await;
        until(|| fills.lock().is_empty()).await;
    }
}
