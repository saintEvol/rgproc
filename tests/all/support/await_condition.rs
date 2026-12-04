//! Waiting for a condition by polling it, instead of sleeping for a guessed time.

use std::future::Future;
use std::time::Duration;

use tokio::time::Instant;

/// Resolve once `condition` holds. Panic after `within`, naming `what` was waited for.
pub(crate) async fn await_condition<F, Fut>(what: &str, within: Duration, mut condition: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = Instant::now() + within;
    loop {
        if condition().await {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{what} did not happen within {within:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
