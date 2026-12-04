//! Telling the handles of a swarm that its driver no longer runs, however it stopped.

use tokio::sync::watch;

/// Kept by the driver of a swarm: when it goes, for whatever reason, the handles learn
/// that the swarm stopped.
pub(crate) struct Running(pub(crate) watch::Sender<bool>);

impl Drop for Running {
    fn drop(&mut self) {
        self.0.send_replace(false);
    }
}
