use std::time::Duration;

use tokio::sync::watch;

use crate::support::cache::held::Held;

/// Lets a test hold the snapshots a slow store serves, and release them again.
///
/// The hold is open at first: a snapshot is held only once the test closes it.
pub(crate) struct Hold {
    opened: watch::Sender<bool>,
    begun: watch::Receiver<u64>,
}

/// How long a test gets to come to the hold before the wait for it is a failure.
const SOON: Duration = Duration::from_secs(60);

impl Hold {
    /// Let every snapshot that waits, and every one after, be read.
    pub(crate) fn release(&self) {
        self.opened.send_replace(true);
    }

    /// Hold every snapshot from now on, until it is released again.
    pub(crate) fn close(&self) {
        self.opened.send_replace(false);
    }

    /// Wait until `snapshots` snapshots began to be served.
    pub(crate) async fn snapshots_begun(&mut self, snapshots: u64) {
        tokio::time::timeout(SOON, self.begun.wait_for(|begun| *begun >= snapshots))
            .await
            .expect("the snapshots began to be served")
            .unwrap();
    }
}

/// Put a hold on the snapshots of a store, and the store's side of it.
pub(crate) fn hold() -> (Hold, Held) {
    let (opened, waiting) = watch::channel(true);
    let (begun, begun_so_far) = watch::channel(0u64);
    (
        Hold {
            opened,
            begun: begun_so_far,
        },
        Held { waiting, begun },
    )
}
