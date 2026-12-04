use tokio::sync::watch;

/// Holds every read of a [`GatedLoader`](super::GatedLoader) back until it is opened.
pub(crate) struct Gate {
    pub(super) opened: watch::Sender<bool>,
    pub(super) entered: watch::Receiver<u64>,
}

/// How long a test gets to come to the gate before the wait for it is a failure.
const SOON: std::time::Duration = std::time::Duration::from_secs(60);

impl Gate {
    /// Let every read that waits, and every read after, through.
    pub(crate) fn open(&self) {
        self.opened.send_replace(true);
    }

    /// Wait until `reads` reads of the loader began.
    pub(crate) async fn reads_begun(&mut self, reads: u64) {
        tokio::time::timeout(SOON, self.entered.wait_for(|begun| *begun >= reads))
            .await
            .expect("the reads of the loader began")
            .unwrap();
    }
}
