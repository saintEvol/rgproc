use tokio::sync::watch;

/// The channels a hold is made of, for the store that waits on them.
pub(crate) struct Held {
    pub(crate) waiting: watch::Receiver<bool>,
    pub(crate) begun: watch::Sender<u64>,
}
