use tokio::sync::watch;

/// Lets a test hold the stream of changes a store serves, and let it go again.
pub(crate) struct StreamHold {
    open: watch::Sender<bool>,
}

impl StreamHold {
    /// Let nobody read the changes of the store until they are released.
    pub(crate) fn close(&self) {
        self.open.send_replace(false);
    }

    /// Let the changes of the store be read again.
    pub(crate) fn release(&self) {
        self.open.send_replace(true);
    }
}

/// The store's side of a stream hold: open until it is closed.
pub(crate) fn stream_hold() -> (StreamHold, watch::Receiver<bool>) {
    let (open, released) = watch::channel(true);
    (StreamHold { open }, released)
}
