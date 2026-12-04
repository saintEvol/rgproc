use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use futures::future::BoxFuture;
use tokio::sync::watch;

use rgproc::cache::Change;
use rgproc::cache::ChangeBatch;
use rgproc::cache::ChangeRequest;
use rgproc::cache::DataCursor;
use rgproc::cache::DatasetSource;
use rgproc::cache::KeyLoader;
use rgproc::cache::Snapshot;
use rgproc::cache::SourceError;
use rgproc::cache::WriteReceipt;

use crate::support::cache::fault::Fault;
use crate::support::cache::gate::Gate;
use crate::support::cache::replaying::Replaying;

/// The storage of an application whose reads of a key take their time.
///
/// A read takes the value as it is when it is asked for, and answers it once the gate
/// lets reads through. That is how a test makes a fill from the store arrive after
/// something else happened to its key.
pub(crate) struct SlowKeyStore {
    kept: Replaying,
    open: watch::Receiver<bool>,
    begun: watch::Sender<u64>,
    /// Whether the next read of a key fails, once the gate lets it through.
    refuses: AtomicBool,
}

impl SlowKeyStore {
    /// The store, and the gate its reads of keys wait for.
    pub(crate) fn new() -> (Self, Gate) {
        let (opened, open) = watch::channel(false);
        let (begun, entered) = watch::channel(0);
        (
            Self {
                kept: Replaying::plain(),
                open,
                begun,
                refuses: AtomicBool::new(false),
            },
            Gate { opened, entered },
        )
    }

    /// Commit a change, as a writer that does not go through a view would.
    pub(crate) fn commit(&self, change: Change) {
        self.kept.commit(change);
    }

    /// Make the store play `fault` when it can.
    pub(crate) fn arm(&self, fault: Fault) {
        self.kept.arm(fault);
    }

    /// Make the next read of a key fail, as a store that cannot be reached is: once
    /// the gate lets it through.
    pub(crate) fn refuse_next_read(&self) {
        self.refuses.store(true, Ordering::Relaxed);
    }
}

impl KeyLoader for SlowKeyStore {
    fn load<'a>(&'a self, key: &'a [u8]) -> BoxFuture<'a, Result<Option<Bytes>, SourceError>> {
        Box::pin(async move {
            let value = self.kept.load(key).await;
            self.begun.send_modify(|begun| *begun += 1);
            let mut open = self.open.clone();
            open.wait_for(|open| *open).await.unwrap();
            if self.refuses.swap(false, Ordering::Relaxed) {
                return Err(SourceError::Unavailable(
                    "the store cannot be reached".to_owned(),
                ));
            }
            value
        })
    }
}

impl DatasetSource for SlowKeyStore {
    fn submit(&self, request: ChangeRequest) -> BoxFuture<'_, Result<WriteReceipt, SourceError>> {
        self.kept.submit(request)
    }

    fn open_snapshot(&self) -> BoxFuture<'_, Result<Box<dyn Snapshot>, SourceError>> {
        self.kept.open_snapshot()
    }

    fn changes_after(
        &self,
        cursor: DataCursor,
    ) -> BoxFuture<'_, Result<Vec<ChangeBatch>, SourceError>> {
        self.kept.changes_after(cursor)
    }

    fn head(&self) -> BoxFuture<'_, Result<DataCursor, SourceError>> {
        self.kept.head()
    }
}
