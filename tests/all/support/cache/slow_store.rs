use bytes::Bytes;
use futures::future::BoxFuture;

use rgproc::cache::ChangeBatch;
use rgproc::cache::ChangeRequest;
use rgproc::cache::DataCursor;
use rgproc::cache::DatasetSource;
use rgproc::cache::KeyLoader;
use rgproc::cache::Snapshot;
use rgproc::cache::SourceError;
use rgproc::cache::WriteReceipt;

use crate::support::cache::held::Held;
use crate::support::cache::held_snapshot::HeldSnapshot;
use crate::support::cache::hold::Hold;
use crate::support::cache::hold::hold;
use crate::support::cache::persistent_source::PersistentSource;

/// The storage of an application whose snapshots take their time to read.
///
/// A snapshot is served as soon as it is asked for, but its pages wait until the hold
/// on them is released. That is how a test changes a dataset while a view loads it.
pub(crate) struct SlowStore {
    kept: PersistentSource,
    held: Held,
}

impl SlowStore {
    /// The store, and the hold on its snapshots.
    pub(crate) fn new() -> (Self, Hold) {
        let (hold, held) = hold();
        (
            Self {
                kept: PersistentSource::new(),
                held,
            },
            hold,
        )
    }
}

impl KeyLoader for SlowStore {
    fn load<'a>(&'a self, key: &'a [u8]) -> BoxFuture<'a, Result<Option<Bytes>, SourceError>> {
        self.kept.load(key)
    }
}

impl DatasetSource for SlowStore {
    fn submit(&self, request: ChangeRequest) -> BoxFuture<'_, Result<WriteReceipt, SourceError>> {
        self.kept.submit(request)
    }

    fn open_snapshot(&self) -> BoxFuture<'_, Result<Box<dyn Snapshot>, SourceError>> {
        Box::pin(async move {
            let snapshot = self.kept.open_snapshot().await?;
            self.held.begun.send_modify(|begun| *begun += 1);
            Ok(Box::new(HeldSnapshot {
                snapshot,
                waiting: self.held.waiting.clone(),
            }) as Box<dyn Snapshot>)
        })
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
