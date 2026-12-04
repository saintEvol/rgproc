use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;

use rgproc::cache::ChangeBatch;
use rgproc::cache::ChangeRequest;
use rgproc::cache::Commit;
use rgproc::cache::DataCursor;
use rgproc::cache::DatasetSource;
use rgproc::cache::KeyLoader;
use rgproc::cache::MemorySource;
use rgproc::cache::Snapshot;
use rgproc::cache::SourceError;
use rgproc::cache::WriteReceipt;

/// The storage of an application that persists every change.
///
/// It keeps its state like a memory source does, and reports every change as one a
/// persistent backend committed.
#[derive(Clone)]
pub(crate) struct PersistentSource {
    kept: Arc<MemorySource>,
}

impl PersistentSource {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// The source as a shared handle, for `Source::Adapter`.
    pub(crate) fn shared(self) -> Arc<Self> {
        Arc::new(self)
    }
}

impl Default for PersistentSource {
    fn default() -> Self {
        Self {
            kept: Arc::new(MemorySource::new()),
        }
    }
}

impl KeyLoader for PersistentSource {
    fn load<'a>(&'a self, key: &'a [u8]) -> BoxFuture<'a, Result<Option<Bytes>, SourceError>> {
        Box::pin(std::future::ready(self.kept.load(key)))
    }
}

impl DatasetSource for PersistentSource {
    fn submit(&self, request: ChangeRequest) -> BoxFuture<'_, Result<WriteReceipt, SourceError>> {
        Box::pin(std::future::ready(self.kept.submit(&request).map(
            |receipt| WriteReceipt {
                commit: Commit::Persistent,
                ..receipt
            },
        )))
    }

    fn open_snapshot(&self) -> BoxFuture<'_, Result<Box<dyn Snapshot>, SourceError>> {
        Box::pin(std::future::ready(
            self.kept
                .open_snapshot()
                .map(|snapshot| Box::new(snapshot) as Box<dyn Snapshot>),
        ))
    }

    fn changes_after(
        &self,
        cursor: DataCursor,
    ) -> BoxFuture<'_, Result<Vec<ChangeBatch>, SourceError>> {
        Box::pin(std::future::ready(self.kept.changes_after(cursor)))
    }

    fn head(&self) -> BoxFuture<'_, Result<DataCursor, SourceError>> {
        Box::pin(std::future::ready(self.kept.head()))
    }
}
