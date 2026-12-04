use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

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

use crate::support::cache::persistent_source::PersistentSource;

/// The storage of an application that counts the snapshots a view was loaded from,
/// and the keys it was asked for.
///
/// Whether a view that meets its source again loaded the whole dataset once more, or
/// only read what it missed, is seen here: a view that continues from its cursor opens
/// no snapshot. Whether a view that holds the whole dataset asks the store for a key
/// is seen here too: it does not.
pub(crate) struct CountingSource {
    kept: PersistentSource,
    snapshots: AtomicU64,
    loads: AtomicU64,
}

impl CountingSource {
    pub(crate) fn new() -> Self {
        Self {
            kept: PersistentSource::new(),
            snapshots: AtomicU64::new(0),
            loads: AtomicU64::new(0),
        }
    }

    /// The source as a shared handle, for `Source::Adapter`.
    pub(crate) fn shared(self) -> Arc<Self> {
        Arc::new(self)
    }

    /// How many snapshots were opened, one per view that was loaded from here.
    pub(crate) fn snapshots_opened(&self) -> u64 {
        self.snapshots.load(Ordering::Relaxed)
    }

    /// How many keys were asked for, one per read.
    pub(crate) fn keys_loaded(&self) -> u64 {
        self.loads.load(Ordering::Relaxed)
    }
}

impl KeyLoader for CountingSource {
    fn load<'a>(&'a self, key: &'a [u8]) -> BoxFuture<'a, Result<Option<Bytes>, SourceError>> {
        self.loads.fetch_add(1, Ordering::Relaxed);
        self.kept.load(key)
    }
}

impl DatasetSource for CountingSource {
    fn submit(&self, request: ChangeRequest) -> BoxFuture<'_, Result<WriteReceipt, SourceError>> {
        self.kept.submit(request)
    }

    fn open_snapshot(&self) -> BoxFuture<'_, Result<Box<dyn Snapshot>, SourceError>> {
        self.snapshots.fetch_add(1, Ordering::Relaxed);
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
