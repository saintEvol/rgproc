//! A dataset that lives in the memory of one process, and nowhere else.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::PoisonError;

use tokio::sync::watch;

use bytes::Bytes;
use futures::future::BoxFuture;

use crate::cache::ChangeBatch;
use crate::cache::ChangeRequest;
use crate::cache::DataCursor;
use crate::cache::DatasetSource;
use crate::cache::Entry;
use crate::cache::KeyLoader;
use crate::cache::Snapshot;
use crate::cache::SourceError;
use crate::cache::WriteReceipt;
use crate::cache::memory_snapshot::MemorySnapshot;
use crate::cache::memory_state::MemoryState;

/// How many change batches a memory source keeps when nothing else is said.
pub const DEFAULT_WINDOW: usize = 1024;

/// A dataset that a cache writer holds in memory: nothing persists it, and a change
/// lasts as long as the memory does.
///
/// It is the whole authoritative side of a dataset. It commits every change in order,
/// once per request id, and keeps the last batches for a while, so that a view that
/// reads them keeps up with the changes for that long. It keeps the receipts of the
/// last requests for sixteen times as long, so that a request that is sent again after
/// its batch is gone is not applied a second time. A process that loses the source
/// loses the dataset: a new one is of a new history.
pub struct MemorySource {
    window: usize,
    capacity: Option<usize>,
    state: Mutex<MemoryState>,
    /// How many changes were committed, for whoever waits for one.
    committed: watch::Sender<u64>,
}

impl Default for MemorySource {
    fn default() -> Self {
        Self::new()
    }
}

impl MemorySource {
    /// A source that keeps the last [`DEFAULT_WINDOW`] batches.
    pub fn new() -> Self {
        Self::with_window(DEFAULT_WINDOW)
    }

    /// A source that keeps the last `window` change batches.
    pub fn with_window(window: usize) -> Self {
        Self::bounded(window, None)
    }

    pub(crate) fn for_cache(capacity: usize) -> Self {
        Self::bounded(DEFAULT_WINDOW, Some(capacity))
    }

    fn bounded(window: usize, capacity: Option<usize>) -> Self {
        assert!(window > 0, "a memory source keeps at least one batch");
        let (committed, _) = watch::channel(0);
        Self {
            window,
            capacity,
            state: Mutex::new(MemoryState::new(crate::cache::HistoryId::mint())),
            committed,
        }
    }

    /// Commit a change request.
    pub fn submit(&self, request: &ChangeRequest) -> Result<WriteReceipt, SourceError> {
        // Said of the request alone, and before the lock is taken: a request the data
        // channel could not carry is not committed, and one that is not clearly so is
        // encoded to say it, which is not done under the lock.
        let too_large = request.larger_than_carried();
        let (before, receipt) = {
            let mut state = self.lock();
            let before = state.head();
            let receipt = state.submit(request, self.window, too_large, self.capacity);
            (before, receipt)
        };
        // Whoever waits for a change is woken when one was committed, not when a request
        // that changed nothing came again.
        if receipt
            .as_ref()
            .is_ok_and(|receipt| before.is_before(&receipt.cursor))
        {
            self.committed.send_modify(|committed| *committed += 1);
        }
        receipt
    }

    /// The value of the key, or `None` when the dataset has none.
    pub fn load(&self, key: &[u8]) -> Result<Option<Bytes>, SourceError> {
        Ok(self.lock().load(key))
    }

    /// The cursor of the last committed change.
    pub fn head(&self) -> Result<DataCursor, SourceError> {
        Ok(self.lock().head())
    }

    /// The change batches after `cursor` that are still kept, as many as one answer
    /// carries. What follows is read by asking again from where the answer ends.
    pub fn changes_after(&self, cursor: DataCursor) -> Result<Vec<ChangeBatch>, SourceError> {
        self.lock().changes_after(cursor)
    }

    /// A consistent full view of the dataset, and the cursor it is consistent at.
    pub fn open_snapshot(&self) -> Result<MemorySnapshot, SourceError> {
        let state = self.lock();
        let entries: BTreeMap<Vec<u8>, Entry> = state
            .live_entries()
            .map(|entry| (entry.key.clone(), entry))
            .collect();
        Ok(MemorySnapshot::new(state.head(), entries))
    }

    /// Drop everything, and be of a new history.
    ///
    /// A view that reads the source from a cursor of the history before is told so,
    /// and loads the dataset again.
    pub fn reinitialize(&self) {
        self.lock().reinitialize();
        self.committed.send_modify(|committed| *committed += 1);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, MemoryState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl KeyLoader for MemorySource {
    fn load<'a>(&'a self, key: &'a [u8]) -> BoxFuture<'a, Result<Option<Bytes>, SourceError>> {
        Box::pin(std::future::ready(self.load(key)))
    }
}

impl DatasetSource for MemorySource {
    fn submit(&self, request: ChangeRequest) -> BoxFuture<'_, Result<WriteReceipt, SourceError>> {
        Box::pin(std::future::ready(self.submit(&request)))
    }

    fn open_snapshot(&self) -> BoxFuture<'_, Result<Box<dyn Snapshot>, SourceError>> {
        Box::pin(std::future::ready(
            self.open_snapshot()
                .map(|snapshot| Box::new(snapshot) as Box<dyn Snapshot>),
        ))
    }

    fn changes_after(
        &self,
        cursor: DataCursor,
    ) -> BoxFuture<'_, Result<Vec<ChangeBatch>, SourceError>> {
        Box::pin(std::future::ready(self.changes_after(cursor)))
    }

    fn head(&self) -> BoxFuture<'_, Result<DataCursor, SourceError>> {
        Box::pin(std::future::ready(self.head()))
    }

    fn changes_committed(&self) -> Option<watch::Receiver<u64>> {
        Some(self.committed.subscribe())
    }
}
