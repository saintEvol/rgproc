use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
use tokio::sync::watch;

use crate::cache::Change;
use crate::cache::ChangeBatch;
use crate::cache::ChangeRequest;
use crate::cache::DataCursor;
use crate::cache::DatasetSource;
use crate::cache::KeyLoader;
use crate::cache::MemorySource;
use crate::cache::Snapshot;
use crate::cache::SourceError;
use crate::cache::WriteReceipt;

use super::held::Held;

/// A source whose dataset can be replaced whole, under another history, and whose
/// snapshots wait for a hold, and say when they were let go.
pub(in crate::cache::replica) struct Rebuilt {
    kept: Mutex<Arc<MemorySource>>,
    snapshots: AtomicU64,
    released: Arc<AtomicU64>,
    /// Whether the pages of a snapshot are read as they are asked for.
    reading: (watch::Sender<bool>, watch::Receiver<bool>),
    begun: (watch::Sender<u64>, watch::Receiver<u64>),
}

impl Rebuilt {
    pub(in crate::cache::replica) fn new() -> Self {
        Self {
            kept: Mutex::new(Arc::new(MemorySource::new())),
            snapshots: AtomicU64::new(0),
            released: Arc::new(AtomicU64::new(0)),
            reading: watch::channel(true),
            begun: watch::channel(0),
        }
    }

    /// Replace what the source holds with another history, filled as `fill` says.
    pub(in crate::cache::replica) fn rebuild(&self, fill: impl FnOnce(&MemorySource)) {
        let kept = Arc::new(MemorySource::new());
        fill(&kept);
        *self.kept.lock().unwrap() = kept;
    }

    /// Commit a change, as a writer that goes to the source directly would.
    pub(in crate::cache::replica) fn commit(&self, change: Change) {
        self.kept
            .lock()
            .unwrap()
            .submit(&ChangeRequest::one(change))
            .unwrap();
    }

    /// Hold every snapshot from now on, until it is released.
    pub(in crate::cache::replica) fn hold_snapshots(&self) {
        self.reading.0.send_replace(false);
    }

    pub(in crate::cache::replica) fn release_snapshots(&self) {
        self.reading.0.send_replace(true);
    }

    pub(in crate::cache::replica) fn snapshots_opened(&self) -> u64 {
        self.snapshots.load(Ordering::Relaxed)
    }

    pub(in crate::cache::replica) fn snapshots_released(&self) -> u64 {
        self.released.load(Ordering::Relaxed)
    }

    pub(in crate::cache::replica) fn pages_begun(&self) -> u64 {
        *self.begun.1.borrow()
    }

    pub(in crate::cache::replica) async fn snapshots_begun(&self, snapshots: u64) {
        tokio::time::timeout(
            Duration::from_secs(60),
            self.begun.1.clone().wait_for(|begun| *begun >= snapshots),
        )
        .await
        .expect("the snapshots began to be served")
        .unwrap();
    }
}

impl KeyLoader for Rebuilt {
    fn load<'a>(&'a self, key: &'a [u8]) -> BoxFuture<'a, Result<Option<Bytes>, SourceError>> {
        let kept = Arc::clone(&self.kept.lock().unwrap());
        Box::pin(std::future::ready(kept.load(key)))
    }
}

impl DatasetSource for Rebuilt {
    fn submit(&self, request: ChangeRequest) -> BoxFuture<'_, Result<WriteReceipt, SourceError>> {
        let kept = Arc::clone(&self.kept.lock().unwrap());
        Box::pin(async move { kept.submit(&request) })
    }

    fn open_snapshot(&self) -> BoxFuture<'_, Result<Box<dyn Snapshot>, SourceError>> {
        self.snapshots.fetch_add(1, Ordering::Relaxed);
        let kept = self.kept.lock().unwrap().open_snapshot().unwrap();
        let held = Held {
            snapshot: kept,
            reading: self.reading.1.clone(),
            begun: self.begun.0.clone(),
            released: Arc::clone(&self.released),
        };
        Box::pin(std::future::ready(Ok(Box::new(held) as Box<dyn Snapshot>)))
    }

    fn changes_after(
        &self,
        cursor: DataCursor,
    ) -> BoxFuture<'_, Result<Vec<ChangeBatch>, SourceError>> {
        let kept = Arc::clone(&self.kept.lock().unwrap());
        Box::pin(std::future::ready(kept.changes_after(cursor)))
    }

    fn head(&self) -> BoxFuture<'_, Result<DataCursor, SourceError>> {
        let kept = Arc::clone(&self.kept.lock().unwrap());
        Box::pin(std::future::ready(kept.head()))
    }
}
