use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use futures::future::BoxFuture;
use tokio::sync::watch;

use crate::cache::DataCursor;
use crate::cache::MemorySnapshot;
use crate::cache::Snapshot;
use crate::cache::SnapshotPage;
use crate::cache::SourceError;

/// A snapshot whose pages wait for the hold on them.
pub(in crate::cache::replica) struct Held {
    pub(super) snapshot: MemorySnapshot,
    pub(super) reading: watch::Receiver<bool>,
    pub(super) begun: watch::Sender<u64>,
    pub(super) released: Arc<AtomicU64>,
}

impl Snapshot for Held {
    fn cursor(&self) -> DataCursor {
        self.snapshot.cursor()
    }

    fn page<'a>(
        &'a self,
        after: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<SnapshotPage, SourceError>> {
        Box::pin(async move {
            self.begun.send_modify(|begun| *begun += 1);
            let mut reading = self.reading.clone();
            reading.wait_for(|open| *open).await.unwrap();
            self.snapshot.page(after).await
        })
    }

    fn done(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.released.fetch_add(1, Ordering::Relaxed);
        })
    }
}
