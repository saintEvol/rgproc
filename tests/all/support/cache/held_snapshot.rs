use futures::future::BoxFuture;
use tokio::sync::watch;

use rgproc::cache::DataCursor;
use rgproc::cache::Snapshot;
use rgproc::cache::SnapshotPage;
use rgproc::cache::SourceError;

/// A snapshot of a slow store: its pages wait for the hold on them.
pub(crate) struct HeldSnapshot {
    pub(crate) snapshot: Box<dyn Snapshot>,
    pub(crate) waiting: watch::Receiver<bool>,
}

impl Snapshot for HeldSnapshot {
    fn cursor(&self) -> DataCursor {
        self.snapshot.cursor()
    }

    fn page<'a>(
        &'a self,
        after: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<SnapshotPage, SourceError>> {
        Box::pin(async move {
            let mut waiting = self.waiting.clone();
            waiting.wait_for(|open| *open).await.unwrap();
            self.snapshot.page(after).await
        })
    }

    fn done(&self) -> BoxFuture<'_, ()> {
        self.snapshot.done()
    }
}
