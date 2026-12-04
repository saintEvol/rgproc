use bytes::Bytes;
use futures::future::BoxFuture;
use tokio::sync::watch;

use rgproc::cache::ChangeBatch;
use rgproc::cache::ChangeRequest;
use rgproc::cache::DataCursor;
use rgproc::cache::DatasetSource;
use rgproc::cache::KeyLoader;
use rgproc::cache::Snapshot;
use rgproc::cache::SourceError;
use rgproc::cache::WriteReceipt;

use crate::support::PersistentSource;

/// Writes complete normally while the test can pause reads from the change feed.
pub(super) struct SlowChanges {
    source: PersistentSource,
    open: watch::Receiver<bool>,
}

impl SlowChanges {
    pub(super) fn new() -> (Self, watch::Sender<bool>) {
        let (open, waiting) = watch::channel(true);
        (
            Self {
                source: PersistentSource::new(),
                open: waiting,
            },
            open,
        )
    }
}

impl KeyLoader for SlowChanges {
    fn load<'a>(&'a self, key: &'a [u8]) -> BoxFuture<'a, Result<Option<Bytes>, SourceError>> {
        self.source.load(key)
    }
}

impl DatasetSource for SlowChanges {
    fn submit(&self, request: ChangeRequest) -> BoxFuture<'_, Result<WriteReceipt, SourceError>> {
        self.source.submit(request)
    }

    fn open_snapshot(&self) -> BoxFuture<'_, Result<Box<dyn Snapshot>, SourceError>> {
        self.source.open_snapshot()
    }

    fn changes_after(
        &self,
        cursor: DataCursor,
    ) -> BoxFuture<'_, Result<Vec<ChangeBatch>, SourceError>> {
        Box::pin(async move {
            self.open
                .clone()
                .wait_for(|open| *open)
                .await
                .map_err(|error| SourceError::Unavailable(error.to_string()))?;
            self.source.changes_after(cursor).await
        })
    }

    fn head(&self) -> BoxFuture<'_, Result<DataCursor, SourceError>> {
        self.source.head()
    }
}
