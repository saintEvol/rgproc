//! A source for tests whose snapshot says how often it was let go, and whose pages can
//! be held.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use futures::future::BoxFuture;
use tokio::sync::watch;

use crate::cache::ChangeBatch;
use crate::cache::ChangeRequest;
use crate::cache::DataCursor;
use crate::cache::DatasetSource;
use crate::cache::Entry;
use crate::cache::HistoryId;
use crate::cache::KeyLoader;
use crate::cache::Snapshot;
use crate::cache::SnapshotPage;
use crate::cache::SourceError;
use crate::cache::WriteReceipt;

/// A source of one key, and the snapshot it serves: the same thing, as a snapshot says
/// how often it was let go.
///
/// Its first page says more follow, and the second is the last: a caller that stops
/// after the first leaves it to whoever holds the snapshot to let it go.
#[derive(Clone)]
pub(crate) struct Letting {
    /// How large the value of the key is. No key when zero.
    pub(crate) bytes: usize,
    /// Why a page of the snapshot is not read, when it is not.
    pub(crate) fault: Option<&'static str>,
    /// Whether the pages of a snapshot are read as they are asked for.
    pub(crate) reading: (watch::Sender<bool>, watch::Receiver<bool>),
    pub(crate) released: Arc<AtomicUsize>,
}

impl Default for Letting {
    fn default() -> Self {
        Self {
            bytes: 0,
            fault: None,
            reading: watch::channel(true),
            released: Arc::default(),
        }
    }
}

impl Letting {
    /// How often a snapshot of the source was let go, by whoever held it.
    pub(crate) fn released(&self) -> usize {
        self.released.load(Ordering::Relaxed)
    }
}

impl KeyLoader for Letting {
    fn load<'a>(&'a self, _key: &'a [u8]) -> BoxFuture<'a, Result<Option<Bytes>, SourceError>> {
        Box::pin(std::future::ready(Ok(None)))
    }
}

impl DatasetSource for Letting {
    fn submit(&self, _request: ChangeRequest) -> BoxFuture<'_, Result<WriteReceipt, SourceError>> {
        Box::pin(std::future::ready(Err(SourceError::Unavailable(
            "nothing is committed in these tests".to_owned(),
        ))))
    }

    fn open_snapshot(&self) -> BoxFuture<'_, Result<Box<dyn Snapshot>, SourceError>> {
        let snapshot = Box::new(self.clone()) as Box<dyn Snapshot>;
        Box::pin(std::future::ready(Ok(snapshot)))
    }

    fn changes_after(
        &self,
        _cursor: DataCursor,
    ) -> BoxFuture<'_, Result<Vec<ChangeBatch>, SourceError>> {
        Box::pin(std::future::ready(Ok(Vec::new())))
    }

    fn head(&self) -> BoxFuture<'_, Result<DataCursor, SourceError>> {
        Box::pin(std::future::ready(Ok(DataCursor::start_of(
            HistoryId::mint(),
        ))))
    }
}

impl Snapshot for Letting {
    fn cursor(&self) -> DataCursor {
        DataCursor::start_of(HistoryId::mint())
    }

    fn page<'a>(
        &'a self,
        after: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<SnapshotPage, SourceError>> {
        Box::pin(async move {
            let mut reading = self.reading.1.clone();
            reading.wait_for(|open| *open).await.unwrap();
            if let Some(why) = self.fault {
                return Err(SourceError::Unavailable(why.to_owned()));
            }
            Ok(SnapshotPage {
                entries: (after.is_none() && self.bytes > 0)
                    .then(|| Entry {
                        key: b"k".to_vec(),
                        value: vec![b'v'; self.bytes].into(),
                        cursor: None,
                    })
                    .into_iter()
                    .collect(),
                more: after.is_none() && self.bytes > 0,
            })
        })
    }

    fn done(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.released.fetch_add(1, Ordering::Relaxed);
        })
    }
}
