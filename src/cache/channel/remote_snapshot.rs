use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;

use futures::future::BoxFuture;

use crate::cache::DataCursor;
use crate::cache::Snapshot;
use crate::cache::SnapshotPage;
use crate::cache::SourceError;
use crate::cache::channel::broken::Broken;
use crate::cache::channel::data_reply::DataReply;
use crate::cache::channel::data_request::DataRequest;
use crate::cache::channel::link::Link;
use crate::cache::channel::refusal::Refusal;
use crate::cache::channel::snapshot_id::SnapshotId;
use crate::cache::purpose::Purpose;

/// A snapshot of a dataset at a host, read page by page over the data channel.
///
/// The host pinned it under the id this snapshot gave it, so every page comes from the
/// state the first page came from.
pub(crate) struct RemoteSnapshot {
    link: Arc<Link>,
    id: SnapshotId,
    cursor: DataCursor,
    /// The first page, which came with the answer that says the cursor. It is given
    /// to whoever asks for the first page, so that it is asked for once.
    first: Mutex<Option<SnapshotPage>>,
}

impl RemoteSnapshot {
    /// Ask for the first page, which says which cursor the snapshot is at.
    pub(crate) async fn open(link: Arc<Link>) -> Result<Self, SourceError> {
        let id = SnapshotId::mint();
        let reply = link
            .send(Purpose::Sync, |dataset, holder| DataRequest::Snapshot {
                dataset: dataset.clone(),
                snapshot: id,
                after: None,
                holder: holder.clone(),
            })
            .await
            .map_err(Broken::into_source_error)?;
        match reply {
            DataReply::Page {
                cursor,
                entries,
                more,
            } => Ok(Self {
                link,
                id,
                cursor,
                first: Mutex::new(Some(SnapshotPage { entries, more })),
            }),
            DataReply::Refused(refusal) => Err(source_error(refusal)),
            other => Err(unexpected(&other)),
        }
    }

    async fn page(&self, after: Option<Vec<u8>>) -> Result<SnapshotPage, SourceError> {
        if after.is_none() {
            let mut first = self.first.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(first) = first.take() {
                return Ok(first);
            }
        }
        let reply = self
            .link
            .send(Purpose::Sync, |dataset, holder| DataRequest::Snapshot {
                dataset: dataset.clone(),
                snapshot: self.id,
                after: after.clone(),
                holder: holder.clone(),
            })
            .await
            .map_err(Broken::into_source_error)?;
        match reply {
            DataReply::Page { entries, more, .. } => Ok(SnapshotPage { entries, more }),
            DataReply::Refused(refusal) => Err(source_error(refusal)),
            other => Err(unexpected(&other)),
        }
    }
}

impl Snapshot for RemoteSnapshot {
    fn cursor(&self) -> DataCursor {
        self.cursor
    }

    fn done(&self) -> BoxFuture<'_, ()> {
        // The host holds the snapshot for this caller until the last page is read. A
        // caller that stops before is not held for until the host gives up on it.
        Box::pin(async move {
            let _ = self
                .link
                .send(Purpose::Sync, |dataset, holder| DataRequest::Release {
                    dataset: dataset.clone(),
                    snapshot: self.id,
                    holder: holder.clone(),
                })
                .await;
        })
    }

    fn page<'a>(
        &'a self,
        after: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<SnapshotPage, SourceError>> {
        Box::pin(self.page(after.map(|key| key.to_vec())))
    }
}

/// What a refusal of a host means to the caller of the dataset.
pub(crate) fn source_error(refusal: Refusal) -> SourceError {
    use crate::cache::channel::refusal::Refusal as R;
    match refusal {
        R::NotPermitted => SourceError::NotPermitted,
        R::Indeterminate(reason) => SourceError::Indeterminate(reason),
        R::HistoryChanged { left } => SourceError::HistoryChanged { left },
        R::Compacted { earliest } => SourceError::Compacted { earliest },
        R::Conflict { found } => SourceError::Conflict { found },
        R::Busy => SourceError::Busy,
        R::TooLarge | R::TooManyKeys => SourceError::TooLarge,
        R::Capacity => SourceError::Capacity,
        other => SourceError::Unavailable(other.to_string()),
    }
}

/// The error for a reply that does not belong to the request.
pub(crate) fn unexpected(reply: &DataReply) -> SourceError {
    SourceError::Unavailable(format!(
        "the host answered with another kind of reply: {reply:?}"
    ))
}
