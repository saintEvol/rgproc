//! A page of a snapshot that a host answers: the snapshot stays pinned only while the
//! answer is under way.

use crate::cache::channel::data_service::data_service::DataService;
use crate::cache::channel::snapshot_id::SnapshotId;

/// Unpins the snapshot when it goes, unless it is told to keep it.
///
/// A request that is not answered, because its caller hung up, or the host gave up on
/// it, or it failed, does not keep its caller's snapshot: the next page of it is
/// refused as gone, and the caller loads again. While a page is being read, the
/// snapshot counts as being read, and is taken from its caller by nobody.
pub(super) struct Asking<'a> {
    service: &'a DataService,
    snapshot: SnapshotId,
    keep: bool,
    asking: bool,
}

impl<'a> Asking<'a> {
    pub(super) fn new(service: &'a DataService, snapshot: SnapshotId) -> Self {
        Self {
            service,
            snapshot,
            keep: false,
            asking: false,
        }
    }

    /// The snapshot was taken to be read, in the step that counts it as being read.
    pub(super) fn marked(&mut self) {
        self.asking = true;
    }

    /// The snapshot stays pinned for whoever asks for its next page.
    pub(super) fn keep(&mut self) {
        self.keep = true;
    }
}

impl Drop for Asking<'_> {
    fn drop(&mut self) {
        if self.keep {
            if self.asking {
                self.service.pinned().answered(self.snapshot);
            }
        } else {
            self.service.let_go(self.snapshot);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::Poll;
    use std::time::Duration;
    use std::time::Instant;

    use futures::future::poll_fn;

    use crate::cache::channel::DataRequest;
    use crate::cache::channel::data_reply::DataReply;
    use crate::cache::channel::data_service::testing::served;
    use crate::cache::channel::pinned::IDLE;
    use crate::cache::channel::snapshot_id::SnapshotId;
    use crate::cache::letting::Letting;

    #[tokio::test]
    async fn a_page_that_is_asked_for_and_not_answered_does_not_keep_the_snapshot() {
        let letting = Letting {
            bytes: 4,
            ..Letting::default()
        };
        let (service, dataset, reader, holder) = served(Arc::new(letting.clone()));
        let snapshot = SnapshotId::mint();
        let first = service
            .handle(
                Some(reader.clone()),
                DataRequest::Snapshot {
                    dataset: dataset.clone(),
                    snapshot,
                    after: None,
                    holder,
                },
            )
            .await;
        assert!(
            matches!(first, DataReply::Page { more: true, .. }),
            "{first:?}"
        );

        // The pages are held, and the next one is asked for.
        {
            letting.reading.0.send_replace(false);
            let asking = service.snapshot_page(&reader, snapshot, Some(b"k".to_vec()));
            tokio::pin!(asking);
            let polled = poll_fn(|cx| Poll::Ready(Pin::new(&mut asking).poll(cx))).await;
            assert!(polled.is_pending());
            assert!(
                service.pinned().get(snapshot).is_some(),
                "the snapshot is held while its page is read"
            );

            // It counts as being read: long after, when it would be idle, it is not
            // let go, nor taken from its caller, while the page is under way.
            let long_after = Instant::now() + IDLE + Duration::from_secs(1);
            assert!(service.pinned().evict_idle(long_after).is_empty());
            assert!(service.pinned().get(snapshot).is_some());
        }

        // The asking is given up, as when its caller hung up: the snapshot is not kept
        // for it. What the source holds for it is let go once the host gives up on it,
        // and not now.
        assert!(service.pinned().get(snapshot).is_none());
        assert_eq!(letting.released(), 0);
    }
}
