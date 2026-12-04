//! The snapshots a host pins for its callers, and the pages it answers of them.

use std::sync::Arc;
use std::time::Instant;

use crate::cache::Snapshot;
use crate::cache::channel::data_reply::DataReply;
use crate::cache::channel::data_service::asking::Asking;
use crate::cache::channel::data_service::data_service::DataService;
use crate::cache::channel::refusal::Refusal;
use crate::cache::channel::snapshot_id::SnapshotId;
use crate::id::Principal;

impl DataService {
    /// Let go of the snapshot pinned under `snapshot`, and give it.
    pub(in crate::cache::channel::data_service) fn let_go(
        &self,
        snapshot: SnapshotId,
    ) -> Option<Arc<dyn Snapshot>> {
        self.pinned().unpin(snapshot)
    }

    /// Let go of snapshots the host pinned, as whoever asked for them is done with
    /// them: what the source holds for them is released now, and not when it is given
    /// up on.
    pub(in crate::cache::channel::data_service) async fn release(
        &self,
        let_go: Vec<Arc<dyn Snapshot>>,
    ) {
        for snapshot in let_go {
            snapshot.done().await;
        }
    }

    /// Take a snapshot for `caller` and pin it under `snapshot`.
    ///
    /// Refused when the source gives none, or when every snapshot that could make way
    /// is being read. A snapshot that is taken and then not pinned is let go at once.
    async fn take(&self, caller: &Principal, snapshot: SnapshotId) -> Result<(), Refusal> {
        // Every caller that follows the dataset gives the host a moment to let go of
        // the snapshots that nobody reads any more. The lock of the pinned snapshots
        // is held for the look only: what is done with the snapshots it gives up is
        // done without it.
        let (full, idle) = {
            let mut pinned = self.pinned();
            let idle = pinned.evict_idle(Instant::now());
            // Asked for before the snapshot is taken: taking one is the dear part.
            (pinned.full(caller, Instant::now()), idle)
        };
        self.release(idle).await;
        if full {
            return Err(Refusal::Busy);
        }
        let taken = self
            .source
            .open_snapshot()
            .await
            .map_err(Refusal::from_source)?;
        // The lock of the pinned snapshots is let go before anything is awaited: what
        // is done with the snapshots it gave is done without it.
        let (idle, pinned_yet) = {
            let mut pinned = self.pinned();
            let idle = pinned.evict_idle(Instant::now());
            (
                idle,
                pinned.pin(snapshot, caller, Arc::from(taken), Instant::now()),
            )
        };
        let pinned_yet = match pinned_yet {
            Ok(made_way) => {
                self.release(idle.into_iter().chain(made_way).collect())
                    .await;
                true
            }
            // Every snapshot is being read: the one that was taken is let go at once.
            Err(not_pinned) => {
                self.release(idle).await;
                not_pinned.done().await;
                false
            }
        };
        if pinned_yet {
            Ok(())
        } else {
            Err(Refusal::Busy)
        }
    }

    /// One page of the snapshot pinned under `snapshot`.
    ///
    /// The request for a first page opens the snapshot and pins it. Every page comes
    /// from the state it was taken at, a first page asked for again included.
    pub(in crate::cache::channel::data_service) async fn snapshot_page(
        &self,
        caller: &Principal,
        snapshot: SnapshotId,
        after: Option<Vec<u8>>,
    ) -> DataReply {
        // The snapshot stays pinned only while this request is under way: one that is
        // not answered, because its caller hung up or the host gave up on it, does not
        // keep its caller's snapshot.
        let mut asking = Asking::new(self, snapshot);
        // Whether the snapshot is pinned is seen first, on its own: the lock of the
        // pinned snapshots is not held into what follows.
        let unpinned = self.pinned().get(snapshot).is_none();
        if unpinned {
            if after.is_some() {
                // The caller is past the first page of a snapshot that was let go.
                return DataReply::Refused(Refusal::SnapshotGone);
            }
            if let Err(refusal) = self.take(caller, snapshot).await {
                return DataReply::Refused(refusal);
            }
        }
        // The page is read without the lock of the pinned snapshots held. The snapshot
        // is taken for that in the step that counts it as being read: it is taken from
        // its caller by nobody meanwhile.
        let Some(pinned) = self.pinned().reading(snapshot) else {
            return DataReply::Refused(Refusal::SnapshotGone);
        };
        asking.marked();
        match pinned.page(after.as_deref()).await {
            Ok(page) => {
                let let_go = {
                    let mut held = self.pinned();
                    if page.more {
                        // The caller is still reading, so its snapshot stays.
                        held.read_at(snapshot, Instant::now());
                        None
                    } else {
                        held.unpin(snapshot)
                    }
                };
                asking.keep();
                self.release(let_go.into_iter().collect()).await;
                DataReply::Page {
                    cursor: pinned.cursor(),
                    entries: page.entries,
                    more: page.more,
                }
            }
            Err(error) => {
                let let_go = self.let_go(snapshot);
                asking.keep();
                self.release(let_go.into_iter().collect()).await;
                DataReply::Refused(Refusal::from_source(error))
            }
        }
    }
}
