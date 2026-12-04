use futures::future::BoxFuture;

use crate::cache::ChangeBatch;
use crate::cache::ChangeRequest;
use crate::cache::DataCursor;
use crate::cache::KeyLoader;
use crate::cache::Snapshot;
use crate::cache::SourceError;
use crate::cache::WriteReceipt;

/// The authoritative side of a dataset: what commits its changes, and what it is read
/// back through.
///
/// A dataset has exactly one of it. The source says which history its cursors are in,
/// and keeps the changes of that history for a while, so that a view that fell behind
/// can read what it missed.
pub trait DatasetSource: KeyLoader {
    /// Commit a change request.
    ///
    /// Every change of the request applies, or none does. A request that comes again
    /// under its id is answered with the receipt of its first application, and changes
    /// nothing a second time, for as long as the source keeps that receipt. A
    /// conditional change whose key is not where it expects it is refused with
    /// [`SourceError::Conflict`], and changes nothing.
    fn submit(&self, request: ChangeRequest) -> BoxFuture<'_, Result<WriteReceipt, SourceError>>;

    /// A consistent full view of the dataset.
    fn open_snapshot(&self) -> BoxFuture<'_, Result<Box<dyn Snapshot>, SourceError>>;

    /// The change batches after `cursor`, in order, that the source still keeps.
    ///
    /// An answer carries as many of them as the source gives at once. What follows is
    /// read by asking again from where the answer ends, so a caller reads on until an
    /// answer is empty.
    fn changes_after(
        &self,
        cursor: DataCursor,
    ) -> BoxFuture<'_, Result<Vec<ChangeBatch>, SourceError>>;

    /// The cursor of the last committed change.
    fn head(&self) -> BoxFuture<'_, Result<DataCursor, SourceError>>;

    /// What wakes a caller that waits for the source to change, when the source can
    /// say so.
    ///
    /// The receiver sees a new value whenever the source commits a change. `None` for
    /// a source that cannot say so: a caller that waits for a change asks it again
    /// from time to time.
    fn changes_committed(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        None
    }
}
