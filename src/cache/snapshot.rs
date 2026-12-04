use futures::future::BoxFuture;

use crate::cache::DataCursor;
use crate::cache::SnapshotPage;
use crate::cache::SourceError;

/// A consistent full view of a dataset, read page by page.
///
/// The view is taken as it was at one cursor. What changed after that cursor is not in
/// it, and is read from the source with `changes_after`.
pub trait Snapshot: Send + Sync {
    /// The cursor the snapshot is consistent at.
    fn cursor(&self) -> DataCursor;

    /// The entries after `key`, in key order, and whether more follow. The first page
    /// is asked for with `None`.
    fn page<'a>(
        &'a self,
        after: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<SnapshotPage, SourceError>>;

    /// The caller is done with the snapshot, however reading it went. What the source
    /// holds for the caller only is let go now, and not when it is given up on.
    fn done(&self) -> BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }
}
