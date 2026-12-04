//! Running blocking RocksDB work off the async runtime, with the errors OpenRaft expects.

use std::io;

use openraft::type_config::TypeConfigExt;

use crate::server::raft_types::TypeConfig;

/// Run `work` on a blocking thread and wait for it.
pub(crate) async fn blocking<T, F>(work: F) -> io::Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> io::Result<T> + Send + 'static,
{
    TypeConfig::spawn_blocking(work).await?
}

/// Start `work` on a blocking thread and return at once.
///
/// The work still runs when the returned future is dropped: a caller that stops waiting
/// must not cancel a flush that already has to report its result.
pub(crate) fn detached<T, F>(work: F)
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    // Dropping the handle detaches the task instead of cancelling it, which is the point.
    let _detached = TypeConfig::spawn_blocking(work);
}
