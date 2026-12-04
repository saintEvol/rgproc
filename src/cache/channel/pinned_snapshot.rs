use std::sync::Arc;
use std::time::Instant;

use crate::cache::Snapshot;
use crate::id::Principal;

/// A snapshot a host pins for a caller.
pub(super) struct PinnedSnapshot {
    /// Who asked for it.
    pub(super) caller: Principal,
    /// When its caller was last answered a page of it.
    pub(super) answered: Instant,
    /// How many pages of it are being read for its caller now. Such a snapshot is
    /// being read, whatever was last answered.
    pub(super) asking: usize,
    pub(super) snapshot: Arc<dyn Snapshot>,
}
