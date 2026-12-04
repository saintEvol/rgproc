use crate::id::ClusterId;
use crate::id::Revision;
use crate::protocol::Interrupt;
use crate::server::state_machine::NameView;

/// One event of a watch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchEvent {
    /// A complete view of the name at a log position, as the cluster serves it: the
    /// first event, and the first event after an interruption. `None` when the name does
    /// not exist.
    Snapshot {
        cluster: ClusterId,
        revision: Revision,
        name: Option<NameView>,
    },

    /// The name changed since the previous event. `None` when it stopped existing.
    Changed {
        cluster: ClusterId,
        revision: Revision,
        name: Option<NameView>,
    },

    /// The view lost continuity. Nothing is delivered until a snapshot restores it.
    Interrupted(Interrupt),
}
