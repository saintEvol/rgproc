use crate::server::raft_types::LogId;
use crate::server::state_machine::Effect;

/// What one applied batch changed, for the lease observation and the watches.
#[derive(Debug, Clone)]
pub(crate) struct AppliedChanges {
    /// The last entry of the batch, or `None` for a batch without entries.
    pub applied: Option<LogId>,
    pub effects: Vec<Effect>,
}

impl AppliedChanges {
    /// The log position the batch was applied to, before any entry was applied.
    pub(crate) fn position(&self) -> Option<u64> {
        self.applied.as_ref().map(|log_id| log_id.index)
    }
}
