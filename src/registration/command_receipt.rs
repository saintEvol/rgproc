use crate::id::Revision;
use crate::server::state_machine::CommandReply;

/// The reply to a command of the session, with the log position it was applied at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandReceipt {
    pub revision: Revision,
    pub reply: CommandReply,
}
