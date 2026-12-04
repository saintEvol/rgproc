use crate::server::state_machine::CommandReply;
use crate::server::state_machine::Effect;

/// The outcome of applying one entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Applied {
    pub reply: CommandReply,
    pub effects: Vec<Effect>,
}

impl Applied {
    pub(crate) fn new(reply: CommandReply, effects: Vec<Effect>) -> Self {
        Self { reply, effects }
    }
}
