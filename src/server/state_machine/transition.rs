use crate::server::state_machine::CommandReply;
use crate::server::state_machine::Effect;
use crate::server::state_machine::Rejection;

/// The reply and the effects one state transition decided on.
pub(super) struct Transition {
    pub reply: CommandReply,
    pub effects: Vec<Effect>,
}

impl Transition {
    /// A reply that changed nothing: a refusal, or a replay of an earlier result.
    pub(super) fn unchanged(reply: CommandReply) -> Self {
        Self {
            reply,
            effects: Vec::new(),
        }
    }

    /// A determinate refusal; the directory commits it and keeps it as the reply.
    pub(super) fn refused(rejection: Rejection) -> Self {
        Self::unchanged(CommandReply::Rejected(rejection))
    }

    /// A reply together with the effects the change produced.
    pub(super) fn changed(reply: CommandReply, effects: Vec<Effect>) -> Self {
        Self { reply, effects }
    }
}
