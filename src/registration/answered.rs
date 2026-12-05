//! What the reply a node gives to a command under way comes to for the session.

use crate::client::ClientError;
use crate::client::LostReason;
use crate::id::Revision;
use crate::registration::command_receipt::CommandReceipt;
use crate::registration::pending_command::PendingCommand;
use crate::server::state_machine::CommandReply;
use crate::server::state_machine::Rejection;
use crate::server::state_machine::SessionCommand;

/// What the directory came to, as it answered a command.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Answered {
    /// The command was applied. The session goes on with the reply.
    Applied(CommandReply),
    /// The command is over for its callers with this result. The session goes on.
    Settled(Result<CommandReceipt, ClientError>),
    /// The command is over for its callers with the error, and the directory took
    /// nothing of it: it does not show the sender as the holder of the session. The
    /// session goes on, and the next command is sent under the number of this one.
    Unproven(ClientError),
    /// The command is over for its callers with this result, and the session ends for
    /// the reason.
    Over(Result<CommandReceipt, ClientError>, LostReason),
}

impl PendingCommand {
    /// Read the reply the directory gave to this command at `revision`.
    pub(crate) fn answered(&self, revision: Option<Revision>, reply: CommandReply) -> Answered {
        let receipt = |reply| CommandReceipt {
            revision: revision.unwrap_or(Revision::BEFORE_ANY),
            reply,
        };
        let closes = matches!(self.body, SessionCommand::Close);
        match reply {
            // The directory no longer knows the session: it was reclaimed, or closed
            // elsewhere. It is also what the resend of a `Close` that applied is
            // answered: a `Close` leaves no session to record its receipt on. That is
            // the session this client closed, and the close is what it set out to do.
            CommandReply::Rejected(Rejection::AlreadyClosed) if closes => {
                Answered::Over(Ok(receipt(CommandReply::Closed)), LostReason::Closed)
            }
            CommandReply::Rejected(Rejection::AlreadyClosed) => Answered::Over(
                Err(ClientError::Lost(LostReason::Revoked)),
                LostReason::Revoked,
            ),
            // The proof of the holder did not show the sender as the holder. The
            // directory refuses the command before it records anything of it, so the
            // number of the command stays free: whoever failed the proof leaves it so
            // for the holder.
            CommandReply::Rejected(Rejection::ProofInvalid) => {
                Answered::Unproven(ClientError::Rejected(Rejection::ProofInvalid))
            }
            // A refusal the directory committed is final for the command.
            CommandReply::Rejected(rejection) => {
                Answered::Settled(Err(ClientError::Rejected(rejection)))
            }
            // The reply is of a kind the state machine gives to another command: the
            // node did not answer this one.
            reply if !reply.answers(&self.body) => Answered::Settled(Err(ClientError::Protocol(
                format!("the directory answered a command with the reply of another: {reply}"),
            ))),
            reply => Answered::Applied(reply),
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::oneshot;

    use crate::client::ClientError;
    use crate::client::LostReason;
    use crate::id::CommandSeq;
    use crate::id::Revision;
    use crate::registration::command_receipt::CommandReceipt;
    use crate::registration::pending_command::PendingCommand;
    use crate::registration::waiter::Waiter;
    use crate::server::state_machine::CommandReply;
    use crate::server::state_machine::Rejection;
    use crate::server::state_machine::SessionCommand;

    use super::Answered;

    /// A command of the session `body` names, with nobody waiting for it.
    fn command(body: SessionCommand) -> PendingCommand {
        let (reply, _kept) = oneshot::channel();
        PendingCommand::new(CommandSeq::FIRST, body, Waiter::impatient(reply))
    }

    #[test]
    fn a_reply_is_read_by_what_the_command_asked_for() {
        let at = Some(Revision::new(7));
        let receipt = |reply| CommandReceipt {
            revision: Revision::new(7),
            reply,
        };

        // A `Close` that finds the session gone is the close it set out to do: the
        // callers get its receipt, and the session is over as closed.
        assert_eq!(
            command(SessionCommand::Close)
                .answered(at, CommandReply::Rejected(Rejection::AlreadyClosed)),
            Answered::Over(Ok(receipt(CommandReply::Closed)), LostReason::Closed)
        );
        // Any other command that finds the session gone is one the directory took away.
        assert_eq!(
            command(SessionCommand::Drain)
                .answered(at, CommandReply::Rejected(Rejection::AlreadyClosed)),
            Answered::Over(
                Err(ClientError::Lost(LostReason::Revoked)),
                LostReason::Revoked
            )
        );
        // A refusal the directory committed is final for the command alone. This one
        // the directory gives: a `Ready` for a session it is draining.
        assert_eq!(
            command(SessionCommand::Ready {
                publications: Vec::new()
            })
            .answered(at, CommandReply::Rejected(Rejection::Draining)),
            Answered::Settled(Err(ClientError::Rejected(Rejection::Draining)))
        );
        // A command whose proof does not show the holder is refused for good, and its
        // number is left free: the next command is sent under it again.
        assert_eq!(
            command(SessionCommand::Drain)
                .answered(at, CommandReply::Rejected(Rejection::ProofInvalid)),
            Answered::Unproven(ClientError::Rejected(Rejection::ProofInvalid))
        );
        // The reply of another command is no answer to this one.
        assert!(matches!(
            command(SessionCommand::Drain).answered(at, CommandReply::Ready),
            Answered::Settled(Err(ClientError::Protocol(_)))
        ));
        // The reply of this command is applied, with the revision it was applied at.
        assert_eq!(
            command(SessionCommand::Drain).answered(at, CommandReply::Drained),
            Answered::Applied(CommandReply::Drained)
        );
        // Without a revision, as when nothing was applied, the receipt says so.
        assert_eq!(
            command(SessionCommand::Close)
                .answered(None, CommandReply::Rejected(Rejection::AlreadyClosed)),
            Answered::Over(
                Ok(CommandReceipt {
                    revision: Revision::BEFORE_ANY,
                    reply: CommandReply::Closed
                }),
                LostReason::Closed
            )
        );
    }
}
