use crate::client::ClientError;
use crate::registration::command_receipt::CommandReceipt;
use crate::registration::pending_command::PendingCommand;
use crate::registration::waiter::Waiter;
use crate::server::state_machine::SessionCommand;

/// A command waiting for its turn: the driver keeps one item in flight at a time.
pub(crate) enum Queued {
    /// Not sent yet; it takes the next sequence number when it starts.
    Fresh {
        body: SessionCommand,
        waiter: Waiter,
    },

    /// Sent under its sequence number and parked while a renew went first. It keeps
    /// that number when it starts again.
    Parked(PendingCommand),
}

impl Queued {
    /// Answer the caller of the queued command, which is not sent any more.
    pub(crate) fn resolve(self, result: Result<CommandReceipt, ClientError>) {
        match self {
            Self::Fresh { waiter, .. } => waiter.answer(result),
            Self::Parked(parked) => parked.resolve(result),
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::oneshot;

    use crate::client::ClientError;
    use crate::client::LostReason;
    use crate::id::CommandSeq;
    use crate::registration::pending_command::PendingCommand;
    use crate::registration::waiter::Waiter;
    use crate::server::state_machine::SessionCommand;

    use super::Queued;

    #[tokio::test]
    async fn a_command_that_is_not_sent_any_more_answers_its_caller_and_a_parked_one_every_caller()
    {
        // One that was never sent, under no number, and one parked under its number
        // while a renew went first, joined by a second caller of the same content.
        let (reply, fresh_heard) = oneshot::channel();
        let fresh = Queued::Fresh {
            body: SessionCommand::Drain,
            waiter: Waiter::impatient(reply),
        };
        let (reply, first_heard) = oneshot::channel();
        let (second, second_heard) = oneshot::channel();
        let mut parked = PendingCommand::new(
            CommandSeq::FIRST,
            SessionCommand::Drain,
            Waiter::impatient(reply),
        );
        parked.waiters.push(Waiter::patient(second));
        let parked = Queued::Parked(parked);

        // The session is lost while both wait: every caller hears why.
        let lost = Err(ClientError::Lost(LostReason::LeaseExpired));
        fresh.resolve(lost.clone());
        parked.resolve(lost.clone());
        assert_eq!(fresh_heard.await, Ok(lost.clone()));
        assert_eq!(first_heard.await, Ok(lost.clone()));
        assert_eq!(second_heard.await, Ok(lost));
    }
}
