use tokio::time::Instant;

use crate::client::DirectoryClient;
use crate::client::ExchangeOutcome;
use crate::holder::BootKey;
use crate::id::SessionId;
use crate::protocol::SessionRequest;
use crate::registration::pending_command::PendingCommand;
use crate::registration::renew_attempt::RenewAttempt;
use crate::server::state_machine::CommandReply;

/// The one item the driver has in flight, of which there is never more than one: a
/// command or a renew. Boxing the command for the size of a renew would cost an
/// allocation per command.
#[allow(clippy::large_enum_variant)]
pub(crate) enum Inflight {
    Command(PendingCommand),
    Renew(RenewAttempt),
}

impl Inflight {
    /// Give the item an attempt of its own, unless it has one. The attempt ends at
    /// `deadline`.
    pub(crate) fn start_exchange(
        &mut self,
        client: &DirectoryClient,
        holder: &BootKey,
        session: SessionId,
        deadline: Instant,
    ) {
        let cluster = client.cluster();
        match self {
            Self::Command(pending) if pending.exchange.is_none() => {
                // The proof is made for the content of the command, so an attempt that
                // is sent again carries a proof of the same command.
                let proof = Some(holder.sign_command(session, pending.seq, &pending.body));
                let request = SessionRequest::Command {
                    cluster,
                    session,
                    seq: pending.seq,
                    body: pending.body.clone(),
                    proof,
                };
                let client = client.clone();
                pending.exchange = Some(Box::pin(async move {
                    client.session_exchange(&request, deadline).await
                }));
            }
            Self::Renew(renew) if renew.exchange.is_none() => {
                let proof = Some(holder.sign_renew(session, renew.round));
                let request = SessionRequest::Renew {
                    cluster,
                    session,
                    round: renew.round,
                    proof,
                };
                let client = client.clone();
                renew.exchange = Some(Box::pin(async move {
                    client.session_exchange(&request, deadline).await
                }));
            }
            _ => {}
        }
    }

    /// Resolve with the outcome of the attempt of this item. Without an attempt it
    /// never resolves.
    pub(crate) async fn outcome(&mut self) -> ExchangeOutcome<CommandReply> {
        let exchange = match self {
            Self::Command(pending) => pending.exchange.as_mut(),
            Self::Renew(renew) => renew.exchange.as_mut(),
        };
        match exchange {
            Some(exchange) => exchange.await,
            None => std::future::pending().await,
        }
    }
}

/// Resolve with the outcome of the attempt of the item in flight. Without an item it
/// never resolves.
pub(crate) async fn outcome_of(inflight: &mut Option<Inflight>) -> ExchangeOutcome<CommandReply> {
    match inflight {
        Some(inflight) => inflight.outcome().await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::sync::oneshot;
    use tokio::time::Instant;

    use crate::client::DirectoryClient;
    use crate::holder::BootKey;
    use crate::id::CommandSeq;
    use crate::id::RenewRound;
    use crate::id::SessionId;
    use crate::registration::LeaseClock;
    use crate::registration::pending_command::PendingCommand;
    use crate::registration::renew_attempt::RenewAttempt;
    use crate::registration::waiter::Waiter;
    use crate::server::state_machine::SessionCommand;

    use super::Inflight;
    use super::outcome_of;

    /// Where the attempt of the item under way is kept, to tell one from another.
    fn attempt_of(inflight: &Inflight) -> Option<usize> {
        let exchange = match inflight {
            Inflight::Command(pending) => pending.exchange.as_ref(),
            Inflight::Renew(renew) => renew.exchange.as_ref(),
        };
        exchange.map(|exchange| std::ptr::from_ref(&**exchange) as *const () as usize)
    }

    #[tokio::test]
    async fn an_item_without_an_attempt_never_resolves() {
        // The driver waits on the outcome of its item as it waits on everything else.
        // An outcome ready at once, with no attempt behind it, would have it spin.
        let mut renew = Some(Inflight::Renew(RenewAttempt::new(
            RenewRound::FIRST,
            LeaseClock.now(),
        )));
        let waited =
            tokio::time::timeout(Duration::from_millis(20), renew.as_mut().unwrap().outcome())
                .await;
        assert!(waited.is_err(), "nothing resolves without an attempt");

        let mut nothing: Option<Inflight> = None;
        let waited =
            tokio::time::timeout(Duration::from_millis(20), outcome_of(&mut nothing)).await;
        assert!(waited.is_err(), "nothing resolves without an item");
    }

    #[tokio::test]
    async fn an_item_is_given_one_attempt_and_keeps_it() {
        let client = DirectoryClient::reaching_nobody();
        let holder = BootKey::generate();
        let session = SessionId::from_log_position(client.cluster(), 1);
        let (reply, _kept) = oneshot::channel();
        let command = PendingCommand::new(
            CommandSeq::FIRST,
            SessionCommand::Drain,
            Waiter::impatient(reply),
        );
        let renew = RenewAttempt::new(RenewRound::FIRST, LeaseClock.now());
        for mut item in [Inflight::Command(command), Inflight::Renew(renew)] {
            assert_eq!(attempt_of(&item), None);

            // The driver asks for an attempt at every turn of its loop. Only the first
            // gives one: a new attempt each turn would start over each time, and never
            // come to anything.
            let until = Instant::now() + Duration::from_secs(1);
            item.start_exchange(&client, &holder, session, until);
            let first = attempt_of(&item);
            assert!(first.is_some());
            item.start_exchange(&client, &holder, session, until);
            assert_eq!(attempt_of(&item), first, "the attempt under way is kept");
        }
    }
}
