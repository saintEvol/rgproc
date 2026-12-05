//! The close of a session that is the registration's own, handed over or refused for
//! no fault of the numbers, and is held no more.

use tokio::time::Instant;

use crate::client::DirectoryClient;
use crate::client::ExchangeOutcome;
use crate::holder::BootKey;
use crate::id::CommandSeq;
use crate::id::SessionId;
use crate::protocol::SessionRequest;
use crate::server::state_machine::CommandReply;
use crate::server::state_machine::Rejection;
use crate::server::state_machine::SessionCommand;

/// How many times the close is sent at the most: once, and then at most three times
/// more, each time the directory names a number it does not take it under.
const MOST_SENDS: usize = 4;

/// One bounded series of attempts to close the session of a registration nobody
/// holds any more.
///
/// Only a registration whose session is its own is closed this way: one the
/// application received, or one whose names were refused for no fault of the numbers.
/// One refused for a
/// fault of the numbers or abandoned while it was being made closes nothing: its
/// session may have been taken over by a registration of the same start made again,
/// which a close would end.
///
/// The command that was under way when the last handle went left its number behind,
/// and nothing says whether a node took it. So the close is sent under the next number;
/// when the directory says that one skips ahead, it is sent under the number the
/// directory expects, and when it says the number repeats one already applied, under
/// the next after that. It owns what it needs, so that no borrow of a driver is held
/// across its await.
pub(crate) async fn close_unattended(
    client: DirectoryClient,
    holder: BootKey,
    session: SessionId,
    seq: CommandSeq,
    deadline: Instant,
) {
    let mut seq = seq;
    for _ in 0..MOST_SENDS {
        // The close is a command of the session like any other: it carries the proof of
        // the holder, made for the number it is sent under.
        let proof = Some(holder.sign_command(session, seq, &SessionCommand::Close));
        let request = SessionRequest::Command {
            cluster: client.cluster(),
            session,
            seq,
            body: SessionCommand::Close,
            proof,
        };
        match client.session_exchange(&request, deadline).await {
            ExchangeOutcome::Answered {
                value: CommandReply::Rejected(Rejection::SequenceGap { expected, .. }),
                ..
            } => seq = expected,
            ExchangeOutcome::Answered {
                value: CommandReply::Rejected(Rejection::SequenceReused { seq: reused }),
                ..
            } => seq = reused.next(),
            // Closed, already gone, refused for another reason, or no node answered in
            // the time there was: nothing more this close can do.
            _ => return,
        }
    }
}
