//! What became of the proposal to reclaim a session whose window ran out.

use openraft::errors::ClientWriteError;
use openraft::errors::RaftError;
use openraft::raft::ClientWriteResponse;
use tokio::time::error::Elapsed;

use crate::server::raft_types::TypeConfig;
use crate::server::state_machine::CommandReply;

/// The answer of Raft to a proposal to reclaim a session, or none within the time.
pub(super) type Answer = Result<
    Result<ClientWriteResponse<TypeConfig>, RaftError<TypeConfig, ClientWriteError<TypeConfig>>>,
    Elapsed,
>;

/// What became of the proposal to reclaim a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Reclaim {
    /// The session was reclaimed. Nothing is left to watch.
    Expired,
    /// Raft answered, and the directory did not let the reclaim hit: the session was
    /// observed again since the leader watched it, or it ended. The apply that moved
    /// it sent its effects before this answer was sent: in an earlier step, or, when
    /// the entry that moved the session and the reclaim were applied in one batch, in
    /// the step that answers this call, right after the replies, with nothing awaited
    /// between. They wait for the one that watched, which reads none of them before it
    /// has this answer, and watches the session anew, as it is. What was watched
    /// before is dropped, for its revision is stale and a proposal under it would
    /// never hit.
    Missed,
    /// Nothing was decided: no answer came in time, or the node would not take the
    /// proposal. It may be applied yet. It is conditional, so that is harmless, and
    /// the session is watched again as it was.
    Undecided,
}

impl Reclaim {
    pub(super) fn of(answer: &Answer) -> Self {
        match answer {
            Ok(Ok(response)) if matches!(response.data, CommandReply::Expired { .. }) => {
                Self::Expired
            }
            Ok(Ok(_)) => Self::Missed,
            _ => Self::Undecided,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use openraft::RaftTypeConfig;
    use openraft::raft::ClientWriteResponse;
    use openraft::vote::RaftLeaderIdExt;

    use crate::id::ClusterId;
    use crate::id::NodeId;
    use crate::id::SessionId;
    use crate::server::raft_types::LogId;
    use crate::server::raft_types::TypeConfig;
    use crate::server::state_machine::CommandReply;
    use crate::server::state_machine::ExpiryMiss;

    use super::Answer;
    use super::Reclaim;

    /// The answer of Raft that carries `reply`.
    fn answered(reply: CommandReply) -> Answer {
        let leader = <TypeConfig as RaftTypeConfig>::LeaderId::new_committed(1, NodeId::new(1));
        Ok(Ok(ClientWriteResponse {
            log_id: LogId::new(leader, 7),
            data: reply,
            membership: None,
        }))
    }

    #[tokio::test]
    async fn only_an_answer_that_did_not_hit_tells_the_session_moved() {
        let session = SessionId::from_log_position(ClusterId::mint(), 3);
        assert_eq!(
            Reclaim::of(&answered(CommandReply::Expired { session })),
            Reclaim::Expired
        );

        // The session was observed again, or it is gone: the effects of that were
        // published no later than the step that carries this answer, and are still to
        // be consumed by the one that watched.
        for miss in [ExpiryMiss::RenewAdvanced, ExpiryMiss::SessionClosed] {
            assert_eq!(
                Reclaim::of(&answered(CommandReply::ExpiryNotApplicable {
                    reason: miss
                })),
                Reclaim::Missed,
                "{miss:?}"
            );
        }

        // No answer in time: nothing is decided.
        let late = tokio::time::timeout(Duration::from_millis(0), std::future::pending::<()>())
            .await
            .expect_err("nothing answers");
        assert_eq!(Reclaim::of(&Err(late)), Reclaim::Undecided);
    }
}
