//! Turning the results of Raft API calls into the replies of the client listener.

use std::time::Duration;

use openraft::LinearizerOption;
use openraft::ReadPolicy;
use openraft::errors::ClientWriteError;
use openraft::errors::Fatal;
use openraft::errors::ForwardToLeader;
use openraft::errors::LinearizableReadError;
use openraft::errors::RaftError;
use openraft::errors::decompose::DecomposeResult;
use openraft::raft::ClientWriteResponse;

use crate::id::ClusterId;
use crate::id::Revision;
use crate::protocol::LeaderHint;
use crate::protocol::NodeReply;
use crate::protocol::UnavailableReason;
use crate::server::raft_types::Raft;
use crate::server::raft_types::TypeConfig;
use crate::server::state_machine::CommandReply;

/// What a read barrier decided.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Barrier {
    /// The node confirmed its leadership with a quorum. Its state is authoritative.
    Confirmed,
    /// Another node has to take the request.
    Forward(Option<LeaderHint>),
    /// No authoritative answer exists right now.
    Unavailable(UnavailableReason),
}

/// Ask the node to confirm its leadership with a quorum and to apply through that point.
pub(crate) async fn read_barrier(raft: &Raft) -> Barrier {
    // The barrier of a leader that hears no quorum waits no longer than this. The wait
    // of OpenRaft by default is a whole leader lease, which a caller would outlive first
    // and report as a timeout instead of the reason.
    const QUORUM_WAIT: Duration = Duration::from_secs(1);
    let option = LinearizerOption::from(ReadPolicy::ReadIndex).with_wait_timeout(QUORUM_WAIT);
    match raft.ensure_linearizable(option).await {
        Ok(_) => Barrier::Confirmed,
        Err(RaftError::APIError(LinearizableReadError::ForwardToLeader(forward))) => {
            Barrier::Forward(leader_hint(&forward))
        }
        Err(RaftError::APIError(LinearizableReadError::QuorumNotEnough(_))) => {
            Barrier::Unavailable(UnavailableReason::NoQuorum)
        }
        Err(RaftError::Fatal(error)) => {
            node_stopped(
                &RaftError::Fatal(error),
                "while a read waited for a barrier",
            );
            Barrier::Unavailable(UnavailableReason::NotReady)
        }
    }
}

/// Report a Raft node that no longer serves a request.
///
/// A node that was shut down on request is an ordinary event of a shutdown. Any other
/// stop is a failure of this voter, which an operator has to see.
pub(crate) fn node_stopped(error: &RaftError<TypeConfig>, waiting: &str) {
    if matches!(error, RaftError::Fatal(Fatal::Stopped)) {
        tracing::debug!(%error, "the Raft node was shut down {waiting}");
    } else {
        tracing::error!(%error, "the Raft node stopped {waiting}");
    }
}

/// Where to send the request next, as the node knows it.
pub(crate) fn leader_hint(forward: &ForwardToLeader<TypeConfig>) -> Option<LeaderHint> {
    let node_id = forward.leader_id?;
    let client_addr = forward
        .leader_node
        .as_ref()
        .map(|peer| peer.client_addr.clone())?;
    Some(LeaderHint {
        node_id,
        client_addr,
    })
}

/// Turn the result of a write into the reply of the node.
pub(crate) fn written(
    result: Result<
        ClientWriteResponse<TypeConfig>,
        RaftError<TypeConfig, ClientWriteError<TypeConfig>>,
    >,
    cluster: ClusterId,
) -> NodeReply<CommandReply> {
    match result.decompose() {
        Ok(Ok(response)) => NodeReply::Answered {
            cluster,
            revision: Some(Revision::new(response.log_id.index)),
            value: response.data,
        },
        // The node rejected the proposal before appending it: nothing was taken.
        Ok(Err(ClientWriteError::ForwardToLeader(forward))) => NodeReply::Forward {
            cluster,
            leader: leader_hint(&forward),
        },
        // The node appended the entry and then dropped it when it adopted another
        // leader. The entry may still commit: the caller resends the same identity.
        Ok(Err(ClientWriteError::LogEntryDiscarded(forward))) => NodeReply::Unknown {
            cluster,
            leader: leader_hint(&forward),
        },
        Ok(Err(error)) => {
            tracing::warn!(%error, "Raft refused a write the node did not expect");
            NodeReply::Unavailable {
                cluster,
                reason: UnavailableReason::NoQuorum,
            }
        }
        Err(error) => {
            node_stopped(&error, "while serving a write");
            // The node cannot say what became of the request. It may have appended the
            // entry before it stopped, so the caller is told the outcome is unknown and
            // sends the request again under its identity: "not taken" could make it issue
            // a new command past one that was.
            NodeReply::Unknown {
                cluster,
                leader: None,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use openraft::errors::Fatal;
    use openraft::errors::RaftError;

    use crate::id::ClusterId;
    use crate::protocol::NodeReply;
    use crate::server::raft_types::TypeConfig;
    use crate::server::state_machine::CommandReply;

    use super::written;

    #[test]
    fn a_node_that_stopped_says_the_outcome_is_unknown_and_not_that_nothing_was_taken() {
        let cluster = ClusterId::mint();
        let stopped = RaftError::<TypeConfig, _>::Fatal(Fatal::Stopped);
        let reply: NodeReply<CommandReply> = written(Err(stopped), cluster);
        assert_eq!(
            reply,
            NodeReply::Unknown {
                cluster,
                leader: None
            }
        );
    }
}
