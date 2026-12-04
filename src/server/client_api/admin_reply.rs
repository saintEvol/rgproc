//! The replies the handlers of management requests build from what Raft and the
//! cluster answered.

use crate::id::ClusterId;
use crate::protocol::AdminReply;
use crate::protocol::NodeReply;
use crate::protocol::UnavailableReason;
use crate::server::client_api::forwarding::leader_hint;
use crate::server::client_api::forwarding::node_stopped;
use crate::server::client_api::reply::answered;
use crate::server::network::http;
use crate::server::network::http::Reply;
use crate::server::raft_types::TypeConfig;
use openraft::errors::ChangeMembershipError;
use openraft::errors::ClientWriteError;
use openraft::errors::RaftError;

/// The reply for a write Raft refused, as far as it says why.
pub(super) fn refused_write(cluster: ClusterId, error: ClientWriteError<TypeConfig>) -> Reply {
    match error {
        ClientWriteError::ForwardToLeader(hint) => forwarded(cluster, &hint),
        ClientWriteError::LogEntryDiscarded(forward) => {
            http::json(&NodeReply::<AdminReply>::Unknown {
                cluster,
                leader: leader_hint(&forward),
            })
        }
        ClientWriteError::ChangeMembershipError(ChangeMembershipError::LearnerNotFound(
            learner,
        )) => refused_reply(
            cluster,
            AdminReply::NotALearner {
                voter: learner.node_id,
            },
        ),
        ClientWriteError::ChangeMembershipError(refused) => membership_refused(cluster, &refused),
        ClientWriteError::PreconditionFailed(refused) => membership_refused(cluster, &refused),
    }
}

/// The reply for an `initialize` that Raft refused.
pub(super) fn membership_error(
    cluster: ClusterId,
    error: RaftError<TypeConfig, openraft::errors::InitializeError<TypeConfig>>,
) -> Reply {
    match error {
        RaftError::APIError(refused) => membership_refused(cluster, &refused),
        RaftError::Fatal(error) => stopped(cluster, RaftError::Fatal(error)),
    }
}

fn forwarded(cluster: ClusterId, forward: &openraft::errors::ForwardToLeader<TypeConfig>) -> Reply {
    http::json(&NodeReply::<AdminReply>::Forward {
        cluster,
        leader: leader_hint(forward),
    })
}

pub(super) fn stopped(cluster: ClusterId, error: RaftError<TypeConfig>) -> Reply {
    node_stopped(&error, "during a management request");
    http::json(&NodeReply::<AdminReply>::Unavailable {
        cluster,
        reason: UnavailableReason::NotReady,
    })
}

/// The reply that carries a refusal by the cluster or by Raft.
pub(super) fn refused_reply(cluster: ClusterId, reply: AdminReply) -> Reply {
    answered(cluster, None, reply)
}

/// The reply for a membership change Raft refused.
fn membership_refused(cluster: ClusterId, refused: &impl std::fmt::Display) -> Reply {
    answered(
        cluster,
        None,
        AdminReply::MembershipRefused {
            reason: refused.to_string(),
        },
    )
}
