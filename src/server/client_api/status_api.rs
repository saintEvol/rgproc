//! What the node reports about itself.

use openraft::async_runtime::watch::WatchReceiver;

use crate::id::Revision;
use crate::protocol::NodeStatus;
use crate::server::client_api::api_context::ApiContext;
use crate::server::client_api::reply::answered;
use crate::server::network::http::Reply;

/// The status of this node, as its own Raft state shows it.
pub(crate) fn status(context: &ApiContext) -> Reply {
    let this_voter = *context.raft.node_id();
    let mut metrics = context.raft.metrics();
    let metrics = metrics.borrow_and_update();
    let status = NodeStatus {
        node_id: this_voter,
        is_leader: metrics.current_leader.as_ref() == Some(&this_voter),
        leader: metrics.current_leader,
        applied: metrics
            .last_applied
            .map(|applied| Revision::new(applied.index)),
        running: metrics.running_state.is_ok(),
        // Learners receive the log but are no voters: they are left out here.
        voters: metrics.membership_config.membership().voter_ids().collect(),
    };
    answered(context.cluster, status.applied, status)
}
