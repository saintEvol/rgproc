//! Forming a cluster: once, and again only as it is.

use crate::id::NodeId;
use crate::protocol::AdminReply;
use crate::protocol::BootstrapRequest;
use crate::protocol::VoterEndpoint;
use crate::server::client_api::admin_reply::membership_error;
use crate::server::client_api::admin_reply::refused_reply;
use crate::server::client_api::admin_reply::refused_write;
use crate::server::client_api::admin_reply::stopped;
use crate::server::client_api::api_context::ApiContext;
use crate::server::client_api::forwarding::Barrier;
use crate::server::client_api::forwarding::read_barrier;
use crate::server::client_api::reply::answered;
use crate::server::client_api::reply::cut_short;
use crate::server::client_api::reply::decode;
use crate::server::client_api::reply::malformed;
use crate::server::client_api::reply::other_cluster;
use crate::server::network::http;
use crate::server::network::http::Reply;
use crate::server::network::peer::Peer;
use crate::server::raft_types::Raft;
use crate::server::raft_types::TypeConfig;
use crate::server::state_machine::Command;
use crate::server::state_machine::CommandReply;
use crate::server::state_machine::LeasePolicy;
use crate::server::state_machine::Rejection;
use hyper::StatusCode;
use openraft::errors::Fatal;
use openraft::errors::InitializeError;
use openraft::errors::RaftError;
use openraft::errors::decompose::DecomposeResult;
use std::collections::BTreeMap;
use std::collections::BTreeSet;

/// Hand the identity, the lease policy and the initial voters to the cluster.
///
/// An empty node takes the initial voters as its first log entry. An initialized node
/// keeps its log, and has to be the cluster this call would form: a bootstrap whose
/// reply was lost is sent again and accepted, while another lease policy and other
/// voters are each refused and told apart. The call answers only once a leader that a
/// quorum follows has a readable directory.
pub(crate) async fn bootstrap(context: &ApiContext, body: &[u8]) -> Reply {
    let request: BootstrapRequest = match decode(body) {
        Ok(request) => request,
        Err(error) => return malformed(context.cluster, error),
    };
    if request.cluster != context.cluster {
        return other_cluster(context.cluster, request.cluster);
    }
    let Some(voters) = voters_by_id(&request.voters) else {
        return refused_reply(
            context.cluster,
            AdminReply::MembershipRefused {
                reason: "a voter id appears twice, or no voter was given".into(),
            },
        );
    };
    for voter in voters.values() {
        if let Err(error) = voter.check() {
            return refused_reply(
                context.cluster,
                AdminReply::MembershipRefused {
                    reason: error.to_string(),
                },
            );
        }
    }
    let wanted: BTreeSet<NodeId> = voters.keys().copied().collect();

    match context.raft.is_initialized().await {
        Ok(true) => {}
        Ok(false) => {
            let initial: BTreeMap<NodeId, Peer> = voters
                .iter()
                .map(|(id, voter)| (*id, Peer::from(voter.clone())))
                .collect();
            if let Err(error) = context.raft.initialize(initial).await {
                // Another bootstrap initialized this node in between. It formed the
                // cluster this one names, or the check that follows says it is another.
                if !matches!(error, RaftError::APIError(InitializeError::NotAllowed(_))) {
                    return membership_error(context.cluster, error);
                }
            }
        }
        Err(error) => return stopped(context.cluster, RaftError::Fatal(error)),
    }

    // The cluster is made of the voters given, or it is not the one this call forms.
    // This is seen to before anything else is written: a call refused here fixes
    // nothing, not the lease policy either.
    //
    // A node that granted a vote has a term, which is what makes it initialized, and
    // no membership until the first append of the leader reaches it. Should the
    // leader go before that, the node stays so. An empty set says it knows nothing of
    // the cluster then, and not that the cluster is empty: the write that follows is
    // sent on to whoever leads, and is refused or taken there.
    let have = match current_voters(&context.raft).await {
        Ok(have) => have,
        Err(error) => return stopped(context.cluster, RaftError::Fatal(error)),
    };
    if !have.is_empty() && have != wanted {
        return refused_reply(
            context.cluster,
            AdminReply::BootstrapConflict {
                voters: have.into_iter().collect(),
            },
        );
    }

    // The identity and the lease policy enter as the first command. The same values
    // leave a configured cluster as it is. The state machine refuses another lease
    // policy; the one the cluster has is answered.
    let command = Command::ConfigureCluster {
        cluster: request.cluster,
        lease: request.lease,
    };
    let reply = context.raft.client_write(command).await;
    let configured = match reply.decompose() {
        Ok(Ok(response)) => response.data,
        Ok(Err(error)) => return refused_write(context.cluster, error),
        Err(error) => return stopped(context.cluster, error),
    };
    match configured {
        CommandReply::ClusterConfigured => {}
        CommandReply::Rejected(Rejection::ClusterAlreadyConfigured { .. }) => {
            return match configured_lease(context).await {
                Ok(Some(lease)) => {
                    refused_reply(context.cluster, AdminReply::AnotherLeasePolicy { lease })
                }
                // A cluster that refuses another policy is configured with one. A node
                // that shows none, or cannot be read, has no answer to give.
                Ok(None) => unexpected("a cluster that refused a lease policy shows none"),
                Err(error) => stopped(context.cluster, RaftError::Fatal(error)),
            };
        }
        CommandReply::Rejected(rejection) => {
            return unexpected(format_args!(
                "the cluster was not configured as asked: {rejection:?}"
            ));
        }
        reply => {
            return unexpected(format_args!("a configuration was answered with {reply}"));
        }
    }

    // The directory opens for arbitration only once a leader is followed by a quorum
    // and its state can be read strongly.
    match read_barrier(&context.raft).await {
        Barrier::Confirmed => {}
        barrier => return cut_short(context.cluster, barrier),
    }
    // Read again: the barrier let this node apply the membership, which it may have
    // known nothing of when the call came.
    let voters = match current_voters(&context.raft).await {
        Ok(voters) => voters,
        Err(error) => return stopped(context.cluster, RaftError::Fatal(error)),
    };
    answered(
        context.cluster,
        None,
        AdminReply::Bootstrapped {
            voters: voters.into_iter().collect(),
        },
    )
}

/// The voters of the cluster, as this node holds its membership at this very moment.
///
/// Read from the state of Raft itself, and not from what the node reports of itself:
/// a report is made once in a while, and lags behind a node that was just initialized.
async fn current_voters(raft: &Raft) -> Result<BTreeSet<NodeId>, Fatal<TypeConfig>> {
    raft.with_raft_state(|state| {
        state
            .membership_state
            .effective()
            .membership()
            .voter_ids()
            .collect()
    })
    .await
}

/// The lease policy the cluster is configured with, as the state machine of this node
/// keeps it: `None` while the cluster is not configured.
async fn configured_lease(context: &ApiContext) -> Result<Option<LeasePolicy>, Fatal<TypeConfig>> {
    context
        .raft
        .with_state_machine(move |store| Box::pin(async move { store.state().lease_policy() }))
        .await
}

/// The reply for an answer the cluster gave that no bootstrap should get.
pub(super) fn unexpected(what: impl std::fmt::Display) -> Reply {
    tracing::error!("a bootstrap was not answered as it can be: {what}");
    http::reject(
        StatusCode::INTERNAL_SERVER_ERROR,
        "the cluster answered a bootstrap in a way it cannot",
    )
}

/// The voters of a request, by id. `None` when an id appears twice or none was given.
fn voters_by_id(voters: &[VoterEndpoint]) -> Option<BTreeMap<NodeId, VoterEndpoint>> {
    if voters.is_empty() {
        return None;
    }
    let by_id: BTreeMap<NodeId, VoterEndpoint> = voters
        .iter()
        .map(|voter| (voter.node_id, voter.clone()))
        .collect();
    (by_id.len() == voters.len()).then_some(by_id)
}
