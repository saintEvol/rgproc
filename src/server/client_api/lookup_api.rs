//! Authoritative lookups: a read barrier on the leader, then one read of its state.

use serde::Serialize;

use openraft::errors::Fatal;

use crate::id::ClusterId;
use crate::protocol::Authority;
use crate::protocol::GroupReply;
use crate::protocol::InspectReply;
use crate::protocol::InspectRequest;
use crate::protocol::LookupRequest;
use crate::protocol::Refusal;
use crate::protocol::UnavailableReason;
use crate::resource::ResourceName;
use crate::server::client_api::api_context::ApiContext;
use crate::server::client_api::forwarding::Barrier;
use crate::server::client_api::forwarding::node_stopped;
use crate::server::client_api::reply::answered;
use crate::server::client_api::reply::cut_short;
use crate::server::client_api::reply::decode;
use crate::server::client_api::reply::malformed;
use crate::server::client_api::reply::other_cluster;
use crate::server::client_api::reply::refused;
use crate::server::network::http;
use crate::server::network::http::Reply;
use crate::server::raft_types::TypeConfig;
use crate::server::state_machine::DirectoryState;
use crate::server::state_machine::DirectoryView;
use crate::server::state_machine::ModeMismatch;

/// The ready holder of an exclusive name, or a successful empty result.
///
/// A name of another mode is refused with the mode mismatch; a cluster that cannot
/// confirm the answer is unavailable.
pub(crate) async fn whereis(context: &ApiContext, body: &[u8]) -> Reply {
    tracing::debug!(target: "rgproc::lookup_counts", "directory_request=whereis");
    let request = match lookup_request(context, body) {
        Answered::Request(request) => request,
        Answered::Reply(reply) => return reply,
    };
    lookup(
        context,
        request.name,
        |state, name| state.lookup_exclusive(name),
        |holder| holder,
    )
    .await
}

/// Every ready member of a group, possibly none.
pub(crate) async fn members(context: &ApiContext, body: &[u8]) -> Reply {
    tracing::debug!(target: "rgproc::lookup_counts", "directory_request=members");
    let request = match lookup_request(context, body) {
        Answered::Request(request) => request,
        Answered::Reply(reply) => return reply,
    };
    lookup(
        context,
        request.name,
        |state, name| state.lookup_group(name),
        |members| GroupReply { members },
    )
    .await
}

/// Names with every holder and phase.
///
/// A node that cannot confirm a quorum answers with its last observation, marked stale,
/// instead of refusing: an operator can still see what the node last knew.
pub(crate) async fn inspect(context: &ApiContext, body: &[u8]) -> Reply {
    tracing::debug!(target: "rgproc::lookup_counts", "directory_request=inspect");
    let request: InspectRequest = match decode(body) {
        Ok(request) => request,
        Err(error) => return malformed(context.cluster, error),
    };
    if request.cluster != context.cluster {
        return other_cluster(context.cluster, request.cluster);
    }
    let authority = match context.lookups.confirm(&context.raft).await {
        Barrier::Confirmed => Authority::Confirmed,
        barrier @ Barrier::Forward(_) => return cut_short(context.cluster, barrier),
        // The local view stands in, flagged as what it is.
        Barrier::Unavailable(_) => Authority::Stale,
    };
    let view = match read(context, move |state| restrict(state.view(), request.name)).await {
        Ok(view) => view,
        Err(error) => return stopped(context.cluster, error),
    };
    answered(
        context.cluster,
        view.revision,
        InspectReply { authority, view },
    )
}

/// Whether a request goes on to its handler or was already answered.
enum Answered<T> {
    Request(T),
    Reply(Reply),
}

/// Decode a lookup of one name for this cluster.
fn lookup_request(context: &ApiContext, body: &[u8]) -> Answered<LookupRequest> {
    let request: LookupRequest = match decode(body) {
        Ok(request) => request,
        Err(error) => return Answered::Reply(malformed(context.cluster, error)),
    };
    if request.cluster != context.cluster {
        return Answered::Reply(other_cluster(context.cluster, request.cluster));
    }
    Answered::Request(request)
}

/// Pass the read barrier, then look `name` up once.
///
/// The revision and the data come from this one read, so they describe the same state.
async fn lookup<R, T>(
    context: &ApiContext,
    name: ResourceName,
    find: impl FnOnce(&DirectoryState, &ResourceName) -> Result<R, ModeMismatch> + Send + 'static,
    wrap: impl FnOnce(R) -> T + Send + 'static,
) -> Reply
where
    R: Send + 'static,
    T: Serialize + 'static,
{
    match context.lookups.confirm(&context.raft).await {
        Barrier::Confirmed => {}
        barrier => return cut_short(context.cluster, barrier),
    }
    let found = read(context, move |state| (state.revision(), find(state, &name))).await;
    match found {
        Ok((revision, Ok(value))) => answered(context.cluster, revision, wrap(value)),
        Ok((_, Err(mismatch))) => refused(context.cluster, Refusal::ModeMismatch(mismatch)),
        Err(error) => stopped(context.cluster, error),
    }
}

/// Read the state machine on its own worker, where no apply is in progress.
pub(super) async fn read<T: Send + 'static>(
    context: &ApiContext,
    read: impl FnOnce(&DirectoryState) -> T + Send + 'static,
) -> Result<T, Fatal<TypeConfig>> {
    context
        .raft
        .with_state_machine(move |store| Box::pin(async move { read(store.state()) }))
        .await
}

/// Keep only the requested name of a view. An absent name leaves an empty view.
fn restrict(mut view: DirectoryView, name: Option<ResourceName>) -> DirectoryView {
    if let Some(name) = name {
        view.names.retain(|record| record.name == name);
    }
    view
}

/// The reply for a node that stopped while it was read.
fn stopped(cluster: ClusterId, error: Fatal<TypeConfig>) -> Reply {
    node_stopped(
        &openraft::errors::RaftError::Fatal(error),
        "while a lookup read its state",
    );
    http::json(&crate::protocol::NodeReply::<()>::Unavailable {
        cluster,
        reason: UnavailableReason::NotReady,
    })
}
