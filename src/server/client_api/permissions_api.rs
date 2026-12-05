//! The exact names a principal may claim: read on the leader, and replaced as one entry
//! of the log.
//!
//! A replacement compares the permissions with the position the caller read them at, so
//! a change that arrives late does not overwrite a newer one. A request sent again after
//! its reply was lost is answered with the permissions as they are.

use std::collections::BTreeSet;

use openraft::errors::RaftError;
use openraft::errors::decompose::DecomposeResult;

use crate::id::Principal;
use crate::id::Revision;
use crate::protocol::AdminReply;
use crate::protocol::ClaimPermissionsRequest;
use crate::resource::Claim;
use crate::server::client_api::admin_reply::refused_reply;
use crate::server::client_api::admin_reply::refused_write;
use crate::server::client_api::admin_reply::stopped;
use crate::server::client_api::api_context::ApiContext;
use crate::server::client_api::bootstrap_api::unexpected;
use crate::server::client_api::forwarding::Barrier;
use crate::server::client_api::forwarding::read_barrier;
use crate::server::client_api::lookup_api::read;
use crate::server::client_api::reply::answered;
use crate::server::client_api::reply::cut_short;
use crate::server::client_api::reply::decode;
use crate::server::client_api::reply::malformed;
use crate::server::client_api::reply::other_cluster;
use crate::server::network::http::Reply;
use crate::server::state_machine::Command;
use crate::server::state_machine::CommandReply;
use crate::server::state_machine::Rejection;

/// Read the permissions of one principal, or replace them.
pub(crate) async fn claim_permissions(context: &ApiContext, body: &[u8]) -> Reply {
    let request: ClaimPermissionsRequest = match decode(body) {
        Ok(request) => request,
        Err(error) => return malformed(context.cluster, error),
    };
    if request.cluster() != context.cluster {
        return other_cluster(context.cluster, request.cluster());
    }
    match request {
        ClaimPermissionsRequest::Read { principal, .. } => {
            read_permissions(context, &principal).await
        }
        ClaimPermissionsRequest::Replace {
            principal,
            expected_revision,
            grants,
            ..
        } => replace_permissions(context, principal, expected_revision, grants).await,
    }
}

/// The permissions of `principal` as the leader keeps them, after it confirmed its
/// leadership with a quorum.
///
/// The revision and the grants come from one read, so a change made with what this
/// answers compares against what was read.
async fn read_permissions(context: &ApiContext, principal: &Principal) -> Reply {
    let barrier = read_barrier(&context.raft).await;
    if !matches!(barrier, Barrier::Confirmed) {
        return cut_short(context.cluster, barrier);
    }
    let principal = principal.clone();
    let read = read(context, move |state| {
        (
            state.revision(),
            state.permissions().revision(),
            state
                .permissions()
                .grants(&principal)
                .map(|grants| grants.iter().cloned().collect()),
        )
    })
    .await;
    match read {
        // The reply is of the position the state was read at; the permissions carry
        // the position of their own last change, which is what a change has to name.
        Ok((read_at, revision, grants)) => answered(
            context.cluster,
            read_at,
            AdminReply::Permissions { revision, grants },
        ),
        Err(error) => stopped(context.cluster, RaftError::Fatal(error)),
    }
}

/// Replace the grants of `principal`, as one entry of the log.
async fn replace_permissions(
    context: &ApiContext,
    principal: Principal,
    expected_revision: Option<Revision>,
    grants: Vec<Claim>,
) -> Reply {
    // What the cluster keeps is the set that was asked for. It is answered in the order
    // of the set, which is the order a read of the permissions gives it in.
    let kept: Vec<Claim> = BTreeSet::from_iter(grants.iter().cloned())
        .into_iter()
        .collect();
    let result = context
        .raft
        .client_write(Command::SetClaimPermissions {
            principal,
            expected: expected_revision,
            grants,
        })
        .await;
    let (applied, reply) = match result.decompose() {
        Ok(Ok(response)) => (Some(Revision::new(response.log_id.index)), response.data),
        Ok(Err(error)) => return refused_write(context.cluster, error),
        Err(error) => return stopped(context.cluster, error),
    };
    match reply {
        CommandReply::PermissionsSet { revision } => answered(
            context.cluster,
            applied,
            AdminReply::Permissions {
                revision,
                grants: Some(kept),
            },
        ),
        CommandReply::Rejected(rejection) => match rejection {
            Rejection::StalePermissions { current } => {
                refused_reply(context.cluster, AdminReply::StalePermissions { current })
            }
            Rejection::InvalidRequest { reason } => {
                refused_reply(context.cluster, AdminReply::InvalidPermissions { reason })
            }
            rejection => unexpected(format_args!(
                "the permissions were not changed as asked: {rejection:?}"
            )),
        },
        reply => unexpected(format_args!(
            "a replacement of the permissions was answered with {reply}"
        )),
    }
}
