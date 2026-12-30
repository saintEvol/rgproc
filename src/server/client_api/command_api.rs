//! Opening a session and sending its commands: each is one entry of the log.

use crate::protocol::Capability;
use crate::protocol::OpenRequest;
use crate::protocol::Refusal;
use crate::protocol::SessionRequest;
use crate::resource::NameMode;
use crate::server::client_api::api_context::ApiContext;
use crate::server::client_api::forwarding::written;
use crate::server::client_api::reply::decode;
use crate::server::client_api::reply::malformed;
use crate::server::client_api::reply::other_cluster;
use crate::server::client_api::reply::refused;
use crate::server::network::http;
use crate::server::network::http::Reply;
use crate::server::node::PrincipalEntry;
use crate::server::state_machine::Command;
use crate::server::state_machine::SessionCommand;

/// Open a session for the principal of the connection and one process start.
pub(crate) async fn open(context: &ApiContext, caller: &PrincipalEntry, body: &[u8]) -> Reply {
    let request: OpenRequest = match decode(body) {
        Ok(request) => request,
        Err(error) => return malformed(context.cluster, error),
    };
    if request.cluster != context.cluster {
        return other_cluster(context.cluster, request.cluster);
    }
    // The principal comes from the authenticated connection, never from the body.
    let result = context
        .raft
        .client_write(Command::Open {
            principal: caller.principal.clone(),
            boot: request.boot,
            holder: Some(request.holder),
        })
        .await;
    http::json(&written(result, context.cluster))
}

/// Send one command or renew of a session.
pub(crate) async fn command(context: &ApiContext, caller: &PrincipalEntry, body: &[u8]) -> Reply {
    let request: SessionRequest = match decode(body) {
        Ok(request) => request,
        Err(error) => return malformed(context.cluster, error),
    };
    if request.cluster() != context.cluster {
        return other_cluster(context.cluster, request.cluster());
    }
    let command = match request {
        SessionRequest::Command {
            session,
            seq,
            body,
            proof,
            ..
        } => {
            // Holding exclusive names and registering into groups are granted separately,
            // and decided here, before anything enters the log. Every claim of the batch
            // is looked at: a claim the principal may make does not carry one it may not.
            if let Some(capability) = missing_capability(caller, &body) {
                return refused(context.cluster, Refusal::Forbidden { capability });
            }
            Command::Session {
                session,
                principal: caller.principal.clone(),
                seq,
                body,
                proof,
            }
        }
        SessionRequest::Renew {
            session,
            round,
            proof,
            ..
        } => Command::Renew {
            session,
            principal: caller.principal.clone(),
            round,
            proof,
        },
    };
    let result = context.raft.client_write(command).await;
    http::json(&written(result, context.cluster))
}

/// The first capability a command needs and `caller` lacks, if any.
///
/// Both initial and incremental claims require the corresponding capability for each name,
/// a group member the `Group` capability.
fn missing_capability(caller: &PrincipalEntry, body: &SessionCommand) -> Option<Capability> {
    let claims = match body {
        SessionCommand::AcquireAll { claims } => claims.as_slice(),
        SessionCommand::ClaimOne { claim } => std::slice::from_ref(claim),
        _ => return None,
    };
    claims
        .iter()
        .map(|claim| match claim.mode {
            NameMode::Exclusive => Capability::Exclusive,
            NameMode::Group => Capability::Group,
        })
        .find(|capability| !caller.capabilities.contains(capability))
}
