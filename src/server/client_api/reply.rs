//! The replies every handler of the client listener builds.

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::id::ClusterId;
use crate::protocol::NodeReply;
use crate::protocol::Refusal;
use crate::server::client_api::forwarding::Barrier;
use crate::server::network::http;
use crate::server::network::http::Reply;

/// Decode the body of a request.
pub(crate) fn decode<T: DeserializeOwned>(body: &[u8]) -> Result<T, serde_json::Error> {
    serde_json::from_slice(body)
}

/// The reply for a body that is not the request its path expects.
pub(crate) fn malformed(cluster: ClusterId, error: impl std::fmt::Display) -> Reply {
    tracing::debug!(%error, "a request body could not be understood");
    refused(cluster, Refusal::Malformed)
}

/// The reply that refuses a request before anything enters the log.
pub(crate) fn refused(cluster: ClusterId, reason: Refusal) -> Reply {
    http::json(&NodeReply::<()>::Refused { cluster, reason })
}

/// The reply for a request that names another cluster than this node serves.
pub(crate) fn other_cluster(served: ClusterId, named: ClusterId) -> Reply {
    tracing::warn!(%named, %served, "a request named another cluster");
    refused(served, Refusal::ClusterMismatch { served })
}

/// The reply for a request that the barrier did not let through, a read or a
/// bootstrap, which reads the voters once the barrier let it through.
pub(crate) fn cut_short(cluster: ClusterId, barrier: Barrier) -> Reply {
    match barrier {
        Barrier::Forward(leader) => http::json(&NodeReply::<()>::Forward { cluster, leader }),
        Barrier::Unavailable(reason) => {
            http::json(&NodeReply::<()>::Unavailable { cluster, reason })
        }
        // Every caller returns here after a barrier that did not confirm.
        Barrier::Confirmed => http::reject(
            hyper::StatusCode::INTERNAL_SERVER_ERROR,
            "a confirmed barrier cut a read short",
        ),
    }
}

/// The reply that carries a value the node answered.
pub(crate) fn answered<T: Serialize>(
    cluster: ClusterId,
    revision: Option<crate::id::Revision>,
    value: T,
) -> Reply {
    http::json(&NodeReply::Answered {
        cluster,
        revision,
        value,
    })
}
