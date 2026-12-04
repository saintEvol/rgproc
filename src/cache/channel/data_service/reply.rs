//! How one request on the data channel is answered.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use hyper::Method;
use hyper::Request;
use hyper::StatusCode;
use hyper::body::Incoming;

use crate::cache::bounded;
use crate::cache::channel::DataRequest;
use crate::cache::channel::data_reply::DataReply;
use crate::cache::channel::data_service::data_service::DataService;
use crate::cache::channel::refusal::Refusal;
use crate::cache::purpose::Purpose;
use crate::https::http;
use crate::id::Principal;

/// How long a host works on one request at most. A caller gives up on its request
/// before that, and one that did is not worked for much longer: what it asked for is
/// not kept being read and filled for a caller that takes no answer.
const ANSWERING: Duration = Duration::from_secs(15);

/// Answer one request on the data channel.
pub(super) async fn answer(
    service: Arc<DataService>,
    principal: Option<Principal>,
    mut request: Request<Incoming>,
) -> Result<http::Reply, Infallible> {
    // Where a request is posted says what it is for, and so how large a body is read.
    // That is known before anything of the body is.
    let posted = Purpose::at_path(request.uri().path());
    let Some(purpose) = posted.filter(|_| request.method() == Method::POST) else {
        return Ok(http::reject(StatusCode::NOT_FOUND, "not found"));
    };
    // Who the caller is and what it may do come first, and are known before anything
    // of the body is: a caller that may not do what the path is for has no body read.
    let reply = match service.welcomes(principal.as_ref(), purpose) {
        Some(refusal) => DataReply::Refused(refusal),
        // A body that is not a request is said as the answer of the channel it is.
        None => match asked(service, principal, purpose, &mut request).await {
            Ok(reply) => reply,
            Err(rejected) => return Ok(rejected),
        },
    };
    Ok(msgpack(&reply))
}

/// Read the body of a request of `purpose`, decode it, and have the service do it.
async fn asked(
    service: Arc<DataService>,
    principal: Option<Principal>,
    purpose: Purpose,
    request: &mut Request<Incoming>,
) -> Result<DataReply, http::Reply> {
    // A caller that sends part of the body and then nothing holds no task and no memory
    // for good: the reading of the body gives up on it.
    let body = match http::read_body_up_to(request, purpose.request_bytes()).await {
        Ok(body) => body,
        Err(error) if error.kind() == std::io::ErrorKind::TimedOut => {
            return Err(http::reject(
                StatusCode::REQUEST_TIMEOUT,
                "the body of the request was not sent in time",
            ));
        }
        Err(error) => return Err(http::reject(StatusCode::BAD_REQUEST, error)),
    };
    let decoded = match rmp_serde::from_slice::<DataRequest>(&body) {
        // A request is taken for what its path says it is, and for no more.
        Ok(request) if Purpose::of(&request) == purpose => request,
        Ok(_) => {
            return Ok(DataReply::Refused(Refusal::Failed(format!(
                "a request of another purpose is posted to {}",
                purpose.path()
            ))));
        }
        // A request about more keys than a host takes in at once was not read apart
        // into them, and is said as that.
        Err(error) if bounded::too_many(&error) => {
            return Ok(DataReply::Refused(Refusal::TooManyKeys));
        }
        Err(error) => {
            return Ok(DataReply::Refused(Refusal::Failed(format!(
                "the request cannot be decoded: {error}"
            ))));
        }
    };
    // What the caller asked for is not worked on for good: a caller that went away
    // is not read and filled for any longer. A snapshot it asked a page of is not kept
    // pinned either, as nothing answers that page.
    Ok(
        match tokio::time::timeout(ANSWERING, service.handle(principal, decoded)).await {
            Ok(reply) => reply,
            Err(_) => DataReply::Refused(Refusal::Failed(
                "the host did not answer the request in time".to_owned(),
            )),
        },
    )
}

/// A reply as a MessagePack body.
pub(crate) fn msgpack<T: serde::Serialize>(value: &T) -> http::Reply {
    match rmp_serde::to_vec_named(value) {
        Ok(body) => http::respond(StatusCode::OK, "application/msgpack", Bytes::from(body)),
        Err(error) => http::reject(StatusCode::INTERNAL_SERVER_ERROR, error),
    }
}
