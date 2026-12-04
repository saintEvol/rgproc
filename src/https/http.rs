//! Answering one request and reading one body, and accepting a TLS connection.

use bytes::Bytes;
use http_body_util::BodyExt;
use http_body_util::Full;
use http_body_util::combinators::UnsyncBoxBody;
use hyper::Request;
use hyper::Response;
use hyper::StatusCode;
use hyper::body::Incoming;
use hyper::header;
use hyper::header::HeaderValue;
#[cfg(feature = "server")]
use serde::Serialize;
use std::time::Duration;

use tokio::net::TcpStream;
use tokio_rustls::TlsAcceptor;

use crate::https::Connection;
use crate::https::accept_error::AcceptError;

/// The body every handler answers with.
pub(crate) type Reply = Response<UnsyncBoxBody<Bytes, std::convert::Infallible>>;

/// The largest request body the listeners of a directory node read, besides a
/// snapshot stream.
#[cfg(feature = "server")]
pub(crate) const MAX_BODY_BYTES: usize = 1024 * 1024;

/// How long a request body may take to arrive, from its first byte to its last.
///
/// A caller that sends a body a little at a time, or stops halfway, holds a connection
/// and a task for each it does so with. After this it is let go, whatever listener
/// took the request.
pub(crate) const BODY_TIMEOUT: Duration = Duration::from_secs(30);

/// The JSON reply to a request that was understood.
///
/// A value that cannot be encoded is an explicit failure, not an empty success.
#[cfg(feature = "server")]
pub(crate) fn json<T: Serialize>(value: &T) -> Reply {
    match serde_json::to_vec(value) {
        Ok(body) => respond(StatusCode::OK, "application/json", Bytes::from(body)),
        Err(error) => reject(StatusCode::INTERNAL_SERVER_ERROR, error),
    }
}

/// The content type of a stream of JSON lines, one frame per line.
#[cfg(feature = "server")]
pub(crate) const NDJSON: &str = "application/x-ndjson";

/// The reply of a stream of JSON lines that has this one line, which ends it.
#[cfg(feature = "server")]
pub(crate) fn line<T: Serialize>(value: &T) -> Reply {
    let encoded = serde_json::to_vec(value).map(|mut line| {
        line.push(b'\n');
        line
    });
    match encoded {
        Ok(line) => respond(StatusCode::OK, NDJSON, Bytes::from(line)),
        Err(error) => reject(StatusCode::INTERNAL_SERVER_ERROR, error),
    }
}

/// The plain-text reply to a request that was not understood.
pub(crate) fn reject(status: StatusCode, message: impl std::fmt::Display) -> Reply {
    respond(
        status,
        "text/plain; charset=utf-8",
        Bytes::from(message.to_string()),
    )
}

/// The reply with a given status, content type and whole body.
pub(crate) fn respond(status: StatusCode, content_type: &'static str, body: Bytes) -> Reply {
    let mut response = Response::new(
        Full::new(body)
            .map_err(|never| match never {})
            .boxed_unsync(),
    );
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    response
}

/// Read the whole body of a request, refusing one larger than [`MAX_BODY_BYTES`].
#[cfg(feature = "server")]
pub(crate) async fn read_body(request: &mut Request<Incoming>) -> std::io::Result<Bytes> {
    read_body_up_to(request, MAX_BODY_BYTES).await
}

/// Read the whole body of a request, refusing one larger than `max_bytes`, or one
/// that takes longer than [`BODY_TIMEOUT`] to arrive: that one fails with
/// `ErrorKind::TimedOut`.
pub(crate) async fn read_body_up_to(
    request: &mut Request<Incoming>,
    max_bytes: usize,
) -> std::io::Result<Bytes> {
    let mut body = Vec::new();
    let begun = tokio::time::Instant::now();
    while let Some(frame) = tokio::time::timeout_at(begun + BODY_TIMEOUT, request.frame())
        .await
        .map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "the body did not arrive within the time a request may take",
            )
        })?
    {
        let frame = frame.map_err(std::io::Error::other)?;
        let added = frame.data_ref().map_or(0, |data| data.len());
        if body.len() + added > max_bytes {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("the body exceeds {max_bytes} bytes"),
            ));
        }
        if let Some(data) = frame.data_ref() {
            body.extend_from_slice(data);
        }
    }
    Ok(Bytes::from(body))
}

/// Accept one TLS connection, requiring the client certificate the verifier asks for.
pub(crate) async fn accept(
    tls: &TlsAcceptor,
    stream: TcpStream,
) -> Result<Connection, AcceptError> {
    let stream = tls.accept(stream).await?;
    let certificate = stream
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|certificates| certificates.first().cloned());
    match certificate {
        // The verifier only passes a client that presented a certificate, so a missing
        // one cannot happen with a correctly configured acceptor.
        Some(certificate) => Ok(Connection::new(stream, certificate)),
        None => Err(AcceptError::NoClientCertificate),
    }
}
