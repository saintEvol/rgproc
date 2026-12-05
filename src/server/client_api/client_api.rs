use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

use hyper::Method;
use hyper::Request;
use hyper::StatusCode;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use hyper_util::rt::TokioTimer;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_rustls::TlsAcceptor;

use crate::https::Connection;
use crate::https::listen;

use crate::protocol::Capability;
use crate::protocol::PATH_BOOTSTRAP;
use crate::protocol::PATH_COMMANDS;
use crate::protocol::PATH_INSPECT;
use crate::protocol::PATH_LEARNERS;
use crate::protocol::PATH_MEMBERS;
use crate::protocol::PATH_PERMISSIONS;
use crate::protocol::PATH_SESSIONS;
use crate::protocol::PATH_STATUS;
use crate::protocol::PATH_VOTERS;
use crate::protocol::PATH_WATCH;
use crate::protocol::PATH_WHEREIS;
use crate::protocol::Refusal;
use crate::protocol::WatchFrame;
use crate::server::network::http;
use crate::server::network::http::Reply;
use crate::server::node::PrincipalEntry;
use crate::server::node::PrincipalTable;

use super::admin_api;
use super::api_context::ApiContext;
use super::bootstrap_api;
use super::command_api;
use super::lookup_api;
use super::permissions_api;
use super::reply;
use super::status_api;
use super::watch_api;

/// How many client connections the listener serves at once at the most.
///
/// Each holds a task and buffers for as long as it stays open. A principal that keeps
/// more open than this has the rest refused, as any flood has: the connections of the
/// others are what is kept.
const MOST_CONNECTIONS: usize = 1024;

/// Serves clients and management tools on the client listener.
#[derive(Clone, Debug)]
pub(crate) struct ClientApi {
    context: ApiContext,
    principals: Arc<PrincipalTable>,
}

impl ClientApi {
    pub(crate) fn new(context: ApiContext, principals: Arc<PrincipalTable>) -> Self {
        Self {
            context,
            principals,
        }
    }

    /// Serve until `shutdown` turns to `true` or the listener fails.
    ///
    /// At most [`MOST_CONNECTIONS`] are served at once. The connections belong to the
    /// serving: when it ends, every connection still open is closed. A voter that
    /// stopped does not answer anything, not even on a connection a caller keeps alive.
    pub(crate) async fn serve(
        &self,
        listener: TcpListener,
        tls: TlsAcceptor,
        shutdown: watch::Receiver<bool>,
    ) -> io::Result<()> {
        let api = self.clone();
        listen(
            listener,
            tls,
            shutdown,
            Some(MOST_CONNECTIONS),
            move |connection: Connection, peer: SocketAddr| {
                let api = api.clone();
                async move {
                    let (stream, certificate) = connection.into_parts();
                    // The handshake accepted the certificate. Whether a principal stands
                    // behind it decides what the connection may ask for. The listener
                    // trusts the certificates of its principals and no others, so a
                    // certificate that names no principal should not get here; when one
                    // does, the connection is let go without an answer.
                    let Some(principal) = api.principals.resolve(&certificate).cloned() else {
                        tracing::warn!(%peer, "the client certificate names no principal");
                        return;
                    };
                    let service =
                        service_fn(move |request| route(api.clone(), principal.clone(), request));
                    if let Err(error) = http1::Builder::new()
                        .timer(TokioTimer::new())
                        .serve_connection(TokioIo::new(stream), service)
                        .await
                    {
                        tracing::warn!(%peer, %error, "the client connection ended with an error");
                    }
                }
            },
        )
        .await
    }
}

/// The reply to a body that could not be read.
///
/// A watch is answered with a frame, as it is to every watch the node refuses: a
/// caller that reads a stream has to learn from a frame that nothing follows.
fn unreadable(cluster: crate::id::ClusterId, path: &str, error: io::Error) -> Reply {
    if path == PATH_WATCH {
        return http::line(&WatchFrame::Refused {
            cluster,
            reason: Refusal::Malformed,
        });
    }
    reply::malformed(cluster, error)
}

async fn route(
    api: ClientApi,
    principal: PrincipalEntry,
    request: Request<Incoming>,
) -> Result<Reply, Infallible> {
    if request.method() != Method::POST {
        return Ok(http::reject(StatusCode::NOT_FOUND, "not found"));
    }
    let path = request.uri().path().to_owned();
    let needs = match path.as_str() {
        PATH_BOOTSTRAP | PATH_LEARNERS | PATH_VOTERS | PATH_PERMISSIONS => Some(Capability::Admin),
        _ => None,
    };
    if let Some(capability) = needs
        && !principal.capabilities.contains(&capability)
    {
        return Ok(reply::refused(
            api.context.cluster,
            Refusal::Forbidden { capability },
        ));
    }

    let mut request = request;
    let body = match http::read_body(&mut request).await {
        Ok(body) => body,
        Err(error) => return Ok(unreadable(api.context.cluster, &path, error)),
    };
    let context = Arc::new(api.context);
    match path.as_str() {
        PATH_SESSIONS => Ok(command_api::open(&context, &principal, &body).await),
        PATH_COMMANDS => Ok(command_api::command(&context, &principal, &body).await),
        PATH_WHEREIS => Ok(lookup_api::whereis(&context, &body).await),
        PATH_MEMBERS => Ok(lookup_api::members(&context, &body).await),
        PATH_INSPECT => Ok(lookup_api::inspect(&context, &body).await),
        PATH_STATUS => Ok(status_api::status(&context)),
        PATH_WATCH => Ok(watch_api::watch(&context, &body).await),
        PATH_BOOTSTRAP => Ok(bootstrap_api::bootstrap(&context, &body).await),
        PATH_LEARNERS => Ok(admin_api::add_learner(&context, &body).await),
        PATH_VOTERS => Ok(admin_api::change_voters(&context, &body).await),
        PATH_PERMISSIONS => Ok(permissions_api::claim_permissions(&context, &body).await),
        _ => Ok(http::reject(StatusCode::NOT_FOUND, "not found")),
    }
}
