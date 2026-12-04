//! Inbound Raft RPC on the inner-network listener.
//!
//! Log replication, votes and leader transfer are JSON requests. A snapshot arrives as
//! one request whose body streams the frames of a checkpoint directory: the server
//! writes them into a new generation and hands that to Raft to install.

use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use hyper::Method;
use hyper::Request;
use hyper::StatusCode;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use hyper_util::rt::TokioTimer;
use openraft::raft::AppendEntriesRequest;
use openraft::raft::TransferLeaderRequest;
use openraft::raft::VoteRequest;
use openraft::storage::Snapshot;
use serde::de::DeserializeOwned;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_rustls::TlsAcceptor;

use crate::https::Connection;
use crate::https::listen;

use crate::server::network::append_limit::MAX_APPEND_BYTES;
use crate::server::network::append_reply::AppendReply;
use crate::server::network::body_source::BodySource;
use crate::server::network::http;
use crate::server::network::http::Reply;
use crate::server::network::raft_rpc_path as path;
use crate::server::raft_types::Raft;
use crate::server::raft_types::RaftError;
use crate::server::raft_types::SnapshotMeta;
use crate::server::raft_types::TypeConfig;
use crate::server::raft_types::Vote;
use crate::server::storage::RocksSnapshotData;
use crate::server::storage::dir_transfer::DirWriter;
use crate::server::storage::dir_transfer::recv_dir;

/// How many Raft connections the listener serves at once at the most.
///
/// Every voter and learner of the cluster needs a few, to replicate and to vote. A
/// cluster of more voters than this has room for cannot work with this listener.
const MOST_CONNECTIONS: usize = 256;

/// Serves the Raft RPC of one voter.
#[derive(Clone, Debug)]
pub(crate) struct RaftServer {
    raft: Raft,
    /// The directory of the state machine, where a received checkpoint becomes a new
    /// generation.
    state_machine_dir: PathBuf,
    /// How long a snapshot being received may go on with nothing arriving.
    snapshot_idle: Duration,
}

impl RaftServer {
    pub(crate) fn new(raft: Raft, state_machine_dir: PathBuf, snapshot_idle: Duration) -> Self {
        Self {
            raft,
            state_machine_dir,
            snapshot_idle,
        }
    }

    /// Serve until `shutdown` turns to `true` or the listener fails.
    ///
    /// A connection that does not present a trusted voter certificate is refused by the
    /// TLS handshake. The connections belong to the serving: when it ends, every
    /// connection still open is closed.
    pub(crate) async fn serve(
        &self,
        listener: TcpListener,
        tls: TlsAcceptor,
        shutdown: watch::Receiver<bool>,
    ) -> io::Result<()> {
        let server = Arc::new(self.clone());
        listen(
            listener,
            tls,
            shutdown,
            Some(MOST_CONNECTIONS),
            move |connection: Connection, peer: SocketAddr| {
                let server = Arc::clone(&server);
                async move {
                    // The trusted certificate is the identity of the voter. Which one it is
                    // plays no part: Raft names the voter in the request.
                    let (stream, _certificate) = connection.into_parts();
                    let service = service_fn(move |request| handle(Arc::clone(&server), request));
                    if let Err(error) = http1::Builder::new()
                        .timer(TokioTimer::new())
                        .serve_connection(TokioIo::new(stream), service)
                        .await
                    {
                        tracing::warn!(%peer, %error, "the Raft connection ended with an error");
                    }
                }
            },
        )
        .await
    }
}

async fn handle(server: Arc<RaftServer>, request: Request<Incoming>) -> Result<Reply, Infallible> {
    if request.method() != Method::POST {
        return Ok(http::reject(StatusCode::NOT_FOUND, "not found"));
    }
    let raft = Arc::new(server.raft.clone());
    let reply = match request.uri().path() {
        path::SNAPSHOT => install_snapshot(&server, request).await,
        path::APPEND => match decode_up_to(request, MAX_APPEND_BYTES).await {
            Ok(append) => {
                let append: AppendEntriesRequest<TypeConfig> = append;
                let result = raft.append_entries(append).await;
                json(result.map(AppendReply::<TypeConfig>::from))
            }
            Err(error) => bad_request(error),
        },
        path::VOTE => match decode(request).await {
            Ok(vote) => {
                let vote: VoteRequest<TypeConfig> = vote;
                json(raft.vote(vote).await)
            }
            Err(error) => bad_request(error),
        },
        path::PRE_VOTE => match decode(request).await {
            Ok(vote) => {
                let vote: VoteRequest<TypeConfig> = vote;
                json(raft.pre_vote(vote).await)
            }
            Err(error) => bad_request(error),
        },
        path::TRANSFER_LEADER => match decode(request).await {
            Ok(transfer) => {
                let transfer: TransferLeaderRequest<TypeConfig> = transfer;
                json(
                    raft.handle_transfer_leader(transfer)
                        .await
                        .map_err(openraft::errors::RaftError::Fatal),
                )
            }
            Err(error) => bad_request(error),
        },
        _ => http::reject(StatusCode::NOT_FOUND, "not found"),
    };
    Ok(reply)
}

/// Read the JSON body of a request.
async fn decode<T: DeserializeOwned>(request: Request<Incoming>) -> io::Result<T> {
    decode_up_to(request, http::MAX_BODY_BYTES).await
}

/// Read the JSON body of a request of at most `max_bytes`.
///
/// A request that replicates entries is the largest there is, and is bounded by what
/// the leader sends: see [`MAX_APPEND_BYTES`].
async fn decode_up_to<T: DeserializeOwned>(
    request: Request<Incoming>,
    max_bytes: usize,
) -> io::Result<T> {
    let mut request = request;
    let body = http::read_body_up_to(&mut request, max_bytes).await?;
    serde_json::from_slice(&body).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

fn json<T: serde::Serialize>(result: Result<T, RaftError>) -> Reply {
    http::json(&result)
}

fn bad_request(error: io::Error) -> Reply {
    http::reject(StatusCode::BAD_REQUEST, error)
}

/// Receive a checkpoint into a new generation and install it.
async fn install_snapshot(server: &RaftServer, request: Request<Incoming>) -> Reply {
    match receive_snapshot(server, request.into_body()).await {
        Ok(result) => http::json(&result),
        // The transfer or Raft failed: the answer is an error, never a success, so the
        // leader does not take the snapshot for installed.
        Err(error) => http::reject(StatusCode::BAD_REQUEST, error),
    }
}

async fn receive_snapshot(
    server: &RaftServer,
    body: Incoming,
) -> io::Result<Result<openraft::raft::SnapshotResponse<TypeConfig>, RaftError>> {
    let mut source = BodySource::new(body, server.snapshot_idle);
    let (vote, meta): (Vote, SnapshotMeta) = source.recv().await?;

    // The generation is private to this transfer and is removed when the handle drops,
    // unless Raft installs it.
    let received = RocksSnapshotData::new_empty(&server.state_machine_dir)?;
    let writer = DirWriter::new(received.db_path().to_path_buf());
    recv_dir(&mut source, writer).await?;

    let snapshot = Snapshot {
        meta,
        snapshot: received,
    };
    Ok(server
        .raft
        .install_full_snapshot(vote, snapshot)
        .await
        .map_err(RaftError::Fatal))
}
