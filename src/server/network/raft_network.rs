//! Outgoing Raft RPC over the inner-network HTTPS channel.

use std::future::Future;

use openraft::OptionalSend;
use openraft::alias::SnapshotOf;
use openraft::errors::NetworkError;
use openraft::errors::RPCError;
use openraft::errors::ReplicationClosed;
use openraft::errors::StreamingError;
use openraft::errors::Unreachable;
use openraft::network::RPCOption;
use openraft::raft::AppendEntriesRequest;
use openraft::raft::AppendResult;
use openraft::raft::SnapshotResponse;
use openraft::raft::TransferLeaderRequest;
use openraft::raft::TransferLeaderResponse;
use openraft::raft::VoteRequest;
use openraft::raft::VoteResponse;
use openraft::type_config::TypeConfigExt;
use reqwest::Client as HttpClient;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::server::network::append_reply::AppendReply;
use crate::server::network::raft_rpc_path as path;
use crate::server::network::snapshot_body::answer_time;
use crate::server::network::snapshot_body::request_body;
use crate::server::network::snapshot_body::stalled;
use crate::server::raft_types::RaftError;
use crate::server::raft_types::TypeConfig;
use crate::server::raft_types::Vote;
use crate::server::storage::RocksSnapshotData;
use crate::server::storage::dir_transfer::DirFrameProducer;
use crate::server::storage::dir_transfer::MAX_CHUNK_SIZE;

/// Size of one chunk frame when the RPC option names no snapshot chunk size.
const DEFAULT_CHUNK_SIZE: usize = 1024 * 1024;

/// The inner-network connection to one voter.
///
/// Log replication, votes and leader transfer are JSON requests. A snapshot is a
/// RocksDB checkpoint directory sent as one request whose body streams the frames.
#[derive(Clone, Debug)]
pub(crate) struct RaftNetwork {
    pub(crate) raft_base: String,
    pub(crate) http: HttpClient,
}

impl RaftNetwork {
    /// Send one JSON request. The body of the answer is the result of the remote call.
    async fn request<Req, Resp>(
        &self,
        path: &str,
        req: Req,
        option: &RPCOption,
    ) -> Result<Resp, RPCError<TypeConfig>>
    where
        Req: Serialize,
        Result<Resp, RaftError>: DeserializeOwned,
    {
        let url = format!("{}{path}", self.raft_base);
        let response = self
            .http
            .post(url.clone())
            .json(&req)
            .timeout(option.soft_ttl())
            .send()
            .await
            .map_err(|error| Self::unreachable_or_network(&error))?;
        let status = response.status();
        if !status.is_success() {
            return Err(RPCError::Network(NetworkError::from_string(format!(
                "HTTP {status} from {url}"
            ))));
        }
        let result: Result<Resp, RaftError> = response
            .json()
            .await
            .map_err(|error| NetworkError::new(&error))?;
        result.map_err(|error| RPCError::Unreachable(Unreachable::new(&error)))
    }

    /// A voter that cannot be connected to is unreachable, which makes the caller back
    /// off; any other failure is a network error.
    fn unreachable_or_network(error: &reqwest::Error) -> RPCError<TypeConfig> {
        if error.is_connect() {
            RPCError::Unreachable(Unreachable::new(error))
        } else {
            RPCError::Network(NetworkError::new(error))
        }
    }
}

impl openraft::network::v2::RaftNetworkV2<TypeConfig> for RaftNetwork {
    type SnapshotData = RocksSnapshotData;

    async fn append_entries(
        &mut self,
        req: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let reply: AppendReply<TypeConfig> = self.request(path::APPEND, req, &option).await?;
        Ok(reply.into())
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snapshot: SnapshotOf<TypeConfig, RocksSnapshotData>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let chunk_size = option
            .snapshot_chunk_size()
            .unwrap_or(DEFAULT_CHUNK_SIZE)
            .min(MAX_CHUNK_SIZE);

        // Scanning the checkpoint lists the directory and reads the metadata of every
        // file, so it runs on a blocking thread. The clone keeps the directory alive
        // until the scan ends, even when `cancel` resolves first.
        let checkpoint = snapshot.snapshot.clone();
        let scan = TypeConfig::spawn_blocking(move || {
            DirFrameProducer::new(checkpoint.db_path(), chunk_size)
        });

        tokio::pin!(cancel);
        let producer = tokio::select! {
            closed = &mut cancel => return Err(StreamingError::Closed(closed)),
            scanned = scan => scanned.and_then(|producer| producer).map_err(|error| NetworkError::new(&error))?,
        };

        let url = format!("{}{}", self.raft_base, path::SNAPSHOT);
        let transfer = request_body(&(vote, snapshot.meta), producer)
            .map_err(|error| NetworkError::new(&error))?;
        // OpenRaft names a time for this call. For a stream it bounds how long the
        // stream may stand still, not how long it may last: a snapshot is sent at the
        // pace the voter takes it, and a large one takes longer than that whole. So
        // the time is given to each stretch of silence, while the frames move and
        // again while the answer is waited for, and to nothing in total. The client
        // sets no time of its own: a client-wide one is a limit on the whole request.
        let idle = option.soft_ttl();
        let as_stream_error = |error: reqwest::Error| {
            if error.is_connect() {
                StreamingError::Unreachable(Unreachable::new(&error))
            } else {
                StreamingError::Network(NetworkError::new(&error))
            }
        };
        let request = self.http.post(url.clone()).body(transfer.body).send();
        tokio::pin!(request);
        let answered: Result<reqwest::Response, StreamingError<TypeConfig>> = tokio::select! {
            closed = &mut cancel => return Err(StreamingError::Closed(closed)),
            watched = stalled(transfer.moved, idle, option.hard_ttl()) => match watched {
                // The voter stopped taking the snapshot: nothing moved towards it
                // for a while, or nothing ever did.
                None => {
                    return Err(StreamingError::Network(NetworkError::from_string(format!(
                        "{url} stopped taking the snapshot"
                    ))));
                }
                // Every frame was taken. What is waited on now is the answer of the
                // voter, which drains what it took and installs it.
                Some(frames) => {
                    tokio::select! {
                        closed = &mut cancel => return Err(StreamingError::Closed(closed)),
                        response = tokio::time::timeout(answer_time(frames, chunk_size, idle), &mut request) => {
                            match response {
                                Ok(response) => response.map_err(as_stream_error),
                                Err(_) => {
                                    return Err(StreamingError::Network(
                                        NetworkError::from_string(format!(
                                            "{url} did not answer in time"
                                        )),
                                    ));
                                }
                            }
                        }
                    }
                }
            },
            response = &mut request => response.map_err(as_stream_error),
        };
        let response = answered?;
        let status = response.status();
        if !status.is_success() {
            return Err(StreamingError::Network(NetworkError::from_string(format!(
                "HTTP {status} from {url}"
            ))));
        }
        let result: Result<SnapshotResponse<TypeConfig>, RaftError> =
            tokio::time::timeout(idle, response.json())
                .await
                .map_err(|_| NetworkError::from_string(format!("{url} did not answer in time")))?
                .map_err(|error| NetworkError::new(&error))?;
        result.map_err(|error| StreamingError::Unreachable(Unreachable::new(&error)))
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.request(path::TRANSFER_LEADER, req, &option).await
    }

    async fn vote(
        &mut self,
        req: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.request(path::VOTE, req, &option).await
    }

    async fn pre_vote(
        &mut self,
        req: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.request(path::PRE_VOTE, req, &option).await
    }
}
