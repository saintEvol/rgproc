//! The listeners of a directory node.
//!
//! The inner-network HTTPS channel carries the Raft RPC between voters: votes, log
//! replication, and snapshots as streamed checkpoint frames. Peers connect from the
//! committed membership or from the initial voter configuration, never through a
//! business name. The client listener lives under [`server::client_api`].

// How large a replication request may be is of interest to the log store too, which is
// asked for the entries of one.
pub(super) mod append_limit;
mod append_reply;
mod body_source;
mod network_error;
pub(crate) mod peer;
mod raft_network;
mod raft_network_factory;
mod raft_rpc_path;
mod raft_server;
mod snapshot_body;
mod snapshot_stream;

// The HTTP pieces of the listeners live with the ones of the cache's data channel.
pub(crate) use crate::https::http;
pub(crate) use network_error::NetworkError;
pub(crate) use raft_network_factory::RaftNetworkFactory;
pub(crate) use raft_server::RaftServer;
