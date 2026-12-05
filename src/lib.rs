//! GPROC arbitrates global names and resource ownership with OpenRaft.
//!
//! A Rust application claims exclusive resources or joins service groups, looks the
//! current holder up by name and observes membership changes. Three build shapes
//! exist:
//!
//! - the default library: [`client::DirectoryClient`], [`registration::Registration`],
//!   the strongly typed identities and the read, write and observation protocol;
//! - `server`: the embeddable `server::node::DirectoryNode` on OpenRaft with RocksDB
//!   persistence and Raft RPC;
//! - `kameo-remote`: `kameo_remote::KameoBridge`, exporting and restoring Kameo
//!   native remote references behind directory targets. It is independent of
//!   `server`.
//!
//! The application owns resource naming, permissions, business messages and the
//! generation check at the writing side.

#[cfg(feature = "cache")]
pub mod cache;
pub mod client;
pub mod endpoint;
pub mod holder;
#[cfg(any(feature = "cache", feature = "server"))]
pub(crate) mod https;
pub mod id;
#[cfg(feature = "kameo-remote")]
pub mod kameo_remote;
pub mod protocol;
pub mod registration;
pub mod resource;
pub mod server;

mod host_port;
pub mod tls;
mod validated;
mod validation_error;

pub use validation_error::ValidationError;
