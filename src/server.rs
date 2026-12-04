//! The directory node: the deterministic state machine, its persistence, the Raft
//! networking and the embeddable node that assembles them.

pub mod state_machine;

#[cfg(feature = "server")]
mod applied_changes;
#[cfg(feature = "server")]
mod raft_types;

#[cfg(feature = "server")]
pub(crate) mod client_api;
#[cfg(feature = "server")]
pub(crate) mod network;
#[cfg(feature = "server")]
pub mod node;
#[cfg(feature = "server")]
pub mod storage;
