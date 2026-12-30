//! What every handler of the client listener works with.

use crate::id::ClusterId;
use crate::server::raft_types::Raft;

/// The Raft instance of this node and the cluster it serves.
#[derive(Clone, Debug)]
pub(crate) struct ApiContext {
    pub(crate) raft: Raft,
    pub(crate) cluster: ClusterId,
    pub(crate) lookups: super::lookup_barrier::LookupBarrier,
}
