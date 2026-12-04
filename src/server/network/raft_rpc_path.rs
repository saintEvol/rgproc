//! The path of each Raft RPC on the inner-network listener.

pub(crate) const APPEND: &str = "/raft/append";
pub(crate) const VOTE: &str = "/raft/vote";
pub(crate) const PRE_VOTE: &str = "/raft/pre-vote";
pub(crate) const TRANSFER_LEADER: &str = "/raft/transfer-leader";
pub(crate) const SNAPSHOT: &str = "/raft/snapshot";
