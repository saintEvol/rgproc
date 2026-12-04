//! The OpenRaft type configuration of a directory node, and the aliases its components
//! use for the OpenRaft types.
//!
//! OpenRaft types stay inside the `server` module: what the library exposes is GPROC's
//! commands, replies and errors.

use openraft::alias::LogIdOf;
use openraft::alias::SnapshotMetaOf;
use openraft::alias::SnapshotOf;
use openraft::alias::StoredMembershipOf;
use openraft::alias::VoteOf;

use crate::id::NodeId;
use crate::server::network::peer::Peer;
use crate::server::state_machine::Command;
use crate::server::state_machine::CommandReply;
use crate::server::storage::DirectoryStateMachine;
use crate::server::storage::RocksSnapshotData;

openraft::declare_raft_types!(
    pub TypeConfig:
        D = Command,
        R = CommandReply,
        NodeId = NodeId,
        Node = Peer,
);

/// The OpenRaft instance of a directory node.
pub(crate) type Raft = openraft::Raft<TypeConfig, DirectoryStateMachine>;

/// One entry of the directory log.
pub(crate) type Entry = openraft::alias::EntryOf<TypeConfig>;

/// One log id of the directory log.
pub(crate) type LogId = LogIdOf<TypeConfig>;

/// The vote of a directory node.
pub(crate) type Vote = VoteOf<TypeConfig>;

/// The membership as the state machine keeps it.
pub(crate) type StoredMembership = StoredMembershipOf<TypeConfig>;

/// The metadata of one snapshot.
pub(crate) type SnapshotMeta = SnapshotMetaOf<TypeConfig>;

/// One snapshot of the directory state.
pub(crate) type Snapshot = SnapshotOf<TypeConfig, RocksSnapshotData>;

/// An error of an OpenRaft API call: an error of the call itself, or the node stopping.
pub(crate) type RaftError = openraft::errors::RaftError<TypeConfig>;

/// A change of the membership asked of Raft.
pub(crate) type ChangeMembers = openraft::ChangeMembers<NodeId, Peer>;
