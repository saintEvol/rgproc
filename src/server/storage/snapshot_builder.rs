//! A snapshot builder backed by a checkpoint captured when the builder was created.

use std::io;

use openraft::RaftSnapshotBuilder;

use crate::server::raft_types::Snapshot;
use crate::server::raft_types::TypeConfig;
use crate::server::storage::rocks_snapshot_data::RocksSnapshotData;

/// Hands out the checkpoint the state machine captured for this snapshot.
///
/// The state machine captures and records the checkpoint under `&mut self`, so building
/// only hands it out.
pub(crate) struct SnapshotBuilder {
    /// The captured checkpoint, or the error that prevented capturing it.
    prepared: Option<io::Result<Snapshot>>,
}

impl SnapshotBuilder {
    pub(crate) fn new(prepared: io::Result<Snapshot>) -> Self {
        Self {
            prepared: Some(prepared),
        }
    }
}

impl RaftSnapshotBuilder<TypeConfig> for SnapshotBuilder {
    type SnapshotData = RocksSnapshotData;

    async fn build_snapshot(&mut self) -> io::Result<Snapshot> {
        self.prepared
            .take()
            .ok_or_else(|| io::Error::other("the snapshot builder was already consumed"))?
    }
}
