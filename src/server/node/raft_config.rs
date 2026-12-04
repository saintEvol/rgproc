//! The OpenRaft configuration that follows from the node configuration.

use std::sync::Arc;

use openraft::Config;
use openraft::SnapshotPolicy;

use super::node_config::NodeConfig;
use super::node_error::NodeError;

/// How large one frame of a snapshot in transfer is.
///
/// A frame is asked for as the connection has room for it, so the voter on the other
/// side sets the pace, and a frame that is not asked for is a voter that stopped
/// taking. The leader watches the frames to tell that, and gives each the time it
/// names for a stretch of silence. The sender keeps a buffer of about 400 KiB and
/// asks for frames until it is full, two of this size at the most, and asks again
/// once nearly all of that left it. So about 650 KiB have to leave in the time of a
/// stretch of silence: a link that carries 85 KiB in a second, which is a snapshot
/// small enough to send at all. With the default of OpenRaft, 3 MiB, it would be
/// more than three times that, 450 KiB in a second. No frame size takes the floor
/// under the buffer itself, some 55 KiB in a second.
const SNAPSHOT_CHUNK_BYTES: u64 = 256 * 1024;

/// The OpenRaft configuration of one voter.
pub(super) fn build(config: &NodeConfig) -> Result<Arc<Config>, NodeError> {
    let timings = &config.raft;
    let raft = Config {
        // The name only labels log lines; the identity that matters is the configured one.
        cluster_name: config.cluster_id.to_string(),
        heartbeat_interval: timings.heartbeat_interval_ms,
        election_timeout_min: timings.election_timeout_min_ms,
        election_timeout_max: timings.election_timeout_max_ms,
        install_snapshot_timeout: timings.install_snapshot_timeout_ms,
        enable_pre_vote: Some(true),
        snapshot_policy: SnapshotPolicy::LogsSinceLast(timings.snapshot_after_logs),
        max_in_snapshot_log_to_keep: timings.logs_kept_with_snapshot,
        snapshot_max_chunk_size: SNAPSHOT_CHUNK_BYTES,
        ..Default::default()
    };
    raft.validate()
        .map(Arc::new)
        .map_err(|error| NodeError::Raft(error.to_string()))
}
