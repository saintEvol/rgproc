use serde::Deserialize;
use serde::Serialize;

/// The Raft timings a deployment can tune, in milliseconds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RaftTimings {
    pub heartbeat_interval_ms: u64,
    pub election_timeout_min_ms: u64,
    pub election_timeout_max_ms: u64,
    /// How long a voter waits for a snapshot to arrive.
    pub install_snapshot_timeout_ms: u64,
    /// A snapshot is taken once this many log entries were committed since the last one.
    pub snapshot_after_logs: u64,
    /// Log entries a snapshot keeps besides its own position.
    pub logs_kept_with_snapshot: u64,
}

impl Default for RaftTimings {
    fn default() -> Self {
        Self {
            heartbeat_interval_ms: 50,
            election_timeout_min_ms: 1_000,
            election_timeout_max_ms: 2_000,
            install_snapshot_timeout_ms: 10_000,
            snapshot_after_logs: 1_000,
            logs_kept_with_snapshot: 1_000,
        }
    }
}
