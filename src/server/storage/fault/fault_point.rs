use serde::Deserialize;
use serde::Serialize;

/// A named step of persistence at which a test can make a node fail or halt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FaultPoint {
    /// After a vote was written, at its WAL flush. `log` selects nothing here.
    VoteFlush,
    /// After log entries were written, at their WAL flush. `log` selects an index.
    AppendFlush,
    /// Before the batch of applied entries is committed.
    ApplyCommitBefore,
    /// After that batch was committed, before its replies are sent.
    ApplyCommitAfter,
    /// Before `CURRENT` names an installed snapshot.
    SnapshotSwitchBefore,
    /// After `CURRENT` names an installed snapshot, before the directory is synced.
    SnapshotSwitchAfter,
}
