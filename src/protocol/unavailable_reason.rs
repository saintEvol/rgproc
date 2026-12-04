use serde::Deserialize;
use serde::Serialize;

/// Why no authoritative answer exists for a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnavailableReason {
    /// A node was asked but named no leader. Sent by the caller.
    NoLeader,
    /// The leader could not confirm a quorum for this operation.
    NoQuorum,
    /// The node is recovering and does not serve yet.
    NotReady,
    /// No answer arrived before the deadline. Sent by the caller, and by a leader that
    /// gave a learner its whole time and still could not make the cluster commit it.
    Timeout,
    /// No node was reached in the last connection that failed: no seed, or a leader a
    /// node of the cluster named. Nothing was sent in that connection. Whether an
    /// earlier request may have been taken is said apart: where a node may have taken
    /// a command of a session, a caller who does not wait is told
    /// [`ClientError::Indeterminate`](crate::client::ClientError::Indeterminate) by
    /// the attempt of it that ends without an answer, and one who waits hears what it
    /// came to. An attempt a renew cuts tells nobody: the command is sent again once
    /// the renew is confirmed. Sent by the caller.
    Unreachable,
}
