use serde::Deserialize;
use serde::Serialize;

/// Why a watch could not keep its view continuous.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Interrupt {
    /// The node that served the watch lost or changed its leadership.
    LeadershipChanged,
    /// The watcher fell behind the node's change buffer and may have missed a change.
    FellBehind,
    /// The stream ended before the node closed it. Decided by the caller.
    Disconnected,
}
