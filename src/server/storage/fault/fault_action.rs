use serde::Deserialize;
use serde::Serialize;

/// What a node does when it reaches an armed fault point.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum FaultAction {
    /// Report an I/O error, as a failing disk would.
    #[default]
    Fail,
    /// Write the marker file and stop where it stands, until the process is killed.
    Halt,
}
