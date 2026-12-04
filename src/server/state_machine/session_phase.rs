use serde::Deserialize;
use serde::Serialize;

/// How far a session has progressed towards its end.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionPhase {
    /// The session claims names and publishes endpoints.
    Open,
    /// The session stopped taking new routing. This is one-way: nothing returns it to
    /// [`SessionPhase::Open`].
    Draining,
}
