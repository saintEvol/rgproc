use serde::Deserialize;
use serde::Serialize;

/// Why an `ExpireIf` did not reclaim: the condition it carried no longer holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExpiryMiss {
    /// The session is already gone.
    SessionClosed,
    /// A later renew, or a repeated `Open`, advanced the session's lease revision.
    RenewAdvanced,
}
