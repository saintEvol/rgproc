use serde::Serialize;

use super::service_query_reply::ServiceQueryReply;

/// What the caller learned by asking the service about a call afterwards.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Afterward {
    /// The service answered.
    Answered(ServiceQueryReply),
    /// The service could not be asked, and why. Whether the call ran stays unknown.
    NotAsked(String),
}
