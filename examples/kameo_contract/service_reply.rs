use kameo::Reply;
use serde::Deserialize;
use serde::Serialize;
use uuid::Uuid;

/// What the service answered a business call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Reply)]
#[serde(rename_all = "snake_case")]
pub enum ServiceReply {
    /// The call was admitted and finished.
    Done { request_id: Uuid, output: String },
    /// The handler refused the call before any side effect.
    Refused { reason: String },
}
