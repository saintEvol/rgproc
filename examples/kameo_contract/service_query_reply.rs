use kameo::Reply;
use serde::Deserialize;
use serde::Serialize;

/// What the service knows about a call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Reply)]
#[serde(rename_all = "snake_case")]
pub enum ServiceQueryReply {
    /// The call finished with this output.
    Done { output: String },
    /// The activation never admitted a call with that id.
    Unknown,
    /// The query was not authorized for this activation.
    Refused { reason: String },
}
