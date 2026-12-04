use serde::Deserialize;
use serde::Serialize;

/// What the caller asks the service to do.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Operation {
    /// Reply with the text.
    Echo(String),
    /// Record the call as done, then wait this long before replying.
    RecordThenWait { millis: u64 },
}
