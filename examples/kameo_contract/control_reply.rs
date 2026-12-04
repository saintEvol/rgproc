use kameo::Reply;
use serde::Deserialize;
use serde::Serialize;

/// What the manager answered.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Reply)]
pub struct ControlReply {
    /// The activation the directory holds now.
    pub published: Option<rgproc::id::Target>,
    /// How many exit notifications the directory refused because they named an
    /// activation that a newer one had already replaced.
    pub late_exits_refused: u64,
    /// The answer to a lookup, when one was asked.
    pub lookup: Option<super::service_query_reply::ServiceQueryReply>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refusal: Option<String>,
}

impl ControlReply {
    pub(super) fn refused(reason: impl std::fmt::Display) -> Self {
        Self {
            published: None,
            late_exits_refused: 0,
            lookup: None,
            refusal: Some(reason.to_string()),
        }
    }
}
