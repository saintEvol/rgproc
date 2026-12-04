use serde::Serialize;
use uuid::Uuid;

/// What the caller reports about one call: the reply it got, if any, and what the
/// service knows about the call afterwards.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CallOutcome {
    pub request_id: Uuid,
    /// The reply of the handler, when one arrived in time.
    pub reply: Option<super::service_reply::ServiceReply>,
    /// Why no reply arrived, when none did.
    pub lost: Option<String>,
    /// What the service answers when asked about the call afterwards.
    pub afterwards: super::afterward::Afterward,
}
