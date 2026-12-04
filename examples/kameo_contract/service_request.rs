use serde::Deserialize;
use serde::Serialize;
use uuid::Uuid;

use super::operation::Operation;
use rgproc::id::Target;
use rgproc::resource::GrantFence;

/// A business call to the service.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServiceRequest {
    /// The activation the caller means, taken from the lookup.
    pub target: Target,
    /// Identifies the call, so that the caller can ask about it after a lost reply.
    pub request_id: Uuid,
    /// The grant the lookup returned.
    pub fence: GrantFence,
    pub operation: Operation,
}

impl ServiceRequest {
    pub const CONTRACT: &str = "rgproc.example.service.request";
}
