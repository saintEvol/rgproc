use serde::Deserialize;
use serde::Serialize;
use uuid::Uuid;

use rgproc::id::Target;
use rgproc::resource::GrantFence;

/// Asks the service whether a call finished, as the caller does after a lost reply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServiceQuery {
    pub request_id: Uuid,
    pub target: Target,
    pub fence: GrantFence,
}

impl ServiceQuery {
    pub const CONTRACT: &str = "rgproc.example.service.query";
}
