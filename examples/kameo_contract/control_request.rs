use serde::Deserialize;
use serde::Serialize;

use rgproc::id::Target;
use rgproc::resource::GrantFence;

use super::control_action::ControlAction;

/// A request to the manager of the service.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlRequest {
    pub action: ControlAction,
    pub target: Target,
    pub fence: GrantFence,
}

impl ControlRequest {
    pub const CONTRACT: &str = "rgproc.example.service_manager.control";
}
