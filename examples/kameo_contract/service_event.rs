use serde::Serialize;

use rgproc::id::EndpointId;
use rgproc::id::Target;

/// What the manager of the service reports to its process.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case", tag = "event")]
pub enum ServiceEvent {
    /// The directory holds a new activation of the gateway.
    Activated { target: Target },
    /// The directory dropped the endpoint of an activation that stopped.
    Withdrawn { endpoint: EndpointId },
    /// An exit notification named an activation that a newer one had already replaced.
    /// The directory refused to remove the endpoint of the newer one.
    LateExitRefused { endpoint: EndpointId },
    /// Publishing or withdrawing failed for another reason.
    Failed { error: String },
}
