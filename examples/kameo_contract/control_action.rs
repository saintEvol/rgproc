use serde::Deserialize;
use serde::Serialize;
use uuid::Uuid;

/// What the caller asks the manager of the service to do.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ControlAction {
    /// Replace the gateway with a new instance, and stop the old one afterwards.
    ReplaceGateway,
    /// Make the gateway panic, which its supervisor answers with a restart.
    CrashGateway,
    /// Report the exit of an activation that already went, as a late notification does.
    ReportExit { endpoint: rgproc::id::EndpointId },
    /// Admit a call with this id as finished, without asking the gateway.
    Lookup { request_id: Uuid },
}
