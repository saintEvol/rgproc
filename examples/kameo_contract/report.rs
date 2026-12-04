use serde::Serialize;

use super::call_outcome::CallOutcome;
use super::control_reply::ControlReply;
use super::failure::Failure;
use super::process_start::ProcessStart;
use super::service_query_reply::ServiceQueryReply;

/// What one run of the caller process ended with. It prints exactly one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum Report {
    /// The service was asked something, and answered or refused.
    Called {
        caller: ProcessStart,
        outcome: CallOutcome,
    },
    /// The manager of the service answered a request to control the gateway.
    Controlled {
        caller: ProcessStart,
        reply: ControlReply,
    },
    /// The service answered what became of a call.
    Queried {
        caller: ProcessStart,
        reply: ServiceQueryReply,
    },
    /// The run failed before that. A failure before the swarm started names no peer.
    Failed {
        caller: Option<ProcessStart>,
        error: Failure,
    },
}
