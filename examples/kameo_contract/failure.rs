use serde::Serialize;

/// Why a run of the caller process ended, and in which step.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Failure {
    /// The step that failed, such as `dial` or `actor_type_mismatch`.
    pub kind: String,
    pub message: String,
}
