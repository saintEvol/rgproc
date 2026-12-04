use serde::Deserialize;
use serde::Serialize;

use super::fault_action::FaultAction;
use super::fault_point::FaultPoint;

/// One armed fault: what happens at which point, optionally only for one log index.
///
/// A node without arms never fails on purpose. The arms exist so that acceptance tests
/// can stop a voter at an exact step of persistence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FaultArm {
    pub point: FaultPoint,
    /// The log index the fault applies to. Any index when absent.
    pub log: Option<u64>,
    #[serde(default)]
    pub action: FaultAction,
}

impl FaultArm {
    pub fn new(point: FaultPoint, action: FaultAction) -> Self {
        Self {
            point,
            log: None,
            action,
        }
    }

    /// Restrict the fault to the entry at `log`.
    pub fn at(mut self, log: u64) -> Self {
        self.log = Some(log);
        self
    }
}
