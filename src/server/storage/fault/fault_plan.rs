use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;

use super::fault_action::FaultAction;
use super::fault_arm::FaultArm;
use super::fault_point::FaultPoint;

/// The faults a node is armed with, and where it writes the marker of a halt.
///
/// A node without a plan never fails on purpose. The plan is shared by every part of the
/// storage of one node.
#[derive(Debug, Clone, Default)]
pub(crate) struct FaultPlan {
    arms: Arc<Mutex<Vec<FaultArm>>>,
    marker_dir: Option<Arc<PathBuf>>,
}

impl FaultPlan {
    /// A plan without faults.
    #[cfg(test)]
    pub(crate) fn none() -> Self {
        Self::default()
    }

    /// A plan with these arms, writing halt markers into `marker_dir`.
    pub(crate) fn armed(
        arms: impl IntoIterator<Item = FaultArm>,
        marker_dir: impl AsRef<Path>,
    ) -> Self {
        Self {
            arms: Arc::new(Mutex::new(arms.into_iter().collect())),
            marker_dir: Some(Arc::new(marker_dir.as_ref().to_path_buf())),
        }
    }

    /// Reach `point` at the entry `log`. An armed fault fires here, once.
    pub(crate) fn check(&self, point: FaultPoint, log: Option<u64>) -> io::Result<()> {
        let mut arms = self.arms.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(position) = arms
            .iter()
            .position(|arm| arm.point == point && arm.log.is_none_or(|armed| Some(armed) == log))
        else {
            return Ok(());
        };
        let arm = arms.remove(position);
        match arm.action {
            FaultAction::Fail => Err(io::Error::other(format!(
                "injected failure: {point:?} at log {log:?}"
            ))),
            FaultAction::Halt => {
                // The marker tells the test that the node stands at the point. The
                // thread then stays here until the process is killed.
                if let Some(dir) = &self.marker_dir {
                    // The directory exists only once a halt has something to say.
                    std::fs::create_dir_all(dir.as_ref())?;
                    std::fs::write(dir.join(marker_name(point)), b"")?;
                }
                loop {
                    std::thread::park();
                }
            }
        }
    }
}

/// The name of the marker file of a halting fault, such as `fault-reached-SnapshotSwitchBefore`.
pub(crate) fn marker_name(point: FaultPoint) -> String {
    format!("fault-reached-{point:?}")
}
