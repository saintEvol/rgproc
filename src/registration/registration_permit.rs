use std::collections::HashSet;
use std::sync::Mutex;
use std::sync::PoisonError;

use crate::client::ClientError;
use crate::client::LostReason;
use crate::id::BootId;
use crate::id::ClusterId;
use crate::registration::gate::Gate;

static STARTS: std::sync::LazyLock<Mutex<HashSet<(ClusterId, BootId)>>> =
    std::sync::LazyLock::new(Mutex::default);

/// One process start can drive at most one session per cluster. The permit belongs
/// to the driver through its last send, including any unattended close.
pub(crate) struct RegistrationPermit {
    cluster: ClusterId,
    boot: BootId,
    gate: Option<Gate>,
}

impl RegistrationPermit {
    pub(crate) fn acquire(cluster: ClusterId, boot: BootId) -> Result<Self, ClientError> {
        if !STARTS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert((cluster, boot))
        {
            return Err(ClientError::RegistrationInUse { boot });
        }
        Ok(Self {
            cluster,
            boot,
            gate: None,
        })
    }

    pub(super) fn bind(&mut self, gate: Gate) {
        self.gate = Some(gate);
    }
}

impl Drop for RegistrationPermit {
    fn drop(&mut self) {
        // A task cancelled by runtime shutdown must close its gate before that
        // process start can create another driver.
        if let Some(gate) = &self.gate {
            gate.lose(LostReason::Closed);
        }
        STARTS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&(self.cluster, self.boot));
    }
}
