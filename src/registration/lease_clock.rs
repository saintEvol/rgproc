use std::time::SystemTime;

use tokio::time::Instant;

use crate::registration::lease_now::LeaseNow;

/// Reads the lease clock of this client.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct LeaseClock;

impl LeaseClock {
    pub(crate) fn now(&self) -> LeaseNow {
        LeaseNow {
            monotonic: Instant::now(),
            wall: SystemTime::now(),
        }
    }
}
