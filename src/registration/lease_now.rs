use std::time::Duration;
use std::time::SystemTime;

use tokio::time::Instant;

use crate::registration::lease_deadline::LeaseDeadline;

/// One reading of the lease clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseNow {
    pub(crate) monotonic: Instant,
    pub(crate) wall: SystemTime,
}

impl LeaseNow {
    /// The moment that lies `window` ahead of this reading.
    pub(crate) fn deadline_after(self, window: Duration) -> LeaseDeadline {
        LeaseDeadline {
            monotonic: self.monotonic + window,
            wall: self.wall + window,
        }
    }

    /// Whether the deadline has passed at this reading.
    ///
    /// The monotonic clock orders the client's own actions. The wall clock notices a
    /// process that was suspended, during which the monotonic clock of many systems
    /// stands still while the directory moves on.
    pub(crate) fn has_passed(self, deadline: &LeaseDeadline) -> bool {
        self.monotonic >= deadline.monotonic || self.wall >= deadline.wall
    }
}
