use std::time::SystemTime;

use tokio::time::Instant;

/// The moment a lease stops being valid for this client, on both clocks it reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseDeadline {
    pub(crate) monotonic: Instant,
    pub(crate) wall: SystemTime,
}
