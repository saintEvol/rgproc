use rgproc::cache::CacheStatus;
use rgproc::cache::DataCursor;
use rgproc::cache::Traffic;

/// Where the view of a process is, as text and numbers.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct StatusReport {
    /// `ready`, `catching_up`, or what interrupted the view.
    pub phase: String,
    pub applied: Option<DataCursor>,
    /// When the view got to the cursor it is applied to, in microseconds since the
    /// Unix epoch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub applied_at_micros: Option<u64>,
    /// When the view became ready, in microseconds since the Unix epoch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ready_at_micros: Option<u64>,
    pub bytes: usize,
    pub capacity: usize,
    /// What this process sent on the data channel.
    pub traffic: Traffic,
    /// What this process received on the data channel.
    pub received: Traffic,
}

impl StatusReport {
    pub fn of(status: &CacheStatus) -> Self {
        Self {
            phase: format!("{:?}", status.phase).to_lowercase(),
            applied: status.applied,
            applied_at_micros: status.applied_at.map(micros_since_epoch),
            ready_at_micros: status.ready_at.map(micros_since_epoch),
            bytes: status.bytes,
            capacity: status.capacity,
            traffic: status.traffic,
            received: status.received,
        }
    }
}

/// A moment of the machine's clock, in microseconds since the Unix epoch.
fn micros_since_epoch(at: std::time::SystemTime) -> u64 {
    at.duration_since(std::time::UNIX_EPOCH)
        .map(|since| since.as_micros() as u64)
        .unwrap_or(0)
}
