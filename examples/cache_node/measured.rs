use rgproc::cache::Traffic;

use super::latency::Latency;

/// What timing many reads of one key found.
#[derive(Debug, serde::Serialize)]
pub struct Measured {
    /// Whether the key is in the view.
    pub found: bool,
    pub latency: Latency,
    /// What the process sent on the data channel while reading.
    pub sent: Traffic,
}
