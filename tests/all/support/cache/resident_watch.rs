//! The memory of one process as the system sees it, watched from the outside.

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio::task::JoinHandle;

use super::node::resident_bytes;

/// How often the memory of a process is read.
const EVERY: Duration = Duration::from_millis(20);

/// The most memory a process occupied since the watch started.
///
/// The memory is read from the system every few milliseconds, so a peak that comes and
/// goes between two readings is seen at most as high as the next reading is. The watch
/// lasts as long as it is held: nothing is read once it is dropped.
pub(crate) struct ResidentWatch {
    peak: Arc<AtomicU64>,
    reading: JoinHandle<()>,
}

impl ResidentWatch {
    /// Watch the process `pid`, from what it occupies now on.
    pub(crate) fn start(pid: u32) -> Self {
        let peak = Arc::new(AtomicU64::new(resident_bytes(pid)));
        let reading = tokio::spawn(read_every_now_and_then(pid, Arc::clone(&peak)));
        Self { peak, reading }
    }

    /// The most memory the process occupied so far, in bytes.
    pub(crate) fn peak(&self) -> u64 {
        self.peak.load(Ordering::Relaxed)
    }
}

impl Drop for ResidentWatch {
    fn drop(&mut self) {
        self.reading.abort();
    }
}

/// Read the memory of the process again and again, and keep the most of it.
async fn read_every_now_and_then(pid: u32, peak: Arc<AtomicU64>) {
    loop {
        tokio::time::sleep(EVERY).await;
        // Asking the system is a blocking call: it runs on its own thread.
        let read = tokio::task::spawn_blocking(move || resident_bytes(pid))
            .await
            .unwrap_or(0);
        peak.fetch_max(read, Ordering::Relaxed);
    }
}
