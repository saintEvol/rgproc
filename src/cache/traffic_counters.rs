use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use crate::cache::Traffic;
use crate::cache::purpose::Purpose;

/// The counters behind [`Traffic`], which every part that sends on the data channel
/// of one dataset shares.
#[derive(Debug, Default)]
pub(crate) struct TrafficCounters {
    read: AtomicU64,
    write: AtomicU64,
    sync: AtomicU64,
}

impl TrafficCounters {
    /// Count one request that was sent for `purpose`.
    pub(crate) fn count(&self, purpose: Purpose) {
        let counter = match purpose {
            Purpose::Read => &self.read,
            Purpose::Write => &self.write,
            Purpose::Sync => &self.sync,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn traffic(&self) -> Traffic {
        Traffic {
            read: self.read.load(Ordering::Relaxed),
            write: self.write.load(Ordering::Relaxed),
            sync: self.sync.load(Ordering::Relaxed),
        }
    }
}
