use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::SystemTime;

use tokio::sync::watch;

use crate::cache::CachePhase;

/// Where the view of a dataset in this process is, for every handle of it.
pub(crate) struct View {
    phase: watch::Sender<CachePhase>,
    committed: watch::Sender<u64>,
    synchronized: AtomicU64,
    /// When the view last became ready, on the clock of this machine. It is what
    /// loading a view is measured against: a caller that asks later learns when the
    /// view was complete, not when it asked.
    ready_at: Mutex<Option<SystemTime>>,
}

impl View {
    pub(crate) fn new(phase: CachePhase) -> Self {
        // A view that is ready from the start became ready now.
        let ready_at = (phase == CachePhase::Ready).then(SystemTime::now);
        let (phase, _) = watch::channel(phase);
        Self {
            phase,
            committed: watch::channel(0).0,
            synchronized: AtomicU64::new(0),
            ready_at: Mutex::new(ready_at),
        }
    }

    pub(crate) fn phase(&self) -> CachePhase {
        self.phase.borrow().clone()
    }

    pub(crate) fn set(&self, phase: CachePhase) {
        let ready = phase == CachePhase::Ready;
        // When the view became ready is noted first: a caller woken by the change
        // reads that moment, and not the one before.
        if ready && self.phase() != phase {
            *self.lock_ready_at() = Some(SystemTime::now());
        }
        self.phase.send_if_modified(|current| {
            if *current != phase {
                *current = phase;
                true
            } else {
                false
            }
        });
    }

    pub(crate) fn ready_at(&self) -> Option<SystemTime> {
        *self.lock_ready_at()
    }

    /// A receiver of the phase, for a caller that waits for it to change.
    pub(crate) fn subscribe(&self) -> watch::Receiver<CachePhase> {
        self.phase.subscribe()
    }

    /// Record a confirmed write without waiting for the local view to apply it.
    pub(crate) fn source_changed(&self) -> u64 {
        let mut writes = 0;
        self.committed.send_modify(|confirmed| {
            *confirmed += 1;
            writes = *confirmed;
        });
        writes
    }

    pub(crate) fn commits(&self) -> watch::Receiver<u64> {
        self.committed.subscribe()
    }

    pub(crate) fn confirmed_writes(&self) -> u64 {
        *self.committed.borrow()
    }

    pub(crate) fn has_pending_writes(&self) -> bool {
        !self.is_synchronized_through(self.confirmed_writes())
    }

    pub(crate) fn is_synchronized_through(&self, writes: u64) -> bool {
        self.synchronized.load(Ordering::Acquire) >= writes
    }

    /// A source read checked every write that was already confirmed before it began.
    /// Writes confirmed while that read was pending still need to be checked.
    pub(crate) fn synchronized_through(&self, writes: u64) {
        self.synchronized.fetch_max(writes, Ordering::Release);
    }

    /// The moment the view became ready is kept whatever became of the one that
    /// noted it last.
    fn lock_ready_at(&self) -> std::sync::MutexGuard<'_, Option<SystemTime>> {
        self.ready_at.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
