use std::sync::Mutex;
use std::sync::PoisonError;

use tokio::sync::watch;

use crate::cache::filled::Filled;

use super::single_flight::Underway;

/// That a fill of a key is being led, from when it begins until it is over, however
/// it is over.
///
/// The fill is under way in the map of fills for as long as this lives. When it goes
/// before the fill answered, as when its caller gives up, the fill is taken out: a
/// key nobody asks for again keeps no entry, and the next one who asks does not find a
/// fill that nobody makes.
pub(super) struct Leading<'a> {
    pub(super) running: &'a Mutex<Underway>,
    pub(super) key: Vec<u8>,
    /// This fill as its waiters see it, to tell its entry in the map from one that
    /// took its place.
    pub(super) under_way: watch::Receiver<Option<Filled>>,
}

impl Drop for Leading<'_> {
    fn drop(&mut self) {
        let mut running = self.running.lock().unwrap_or_else(PoisonError::into_inner);
        if running
            .get(&self.key)
            .is_some_and(|under_way| under_way.same_channel(&self.under_way))
        {
            running.remove(&self.key);
        }
    }
}
