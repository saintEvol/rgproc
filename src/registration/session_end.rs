//! How the driver ended the session, for a caller it could not answer itself.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;

use crate::client::LostReason;

/// Why the driver ended the session, for a caller whose answer was lost with it.
///
/// The gate says why the session stopped admitting, and a close asked by the holder
/// ends that before the driver ends anything. A caller that is told the driver is gone
/// is told why the driver ended, which is kept here. The first reason is the one that
/// counts.
#[derive(Debug, Clone, Default)]
pub(crate) struct SessionEnd(Arc<Mutex<Option<LostReason>>>);

impl SessionEnd {
    pub(crate) fn set(&self, reason: LostReason) {
        let mut ended = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        ended.get_or_insert(reason);
    }

    pub(crate) fn get(&self) -> Option<LostReason> {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use crate::client::LostReason;

    use super::SessionEnd;

    #[test]
    fn the_first_reason_is_the_one_that_counts_and_every_clone_sees_it() {
        let end = SessionEnd::default();
        assert_eq!(end.get(), None, "a session that did not end says nothing");

        // The driver ends the session for one reason. What ends it later says nothing:
        // a close asked by the holder comes after the lease ran out, or after the
        // cluster was found to be another one.
        let shared = end.clone();
        shared.set(LostReason::LeaseExpired);
        end.set(LostReason::Closed);
        assert_eq!(end.get(), Some(LostReason::LeaseExpired));
        assert_eq!(shared.get(), Some(LostReason::LeaseExpired));
    }
}
