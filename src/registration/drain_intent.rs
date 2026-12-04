//! One ask to drain the session, from being counted to being handed to the driver.

use crate::registration::drain_intents::DrainIntents;

/// A drain the holder asked for and has not handed to the driver yet.
///
/// Dropped without being handed over, as when the holder gives up on the call, it is
/// taken back and the driver is told: the driver will never see it, must not wait
/// for it, and may open a gate it kept draining for it.
pub(crate) struct DrainIntent<'a> {
    intents: &'a DrainIntents,
    handed_over: bool,
}

impl<'a> DrainIntent<'a> {
    pub(crate) fn new(intents: &'a DrainIntents) -> Self {
        Self {
            intents,
            handed_over: false,
        }
    }

    /// The command of this drain is the driver's now.
    pub(crate) fn handed_over(&mut self) {
        self.handed_over = true;
    }
}

impl Drop for DrainIntent<'_> {
    fn drop(&mut self) {
        if !self.handed_over {
            self.intents.taken_back();
        }
    }
}
