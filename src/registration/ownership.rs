//! The local admission gate of a session, as the application reads it.

use crate::client::ClientError;
use crate::client::LostReason;
use crate::registration::gate::Gate;
use crate::registration::gate_state::GateState;
use crate::registration::lease_clock::LeaseClock;

/// The ownership a registration holds, as seen by the admission gate of this process.
///
/// The gate closes when the lease expires, when the directory reclaims the session, when
/// a node serves another cluster, when every node keeps refusing a command of the
/// session before its log, or when the registration is asked to close. It closes once,
/// and an observer created afterwards still sees how it closed. A session asked to
/// drain takes no new work either, without having lost anything: it still holds its
/// names until it closes, unroutable once the directory hears of the drain, and admits
/// again should no node take the drain or the directory refuse it, and not before a
/// drain answered with no answer is decided. What the drain came to is what the caller
/// of it is told; see [`crate::registration::Registration::drain`].
#[derive(Clone, Debug)]
pub struct Ownership {
    gate: Gate,
}

impl Ownership {
    pub(crate) fn new(gate: Gate) -> Self {
        Self { gate }
    }

    /// The holder asked to drain the session: see [`Gate::drain`].
    pub(crate) fn drain(&self) {
        self.gate.drain();
    }

    /// The holder asked to close the session. For this process the session is over from
    /// that moment, whatever the directory comes to make of the close: nothing is
    /// admitted any more, and [`Ownership::lost`] says `Closed`.
    pub(crate) fn close(&self) {
        self.gate.lose(LostReason::Closed);
    }

    /// An ownership whose gate stays open for an hour, for a test of another module
    /// that has no session to acquire one through.
    #[cfg(all(test, feature = "cache"))]
    pub(crate) fn open_for_an_hour() -> Self {
        let gate = Gate::open_until(
            LeaseClock
                .now()
                .deadline_after(std::time::Duration::from_secs(3600)),
        );
        Self::new(gate)
    }

    /// An ownership whose gate closed, for a test of another module.
    #[cfg(all(test, feature = "cache"))]
    pub(crate) fn lost_already() -> Self {
        let gate = Gate::open_until(
            LeaseClock
                .now()
                .deadline_after(std::time::Duration::from_secs(3600)),
        );
        gate.lose(LostReason::LeaseExpired);
        Self::new(gate)
    }

    /// Wait until the session stops owning, and return why.
    ///
    /// A loss that already happened is returned at once.
    pub async fn lost(&self) -> LostReason {
        let mut state = self.gate.subscribe();
        loop {
            if let GateState::Lost(reason) = &*state.borrow_and_update() {
                return *reason;
            }
            // The sender only goes away together with the session, which is a loss too.
            if state.changed().await.is_err() {
                return LostReason::Closed;
            }
        }
    }

    /// The loss that already happened, if any. A drained session has lost nothing.
    pub fn loss(&self) -> Option<LostReason> {
        match self.gate.state() {
            GateState::Lost(reason) => Some(reason),
            GateState::Open { .. } | GateState::Draining => None,
        }
    }

    /// Check the gate before taking new work or producing a side effect.
    ///
    /// The deadline is read at this moment, so a lease that ran out closes the gate here
    /// even before the driver notices its timer. A session asked to drain refuses new
    /// work with [`ClientError::Draining`], from the moment it was asked: what was in
    /// flight then may go on, and may finish. It is refused for as long as the drains
    /// asked for are undecided, and for good once one was applied: only drains that no
    /// node took, or that the directory refused, have the session admit again, which
    /// the caller of each hears. A drain answered with no answer keeps it refused
    /// until a drain after it is refused for good.
    pub fn admit(&self) -> Result<(), ClientError> {
        // The state is copied out, so that no read lock is held while the loss is
        // published below.
        let state = self.gate.state();
        match state {
            GateState::Lost(reason) => return Err(ClientError::Lost(reason)),
            GateState::Draining => return Err(ClientError::Draining),
            GateState::Open { deadline } if LeaseClock.now().has_passed(&deadline) => {
                // Publish the loss, so that every observer sees it from now on. A
                // session asked to drain in the meantime is no exception: its lease ran
                // out as well.
                self.gate.lose(LostReason::LeaseExpired);
                return Err(ClientError::Lost(LostReason::LeaseExpired));
            }
            GateState::Open { .. } => {}
        }
        Ok(())
    }
}
