use tokio::sync::watch;

use crate::client::LostReason;
use crate::registration::gate_state::GateState;
use crate::registration::lease_deadline::LeaseDeadline;

/// The writer side of the local admission gate of one session.
#[derive(Clone, Debug)]
pub(crate) struct Gate(watch::Sender<GateState>);

impl Gate {
    /// A gate that stays open until `deadline`.
    pub(crate) fn open_until(deadline: LeaseDeadline) -> Self {
        Self(watch::channel(GateState::Open { deadline }).0)
    }

    /// The state of the gate at this moment.
    pub(crate) fn state(&self) -> GateState {
        *self.0.borrow()
    }

    /// Wait for the next change of the gate.
    pub(crate) fn subscribe(&self) -> watch::Receiver<GateState> {
        self.0.subscribe()
    }

    /// Move the deadline of a gate that is still open. A lost gate stays lost, and a
    /// drained one stays drained: it has no new work to admit.
    pub(crate) fn extend(&self, deadline: LeaseDeadline) {
        self.0.send_if_modified(|state| match state {
            GateState::Open { deadline: current } if current.monotonic != deadline.monotonic => {
                *state = GateState::Open { deadline };
                true
            }
            _ => false,
        });
    }

    /// The holder asked to drain the session: an open gate takes no new work from now
    /// on. A lost gate stays lost, and one already draining stays so.
    pub(crate) fn drain(&self) {
        self.0.send_if_modified(|state| match state {
            GateState::Open { .. } => {
                *state = GateState::Draining;
                true
            }
            _ => false,
        });
    }

    /// No node took the drain: a gate that is draining admits again, until `deadline`,
    /// provided `allowed` says so. It is asked under the lock of the gate, so that it
    /// sees every change made before, and no change made after. Every other gate is
    /// left as it is: one that closed in the meantime stays closed.
    pub(crate) fn resume(&self, deadline: LeaseDeadline, allowed: impl FnOnce() -> bool) {
        self.0.send_if_modified(|state| match state {
            GateState::Draining if allowed() => {
                *state = GateState::Open { deadline };
                true
            }
            _ => false,
        });
    }

    /// Close the gate for good.
    pub(crate) fn lose(&self, reason: LostReason) {
        self.0.send_if_modified(|state| match state {
            GateState::Lost(_) => false,
            GateState::Open { .. } | GateState::Draining => {
                *state = GateState::Lost(reason);
                true
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::client::LostReason;
    use crate::registration::LeaseClock;
    use crate::registration::gate_state::GateState;
    use crate::registration::lease_deadline::LeaseDeadline;

    use super::Gate;

    fn within(seconds: u64) -> LeaseDeadline {
        LeaseClock
            .now()
            .deadline_after(Duration::from_secs(seconds))
    }

    #[test]
    fn a_drained_gate_admits_again_only_while_nobody_closed_it() {
        let gate = Gate::open_until(within(60));
        let later = within(120);
        gate.extend(later);

        // Asked to drain, the gate takes no new work, and a renewal leaves it so.
        gate.drain();
        gate.extend(within(180));
        assert_eq!(gate.state(), GateState::Draining);

        // No node took the drain, and nothing keeps the gate: it admits again, until
        // the deadline it had.
        gate.drain();
        gate.resume(later, || false);
        assert_eq!(gate.state(), GateState::Draining);
        gate.resume(later, || true);
        assert_eq!(gate.state(), GateState::Open { deadline: later });

        // Asked to drain again, the session is then closed, as the holder may do while
        // the drain is under way. That the drain comes to nothing must not open what
        // the close shut.
        gate.drain();
        gate.lose(LostReason::Closed);
        gate.resume(within(240), || true);
        assert_eq!(gate.state(), GateState::Lost(LostReason::Closed));

        // A gate that closed is closed for good, and says why it closed the first
        // time: a loss that comes after, as the lease running out, changes nothing.
        gate.lose(LostReason::LeaseExpired);
        gate.extend(within(300));
        assert_eq!(gate.state(), GateState::Lost(LostReason::Closed));
    }
}
