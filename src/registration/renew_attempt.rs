use crate::id::RenewRound;
use crate::registration::LeaseClock;
use crate::registration::lease_deadline::LeaseDeadline;
use crate::registration::lease_now::LeaseNow;
use crate::registration::pending_command::ExchangeFuture;
use crate::server::state_machine::LeasePolicy;

/// A renew round between its first send and its confirmation.
pub(crate) struct RenewAttempt {
    pub(crate) round: RenewRound,

    /// When this round was first sent. A retry keeps that moment, so a resent renew or a
    /// duplicate reply cannot push the local deadline back.
    pub(crate) first_sent_at: LeaseNow,

    pub(crate) exchange: Option<ExchangeFuture>,
}

impl RenewAttempt {
    pub(crate) fn new(round: RenewRound, first_sent_at: LeaseNow) -> Self {
        Self {
            round,
            first_sent_at,
            exchange: None,
        }
    }

    /// The deadline a confirmation of this round allows: a window from the first send
    /// of the round. `None` when the confirmation came after that window had passed:
    /// it cannot reopen the gate.
    pub(crate) fn confirmed(
        &self,
        lease: &LeasePolicy,
        clock: LeaseClock,
    ) -> Option<LeaseDeadline> {
        let deadline = self.first_sent_at.deadline_after(lease.admission_window());
        (!clock.now().has_passed(&deadline)).then_some(deadline)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;
    use std::time::SystemTime;

    use tokio::time::Instant;

    use crate::id::RenewRound;
    use crate::registration::LeaseClock;
    use crate::registration::lease_now::LeaseNow;
    use crate::server::state_machine::LeasePolicy;

    use super::RenewAttempt;

    /// A reading of the lease clock taken `ago`.
    fn ago(ago: Duration) -> LeaseNow {
        LeaseNow {
            monotonic: Instant::now() - ago,
            wall: SystemTime::now() - ago,
        }
    }

    #[test]
    fn a_confirmation_counts_from_the_first_send_and_opens_no_gate_past_the_window() {
        let lease = LeasePolicy::new(Duration::from_secs(10)).expect("a window of ten seconds");
        let clock = LeaseClock;
        assert_eq!(
            lease.admission_window(),
            Duration::from_secs(6),
            "an observation window of ten seconds admits for six"
        );

        // Confirmed four seconds after the first send of the round: the gate opens
        // until six seconds after that first send, not six after the confirmation.
        let sent = ago(Duration::from_secs(4));
        let confirmed = RenewAttempt::new(RenewRound::FIRST, sent)
            .confirmed(&lease, clock)
            .expect("a confirmation within the window opens the gate");
        assert_eq!(confirmed.monotonic, sent.monotonic + Duration::from_secs(6));
        assert_eq!(confirmed.wall, sent.wall + Duration::from_secs(6));

        // Confirmed once the window passed, however little: it opens nothing. A resent
        // renew answered late is one such confirmation, its round keeping the moment
        // of the first send.
        let late = ago(Duration::from_secs(6));
        assert_eq!(
            RenewAttempt::new(RenewRound::FIRST, late).confirmed(&lease, clock),
            None
        );
    }
}
