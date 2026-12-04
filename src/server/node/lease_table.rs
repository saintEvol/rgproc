//! What the leader keeps about the lease of every session it sees.
//!
//! The table follows the applies of the node. An apply the leader did not see leaves it
//! behind the state, so it is then taken from the state whole.

use std::collections::BTreeMap;

use tokio::time::Instant;

use super::lease::Lease;
use super::reclaim::Reclaim;
use crate::id::Revision;
use crate::id::SessionId;

/// The sessions the leader watches, with when each observation window runs out.
#[derive(Debug, Default)]
pub(super) struct LeaseTable {
    leases: BTreeMap<SessionId, Lease>,
}

impl LeaseTable {
    /// An `Open` or an effective renew was applied: the window starts again.
    pub(super) fn observe(&mut self, session: SessionId, revision: Revision, deadline: Instant) {
        if self
            .leases
            .get(&session)
            .is_some_and(|lease| lease.revision >= revision)
        {
            return;
        }
        self.leases.insert(session, Lease::new(revision, deadline));
    }

    /// Watch exactly the sessions the state holds, each under the renew revision the
    /// state holds for it, for a window that counts from `deadline`.
    ///
    /// What was kept before is dropped: a session the state no longer holds ended, and
    /// one it still holds may have renewed without the leader seeing it.
    pub(super) fn replace(
        &mut self,
        sessions: impl IntoIterator<Item = (SessionId, Revision)>,
        deadline: Instant,
    ) {
        self.leases.clear();
        self.leases.extend(
            sessions
                .into_iter()
                .map(|(session, revision)| (session, Lease::new(revision, deadline))),
        );
    }

    pub(super) fn forget(&mut self, session: &SessionId) {
        self.leases.remove(session);
    }

    /// Drop every session: the node no longer leads.
    pub(super) fn clear(&mut self) {
        self.leases.clear();
    }

    /// Take the leases whose window ran out at `now`.
    pub(super) fn expired(&mut self, now: Instant) -> Vec<(SessionId, Lease)> {
        let expired: Vec<SessionId> = self
            .leases
            .iter()
            .filter(|(_, lease)| lease.deadline <= now)
            .map(|(session, _)| *session)
            .collect();
        expired
            .into_iter()
            .map(|session| {
                let lease = self.leases.remove(&session);
                (
                    session,
                    lease.expect("the session was in the table a moment ago"),
                )
            })
            .collect()
    }

    /// Watch a session again after its reclaim was not decided.
    pub(super) fn defer(&mut self, session: SessionId, revision: Revision, retry_at: Instant) {
        self.leases.insert(session, Lease::new(revision, retry_at));
    }

    /// Watch a session as what became of the proposal to reclaim it calls for: as it
    /// was, at `retry_at`, when nothing was decided; not at all when it was reclaimed,
    /// and not at all when the directory did not let the reclaim hit, for the revision
    /// then watched is stale and would never hit again. The effects of what moved the
    /// session are still to be consumed, and watch it anew.
    pub(super) fn after_reclaim(
        &mut self,
        session: SessionId,
        lease: Lease,
        reclaim: Reclaim,
        retry_at: Instant,
    ) {
        if reclaim == Reclaim::Undecided {
            self.defer(session, lease.revision, retry_at);
        }
    }

    /// When the next window runs out, if any session is watched.
    pub(super) fn next_deadline(&self) -> Option<Instant> {
        self.leases.values().map(|lease| lease.deadline).min()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::time::Instant;

    use crate::id::ClusterId;
    use crate::id::Revision;
    use crate::id::SessionId;

    use super::Lease;
    use super::LeaseTable;
    use super::Reclaim;

    #[test]
    fn what_the_leader_keeps_follows_the_state_once_an_observation_was_missed() {
        let session = SessionId::from_log_position(ClusterId::mint(), 4);
        let mut leases = LeaseTable::default();
        let first_deadline = Instant::now() + Duration::from_secs(60);
        leases.observe(session, Revision::new(5), first_deadline);

        // The leader missed what followed: the session renewed since.
        let full_window = Instant::now() + Duration::from_secs(120);
        leases.replace([(session, Revision::new(9))], full_window);

        // Nothing runs out at the old deadline: the session renewed since, and is
        // entitled to a full window from when the state was read.
        assert!(leases.expired(first_deadline).is_empty());

        // What it keeps is what the state says: a reclaim proposed with the stale
        // revision would miss for good.
        let watched = leases.expired(full_window);
        assert_eq!(watched.len(), 1);
        assert_eq!(watched[0].0, session);
        assert_eq!(watched[0].1.revision, Revision::new(9));
        assert_eq!(watched[0].1.deadline, full_window);
    }

    #[test]
    fn a_reclaim_that_was_not_decided_watches_the_session_again_and_one_that_missed_drops_it() {
        let session = SessionId::from_log_position(ClusterId::mint(), 4);
        let mut leases = LeaseTable::default();
        let revision = Revision::new(9);
        leases.observe(session, revision, Instant::now());
        let ran_out = leases.expired(Instant::now());
        assert_eq!((ran_out.len(), ran_out[0].0), (1, session));
        let (_, lease) = ran_out.into_iter().next().expect("the session ran out");
        let retry_at = Instant::now() + Duration::from_secs(1);

        // Nothing was decided: the session is watched again, as it was.
        leases.after_reclaim(session, lease, Reclaim::Undecided, retry_at);
        assert_eq!(leases.next_deadline(), Some(retry_at));
        let again = leases.expired(retry_at);
        assert_eq!(
            (again.len(), again[0].0, again[0].1.revision),
            (1, session, revision),
            "the session is watched again, as it was"
        );
        let (_, lease) = again.into_iter().next().expect("watched again");

        // Reclaimed: nothing is left. Nor after a miss: the revision watched is stale,
        // and a proposal under it would never hit again.
        for over in [Reclaim::Expired, Reclaim::Missed] {
            let watched = Lease::new(lease.revision, lease.deadline);
            leases.after_reclaim(session, watched, over, retry_at);
            assert_eq!(leases.next_deadline(), None, "{over:?}");
        }
    }
}
