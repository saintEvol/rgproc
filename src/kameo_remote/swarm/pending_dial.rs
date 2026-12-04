use std::collections::VecDeque;
use std::time::Duration;

use libp2p::Multiaddr;
use libp2p::PeerId;
use libp2p::swarm::ConnectionId;
use tokio::sync::oneshot;
use tokio::time::Instant;

use super::dial_error::DialError;
use super::proceed::Proceed;

/// How long a caller waits for a peer to be connected, from when it asked.
///
/// Whoever joins an attempt under way has the same time from then: nobody waits for
/// the others, and nobody's waiting is stretched by whoever comes after.
pub(super) const DIAL_TIMEOUT: Duration = Duration::from_secs(10);

/// How long an address gets to lead to a connection while another waits to be tried.
///
/// An address nobody answers, as a port a firewall drops, is let go past it, and the
/// next one is tried. Were it given the whole time of a caller, one address that
/// hangs would stand for the peer, and the others would never be asked. An address
/// that is the last one is given the whole time of the callers instead: nothing waits
/// behind it.
const ADDRESS_TIMEOUT: Duration = Duration::from_secs(3);

/// One caller waiting for the connection, and until when.
type Waiting = (oneshot::Sender<Result<(), DialError>>, Instant);

/// A connection that is being established, address by address.
pub(crate) struct PendingDial {
    pub(crate) peer: PeerId,
    /// The addresses that were not tried yet.
    addresses: VecDeque<Multiaddr>,
    /// The addresses that were tried.
    tried: Vec<Multiaddr>,
    /// The attempt under way. An attempt that was let go is no longer this dial's:
    /// what it comes to says nothing of the attempt that took its place.
    under_way: Option<ConnectionId>,
    /// When the address under way is let go. Nothing when no other address waits.
    address_until: Option<Instant>,
    /// Everyone waiting for this peer to be connected, each until their own time.
    waiters: Vec<Waiting>,
}

impl PendingDial {
    pub(super) fn new(peer: PeerId) -> Self {
        Self {
            peer,
            addresses: VecDeque::new(),
            tried: Vec::new(),
            under_way: None,
            address_until: None,
            waiters: Vec::new(),
        }
    }

    /// Go on to the next address that was not tried. It is asked for, unless an
    /// attempt of it is under way from an earlier dial: that one is waited for then,
    /// and the address is not asked for again. An address nobody answers would
    /// otherwise be asked for by every dial of the peer, and none of the attempts
    /// would give up before the system does. See [`Attempts`].
    ///
    /// [`Attempts`]: super::attempts::Attempts
    pub(crate) fn proceed(
        &mut self,
        under_way: impl Fn(&Multiaddr) -> Option<ConnectionId>,
    ) -> Proceed {
        let Some(address) = self.next_address() else {
            return Proceed::Exhausted;
        };
        match under_way(&address) {
            Some(connection) => {
                self.attempt(connection);
                Proceed::Awaiting
            }
            None => Proceed::Dial(address),
        }
    }

    /// Take the next address to try.
    fn next_address(&mut self) -> Option<Multiaddr> {
        let address = self.addresses.pop_front()?;
        self.tried.push(address.clone());
        Some(address)
    }

    /// Note that an attempt asks the swarm for the connection `connection`. Its
    /// address gets its time only when another address waits behind it.
    pub(crate) fn attempt(&mut self, connection: ConnectionId) {
        self.under_way = Some(connection);
        self.address_until = if self.addresses.is_empty() {
            None
        } else {
            Some(Instant::now() + ADDRESS_TIMEOUT)
        };
    }

    /// Whether the attempt under way of this dial asked for `connection`.
    pub(crate) fn under_way(&self, connection: ConnectionId) -> bool {
        self.under_way == Some(connection)
    }

    /// When the driver has to look at this dial next: when a caller runs out of time,
    /// or when the address under way does.
    pub(crate) fn wake(&self) -> Option<Instant> {
        self.waiters
            .iter()
            .map(|(_, until)| *until)
            .chain(self.address_until)
            .min()
    }

    /// Whether the address under way had its time, so that the next one is tried.
    pub(crate) fn address_overdue(&self, now: Instant) -> bool {
        self.address_until.is_some_and(|until| until <= now)
    }

    /// Answer everyone whose time is up. Returns whether anyone still waits: a dial
    /// nobody waits for is let go.
    pub(crate) fn expire(&mut self, now: Instant) -> bool {
        let mut still = Vec::new();
        for (reply, until) in std::mem::take(&mut self.waiters) {
            if until <= now {
                let _ = reply.send(Err(self.unreachable()));
            } else {
                still.push((reply, until));
            }
        }
        self.waiters = still;
        !self.waiters.is_empty()
    }

    /// Let `reply` wait for this attempt, and try the addresses it brings that were
    /// neither tried nor queued.
    pub(crate) fn wait(
        &mut self,
        reply: oneshot::Sender<Result<(), DialError>>,
        addresses: VecDeque<Multiaddr>,
    ) {
        let mut fresh = false;
        for address in addresses {
            if !self.tried.contains(&address) && !self.addresses.contains(&address) {
                self.addresses.push_back(address);
                fresh = true;
            }
        }
        // An address that only this caller brings is tried too. The address under way,
        // which had the whole time of the callers as the last one, gets its own time
        // from now.
        if fresh && self.under_way.is_some() && self.address_until.is_none() {
            self.address_until = Some(Instant::now() + ADDRESS_TIMEOUT);
        }
        self.waiters.push((reply, Instant::now() + DIAL_TIMEOUT));
    }

    /// Answer everyone who still waits for the connection.
    pub(crate) fn answer(self, result: Result<(), DialError>) {
        for (waiter, _) in self.waiters {
            let _ = waiter.send(result.clone());
        }
    }

    /// The failure that says none of the addresses worked.
    pub(crate) fn unreachable(&self) -> DialError {
        DialError::Unreachable {
            peer: self.peer,
            addresses: self.tried.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use libp2p::swarm::ConnectionId;
    use tokio::sync::oneshot;
    use tokio::time::Instant;

    use crate::kameo_remote::DialError;

    use super::ADDRESS_TIMEOUT;
    use super::DIAL_TIMEOUT;
    use super::PendingDial;
    use super::Proceed;

    fn peer() -> libp2p::PeerId {
        libp2p::PeerId::random()
    }

    fn address(port: u64) -> libp2p::Multiaddr {
        format!("/ip4/127.0.0.1/tcp/{port}").parse().unwrap()
    }

    /// The answer sent on `reply`, if one was.
    fn heard(
        reply: &mut oneshot::Receiver<Result<(), DialError>>,
    ) -> Option<Result<(), DialError>> {
        reply.try_recv().ok()
    }

    /// What a caller is told when its time ran out before any address was tried.
    fn ran_out(peer: libp2p::PeerId) -> Option<Result<(), DialError>> {
        Some(Err(DialError::Unreachable {
            peer,
            addresses: vec![],
        }))
    }

    #[tokio::test(start_paused = true)]
    async fn a_caller_waits_no_longer_than_its_own_time_however_many_join() {
        let peer = peer();
        let mut dial = PendingDial::new(peer);
        let (first, mut first_heard) = oneshot::channel();
        dial.wait(first, [address(1)].into());

        // Well into the time of the first caller, a second joins, and brings an
        // address of its own. Then a third.
        tokio::time::advance(DIAL_TIMEOUT / 2).await;
        let (second, mut second_heard) = oneshot::channel();
        dial.wait(second, [address(2)].into());
        tokio::time::advance(DIAL_TIMEOUT / 2).await;
        let (third, mut third_heard) = oneshot::channel();
        dial.wait(third, [].into());

        // The time of the first caller is up, and only that: it is answered, and the
        // dial goes on for the others. The driver wakes with it.
        let first_ran_out = Instant::now();
        assert_eq!(dial.wake(), Some(first_ran_out));
        assert!(dial.expire(first_ran_out));
        assert_eq!(heard(&mut first_heard), ran_out(peer));
        assert_eq!(heard(&mut second_heard), None);
        assert_eq!(heard(&mut third_heard), None);

        // Then the second, when its own time is up, and the dial is the third's alone.
        tokio::time::advance(DIAL_TIMEOUT / 2).await;
        let second_ran_out = Instant::now();
        assert_eq!(dial.wake(), Some(second_ran_out));
        assert!(dial.expire(second_ran_out));
        assert_eq!(heard(&mut second_heard), ran_out(peer));
        assert_eq!(heard(&mut third_heard), None);

        // Nobody waits any more: the dial is let go.
        tokio::time::advance(DIAL_TIMEOUT / 2).await;
        let third_ran_out = Instant::now();
        assert_eq!(dial.wake(), Some(third_ran_out));
        assert!(!dial.expire(third_ran_out));
    }

    #[tokio::test(start_paused = true)]
    async fn an_address_that_hangs_is_let_go_and_its_late_failure_is_nobody_s() {
        let peer = peer();
        let mut dial = PendingDial::new(peer);
        let (caller, mut heard_by_caller) = oneshot::channel();
        dial.wait(caller, [address(1), address(2)].into());

        // The first address is dialled, and gets its time and no more.
        assert_eq!(dial.proceed(|_| None), Proceed::Dial(address(1)));
        dial.attempt(ConnectionId::new_unchecked(7));
        assert_eq!(dial.wake(), Some(Instant::now() + ADDRESS_TIMEOUT));
        assert!(!dial.address_overdue(Instant::now() + ADDRESS_TIMEOUT - Duration::from_millis(1)));
        assert!(dial.address_overdue(Instant::now() + ADDRESS_TIMEOUT));

        // Past it the next address is dialled in its place. The failure of the first
        // arrives late: it is not the attempt under way, and advances nothing.
        assert_eq!(dial.proceed(|_| None), Proceed::Dial(address(2)));
        dial.attempt(ConnectionId::new_unchecked(8));
        assert!(!dial.under_way(ConnectionId::new_unchecked(7)));
        assert!(dial.under_way(ConnectionId::new_unchecked(8)));
        assert_eq!(heard(&mut heard_by_caller), None);

        // What the caller is told in the end names every address that was tried.
        let failed = dial.unreachable();
        assert_eq!(
            failed,
            DialError::Unreachable {
                peer,
                addresses: vec![address(1), address(2)]
            }
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_last_address_has_the_whole_time_of_the_callers() {
        let peer = peer();
        let mut dial = PendingDial::new(peer);
        let (caller, mut heard_by_caller) = oneshot::channel();
        dial.wait(caller, [address(1)].into());

        // One address, which hangs: it has the time of the caller, and none of its own.
        assert_eq!(dial.proceed(|_| None), Proceed::Dial(address(1)));
        dial.attempt(ConnectionId::new_unchecked(7));
        let caller_ran_out = Instant::now() + DIAL_TIMEOUT;
        assert_eq!(dial.wake(), Some(caller_ran_out));
        assert!(!dial.address_overdue(caller_ran_out - Duration::from_millis(1)));

        // Halfway, another caller brings one more address: the one under way gets its
        // own time from now, and the driver wakes with it.
        tokio::time::advance(DIAL_TIMEOUT / 2).await;
        let (second, mut second_heard) = oneshot::channel();
        dial.wait(second, [address(2)].into());
        let first_ran_out = Instant::now() + ADDRESS_TIMEOUT;
        assert_eq!(dial.wake(), Some(first_ran_out));
        assert!(dial.address_overdue(first_ran_out));
        assert_eq!(heard(&mut heard_by_caller), None);
        assert_eq!(heard(&mut second_heard), None);
    }

    #[tokio::test(start_paused = true)]
    async fn an_address_whose_attempt_is_under_way_is_waited_for_and_not_asked_for_again() {
        let peer = peer();
        let mut dial = PendingDial::new(peer);
        let (caller, mut heard_by_caller) = oneshot::channel();
        dial.wait(caller, [address(1), address(2)].into());

        // The first address is under way from an earlier dial. This dial waits for that
        // attempt, under its own connection, and asks for nothing.
        let hanging = ConnectionId::new_unchecked(7);
        let under_way = |at: &libp2p::Multiaddr| (at == &address(1)).then_some(hanging);
        assert_eq!(dial.proceed(under_way), Proceed::Awaiting);
        assert!(dial.under_way(hanging));
        assert_eq!(dial.wake(), Some(Instant::now() + ADDRESS_TIMEOUT));
        assert_eq!(heard(&mut heard_by_caller), None);

        // Its time past, the next address is asked for: no attempt of it is under way.
        assert_eq!(dial.proceed(under_way), Proceed::Dial(address(2)));
        dial.attempt(ConnectionId::new_unchecked(8));

        // No address is left after that.
        assert_eq!(dial.proceed(under_way), Proceed::Exhausted);

        // What the caller is told in the end names every address that was tried,
        // the one waited for as well.
        assert_eq!(
            dial.unreachable(),
            DialError::Unreachable {
                peer,
                addresses: vec![address(1), address(2)]
            }
        );
    }
}
