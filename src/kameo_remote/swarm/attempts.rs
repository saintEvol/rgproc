//! The connection attempts the driver started and did not see the end of.

use std::collections::BTreeMap;

use libp2p::Multiaddr;
use libp2p::PeerId;
use libp2p::swarm::ConnectionId;

/// The attempts of addresses this driver started and did not see the end of, each
/// under the connection it asked for.
///
/// libp2p lets none of them be stopped one by one, and none gives up on its own: an
/// address a firewall drops is asked for until the system gives up on it, a minute or
/// more later. Were every dial of a peer to ask for that address again, the attempts
/// would pile up for as long. So an address is never asked for while an attempt of it
/// is under way: a dial that comes to the address waits for that attempt, as it would
/// for one it started. A peer nobody asks for any more has what was started for it
/// stopped, all of it at once.
#[derive(Debug, Default)]
pub(crate) struct Attempts {
    under_way: BTreeMap<ConnectionId, (PeerId, Multiaddr)>,
}

impl Attempts {
    /// The swarm took the attempt `connection` of `address` of `peer`.
    pub(crate) fn started(&mut self, connection: ConnectionId, peer: PeerId, address: Multiaddr) {
        self.under_way.insert(connection, (peer, address));
    }

    /// The attempt `connection` is over, connected or failed: the address may be
    /// asked for again.
    pub(crate) fn ended(&mut self, connection: ConnectionId) {
        self.under_way.remove(&connection);
    }

    /// The attempt under way of `address` of `peer`, if any.
    pub(crate) fn pending(&self, peer: &PeerId, address: &Multiaddr) -> Option<ConnectionId> {
        self.under_way.iter().find_map(|(connection, (asked, at))| {
            (asked == peer && at == address).then_some(*connection)
        })
    }
}

#[cfg(test)]
mod tests {
    use libp2p::swarm::ConnectionId;

    use super::Attempts;

    fn peer() -> libp2p::PeerId {
        libp2p::PeerId::random()
    }

    fn address(port: u64) -> libp2p::Multiaddr {
        format!("/ip4/127.0.0.1/tcp/{port}").parse().unwrap()
    }

    #[test]
    fn an_address_is_asked_for_again_only_once_its_attempt_ended() {
        let mut attempts = Attempts::default();
        let (peer, other) = (peer(), peer());
        let connection = ConnectionId::new_unchecked(7);
        assert_eq!(attempts.pending(&peer, &address(1)), None);

        // Asked for, the address is under way under the connection it asked for: for
        // that peer and that address, and for no other.
        attempts.started(connection, peer, address(1));
        assert_eq!(attempts.pending(&peer, &address(1)), Some(connection));
        assert_eq!(attempts.pending(&peer, &address(2)), None);
        assert_eq!(attempts.pending(&other, &address(1)), None);

        // The attempt ended, whichever way: the address may be asked for again, and
        // the attempt that asks for it then is another.
        attempts.ended(connection);
        assert_eq!(attempts.pending(&peer, &address(1)), None);
        attempts.ended(connection);
        attempts.started(ConnectionId::new_unchecked(8), peer, address(1));
        assert_eq!(
            attempts.pending(&peer, &address(1)),
            Some(ConnectionId::new_unchecked(8))
        );
    }
}
