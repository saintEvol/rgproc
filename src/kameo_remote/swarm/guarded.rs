//! The behaviour of Kameo's remote messaging, behind a check of who may connect at all.

use std::collections::BTreeSet;
use std::io;
use std::task::Context;
use std::task::Poll;

use kameo::remote::Behaviour;
use libp2p::Multiaddr;
use libp2p::PeerId;
use libp2p::core::Endpoint;
use libp2p::core::transport::PortUse;
use libp2p::swarm::ConnectionDenied;
use libp2p::swarm::ConnectionId;
use libp2p::swarm::FromSwarm;
use libp2p::swarm::NetworkBehaviour;
use libp2p::swarm::THandler;
use libp2p::swarm::THandlerInEvent;
use libp2p::swarm::THandlerOutEvent;
use libp2p::swarm::ToSwarm;

/// The behaviour of Kameo's remote messaging, which no peer that is not trusted
/// reaches.
///
/// A peer is the key it proves in the handshake. A connection of a peer that is not
/// trusted is refused as it is established, before any handler of it is made: the
/// swarm tells of an established connection an event later, and a peer that sends its
/// first message with the opening of its connection could have it handled before the
/// driver of the swarm disconnected the peer. Kameo's behaviour looks peers up and
/// dials them on its own, so a connection that goes out is refused the same way, and
/// one to a peer it already knows not to trust is refused before the handshake.
pub(crate) struct Guarded {
    trusted: BTreeSet<PeerId>,
    messaging: Behaviour,
}

impl Guarded {
    pub(crate) fn new(trusted: BTreeSet<PeerId>, messaging: Behaviour) -> Self {
        Self { trusted, messaging }
    }

    /// Kameo's behaviour itself, which takes the remote registry of the process.
    pub(crate) fn messaging(&self) -> &Behaviour {
        &self.messaging
    }

    /// The refusal of a connection of a peer that is not trusted.
    fn denied() -> ConnectionDenied {
        ConnectionDenied::new(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "the peer is not trusted",
        ))
    }

    /// Whether `peer` may connect, and else why not.
    fn admitted(&self, peer: &PeerId) -> Result<(), ConnectionDenied> {
        if self.trusted.contains(peer) {
            return Ok(());
        }
        tracing::warn!(peer = %peer, "refused a connection of an untrusted peer");
        Err(Self::denied())
    }
}

impl NetworkBehaviour for Guarded {
    type ConnectionHandler = THandler<Behaviour>;
    type ToSwarm = <Behaviour as NetworkBehaviour>::ToSwarm;

    fn handle_pending_inbound_connection(
        &mut self,
        connection_id: ConnectionId,
        local_addr: &Multiaddr,
        remote_addr: &Multiaddr,
    ) -> Result<(), ConnectionDenied> {
        self.messaging
            .handle_pending_inbound_connection(connection_id, local_addr, remote_addr)
    }

    fn handle_established_inbound_connection(
        &mut self,
        connection_id: ConnectionId,
        peer: PeerId,
        local_addr: &Multiaddr,
        remote_addr: &Multiaddr,
    ) -> Result<Self::ConnectionHandler, ConnectionDenied> {
        // The peer proved its key by now, and no handler is made for one that is not
        // trusted.
        self.admitted(&peer)?;
        self.messaging.handle_established_inbound_connection(
            connection_id,
            peer,
            local_addr,
            remote_addr,
        )
    }

    fn handle_pending_outbound_connection(
        &mut self,
        connection_id: ConnectionId,
        maybe_peer: Option<PeerId>,
        addresses: &[Multiaddr],
        effective_role: Endpoint,
    ) -> Result<Vec<Multiaddr>, ConnectionDenied> {
        // A peer known not to be trusted is not shaken hands with: a provider record
        // may name one, and Kameo would ask for it again and again.
        if let Some(peer) = &maybe_peer
            && !self.trusted.contains(peer)
        {
            // Kameo asks for a peer it was told of again and again. That is no event
            // each time.
            tracing::debug!(peer = %peer, "a peer that is not trusted is not dialled");
            return Err(Self::denied());
        }
        self.messaging.handle_pending_outbound_connection(
            connection_id,
            maybe_peer,
            addresses,
            effective_role,
        )
    }

    fn handle_established_outbound_connection(
        &mut self,
        connection_id: ConnectionId,
        peer: PeerId,
        addr: &Multiaddr,
        role_override: Endpoint,
        port_use: PortUse,
    ) -> Result<Self::ConnectionHandler, ConnectionDenied> {
        self.admitted(&peer)?;
        self.messaging.handle_established_outbound_connection(
            connection_id,
            peer,
            addr,
            role_override,
            port_use,
        )
    }

    fn on_swarm_event(&mut self, event: FromSwarm) {
        self.messaging.on_swarm_event(event);
    }

    fn on_connection_handler_event(
        &mut self,
        peer_id: PeerId,
        connection_id: ConnectionId,
        event: THandlerOutEvent<Self>,
    ) {
        self.messaging
            .on_connection_handler_event(peer_id, connection_id, event);
    }

    fn poll(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<ToSwarm<Self::ToSwarm, THandlerInEvent<Self>>> {
        self.messaging.poll(cx)
    }
}

#[cfg(test)]
mod tests {
    use libp2p::Multiaddr;
    use libp2p::PeerId;
    use libp2p::core::Endpoint;
    use libp2p::core::transport::PortUse;
    use libp2p::swarm::ConnectionId;
    use libp2p::swarm::NetworkBehaviour;

    use super::Guarded;

    fn guarded_with(trusted: PeerId) -> (Guarded, PeerId) {
        let key = libp2p::identity::Keypair::generate_ed25519();
        let local = key.public().to_peer_id();
        let messaging =
            kameo::remote::Behaviour::new(local, kameo::remote::messaging::Config::default());
        (
            Guarded::new([trusted].into_iter().collect(), messaging),
            local,
        )
    }

    #[test]
    fn a_peer_that_is_not_trusted_gets_no_handler_whichever_way_the_connection_goes() {
        let (mut guarded, _) = guarded_with(PeerId::random());
        let stranger = PeerId::random();
        let here: Multiaddr = "/ip4/127.0.0.1/tcp/7000".parse().unwrap();
        let there: Multiaddr = "/ip4/127.0.0.1/tcp/7001".parse().unwrap();

        // A peer that is not trusted is refused before any handler of it is made,
        // whichever way the connection goes, and before the handshake of one that
        // goes out.
        assert!(
            guarded
                .handle_pending_outbound_connection(
                    ConnectionId::new_unchecked(1),
                    Some(stranger),
                    std::slice::from_ref(&there),
                    Endpoint::Dialer
                )
                .is_err()
        );
        assert!(
            guarded
                .handle_established_inbound_connection(
                    ConnectionId::new_unchecked(2),
                    stranger,
                    &here,
                    &there
                )
                .is_err()
        );
        assert!(
            guarded
                .handle_established_outbound_connection(
                    ConnectionId::new_unchecked(3),
                    stranger,
                    &there,
                    Endpoint::Dialer,
                    PortUse::New
                )
                .is_err()
        );
    }

    #[test]
    fn a_peer_that_is_trusted_connects() {
        let trusted = PeerId::random();
        let (mut guarded, _) = guarded_with(trusted);
        let here: Multiaddr = "/ip4/127.0.0.1/tcp/7000".parse().unwrap();
        let there: Multiaddr = "/ip4/127.0.0.1/tcp/7001".parse().unwrap();

        // The trusted peer gets its handler, whichever way the connection goes.
        assert!(
            guarded
                .handle_pending_outbound_connection(
                    ConnectionId::new_unchecked(1),
                    Some(trusted),
                    std::slice::from_ref(&there),
                    Endpoint::Dialer
                )
                .is_ok()
        );
        assert!(
            guarded
                .handle_established_inbound_connection(
                    ConnectionId::new_unchecked(2),
                    trusted,
                    &here,
                    &there
                )
                .is_ok()
        );
        assert!(
            guarded
                .handle_established_outbound_connection(
                    ConnectionId::new_unchecked(3),
                    trusted,
                    &there,
                    Endpoint::Dialer,
                    PortUse::New
                )
                .is_ok()
        );

        // A dial to an address whose peer is not known yet is not refused here: the
        // peer is known after the handshake, and refused then if it must be.
        assert!(
            guarded
                .handle_pending_outbound_connection(
                    ConnectionId::new_unchecked(4),
                    None,
                    &[there],
                    Endpoint::Dialer
                )
                .is_ok()
        );
    }
}
