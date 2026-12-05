//! The one task that drives the libp2p swarm: it polls the network events and the
//! commands of the handles.

use std::collections::BTreeMap;

use futures::StreamExt;
use libp2p::Multiaddr;
use libp2p::PeerId;
use libp2p::core::transport::PortUse;
use libp2p::swarm::Swarm;
use libp2p::swarm::SwarmEvent;
use libp2p::swarm::dial_opts::DialOpts;
use libp2p::swarm::dial_opts::PeerCondition;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;
use tokio::time::Instant;

use super::attempts::Attempts;
use super::guarded::Guarded;
use super::pending_dial::PendingDial;
use super::proceed::Proceed;
use super::swarm_command::SwarmCommand;
use super::swarm_error::SwarmError;
use super::swarm_running::Running;

/// Drive `swarm` until the last handle goes away.
///
/// `listened` receives the first listen address the swarm confirms, once the swarm
/// holds the remote registry of Kameo, or why it does not. `running` tells the handles
/// whether the driver still runs.
///
/// Every peer that is asked for is dialled on its own, and whoever asks for a peer
/// waits for that peer's attempt: a peer being dialled holds no other back. Each
/// waits from when it asked, for the time of one attempt, whatever others join.
///
/// An address is asked for by at most one attempt at a time, and a peer nobody asks
/// for has its attempts stopped. See [`Attempts`]: libp2p gives no way to stop one
/// attempt, so without this an address nobody answers would collect one attempt for
/// every dial, each standing until the system gives up on it.
pub(crate) async fn drive(
    mut swarm: Swarm<Guarded>,
    mut commands: mpsc::Receiver<SwarmCommand>,
    listened: oneshot::Sender<Result<Multiaddr, SwarmError>>,
    running: watch::Sender<bool>,
) {
    // Whatever ends this task, the handles see that it ended.
    let _running = Running(running.clone());
    let mut confirmed = Some(listened);
    // The connection attempts under way, one per peer.
    let mut dials: BTreeMap<PeerId, PendingDial> = BTreeMap::new();
    let mut attempts = Attempts::default();
    running.send_replace(true);

    loop {
        let wake = dials.values().filter_map(|dial| dial.wake()).min();
        tokio::select! {
            biased;
            _ = sleep_until(wake), if wake.is_some() => {
                let now = Instant::now();
                // Callers whose time is up hear that the peer could not be reached. A
                // dial nobody waits for any more is let go, and what it started is
                // stopped: whatever its attempt still under way comes to is nobody's.
                let mut unwaited = Vec::new();
                for (peer, dial) in dials.iter_mut() {
                    if !dial.expire(now) {
                        unwaited.push(*peer);
                    }
                }
                for peer in unwaited {
                    dials.remove(&peer);
                    stop(&mut swarm, &peer);
                }
                // An address that had its time is let go too: the next one is tried.
                let overdue: Vec<PeerId> = dials
                    .iter()
                    .filter(|(_, dial)| dial.address_overdue(now))
                    .map(|(peer, _)| *peer)
                    .collect();
                for peer in overdue {
                    advance(&mut swarm, &mut dials, &mut attempts, &peer);
                }
            }
            command = commands.recv() => {
                let Some(command) = command else {
                    return;
                };
                match command {
                    SwarmCommand::Dial { peer, addresses, reply } => {
                        if swarm.is_connected(&peer) {
                            let _ = reply.send(Ok(()));
                            continue;
                        }
                        match dials.get_mut(&peer) {
                            // The peer is being dialled: whoever asks now waits for that
                            // attempt too.
                            Some(dial) => dial.wait(reply, addresses),
                            None => {
                                let mut dial = PendingDial::new(peer);
                                dial.wait(reply, addresses);
                                dials.insert(peer, dial);
                                advance(&mut swarm, &mut dials, &mut attempts, &peer);
                            }
                        }
                    }
                }
            }
            event = swarm.select_next_some() => match event {
                SwarmEvent::NewListenAddr { address, .. } => {
                    if let Some(listened) = confirmed.take() {
                        // This end listens. Taking the remote registry of Kameo is the
                        // one step of a start that cannot be taken back, so it comes
                        // here, after everything else that can fail.
                        let taken = swarm.behaviour().messaging().try_init_global();
                        let _ = listened.send(
                            taken.map(|()| address).map_err(|_| SwarmError::AlreadyBootstrapped),
                        );
                        if taken.is_err() {
                            return;
                        }
                    }
                }
                SwarmEvent::ConnectionEstablished {
                    peer_id,
                    connection_id,
                    ..
                } => {
                    // The attempt is over, and the address may be asked for again.
                    attempts.ended(connection_id);
                    // A peer that is not trusted got no handler and no event: the
                    // behaviour refused it as the connection was established. Everyone
                    // who waited for this peer hears that it is connected.
                    if let Some(dial) = dials.remove(&peer_id) {
                        dial.answer(Ok(()));
                    }
                }
                // An attempt is over: the address may be asked for again. The dial that
                // waits for that attempt, if any, tries the next address. An attempt
                // given up on earlier has no dial waiting: its failure says nothing of
                // the attempt that took its place.
                SwarmEvent::OutgoingConnectionError {
                    peer_id: Some(peer_id),
                    connection_id,
                    ..
                } => {
                    attempts.ended(connection_id);
                    if dials
                        .get(&peer_id)
                        .is_some_and(|dial| dial.under_way(connection_id))
                    {
                        advance(&mut swarm, &mut dials, &mut attempts, &peer_id);
                    }
                }
                SwarmEvent::OutgoingConnectionError { connection_id, .. } => {
                    attempts.ended(connection_id);
                }
                _ => {}
            },
        }
    }
}

/// Dial `peer` through its next address, wait for an attempt of it that is under
/// way, or answer that no address is left.
fn advance(
    swarm: &mut Swarm<Guarded>,
    dials: &mut BTreeMap<PeerId, PendingDial>,
    attempts: &mut Attempts,
    peer: &PeerId,
) {
    let Some(dial) = dials.get_mut(peer) else {
        return;
    };
    loop {
        match dial.proceed(|address| attempts.pending(peer, address)) {
            Proceed::Dial(address) => {
                // The dial takes the address itself: what the behaviour of Kameo knows
                // about a peer is not there yet when the peer was just resolved. It
                // learns the address as well, for the dials it starts on its own.
                swarm.add_peer_address(*peer, address.clone());
                let opts = dial_options(*peer, address.clone());
                let connection = opts.connection_id();
                match swarm.dial(opts) {
                    // The attempt is under way. Its result arrives as an event, under
                    // the connection it asked for.
                    Ok(()) => {
                        attempts.started(connection, *peer, address);
                        dials
                            .get_mut(peer)
                            .expect("the dial was pending")
                            .attempt(connection);
                        return;
                    }
                    Err(error) => {
                        tracing::debug!(peer = %peer, %error, "an address cannot be dialled");
                    }
                }
            }
            // An attempt of the address is under way from an earlier dial: the dial
            // waits for it.
            Proceed::Awaiting => return,
            Proceed::Exhausted => break,
        }
    }
    let dial = dials.remove(peer).expect("the dial was pending");
    let unreachable = dial.unreachable();
    dial.answer(Err(unreachable));
    stop(swarm, peer);
}

/// The port a dial is made from: one of its own, never that of a listener.
///
/// The default of libp2p dials from the port of a listener. The system refuses a dial
/// from that port to a peer while a connection that was made from it to the same peer is
/// in TIME_WAIT, which is where a connection stays for a while after this end closed
/// it: a node that had closed its connection to a peer could not reach that peer again
/// for as long as that takes. A listener's port is of no use to a dial here, where
/// every peer is reached at an address the directory named.
const DIAL_PORT_USE: PortUse = PortUse::New;

/// How a dial of `peer` through `address` is asked for: whatever stands, through that
/// one address, and from the port [`DIAL_PORT_USE`] says.
fn dial_options(peer: PeerId, address: Multiaddr) -> DialOpts {
    let opts = DialOpts::peer_id(peer)
        .condition(PeerCondition::Always)
        .addresses(vec![address]);
    match DIAL_PORT_USE {
        PortUse::New => opts.allocate_new_port(),
        PortUse::Reuse => opts,
    }
    .build()
}

/// Stop every attempt under way of a peer that is not connected. One that is
/// connected keeps its connection: what is still under way for it ends by itself.
fn stop(swarm: &mut Swarm<Guarded>, peer: &PeerId) {
    if !swarm.is_connected(peer) {
        let _ = swarm.disconnect_peer_id(*peer);
    }
}

/// Sleep until `deadline`, or forever when there is none.
async fn sleep_until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::task::Poll;
    use std::time::Duration;

    use futures::AsyncReadExt;
    use libp2p::Multiaddr;
    use libp2p::core::Endpoint;
    use libp2p::core::Transport;
    use libp2p::core::transport::DialOpts;
    use libp2p::core::transport::ListenerId;
    use libp2p::core::transport::PortUse;
    use libp2p::core::transport::TransportEvent;
    use libp2p::tcp::tokio::Transport as Tcp;

    use super::DIAL_PORT_USE;

    /// The limit of every wait in these tests.
    const LIMIT: Duration = Duration::from_secs(10);

    fn loopback(port: u16) -> Multiaddr {
        format!("/ip4/127.0.0.1/tcp/{port}")
            .parse()
            .expect("the loopback address is a multiaddr")
    }

    /// Wait until `transport` listens for `listener`, and give the address it listens on.
    async fn listening(transport: &mut Tcp, listener: ListenerId) -> Multiaddr {
        tokio::time::timeout(
            LIMIT,
            std::future::poll_fn(|cx| match Pin::new(&mut *transport).poll(cx) {
                Poll::Ready(TransportEvent::NewAddress {
                    listener_id,
                    listen_addr,
                }) if listener_id == listener => Poll::Ready(listen_addr),
                Poll::Ready(other) => {
                    panic!("before it says that it listens, another event comes: {other:?}")
                }
                Poll::Pending => Poll::Pending,
            }),
        )
        .await
        .expect("the transport listens")
    }

    /// The next connection that comes in on `listener`, as the stream of this end.
    async fn incoming(transport: &mut Tcp, listener: ListenerId) -> <Tcp as Transport>::Output {
        let upgrade = tokio::time::timeout(
            LIMIT,
            std::future::poll_fn(|cx| match Pin::new(&mut *transport).poll(cx) {
                Poll::Ready(TransportEvent::Incoming {
                    listener_id,
                    upgrade,
                    ..
                }) if listener_id == listener => Poll::Ready(upgrade),
                Poll::Ready(other) => {
                    panic!("before a connection comes in, another event comes: {other:?}")
                }
                Poll::Pending => Poll::Pending,
            }),
        )
        .await
        .expect("a connection comes in");
        upgrade.await.expect("the connection is taken")
    }

    #[tokio::test]
    async fn a_dial_succeeds_while_a_connection_this_end_closed_to_that_peer_is_in_time_wait() {
        let (mut node, mut peer) = (Tcp::new(Default::default()), Tcp::new(Default::default()));
        let (node_listener, peer_listener) = (ListenerId::next(), ListenerId::next());
        node.listen_on(node_listener, loopback(0))
            .expect("the node listens on the loopback interface");
        peer.listen_on(peer_listener, loopback(0))
            .expect("the peer listens on the loopback interface");
        let node_at = listening(&mut node, node_listener).await;
        let peer_at = listening(&mut peer, peer_listener).await;

        // The peer connects as libp2p dials by default, from the port it listens on. The
        // node closes that connection, and the peer sees the end of it: the connection
        // is in TIME_WAIT at the port of the listener of the node.
        let first = peer
            .dial(
                node_at.clone(),
                DialOpts {
                    role: Endpoint::Dialer,
                    port_use: PortUse::Reuse,
                },
            )
            .expect("the address is one this transport speaks");
        let (first, accepted) = tokio::time::timeout(LIMIT, async {
            tokio::join!(first, incoming(&mut node, node_listener))
        })
        .await
        .expect("the peer connects");
        let mut first = first.expect("the peer's end of the connection is made");
        drop(accepted);
        let mut byte = [0];
        let read = tokio::time::timeout(LIMIT, first.read(&mut byte))
            .await
            .expect("the node closed the connection")
            .expect("the closed connection is read");
        assert_eq!(read, 0, "the peer sees that the node closed the connection");
        drop(first);

        // A dial the driver makes to that peer goes through.
        let second = node
            .dial(
                peer_at,
                DialOpts {
                    role: Endpoint::Dialer,
                    port_use: DIAL_PORT_USE,
                },
            )
            .expect("the address is one this transport speaks");
        match tokio::time::timeout(LIMIT, second).await {
            Ok(Ok(_connected)) => {}
            Ok(Err(error)) => panic!("the dial of the node to the peer is refused: {error}"),
            Err(_) => panic!("the dial of the node to the peer does not end"),
        }
    }
}
