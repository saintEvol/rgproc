//! The one task that drives the libp2p swarm: it polls the network events and the
//! commands of the handles.

use std::collections::BTreeMap;

use futures::StreamExt;
use libp2p::Multiaddr;
use libp2p::PeerId;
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
                let opts = DialOpts::peer_id(*peer)
                    .condition(PeerCondition::Always)
                    .addresses(vec![address.clone()])
                    .build();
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
