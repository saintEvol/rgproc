//! The Kameo swarm of one node.

use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use libp2p::Multiaddr;
use libp2p::PeerId;
use libp2p::SwarmBuilder;
use libp2p::identity::Keypair;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;

use super::dial_error::DialError;
use super::ensure_peer_error::EnsurePeerError;
use super::guarded::Guarded;
use super::peer_key;
use super::swarm_command::SwarmCommand;
use super::swarm_config::SwarmConfig;
use super::swarm_driver;
use super::swarm_error::SwarmError;
use super::swarm_shared::SwarmShared;

/// How long the start waits for the swarm to confirm that it listens.
const LISTEN_TIMEOUT: Duration = Duration::from_secs(10);

/// How many handles may ask for a connection at once.
const COMMAND_BUFFER: usize = 64;

/// The libp2p swarm of this node, which carries the remote messages of Kameo.
///
/// Starting it takes the global remote registry of Kameo for this process, so there is
/// one per process. It is independent of the directory: the swarm can start before or
/// after a session is registered.
#[derive(Clone, Debug)]
pub struct KameoSwarm {
    shared: Arc<SwarmShared>,
}

impl KameoSwarm {
    /// Build the swarm from `config`, start listening, and take over the remote
    /// registry of Kameo.
    ///
    /// The call returns once the swarm confirmed that it listens and holds the remote
    /// registry of Kameo for this process. The registry is taken once per process, and a
    /// start that failed before taking it can be tried again: nothing that can fail
    /// comes after it.
    pub async fn start(config: SwarmConfig) -> Result<Self, SwarmError> {
        config.validate()?;
        let key = peer_key::load_or_create(&config.peer_key)?;
        // A peer that is not trusted gets no handler, whether it connects or is
        // connected to: the set belongs to the behaviour from the start.
        let trusted: BTreeSet<PeerId> = config.trusted_peers.iter().copied().collect();
        let mut swarm = build(key, trusted.clone(), config.request_timeout)?;
        let peer = *swarm.local_peer_id();
        for address in &config.listen {
            swarm
                .listen_on(address.clone())
                .map_err(|error| SwarmError::Transport(error.to_string()))?;
        }

        let (commands, inbox) = mpsc::channel(COMMAND_BUFFER);
        let (listened, confirmed) = oneshot::channel();
        let (running, is_running) = watch::channel(false);
        let driver = tokio::spawn(swarm_driver::drive(swarm, inbox, listened, running));

        // The driver confirms that this end listens, and takes the remote registry of
        // Kameo only then. Until it did, this start can still fail without a trace.
        let confirmed = match tokio::time::timeout(LISTEN_TIMEOUT, confirmed).await {
            Ok(Ok(confirmed)) => Some(confirmed),
            // The driver ended, or said nothing in time: this end does not listen.
            Ok(Err(_)) | Err(_) => None,
        };
        let first = match confirmed {
            Some(Ok(first)) => first,
            // The start failed, or said nothing in time. Nothing of it goes on: the
            // driver ends here.
            said => {
                drop(commands);
                driver.abort();
                let _ = driver.await;
                return Err(match said {
                    Some(Err(error)) => error,
                    _ => SwarmError::NotListening,
                });
            }
        };
        // An address with an assigned port is only known now.
        let advertised = if config.advertised.is_empty() {
            vec![first]
        } else {
            config.advertised.clone()
        };
        Ok(Self {
            shared: Arc::new(SwarmShared {
                peer,
                trusted,
                advertised,
                commands,
                running: is_running,
            }),
        })
    }

    /// The peer id of this node. It follows from its key.
    pub fn peer_id(&self) -> PeerId {
        self.shared.peer
    }

    /// The peers this node connects to and accepts connections from.
    pub fn trusted_peers(&self) -> Vec<PeerId> {
        self.shared.trusted.iter().copied().collect()
    }

    /// Where other nodes reach this node.
    pub fn advertised(&self) -> &[Multiaddr] {
        &self.shared.advertised
    }

    /// Whether the task that drives the swarm still runs.
    ///
    /// It stops being the case however that task ended: on the last handle going away,
    /// or on a failure of its own.
    pub fn is_running(&self) -> bool {
        *self.shared.running.borrow()
    }

    /// Connect to `peer` through one of `addresses`, or reuse the connection that
    /// exists.
    ///
    /// A peer that is not trusted is refused before anything is dialled.
    pub async fn ensure_peer(
        &self,
        peer: &PeerId,
        addresses: &[Multiaddr],
    ) -> Result<(), EnsurePeerError> {
        if !self.is_running() {
            return Err(EnsurePeerError::SwarmNotRunning);
        }
        if !self.shared.trusted.contains(peer) {
            return Err(DialError::NotTrusted(*peer).into());
        }
        let (reply, connected) = oneshot::channel();
        self.shared
            .commands
            .send(SwarmCommand::Dial {
                peer: *peer,
                addresses: VecDeque::from(addresses.to_vec()),
                reply,
            })
            .await
            .map_err(|_| EnsurePeerError::SwarmNotRunning)?;
        let connected = connected
            .await
            .map_err(|_| EnsurePeerError::SwarmNotRunning)?;
        connected.map_err(EnsurePeerError::from)
    }
}

/// Build the libp2p swarm of Kameo: TCP with Noise and Yamux, and its remote behaviour
/// behind the check of `trusted`. One request may take `request_timeout` on the wire.
fn build(
    key: Keypair,
    trusted: BTreeSet<PeerId>,
    request_timeout: Duration,
) -> Result<libp2p::Swarm<Guarded>, SwarmError> {
    let swarm = SwarmBuilder::with_existing_identity(key)
        .with_tokio()
        .with_tcp(
            libp2p::tcp::Config::default(),
            libp2p::noise::Config::new,
            libp2p::yamux::Config::default,
        )
        .map_err(|error| SwarmError::Transport(error.to_string()))?
        .with_behaviour(|key| {
            let local_peer_id = key.public().to_peer_id();
            Guarded::new(
                trusted.clone(),
                kameo::remote::Behaviour::new(
                    local_peer_id,
                    kameo::remote::messaging::Config::default()
                        .with_request_timeout(request_timeout),
                ),
            )
        })
        .map_err(|error| SwarmError::Transport(error.to_string()))?
        .build();
    Ok(swarm)
}
