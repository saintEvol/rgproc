//! A peer that is not trusted gets no connection: not when it is asked for, and not
//! when it connects unasked. The refusal comes with the connection, before any handler
//! of the peer runs.

use std::time::Duration;

use futures::StreamExt;
use libp2p::PeerId;
use libp2p::swarm::SwarmEvent;
use rgproc::kameo_remote::DialError;
use rgproc::kameo_remote::EnsurePeerError;
use rgproc::kameo_remote::KameoSwarm;

use super::swarm::address;
use super::swarm::config;

/// The swarm of a test that only connects: Kameo's behaviour, which is at hand,
/// under another key.
#[derive(libp2p::swarm::NetworkBehaviour)]
struct Another {
    messaging: kameo::remote::Behaviour,
}

#[tokio::test]
async fn a_peer_that_is_not_trusted_is_refused_before_anything_of_it_runs() {
    let files = tempfile::tempdir().expect("a directory for the key of the peer");
    let key = files.path().join("peer.key");

    // A swarm that trusts one peer, which is not the one about to connect to it.
    let trusted = PeerId::random();
    let swarm = KameoSwarm::start(config(
        &key,
        vec![address("/ip4/127.0.0.1/tcp/0")],
        vec![trusted],
    ))
    .await
    .expect("the swarm starts");

    // Asked for a connection to a peer it does not trust, it refuses before it dials.
    let stranger = PeerId::random();
    assert_eq!(
        swarm.ensure_peer(&stranger, &[]).await,
        Err(EnsurePeerError::Unreachable(DialError::NotTrusted(
            stranger
        )))
    );

    // A swarm of the test, under another key, connects to it unasked. The handshake
    // tells the swarm who it is, and the connection is closed from its side at once:
    // no handler is made for a peer that is not trusted, so nothing it sends is
    // handled, not even what it sends with the opening of its connection.
    let at = swarm.advertised()[0].clone();
    let mut other = libp2p::SwarmBuilder::with_new_identity()
        .with_tokio()
        .with_tcp(
            libp2p::tcp::Config::default(),
            libp2p::noise::Config::new,
            libp2p::yamux::Config::default,
        )
        .expect("the swarm of the test is built")
        .with_behaviour(|key| Another {
            messaging: kameo::remote::Behaviour::new(
                key.public().to_peer_id(),
                kameo::remote::messaging::Config::default(),
            ),
        })
        .expect("the swarm of the test has its behaviour")
        .build();
    assert_ne!(other.local_peer_id(), &trusted);
    other
        .dial(
            libp2p::swarm::dial_opts::DialOpts::unknown_peer_id()
                .address(at)
                .build(),
        )
        .expect("the dial starts");
    let closed = tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(event) = other.next().await {
            if matches!(event, SwarmEvent::ConnectionClosed { .. }) {
                return;
            }
        }
        panic!("the swarm of the test ended without a connection being closed");
    })
    .await;
    assert!(
        closed.is_ok(),
        "the connection of a peer that is not trusted stayed open"
    );
}
