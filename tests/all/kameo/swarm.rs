//! The swarm of one node: the swarm that runs is the one Kameo speaks through, a start
//! that failed before it can be tried again, a listener on every interface has to say
//! where other nodes reach it, whoever asks for a peer waits for that peer's own
//! attempt, and an address that hangs does not stand for the peer.

use std::path::Path;
use std::time::Duration;

use kameo::actor::Spawn;
use libp2p::Multiaddr;
use libp2p::PeerId;
use rgproc::endpoint::EndpointAddress;
use rgproc::endpoint::EndpointSlot;
use rgproc::id::BootId;
use rgproc::id::EndpointId;
use rgproc::id::Target;
use rgproc::kameo_remote::BridgeError;
use rgproc::kameo_remote::DialError;
use rgproc::kameo_remote::EnsurePeerError;
use rgproc::kameo_remote::KameoBridge;
use rgproc::kameo_remote::KameoSwarm;
use rgproc::kameo_remote::SwarmConfig;
use rgproc::kameo_remote::SwarmError;

use crate::support::PublishedActor;

pub(super) fn config(key: &Path, listen: Vec<Multiaddr>, trusted: Vec<PeerId>) -> SwarmConfig {
    SwarmConfig {
        peer_key: key.to_path_buf(),
        listen,
        advertised: Vec::new(),
        trusted_peers: trusted,
        request_timeout: SwarmConfig::DEFAULT_REQUEST_TIMEOUT,
    }
}

pub(super) fn address(text: &str) -> Multiaddr {
    text.parse().expect("the test addresses are multiaddrs")
}

/// Write the file of a fresh peer key at `path`, and give the peer it belongs to.
fn key_at(path: &Path) -> PeerId {
    let key = libp2p::identity::Keypair::generate_ed25519();
    std::fs::write(path, key.to_protobuf_encoding().expect("the key encodes")).unwrap();
    PeerId::from(key.public())
}

/// Whether an actor this process starts now is named after `swarm`.
///
/// Kameo names every actor it starts after its global swarm, the one swarm of a process
/// it speaks through. An actor named after another swarm than the one that runs would
/// be called through that other one, and through nothing when its start failed.
fn spoken_through(swarm: &KameoSwarm) -> bool {
    let actor = PublishedActor::spawn(());
    actor.id().peer_id() == Some(&swarm.peer_id())
}

#[tokio::test]
async fn a_swarm_can_be_started_again_after_a_start_that_failed() {
    let files = tempfile::tempdir().expect("a directory for the keys of the peers");
    // The start that fails is another peer than the one that goes on.
    key_at(&files.path().join("first.key"));
    let own = key_at(&files.path().join("second.key"));

    // An address no transport of the swarm speaks fails the start.
    let refused = KameoSwarm::start(config(
        &files.path().join("first.key"),
        vec![address("/ip4/127.0.0.1/udp/4001")],
        Vec::new(),
    ))
    .await
    .expect_err("the swarm does not speak UDP");
    assert!(
        matches!(refused, SwarmError::Transport(_)),
        "got {refused:?}"
    );

    // Nothing of the failed start is left that the next one would be refused for.
    let swarm = KameoSwarm::start(config(
        &files.path().join("second.key"),
        vec![address("/ip4/127.0.0.1/tcp/0")],
        vec![own],
    ))
    .await
    .expect("the start is tried again");
    assert!(swarm.is_running());
    assert_eq!(swarm.advertised().len(), 1);

    // The swarm that runs is the one Kameo speaks through, and not the one whose
    // start failed: an actor started now is named after it.
    assert!(
        spoken_through(&swarm),
        "Kameo names its actors after another swarm than the one that runs"
    );
}

#[tokio::test]
async fn a_second_swarm_in_a_live_process_is_refused_and_leaves_the_first_in_place() {
    let files = tempfile::tempdir().expect("a directory for the keys");
    let first_key = files.path().join("first.key");
    key_at(&first_key);
    let first = KameoSwarm::start(config(
        &first_key,
        vec![address("/ip4/127.0.0.1/tcp/0")],
        Vec::new(),
    ))
    .await
    .expect("the first swarm starts");

    // Kameo speaks through one swarm of a process. A second is refused for that, and
    // the first goes on being the one.
    key_at(&files.path().join("second.key"));
    let refused = KameoSwarm::start(config(
        &files.path().join("second.key"),
        vec![address("/ip4/127.0.0.1/tcp/0")],
        Vec::new(),
    ))
    .await
    .expect_err("a process holds one swarm");
    assert!(
        matches!(refused, SwarmError::AlreadyBootstrapped),
        "got {refused:?}"
    );
    assert!(first.is_running());
    assert!(
        spoken_through(&first),
        "the first swarm goes on being the one"
    );
}

#[tokio::test]
async fn a_description_the_directory_cannot_keep_is_said_so_as_it_is_made() {
    let files = tempfile::tempdir().expect("a directory for the keys");
    // Every description allows the peers the node trusts. Eighty of them do not fit
    // in what the directory keeps for an address.
    let trusted: Vec<PeerId> = (0..80).map(|_| PeerId::random()).collect();
    key_at(&files.path().join("peer.key"));
    let swarm = KameoSwarm::start(config(
        &files.path().join("peer.key"),
        vec![address("/ip4/127.0.0.1/tcp/0")],
        trusted,
    ))
    .await
    .expect("the swarm starts");
    let bridge = KameoBridge::new(swarm);
    let actor = PublishedActor::spawn(());
    actor.wait_for_startup().await;
    let slot = EndpointSlot::parse("rpc").expect("the slot name is valid");
    let target = Target::new(BootId::mint(), EndpointId::mint());

    // Said where the cause is, by how much it is too long: not read back from the
    // directory as a description that does not decode.
    let refused = bridge.endpoint(&actor, target, slot).await;
    assert!(
        matches!(
            &refused,
            Err(BridgeError::TooLarge { bytes, at_most: EndpointAddress::MAX_BYTES })
                if *bytes > EndpointAddress::MAX_BYTES
        ),
        "got {:?}",
        refused.map(|_| ())
    );
}

#[tokio::test]
async fn a_listener_on_every_interface_has_to_say_where_other_nodes_reach_it() {
    let files = tempfile::tempdir().expect("a directory for the key of the peer");
    let key = files.path().join("peer.key");
    let everywhere = vec![address("/ip4/0.0.0.0/tcp/0")];

    // Published as it is, such an address tells no node where to connect. The start
    // is refused before anything listens.
    let mut config = config(&key, everywhere.clone(), Vec::new());
    let refused = KameoSwarm::start(config.clone())
        .await
        .expect_err("a listener on every interface names no node");
    assert!(
        matches!(refused, SwarmError::InvalidConfig(_)),
        "got {refused:?}"
    );

    // With the address other nodes reach this one on, it starts, and that is what it
    // publishes.
    config.advertised = vec![address("/ip4/127.0.0.1/tcp/4001")];
    let swarm = KameoSwarm::start(config)
        .await
        .expect("it says where it is reached");
    assert_eq!(swarm.advertised(), [address("/ip4/127.0.0.1/tcp/4001")]);
}

#[tokio::test]
async fn whoever_asks_for_a_peer_waits_for_that_peers_own_attempt() {
    let files = tempfile::tempdir().expect("a directory for the key of the peer");
    let key = files.path().join("peer.key");

    // A listener that lets a connection in and then says nothing: the handshake of the
    // swarm to it hangs. And a port nobody listens on.
    let mute = std::net::TcpListener::bind("127.0.0.1:0").expect("a listener that stays mute");
    let mute_at = format!("/ip4/127.0.0.1/tcp/{}", mute.local_addr().unwrap().port());
    let reserved = std::net::TcpListener::bind("127.0.0.1:0").expect("a port for a moment");
    let closed_port = reserved.local_addr().unwrap().port();
    drop(reserved);

    let hanging = PeerId::random();
    let closed = PeerId::random();
    let swarm = KameoSwarm::start(config(
        &key,
        vec![address("/ip4/127.0.0.1/tcp/0")],
        vec![hanging, closed],
    ))
    .await
    .expect("the swarm starts");

    // Two callers ask for the peer that does not answer, the second with no address
    // of its own.
    let first = tokio::spawn({
        let swarm = swarm.clone();
        async move { swarm.ensure_peer(&hanging, &[address(&mute_at)]).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let second = tokio::spawn({
        let swarm = swarm.clone();
        async move { swarm.ensure_peer(&hanging, &[]).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;

    // A third asks for a peer that cannot be reached. That attempt is its own: it
    // ends at once, with its own answer.
    let unreachable_at = format!("/ip4/127.0.0.1/tcp/{closed_port}");
    let third = tokio::spawn({
        let swarm = swarm.clone();
        let addresses = vec![address(&unreachable_at)];
        async move { swarm.ensure_peer(&closed, &addresses).await }
    });
    let refused = tokio::time::timeout(Duration::from_secs(10), third)
        .await
        .expect("a peer that cannot be reached is said so")
        .expect("the caller task is not lost")
        .expect_err("the peer cannot be reached");
    assert_eq!(
        refused,
        EnsurePeerError::Unreachable(DialError::Unreachable {
            peer: closed,
            addresses: vec![address(&unreachable_at)],
        })
    );

    // The other two are not answered: their attempt is still under way, and what came
    // of another peer is not theirs.
    let mut first = first;
    let mut second = second;
    assert!(
        tokio::time::timeout(Duration::from_millis(700), &mut first)
            .await
            .is_err(),
        "the first caller was answered while its attempt was under way"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(700), &mut second)
            .await
            .is_err(),
        "the second caller was answered while the attempt was under way"
    );
    drop(mute);
}

#[tokio::test]
async fn an_address_that_hangs_does_not_stand_for_the_peer() {
    let files = tempfile::tempdir().expect("a directory for the key of the peer");
    let key = files.path().join("peer.key");

    // A listener that lets a connection in and then says nothing: the handshake of the
    // swarm to it hangs. And a port nobody listens on.
    let mute = std::net::TcpListener::bind("127.0.0.1:0").expect("a listener that stays mute");
    let mute_at = format!("/ip4/127.0.0.1/tcp/{}", mute.local_addr().unwrap().port());
    let reserved = std::net::TcpListener::bind("127.0.0.1:0").expect("a port for a moment");
    let closed_port = reserved.local_addr().unwrap().port();
    drop(reserved);
    let closed_at = format!("/ip4/127.0.0.1/tcp/{closed_port}");

    let peer = PeerId::random();
    let swarm = KameoSwarm::start(config(
        &key,
        vec![address("/ip4/127.0.0.1/tcp/0")],
        vec![peer],
    ))
    .await
    .expect("the swarm starts");

    // The peer is asked for where it hangs first. That address has the time of one
    // address, and no more: the next one is tried, far within the ten seconds a caller
    // has, and what the caller is told names both.
    let begun = std::time::Instant::now();
    let told = swarm
        .ensure_peer(&peer, &[address(&mute_at), address(&closed_at)])
        .await
        .expect_err("the peer is not reached");
    assert_eq!(
        told,
        EnsurePeerError::Unreachable(DialError::Unreachable {
            peer,
            addresses: vec![address(&mute_at), address(&closed_at)],
        })
    );
    assert!(
        begun.elapsed() < Duration::from_secs(8),
        "the caller waited {:?} on an address that hangs",
        begun.elapsed()
    );
    drop(mute);
}

#[tokio::test]
async fn an_address_whose_attempt_failed_is_asked_for_again_at_once() {
    let files = tempfile::tempdir().expect("a directory for the key of the peer");
    let key = files.path().join("peer.key");

    // A port nobody listens on.
    let reserved = std::net::TcpListener::bind("127.0.0.1:0").expect("a port for a moment");
    let closed_port = reserved.local_addr().unwrap().port();
    drop(reserved);
    let closed_at = format!("/ip4/127.0.0.1/tcp/{closed_port}");

    let peer = PeerId::random();
    let swarm = KameoSwarm::start(config(
        &key,
        vec![address("/ip4/127.0.0.1/tcp/0")],
        vec![peer],
    ))
    .await
    .expect("the swarm starts");

    // The peer is asked for twice, one call after the other. The attempt the first
    // made failed and is over: the second asks for the address again, and is answered
    // as at once. An address is asked for by one attempt at a time, and an attempt
    // that is over holds the address no longer.
    for _ in 0..2 {
        let begun = std::time::Instant::now();
        let told = swarm
            .ensure_peer(&peer, &[address(&closed_at)])
            .await
            .expect_err("the peer is not reached");
        assert_eq!(
            told,
            EnsurePeerError::Unreachable(DialError::Unreachable {
                peer,
                addresses: vec![address(&closed_at)],
            })
        );
        assert!(
            begun.elapsed() < Duration::from_secs(4),
            "the caller waited {:?} on an address nobody listens on",
            begun.elapsed()
        );
    }
}

#[tokio::test]
async fn an_attempt_nobody_waits_for_any_more_is_stopped() {
    let files = tempfile::tempdir().expect("a directory for the key of the peer");
    let key = files.path().join("peer.key");

    // A listener that lets a connection in and then says nothing: the handshake of the
    // swarm to it hangs. And a port nobody listens on.
    let mute = std::net::TcpListener::bind("127.0.0.1:0").expect("a listener that stays mute");
    let mute_at = format!("/ip4/127.0.0.1/tcp/{}", mute.local_addr().unwrap().port());
    let reserved = std::net::TcpListener::bind("127.0.0.1:0").expect("a port for a moment");
    let closed_port = reserved.local_addr().unwrap().port();
    drop(reserved);
    let closed_at = format!("/ip4/127.0.0.1/tcp/{closed_port}");

    let peer = PeerId::random();
    let swarm = KameoSwarm::start(config(
        &key,
        vec![address("/ip4/127.0.0.1/tcp/0")],
        vec![peer],
    ))
    .await
    .expect("the swarm starts");

    // The peer is asked for where it hangs, then where nobody answers. The caller
    // hears that the peer cannot be reached, and nobody waits for the peer any more.
    let told = swarm
        .ensure_peer(&peer, &[address(&mute_at), address(&closed_at)])
        .await
        .expect_err("the peer is not reached");
    assert_eq!(
        told,
        EnsurePeerError::Unreachable(DialError::Unreachable {
            peer,
            addresses: vec![address(&mute_at), address(&closed_at)],
        })
    );

    // The address that hangs let one connection in, which the handshake never finished.
    // The attempt is stopped with the dial: the connection is closed from the other
    // side, instead of standing until the system gives up on it. Were every dial of
    // the peer to leave one standing, an address nobody answers would collect them.
    let closed = tokio::task::spawn_blocking(move || {
        use std::io::Read;
        let (mut mute_side, _) = mute.accept().expect("the address that hangs was asked for");
        // What the other side said so far, the beginning of its handshake, and then
        // the end of the connection, if it ends.
        let mut said = Vec::new();
        mute_side.read_to_end(&mut said)
    });
    let read = tokio::time::timeout(Duration::from_secs(2), closed)
        .await
        .expect("the attempt under way was not stopped: its connection stands")
        .expect("the listener is not lost");
    read.expect("the listener reads to the end of the connection");
}

#[tokio::test]
async fn a_start_on_a_port_that_is_taken_is_said_so_and_takes_nothing() {
    let files = tempfile::tempdir().expect("a directory for the key");
    let key = files.path().join("peer.key");

    // Another program holds the port the swarm is told to listen at.
    let taken = std::net::TcpListener::bind("127.0.0.1:0").expect("the port is taken");
    let taken_at = address(&format!(
        "/ip4/127.0.0.1/tcp/{}",
        taken.local_addr().unwrap().port()
    ));
    let refused = KameoSwarm::start(config(&key, vec![taken_at], vec![]))
        .await
        .expect_err("the swarm cannot listen where another program does");
    assert!(
        matches!(refused, SwarmError::Transport(_)),
        "the start says it cannot listen, got {refused:?}"
    );

    // Nothing of it goes on: a start on a port that is free takes the registry of
    // Kameo, which is what only a swarm that listens may do.
    drop(taken);
    let swarm = KameoSwarm::start(config(&key, vec![address("/ip4/127.0.0.1/tcp/0")], vec![]))
        .await
        .expect("the swarm starts on a port that is free");
    assert!(spoken_through(&swarm));
}
