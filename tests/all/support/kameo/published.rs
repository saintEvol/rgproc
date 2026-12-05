use kameo::actor::Spawn;
use libp2p::PeerId;
use libp2p::identity::Keypair;
use rgproc::endpoint::EndpointSlot;
use rgproc::id::BootId;
use rgproc::id::ClusterId;
use rgproc::id::EndpointId;
use rgproc::id::Principal;
use rgproc::id::Revision;
use rgproc::id::SessionId;
use rgproc::id::Target;
use rgproc::kameo_remote::KameoBridge;
use rgproc::kameo_remote::KameoSwarm;
use rgproc::kameo_remote::SwarmConfig;
use rgproc::resource::GrantFence;
use rgproc::server::state_machine::Located;
use rgproc::server::state_machine::MemberPhase;

use crate::support::kameo::published_actor::PublishedActor;
use crate::support::name;

/// One actor of this process, published behind a slot, with the lookup result that
/// carries its description.
pub(crate) struct Published {
    pub(crate) bridge: KameoBridge,
    pub(crate) slot: EndpointSlot,
    pub(crate) target: Target,
    pub(crate) member: Located,
}

/// Publish an actor of this process behind a slot, as a service does.
///
/// Every test has its own process, so each can start the one swarm a process holds.
pub(crate) async fn published() -> Published {
    let directory = tempfile::tempdir().expect("a directory for the peer key");
    let key = directory.path().join("peer.key");
    let own = write_peer_key(&key);
    let swarm = KameoSwarm::start(SwarmConfig {
        peer_key: key,
        listen: vec!["/ip4/127.0.0.1/tcp/0".parse().expect("a multiaddr")],
        advertised: Vec::new(),
        // A description allows the peers this node trusts. It has to trust itself.
        trusted_peers: vec![own],
        request_timeout: SwarmConfig::DEFAULT_REQUEST_TIMEOUT,
    })
    .await
    .expect("the swarm of this process starts");
    let bridge = KameoBridge::new(swarm);
    let actor = PublishedActor::spawn(());
    actor.wait_for_startup().await;
    let target = Target::new(BootId::mint(), EndpointId::mint());
    let slot = EndpointSlot::parse("rpc").expect("the slot name is valid");
    let endpoint = bridge
        .endpoint(&actor, target, slot.clone())
        .await
        .expect("the actor is published");
    let member = Located {
        revision: Revision::new(1),
        session: SessionId::from_uuid(uuid::Uuid::new_v4()),
        boot: target.boot,
        principal: Principal::parse("service").unwrap(),
        phase: MemberPhase::Ready,
        holder: None,
        fence: GrantFence::new(ClusterId::mint(), name("example.service"), 1),
        endpoints: vec![endpoint],
    };
    Published {
        bridge,
        slot,
        target,
        member,
    }
}

/// Write the file of a fresh peer key, and give the peer it belongs to.
fn write_peer_key(path: &std::path::Path) -> PeerId {
    let key = Keypair::generate_ed25519();
    std::fs::write(path, key.to_protobuf_encoding().expect("the key encodes")).unwrap();
    PeerId::from(key.public())
}
