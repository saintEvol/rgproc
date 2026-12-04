//! The Kameo adapter on its own: what it checks before it hands out the native
//! reference of the actor a lookup returned.

use kameo::remote::RemoteActor;
use libp2p::PeerId;
use libp2p::identity::Keypair;
use rgproc::endpoint::EndpointAddress;
use rgproc::endpoint::EndpointProtocol;
use rgproc::endpoint::EndpointSlot;
use rgproc::id::BootId;
use rgproc::kameo_remote::BridgeError;
use rgproc::kameo_remote::KameoAddress;
use rgproc::kameo_remote::PROTOCOL;
use rgproc::server::state_machine::Located;

use crate::support::Mistyped;
use crate::support::Published;
use crate::support::PublishedActor;
use crate::support::published;

/// The peer of a key nobody holds, which stands for another node.
fn another_peer() -> PeerId {
    PeerId::from(Keypair::generate_ed25519().public())
}

/// The same lookup result, with the description of its endpoint changed.
fn tampered(published: &Published, change: impl FnOnce(&mut KameoAddress)) -> Located {
    let mut member = published.member.clone();
    let endpoint = &mut member.endpoints[0];
    let mut address: KameoAddress =
        serde_json::from_str(endpoint.description.address.as_str()).unwrap();
    change(&mut address);
    let text = serde_json::to_string(&address).unwrap();
    endpoint.description.address = EndpointAddress::parse(&text).unwrap();
    member
}

#[tokio::test]
async fn a_published_actor_resolves_to_the_native_reference_of_its_activation() {
    let published = published().await;
    let route = published
        .bridge
        .resolve::<PublishedActor>(&published.member, &published.slot)
        .expect("the slot resolves");

    assert_eq!(route.target, published.target);
    assert_eq!(route.peer, published.bridge.swarm().peer_id());
    assert_eq!(route.actor.id().peer_id(), Some(&route.peer));
    assert_eq!(route.addresses, published.bridge.swarm().advertised());
    // The description says what it is: the protocol of the adapter, and the actor type.
    let address: KameoAddress =
        serde_json::from_str(published.member.endpoints[0].description.address.as_str()).unwrap();
    assert_eq!(
        published.member.endpoints[0].description.protocol.as_str(),
        PROTOCOL
    );
    assert_eq!(address.actor, PublishedActor::REMOTE_ID);
    assert_eq!(address.target, published.target);
}

#[tokio::test]
async fn a_description_that_advertises_another_peer_than_its_reference_names_is_refused() {
    let published = published().await;
    let other = another_peer();
    let member = tampered(&published, |address| address.peer = other.to_string());

    assert_eq!(
        published
            .bridge
            .resolve::<PublishedActor>(&member, &published.slot)
            .err(),
        Some(BridgeError::PeerMismatch {
            advertised: other.to_string(),
            reference: Some(published.bridge.swarm().peer_id().to_string()),
        })
    );
}

#[tokio::test]
async fn a_description_of_another_process_start_than_the_lookup_returned_is_refused() {
    let published = published().await;
    let other = BootId::mint();
    let mut member = published.member.clone();
    member.boot = other;

    assert_eq!(
        published
            .bridge
            .resolve::<PublishedActor>(&member, &published.slot)
            .err(),
        Some(BridgeError::OtherBoot {
            lookup: other,
            description: published.target.boot,
        })
    );
}

#[tokio::test]
async fn a_slot_that_holds_another_actor_type_does_not_resolve() {
    let published = published().await;

    assert_eq!(
        published
            .bridge
            .resolve::<Mistyped>(&published.member, &published.slot)
            .err(),
        Some(BridgeError::ActorTypeMismatch {
            expected: Mistyped::REMOTE_ID.to_owned(),
            advertised: PublishedActor::REMOTE_ID.to_owned(),
        })
    );
}

#[tokio::test]
async fn a_caller_the_description_does_not_allow_does_not_resolve() {
    let published = published().await;
    let member = tampered(&published, |address| {
        address.allowed_peers = vec![another_peer().to_string()];
    });

    assert_eq!(
        published
            .bridge
            .resolve::<PublishedActor>(&member, &published.slot)
            .err(),
        Some(BridgeError::Forbidden {
            caller: published.bridge.swarm().peer_id().to_string(),
            target: published.target,
        })
    );
}

#[tokio::test]
async fn a_slot_of_another_protocol_or_without_an_endpoint_does_not_resolve() {
    let published = published().await;

    // A slot that speaks another protocol.
    let mut member = published.member.clone();
    member.endpoints[0].description.protocol =
        EndpointProtocol::parse("http").expect("the protocol name is valid");
    assert_eq!(
        published
            .bridge
            .resolve::<PublishedActor>(&member, &published.slot)
            .err(),
        Some(BridgeError::OtherProtocol {
            protocol: "http".to_owned(),
        })
    );

    // A description that is not one the adapter wrote.
    let mut member = published.member.clone();
    member.endpoints[0].description.address =
        EndpointAddress::parse("not a description of the adapter").unwrap();
    assert!(matches!(
        published
            .bridge
            .resolve::<PublishedActor>(&member, &published.slot)
            .err(),
        Some(BridgeError::Undecodable { .. })
    ));

    // A slot the member holds nothing in.
    let empty = EndpointSlot::parse("empty").expect("the slot name is valid");
    assert_eq!(
        published
            .bridge
            .resolve::<PublishedActor>(&published.member, &empty)
            .err(),
        Some(BridgeError::NoEndpoint)
    );
}
