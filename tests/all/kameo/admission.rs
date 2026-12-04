//! What the handler of an exported actor checks before it takes a business call, in the
//! order it checks it.

use std::collections::BTreeMap;
use std::time::Duration;

use libp2p::identity::Keypair;
use rgproc::client::ClientError;
use rgproc::client::LostReason;
use rgproc::id::BootId;
use rgproc::id::EndpointId;
use rgproc::id::Principal;
use rgproc::id::Target;
use rgproc::kameo_remote::AdmissionError;
use rgproc::kameo_remote::MessageAuthenticationError;
use rgproc::kameo_remote::SignedMessage;
use rgproc::kameo_remote::admit;
use rgproc::kameo_remote::authorize;
use rgproc::registration::Registration;
use rgproc::resource::GrantFence;

use crate::support::Cluster;
use crate::support::Mode;
use crate::support::Who;
use crate::support::name;
use crate::support::register_ready;

/// The lease window of the cluster.
const WINDOW: Duration = Duration::from_secs(10);

/// A session that holds a name, the activation of an actor it publishes, and the
/// grant the actor was activated with.
struct Holding {
    registration: Registration,
    published: Target,
    grant: GrantFence,
}

/// Hold a name, as the process of an exported actor does.
async fn holding() -> (Cluster, Holding) {
    let cluster = Cluster::start(3, WINDOW, Mode::Embedded).await;
    let resource = name("example.service");
    let registration = register_ready(&cluster, Who::Writer, &resource).await;
    let grant = registration.grant(&resource).unwrap().clone();
    let holding = Holding {
        registration,
        published: Target::new(BootId::mint(), EndpointId::mint()),
        grant,
    };
    (cluster, holding)
}

#[tokio::test]
async fn a_call_that_names_the_activation_and_carries_its_grant_is_admitted() {
    let (_cluster, holding) = holding().await;
    let ownership = holding.registration.ownership();

    assert_eq!(
        admit(
            &ownership,
            holding.published,
            holding.published,
            &holding.grant,
            &holding.grant,
        ),
        Ok(())
    );
}

#[tokio::test]
async fn a_call_that_names_another_activation_or_carries_another_grant_is_refused() {
    let (_cluster, holding) = holding().await;
    let ownership = holding.registration.ownership();
    let other = Target::new(BootId::mint(), EndpointId::mint());

    assert_eq!(
        admit(
            &ownership,
            holding.published,
            other,
            &holding.grant,
            &holding.grant
        ),
        Err(AdmissionError::StaleTarget {
            requested: other,
            published: holding.published,
        })
    );
    let later = GrantFence::new(holding.grant.cluster, holding.grant.name.clone(), 2);
    assert_eq!(
        admit(
            &ownership,
            holding.published,
            holding.published,
            &holding.grant,
            &later,
        ),
        Err(AdmissionError::FenceMismatch {
            presented: later,
            grant: holding.grant.clone(),
        })
    );
}

#[test]
fn a_message_identifies_the_configured_principal_by_its_signing_key() {
    let key = Keypair::generate_ed25519();
    let principal = Principal::parse("observer").unwrap();
    let allowed = BTreeMap::from([(key.public().to_peer_id(), principal.clone())]);
    let message = SignedMessage::sign(&key, "example.request", &"hello".to_string()).unwrap();
    assert_eq!(
        authorize(&allowed, "example.request", &message),
        Ok((&principal, "hello".to_string()))
    );
    assert_eq!(
        authorize(&allowed, "example.query", &message),
        Err(MessageAuthenticationError::InvalidSignature)
    );
    let other = Keypair::generate_ed25519();
    let message = SignedMessage::sign(&other, "example.request", &"hello".to_string()).unwrap();
    assert_eq!(
        authorize(&allowed, "example.request", &message),
        Err(MessageAuthenticationError::Unauthorized {
            peer: other.public().to_peer_id()
        })
    );
}

#[tokio::test]
async fn a_call_after_the_session_ended_is_refused_by_the_local_gate_first() {
    let (_cluster, holding) = holding().await;
    let ownership = holding.registration.ownership();
    // The session ends: the name is released, and the gate of the process closes.
    holding.registration.close().await.unwrap();
    assert_eq!(ownership.lost().await, LostReason::Closed);

    // The call names the right activation and carries the right grant. It is still
    // refused: a restarted or lingering actor does not take work for a lost session.
    assert!(matches!(
        admit(
            &ownership,
            holding.published,
            holding.published,
            &holding.grant,
            &holding.grant,
        ),
        Err(AdmissionError::Gate(ClientError::Lost(LostReason::Closed)))
    ));
}
