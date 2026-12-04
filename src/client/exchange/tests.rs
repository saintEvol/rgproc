//! The exchange against nodes of the test, which answer as they are told over HTTPS on
//! the loopback interface.

use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use super::run;
use crate::client::ExchangeOutcome;
use crate::client::fake_node::Node;
use crate::client::fake_node::asked;
use crate::client::fake_node::identities;
use crate::client::fake_node::node;
use crate::client::fake_node::reaching;
use crate::client::fake_node::unreachable;
use crate::id::ClusterId;
use crate::id::NodeId;
use crate::protocol::LeaderHint;
use crate::protocol::NodeReply;
use crate::protocol::PATH_STATUS;
use crate::protocol::Refusal;
use crate::tls::PinnedTls;

/// A seed that forwards every request to `leader`, under the node identity.
async fn forwarding_to(identity: &PinnedTls, cluster: ClusterId, leader: &Node) -> Node {
    let forwarded = leader.address.clone();
    node(
        identity,
        Arc::new(move |_, _| {
            Some(
                serde_json::to_vec(&NodeReply::<()>::Forward {
                    cluster,
                    leader: Some(LeaderHint {
                        node_id: NodeId::new(2),
                        client_addr: forwarded.clone(),
                    }),
                })
                .expect("a forward is encoded"),
            )
        }),
    )
    .await
}

/// The bytes of a node's refusal before its log.
fn refused(cluster: ClusterId) -> Vec<u8> {
    serde_json::to_vec(&NodeReply::<()>::Refused {
        cluster,
        reason: Refusal::Malformed,
    })
    .expect("a refusal is encoded")
}

#[tokio::test]
async fn a_numbered_command_refused_before_the_log_is_asked_from_the_next_node() {
    let (identity, client) = identities();
    let cluster = ClusterId::mint();
    let first = node(&identity, Arc::new(move |_, _| Some(refused(cluster)))).await;
    let second = node(&identity, Arc::new(move |_, _| Some(refused(cluster)))).await;
    let body = serde_json::json!({ "cluster": cluster });

    // A command keeps its number, and may have been taken by a node before: the node
    // that refused it is left for the next one, which may know what became of it.
    let transport = reaching(
        &[&first, &second],
        &client,
        cluster,
        Duration::from_secs(1),
        Duration::from_millis(50),
    );
    let outcome: ExchangeOutcome<serde_json::Value> = run(
        &transport,
        PATH_STATUS,
        &body,
        Instant::now() + Duration::from_secs(5),
        Duration::from_secs(1),
        true,
    )
    .await;
    assert!(matches!(
        outcome,
        ExchangeOutcome::Refused {
            reason: Refusal::Malformed
        }
    ));
    assert_eq!(asked(&first), 1);
    assert_eq!(asked(&second), 0);
    assert_eq!(transport.router.target(), second.address);

    // A request that is no command of a series stays on its node.
    let transport = reaching(
        &[&first, &second],
        &client,
        cluster,
        Duration::from_secs(1),
        Duration::from_millis(50),
    );
    let outcome: ExchangeOutcome<serde_json::Value> = run(
        &transport,
        PATH_STATUS,
        &body,
        Instant::now() + Duration::from_secs(5),
        Duration::from_secs(1),
        false,
    )
    .await;
    assert!(matches!(outcome, ExchangeOutcome::Refused { .. }));
    assert_eq!(transport.router.target(), first.address);
}

#[tokio::test]
async fn only_the_first_attempt_is_made_without_its_whole_time() {
    let (identity, client) = identities();
    let cluster = ClusterId::mint();
    // A node that says nothing at all, for good.
    let mute = node(&identity, Arc::new(|_, _| None)).await;
    let body = serde_json::json!({ "cluster": cluster });
    let attempt = Duration::from_millis(300);

    // Less than the whole time of an attempt is left after the first: no second one
    // is made, cut short. It could not tell a node that cannot be reached from one
    // that may have taken the request.
    let transport = reaching(
        &[&mute],
        &client,
        cluster,
        attempt,
        Duration::from_millis(50),
    );
    let outcome: ExchangeOutcome<serde_json::Value> = run(
        &transport,
        PATH_STATUS,
        &body,
        Instant::now() + Duration::from_millis(500),
        attempt,
        true,
    )
    .await;
    assert!(matches!(
        outcome,
        ExchangeOutcome::Unresolved {
            submitted: true,
            ..
        }
    ));
    assert_eq!(asked(&mute), 1);

    // With time for more attempts, each gets its whole time. In the second here
    // that is two: the first, and one at the pause after it. A third would begin
    // with no more than its whole time left, and is not counted on.
    let patient = node(&identity, Arc::new(|_, _| None)).await;
    let transport = reaching(
        &[&patient],
        &client,
        cluster,
        attempt,
        Duration::from_millis(50),
    );
    let outcome: ExchangeOutcome<serde_json::Value> = run(
        &transport,
        PATH_STATUS,
        &body,
        Instant::now() + Duration::from_millis(1000),
        attempt,
        true,
    )
    .await;
    assert!(matches!(outcome, ExchangeOutcome::Unresolved { .. }));
    assert!(
        asked(&patient) >= 2,
        "the node was asked {} times where a second attempt gets its whole time",
        asked(&patient)
    );

    // Less than the whole time of one attempt from the start: the first is made all
    // the same, cut short, and there is no second.
    let hurried = node(&identity, Arc::new(|_, _| None)).await;
    let transport = reaching(
        &[&hurried],
        &client,
        cluster,
        attempt,
        Duration::from_millis(50),
    );
    let outcome: ExchangeOutcome<serde_json::Value> = run(
        &transport,
        PATH_STATUS,
        &body,
        Instant::now() + Duration::from_millis(200),
        attempt,
        true,
    )
    .await;
    assert!(matches!(
        outcome,
        ExchangeOutcome::Unresolved {
            submitted: true,
            ..
        }
    ));
    assert_eq!(asked(&hurried), 1, "the one attempt is made all the same");
}

mod hops;
mod slow_calls;
