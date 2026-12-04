//! How the exchange walks the seeds and the leaders they name: a leader that cannot be
//! reached is no seed tried, and seeds that cannot be reached in a row end it.

use std::time::Duration;

use tokio::time::Instant;

use super::asked;
use super::forwarding_to;
use super::identities;
use super::reaching;
use super::run;
use super::unreachable;
use crate::client::ExchangeOutcome;
use crate::id::ClusterId;
use crate::id::NodeId;
use crate::protocol::LeaderHint;
use crate::protocol::PATH_STATUS;
use crate::protocol::UnavailableReason;

/// What the exchange came to when nothing was reached: `Unresolved`, with nothing
/// submitted and the reason `Unreachable`.
fn nothing_was_reached(outcome: ExchangeOutcome<serde_json::Value>) -> bool {
    matches!(
        outcome,
        ExchangeOutcome::Unresolved {
            submitted: false,
            reason: UnavailableReason::Unreachable
        }
    )
}

#[tokio::test]
async fn a_leader_a_node_named_that_is_not_reached_is_no_seed_tried() {
    let (identity, client) = identities();
    let cluster = ClusterId::mint();
    // A leader that cannot be reached, and the one seed the client knows, which
    // forwards to it.
    let leader = unreachable().await;
    let seed = forwarding_to(&identity, cluster, &leader).await;
    let attempt = Duration::from_millis(300);
    let transport = reaching(
        &[&seed],
        &client,
        cluster,
        attempt,
        Duration::from_millis(50),
    );
    let body = serde_json::json!({ "cluster": cluster });

    // That the leader is not reached does not end the exchange as "every seed was
    // tried": the seed is asked again, and names the leader again, until too little
    // time is left for an attempt. Then the exchange ends as one that reached
    // nothing, which is what the caller is told.
    let outcome: ExchangeOutcome<serde_json::Value> = run(
        &transport,
        PATH_STATUS,
        &body,
        Instant::now() + Duration::from_millis(1000),
        attempt,
        false,
    )
    .await;
    assert!(nothing_was_reached(outcome));
    assert!(
        asked(&seed) >= 2,
        "the seed was asked {} times",
        asked(&seed)
    );
    assert!(asked(&leader) >= 2);
}

#[tokio::test]
async fn seeds_that_cannot_be_reached_in_a_row_end_the_exchange_at_once() {
    let (_, client) = identities();
    let cluster = ClusterId::mint();
    // Two seeds, neither of which can be reached. The time for the exchange would
    // allow many an attempt.
    let first = unreachable().await;
    let second = unreachable().await;
    let attempt = Duration::from_millis(300);
    let transport = reaching(
        &[&first, &second],
        &client,
        cluster,
        attempt,
        Duration::from_millis(50),
    );
    let body = serde_json::json!({ "cluster": cluster });

    // Each is tried once: that is every seed, and none was reached. The exchange
    // ends there, long before its time, and says nothing was reached.
    let begun = Instant::now();
    let outcome: ExchangeOutcome<serde_json::Value> = run(
        &transport,
        PATH_STATUS,
        &body,
        begun + Duration::from_secs(5),
        attempt,
        false,
    )
    .await;
    assert!(nothing_was_reached(outcome));
    assert!(
        begun.elapsed() < Duration::from_secs(2),
        "the exchange went on for {:?} although no seed can be reached",
        begun.elapsed()
    );
    assert_eq!(asked(&first), 1);
    assert_eq!(asked(&second), 1);
}

#[tokio::test]
async fn a_leader_remembered_that_cannot_be_reached_costs_no_seed_tried() {
    let (_, client) = identities();
    let cluster = ClusterId::mint();
    // A leader the client remembers from an earlier exchange, and two seeds, none
    // of which can be reached.
    let remembered = unreachable().await;
    let first = unreachable().await;
    let second = unreachable().await;
    let attempt = Duration::from_millis(300);
    let transport = reaching(
        &[&first, &second],
        &client,
        cluster,
        attempt,
        Duration::from_millis(50),
    );
    transport.router.follow(Some(LeaderHint {
        node_id: NodeId::new(7),
        client_addr: remembered.address.clone(),
    }));
    let body = serde_json::json!({ "cluster": cluster });

    // The leader is tried first, as remembered. That it is not reached is no seed
    // tried: both seeds are, once each, before the exchange ends.
    let begun = Instant::now();
    let outcome: ExchangeOutcome<serde_json::Value> = run(
        &transport,
        PATH_STATUS,
        &body,
        begun + Duration::from_secs(5),
        attempt,
        false,
    )
    .await;
    assert!(nothing_was_reached(outcome));
    assert!(
        begun.elapsed() < Duration::from_secs(2),
        "the exchange went on for {:?} although nothing can be reached",
        begun.elapsed()
    );
    assert_eq!(asked(&remembered), 1);
    assert_eq!(asked(&first), 1);
    assert_eq!(asked(&second), 1);
}
