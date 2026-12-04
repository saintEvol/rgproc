//! The time a slow call has: two whole attempts of the leader through seeds that
//! forward and seeds that cannot be reached.

use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use super::asked;
use super::forwarding_to;
use super::identities;
use super::node;
use super::reaching;
use super::run;
use super::unreachable;
use crate::client::ExchangeOutcome;
use crate::client::SharedTransport;
use crate::client::admin_client::slow_call_ends;
use crate::id::ClusterId;
use crate::protocol::PATH_STATUS;

/// The time a slow call of two attempts of `attempt` has from `sent` through
/// `transport`, which pauses between its hops and knows as many seeds.
fn slow_call_of(transport: &SharedTransport, sent: Instant, attempt: Duration) -> Instant {
    let timings = &transport.timings;
    slow_call_ends(
        sent,
        attempt,
        timings.connect_timeout(),
        timings.retry_pause,
        transport.router.seed_count(),
    )
}

#[tokio::test]
async fn a_slow_call_reaches_the_leader_twice_through_a_seed_that_forwards() {
    let (identity, client) = identities();
    let cluster = ClusterId::mint();
    // The leader, which says nothing; and the one seed the client knows, which
    // forwards to it at once.
    let leader = node(&identity, Arc::new(|_, _| None)).await;
    let seed = forwarding_to(&identity, cluster, &leader).await;
    let attempt = Duration::from_millis(300);
    let pause = Duration::from_millis(600);
    let transport = reaching(&[&seed], &client, cluster, attempt, pause);
    let body = serde_json::json!({ "cluster": cluster });

    // Before each of the leader's attempts the seed forwards, and a pause follows
    // every hop: three pauses in all, more than the second the call adds for the
    // timers. The time of the call covers them, and the leader is asked twice.
    let sent = Instant::now();
    let outcome: ExchangeOutcome<serde_json::Value> = run(
        &transport,
        PATH_STATUS,
        &body,
        slow_call_of(&transport, sent, attempt),
        attempt,
        false,
    )
    .await;
    assert!(matches!(outcome, ExchangeOutcome::Unresolved { .. }));
    assert!(
        asked(&leader) >= 2,
        "the leader was asked {} times, where the call leaves room for two",
        asked(&leader)
    );
    assert!(asked(&seed) >= 2);
}

#[tokio::test]
async fn a_slow_call_reaches_the_leader_twice_though_a_seed_does_not_answer() {
    let (identity, client) = identities();
    let cluster = ClusterId::mint();
    // The leader, which says nothing; a seed that cannot be reached, whose handshake
    // never completes; and a seed that forwards to the leader at once.
    let leader = node(&identity, Arc::new(|_, _| None)).await;
    let mute = unreachable().await;
    let seed = forwarding_to(&identity, cluster, &leader).await;
    let attempt = Duration::from_millis(300);
    let pause = Duration::from_millis(600);
    // The seed that does not answer comes first, and again after the leader's first
    // attempt failed and the router moved on.
    let transport = reaching(&[&mute, &seed], &client, cluster, attempt, pause);
    let body = serde_json::json!({ "cluster": cluster });

    // Each time, the time of a connection and a pause go by before the seed that
    // forwards is asked. The time of the call covers that too: the leader is asked
    // twice, and told apart from a node that may have taken the request the while.
    let sent = Instant::now();
    let outcome: ExchangeOutcome<serde_json::Value> = run(
        &transport,
        PATH_STATUS,
        &body,
        slow_call_of(&transport, sent, attempt),
        attempt,
        false,
    )
    .await;
    assert!(matches!(outcome, ExchangeOutcome::Unresolved { .. }));
    assert!(
        asked(&leader) >= 2,
        "the leader was asked {} times, where the call leaves room for two",
        asked(&leader)
    );
    assert!(
        asked(&mute) >= 2,
        "the seed that cannot be reached is tried before each attempt of the leader, {} times",
        asked(&mute)
    );
    assert!(asked(&seed) >= 2);
}
