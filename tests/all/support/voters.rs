//! What the voters of a cluster report of themselves, and waiting for what they report.

use std::time::Duration;

use crate::support::Cluster;
use crate::support::await_condition;
use crate::support::node_ids;

/// Room for a leader change on a loaded machine.
const SOON: Duration = Duration::from_secs(20);

/// The log position `voter` applied to, once it applied anything.
pub(crate) async fn applied_of(cluster: &Cluster, voter: u64) -> u64 {
    cluster
        .status_of(voter)
        .await
        .expect("the voter answers")
        .applied
        .expect("the voter applied something")
        .get()
}

/// Wait until every voter asked says the cluster is made of `expected`.
pub(crate) async fn await_voters(cluster: &Cluster, voters: &[u64], expected: &[u64]) {
    let expected = node_ids(expected);
    await_condition("the voters applied their set", SOON, || {
        let expected = expected.clone();
        async move {
            for voter in voters {
                match cluster.status_of(*voter).await {
                    Some(status) if status.voters == expected => {}
                    _ => return false,
                }
            }
            true
        }
    })
    .await;
}

/// Wait until `voter` applied everything that any of `voters` had applied when the
/// wait began. A voter reports the voters of a membership once it received the entry,
/// before it applied it: what it applied counts entries only once it caught up with
/// the others.
pub(crate) async fn await_applied(cluster: &Cluster, voters: &[u64], voter: u64) {
    let mut ahead = 0;
    for other in voters {
        ahead = ahead.max(applied_of(cluster, *other).await);
    }
    await_condition(
        "the voter applied what the cluster applied",
        SOON,
        || async { applied_of(cluster, voter).await >= ahead },
    )
    .await;
}
