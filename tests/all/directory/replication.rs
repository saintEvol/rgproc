//! Large commands reach every voter. A request that replicates entries is bounded, on
//! the way out of the log and at the listener of the voter that takes it, so that what
//! the client listener accepted always fits: a follower that was away while a backlog of
//! large entries was committed catches up on it.

use std::time::Duration;

use crate::support::Cluster;
use crate::support::Mode;
use crate::support::Who;
use crate::support::await_condition;
use crate::support::name;
use rgproc::endpoint::EndpointAddress;
use rgproc::endpoint::EndpointDescription;
use rgproc::endpoint::EndpointProtocol;
use rgproc::endpoint::EndpointSlot;
use rgproc::endpoint::EndpointSpec;
use rgproc::id::BootId;
use rgproc::id::EndpointId;
use rgproc::id::Revision;
use rgproc::id::Target;
use rgproc::resource::Claim;
use rgproc::resource::Offer;
use rgproc::resource::ResourceName;

/// A lease long enough for holders to outlive a voter that comes late.
const WINDOW: Duration = Duration::from_secs(30);

/// How long a voter that was away gets to catch up. A large command is slow to apply,
/// and more so on a busy machine.
const SOON: Duration = Duration::from_secs(60);

/// How many large commands are committed while a voter is away.
const LARGE_COMMANDS: u64 = 2;

/// How many endpoints a heavy offer publishes, each at the longest address the
/// directory keeps.
const ENDPOINTS: usize = 12;

/// An offer with a dozen endpoints, each at the longest address the directory keeps.
fn heavy_offer(name: &ResourceName, boot: BootId) -> Offer {
    let protocol = EndpointProtocol::parse("https").expect("the protocol name is valid");
    let address = EndpointAddress::parse(&"x".repeat(EndpointAddress::MAX_BYTES))
        .expect("an address as long as the directory keeps");
    let endpoints = (0..ENDPOINTS)
        .map(|at| {
            let slot = EndpointSlot::parse(&format!("slot-{at}")).expect("the slot name is valid");
            let target = Target::new(boot, EndpointId::mint());
            EndpointSpec::new(
                slot,
                target,
                EndpointDescription::new(protocol.clone(), address.clone()),
            )
        })
        .collect();
    Offer {
        name: name.clone(),
        endpoints,
    }
}

/// A holder that reports a dozen names ready, each with a dozen endpoints: one command
/// of about 600 kilobytes, which the client listener takes.
async fn heavy_holder(cluster: &Cluster, round: u64) -> Revision {
    let names: Vec<ResourceName> = (0..12)
        .map(|at| name(&format!("example.heavy-{round}.{at}")))
        .collect();
    let holder = cluster
        .client(Who::Writer)
        .register(BootId::mint(), names.iter().map(Claim::exclusive))
        .await
        .expect("the names are claimed");
    let ready = holder
        .ready(names.iter().map(|name| heavy_offer(name, holder.boot())))
        .await
        .expect("one large command is taken");
    ready.revision
}

#[tokio::test]
async fn a_voter_that_was_away_catches_up_on_a_backlog_of_large_commands() {
    // Two of three voters form the cluster. The third is a member from the start, and
    // starts only after the backlog exists.
    let mut cluster = Cluster::prepare(3, WINDOW, Mode::Embedded);
    cluster.start_voter(1).await;
    cluster.start_voter(2).await;
    cluster.form_with(cluster.endpoints_of(&[1, 2, 3])).await;
    cluster.await_leader().await;

    // Two commands of 600 kilobytes are committed. Together they are past what one
    // replication request may carry, so they can only reach the late voter in more than
    // one request.
    let mut last = Revision::BEFORE_ANY;
    for round in 0..LARGE_COMMANDS {
        last = heavy_holder(&cluster, round).await;
    }
    let committed = cluster
        .status_of(cluster.await_leader().await.get())
        .await
        .unwrap()
        .applied
        .unwrap();
    assert!(committed >= last, "the commands were committed");

    cluster.start_voter(3).await;
    await_condition("the late voter catches up", SOON, || async {
        matches!(cluster.status_of(3).await, Some(status) if status.applied.is_some_and(|applied| applied >= committed))
    })
    .await;
    for voter in 1..=3 {
        let status = cluster.status_of(voter).await.unwrap();
        assert!(
            status.applied.unwrap() >= committed,
            "voter {voter} is behind"
        );
    }
}
