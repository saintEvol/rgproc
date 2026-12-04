//! A node of another cluster is never taken for the expected one: its certificate is not
//! trusted, and should it be, every answer it gives says which cluster it serves. The
//! frames of a watch do too.

use std::time::Duration;
use std::time::Instant;

use futures::StreamExt;
use rgproc::client::ClientError;
use rgproc::client::ClientTimings;
use rgproc::client::DirectoryClient;
use rgproc::client::LookupError;
use rgproc::client::WatchEvent;
use rgproc::id::BootId;
use rgproc::resource::Claim;
use rgproc::resource::Offer;
use rgproc::tls::TlsTrust;

use crate::support::Cluster;
use crate::support::Mode;
use crate::support::Who;
use crate::support::name;

const WINDOW: Duration = Duration::from_secs(5);

#[tokio::test]
async fn a_node_of_another_cluster_is_not_taken_for_the_expected_one() {
    let expected = Cluster::start(1, WINDOW, Mode::Embedded).await;
    let other = Cluster::start(1, WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");

    // A client of the first cluster reaches a voter of the second. The voter serves a
    // certificate the client does not trust, so nothing is exchanged.
    let distrusting =
        expected.client_with_seeds(Who::Writer, [other.voter(1).client_addr().to_owned()]);
    assert_eq!(
        distrusting.status().await.unwrap_err(),
        LookupError::Unavailable(rgproc::protocol::UnavailableReason::Unreachable)
    );

    // A client that does trust that voter, as one would through a leader hint naming
    // the wrong node, is answered by it. Every answer says which cluster it comes from,
    // and the client acts on none of them.
    let client = other.client_expecting(
        Who::Writer,
        expected.id,
        [other.voter(1).client_addr().to_owned()],
    );
    let mismatch = || LookupError::ClusterMismatch {
        expected: expected.id,
        served: other.id,
    };
    assert_eq!(client.status().await.unwrap_err(), mismatch());
    assert_eq!(client.whereis(&archive).await.unwrap_err(), mismatch());
    assert_eq!(client.inspect_name(&archive).await.unwrap_err(), mismatch());
    assert_eq!(
        client
            .register(BootId::mint(), [Claim::exclusive(&archive)])
            .await
            .unwrap_err(),
        ClientError::ClusterMismatch {
            expected: expected.id,
            served: other.id
        }
    );

    // Nothing was opened in the other cluster, and the first cluster knows no such name.
    let view = other
        .client(Who::Observer)
        .inspect_name(&archive)
        .await
        .unwrap();
    assert!(view.view.names.is_empty());
    assert_eq!(
        expected
            .client(Who::Observer)
            .whereis(&archive)
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn a_seed_of_another_cluster_is_left_for_the_next_one() {
    let expected = Cluster::start(1, WINDOW, Mode::Embedded).await;
    // Another cluster with the same principals: its nodes admit a client of the first
    // one, and answer for another cluster.
    let mut other = Cluster::prepare_as(1, WINDOW, Mode::Embedded, &expected);
    other.start_every_voter().await;
    other.await_listeners().await;
    let trust: Vec<rgproc::tls::CertFingerprint> = expected
        .node_trust
        .fingerprints()
        .chain(other.node_trust.fingerprints())
        .copied()
        .collect();
    let elsewhere = other.voter(1).client_addr().to_owned();
    let home = expected.voter(1).client_addr().to_owned();

    // A name exists in the first cluster only.
    let archive = name("example.archive.writer");
    let holder = expected
        .client(Who::Writer)
        .register(BootId::mint(), [Claim::exclusive(&archive)])
        .await
        .expect("the name is claimed in the first cluster");
    holder.ready([Offer::resource(&archive)]).await.unwrap();

    // The first seed is a node of another cluster. It is left for the next one, which
    // serves the cluster: the answer is the first cluster's, where the name is held.
    let client = expected.client_trusting(
        Who::Writer,
        expected.id,
        trust.clone(),
        [elsewhere.clone(), home],
    );
    let located = client
        .whereis(&archive)
        .await
        .unwrap()
        .expect("the holder is ready");
    assert_eq!(located.session, holder.session());

    // When every seed leads to another cluster, that is the answer. It comes once each
    // was tried, not once the operation timeout ran out.
    let client = expected.client_trusting(
        Who::Writer,
        expected.id,
        trust,
        [elsewhere.clone(), elsewhere],
    );
    let begun = Instant::now();
    assert_eq!(
        client.status().await.unwrap_err(),
        LookupError::ClusterMismatch {
            expected: expected.id,
            served: other.id
        }
    );
    assert!(
        begun.elapsed() < Duration::from_secs(5),
        "the answer waited {:?} for a cluster that is nowhere among the seeds",
        begun.elapsed()
    );
}

#[tokio::test]
async fn a_watch_leaves_a_node_of_another_cluster_for_the_next_one() {
    let expected = Cluster::start(1, WINDOW, Mode::Embedded).await;
    // Another cluster with the same principals, whose node admits a client of the first.
    let mut other = Cluster::prepare_as(1, WINDOW, Mode::Embedded, &expected);
    other.start_every_voter().await;
    other.await_listeners().await;
    let trust: Vec<rgproc::tls::CertFingerprint> = expected
        .node_trust
        .fingerprints()
        .chain(other.node_trust.fingerprints())
        .copied()
        .collect();
    let elsewhere = other.voter(1).client_addr().to_owned();
    let home = expected.voter(1).client_addr().to_owned();

    // A name exists in the first cluster only.
    let archive = name("example.archive.writer");
    let holder = expected
        .client(Who::Writer)
        .register(BootId::mint(), [Claim::exclusive(&archive)])
        .await
        .expect("the name is claimed in the first cluster");
    holder.ready([Offer::resource(&archive)]).await.unwrap();

    // The first seed is a node of another cluster. The watch is refused there, by a
    // frame that says which cluster it comes from, and goes on to the next seed: the
    // view is the first cluster's, where the name is held.
    let client = expected.client_trusting(
        Who::Writer,
        expected.id,
        trust.clone(),
        [elsewhere.clone(), home],
    );
    let mut watch = client.watch(&archive);
    let first = watch
        .next()
        .await
        .expect("the watch delivers a view")
        .expect("the view is not an error");
    assert!(
        matches!(
            first,
            WatchEvent::Snapshot {
                cluster,
                name: Some(_),
                ..
            } if cluster == expected.id
        ),
        "the view is a snapshot of the first cluster, got {first:?}"
    );

    // When every seed leads to another cluster, that is what ends the watch. It comes
    // once each was asked, and not once the operation timeout ran out.
    let client = expected.client_trusting(
        Who::Writer,
        expected.id,
        trust,
        [elsewhere.clone(), elsewhere],
    );
    let begun = Instant::now();
    let mut watch = client.watch(&archive);
    assert_eq!(
        watch.next().await,
        Some(Err(ClientError::ClusterMismatch {
            expected: expected.id,
            served: other.id
        }))
    );
    assert!(
        begun.elapsed() < Duration::from_secs(5),
        "the watch waited {:?} to hear of a cluster that is nowhere among its seeds",
        begun.elapsed()
    );
}

#[tokio::test]
async fn a_watch_that_met_another_cluster_and_no_node_of_its_own_says_so() {
    let expected = Cluster::start(1, WINDOW, Mode::Embedded).await;
    let mut other = Cluster::prepare_as(1, WINDOW, Mode::Embedded, &expected);
    other.start_every_voter().await;
    other.await_listeners().await;
    let trust: Vec<rgproc::tls::CertFingerprint> = expected
        .node_trust
        .fingerprints()
        .chain(other.node_trust.fingerprints())
        .copied()
        .collect();
    let elsewhere = other.voter(1).client_addr().to_owned();

    // The other seed is a port nobody listens on. The watch asks both, and has a
    // second to give it up.
    let reserved = std::net::TcpListener::bind("127.0.0.1:0").expect("a port for a moment");
    let closed_port = reserved.local_addr().unwrap().port();
    drop(reserved);
    let client = DirectoryClient::connect_with_timings(
        expected.id,
        [elsewhere.clone(), format!("127.0.0.1:{closed_port}")],
        expected.principals().tls(Who::Writer, &TlsTrust::of(trust)),
        ClientTimings {
            attempt_timeout: Duration::from_millis(500),
            operation_timeout: Duration::from_secs(1),
            retry_pause: Duration::from_millis(50),
        },
    )
    .expect("the client is set up");

    // No node of the cluster answered, while one of another cluster did: that is what
    // the caller hears when the time for a view runs out, before that no node was
    // reached.
    let mut watch = client.watch(&name("example.archive.writer"));
    assert_eq!(
        watch.next().await,
        Some(Err(ClientError::ClusterMismatch {
            expected: expected.id,
            served: other.id
        }))
    );
}

#[tokio::test]
async fn a_watch_that_lost_its_view_and_met_another_cluster_says_so() {
    let mut expected = Cluster::start(1, WINDOW, Mode::Embedded).await;
    let mut other = Cluster::prepare_as(1, WINDOW, Mode::Embedded, &expected);
    other.start_every_voter().await;
    other.await_listeners().await;
    let trust: Vec<rgproc::tls::CertFingerprint> = expected
        .node_trust
        .fingerprints()
        .chain(other.node_trust.fingerprints())
        .copied()
        .collect();
    let elsewhere = other.voter(1).client_addr().to_owned();
    let archive = name("example.archive.writer");
    let holder = expected
        .client(Who::Writer)
        .register(BootId::mint(), [Claim::exclusive(&archive)])
        .await
        .expect("the name is claimed in the first cluster");
    holder.ready([Offer::resource(&archive)]).await.unwrap();

    // The watch has a view of the first cluster, and gives it a moment to restore one:
    // a third of a second, with a pause between two nodes that is two thirds of that.
    // So one node of another cluster is asked in the gap, and no more.
    let home = expected.voter(1).client_addr().to_owned();
    let client = DirectoryClient::connect_with_timings(
        expected.id,
        [home, elsewhere],
        expected
            .principals()
            .tls(Who::Observer, &TlsTrust::of(trust)),
        ClientTimings {
            attempt_timeout: Duration::from_secs(1),
            operation_timeout: Duration::from_millis(300),
            retry_pause: Duration::from_millis(200),
        },
    )
    .expect("the client is set up");
    let mut watch = client.watch(&archive);
    let first = watch.next().await.expect("the watch delivers a view");
    assert!(
        matches!(first, Ok(WatchEvent::Snapshot { .. })),
        "got {first:?}"
    );

    // Nothing changes for a while, during which the node says it is there, at least
    // once. That is an answer of the cluster, and one that says nothing of the gap that
    // follows: the gap is judged on what is answered during it.
    let quiet = tokio::time::timeout(Duration::from_millis(2500), watch.next()).await;
    assert!(
        quiet.is_err(),
        "nothing changes while the name is left alone, got {quiet:?}"
    );

    // The node that served the view is gone. From then on the watch reaches a node of
    // another cluster alone: the gap is judged on what was answered during it, and not
    // on the node that answered before it.
    expected.stop_voter(1).await;
    let second = watch.next().await;
    assert!(
        matches!(second, Some(Ok(WatchEvent::Interrupted(_)))),
        "the lost view is reported, got {second:?}"
    );
    assert_eq!(
        watch.next().await,
        Some(Err(ClientError::ClusterMismatch {
            expected: expected.id,
            served: other.id
        }))
    );
}

#[tokio::test]
async fn a_watch_that_also_reached_its_own_cluster_does_not_blame_another() {
    let mut expected = Cluster::start(3, WINDOW, Mode::Embedded).await;
    let mut other = Cluster::prepare_as(1, WINDOW, Mode::Embedded, &expected);
    other.start_every_voter().await;
    other.await_listeners().await;
    let trust: Vec<rgproc::tls::CertFingerprint> = expected
        .node_trust
        .fingerprints()
        .chain(other.node_trust.fingerprints())
        .copied()
        .collect();
    let elsewhere = other.voter(1).client_addr().to_owned();

    // Two of the three voters are gone. The leader that is left serves the cluster, and
    // has no quorum to read through: it says so after a second. The watch asks it and a
    // node of another cluster in turn, and gives up after four.
    let leader = expected.await_leader().await;
    for voter in 1..=3 {
        if voter != leader.get() {
            expected.stop_voter(voter).await;
        }
    }
    let client = DirectoryClient::connect_with_timings(
        expected.id,
        [
            elsewhere,
            expected.voter(leader.get()).client_addr().to_owned(),
        ],
        expected
            .principals()
            .tls(Who::Observer, &TlsTrust::of(trust)),
        ClientTimings {
            attempt_timeout: Duration::from_millis(2500),
            operation_timeout: Duration::from_secs(4),
            retry_pause: Duration::from_millis(50),
        },
    )
    .expect("the client is set up");

    // A node of the cluster answered between two nodes of another one, if only to say
    // it has no view: the other two are not every seed in a row. The watch ends when
    // the time for a view ran out, with what a node of the cluster said.
    let mut watch = client.watch(&name("example.archive.writer"));
    let told = watch
        .next()
        .await
        .expect("the watch ends")
        .expect_err("no node has a view");
    assert!(
        matches!(told, ClientError::Unavailable(_)),
        "the watch ends with what a node of the cluster said, got {told:?}"
    );
}
