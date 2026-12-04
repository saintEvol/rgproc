//! A watch over a line that goes quiet. A node says it is there whenever nothing
//! changed, so a stream that stays silent is a line that went dead: the watcher says so
//! and asks again, and does not wait on it forever.

use std::time::Duration;
use std::time::Instant;

use futures::StreamExt;

use rgproc::client::ClientTimings;
use rgproc::client::DirectoryClient;
use rgproc::client::WatchEvent;
use rgproc::id::BootId;
use rgproc::protocol::Interrupt;
use rgproc::protocol::WATCH_HEARTBEAT;
use rgproc::resource::Claim;
use rgproc::resource::Offer;

use crate::support::Cluster;
use crate::support::Mode;
use crate::support::ReplyBlackhole;
use crate::support::Who;
use crate::support::name;

const WINDOW: Duration = Duration::from_secs(5);

/// How long the watcher gives one node for one request.
const ASK: Duration = Duration::from_secs(1);

fn watcher(cluster: &Cluster, proxy: &ReplyBlackhole) -> DirectoryClient {
    cluster.client_timed(
        Who::Observer,
        [proxy.address.clone()],
        ClientTimings {
            attempt_timeout: ASK,
            operation_timeout: ASK,
            retry_pause: Duration::from_millis(50),
        },
    )
}

#[tokio::test]
async fn a_watch_whose_node_falls_silent_is_taken_for_broken_and_asks_again() {
    let cluster = Cluster::start(1, WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");
    let leader = cluster.await_leader().await;
    let proxy = ReplyBlackhole::start(cluster.voter(leader.get()).client_addr());
    let mut watch = watcher(&cluster, &proxy).watch(&archive);

    // The stream starts with a snapshot of the absent name, and the view says which
    // cluster it is of.
    let WatchEvent::Snapshot {
        cluster: of,
        name: None,
        ..
    } = watch.next().await.unwrap().unwrap()
    else {
        panic!("the first event is a snapshot of an absent name");
    };
    assert_eq!(of, cluster.id);

    // Nothing changes for longer than a node goes without a sign of life. The watcher
    // is told nothing of it: that the node is there is no event.
    assert!(
        tokio::time::timeout(WATCH_HEARTBEAT * 2, watch.next())
            .await
            .is_err(),
        "a quiet name is no event"
    );

    // Then nothing the node sends arrives any more, as over a connection that went dead
    // in one direction. The cut is made halfway between two heartbeats, so that the
    // last frame that did arrive is half a heartbeat old at most and at least: the
    // watcher says so three heartbeats after that frame, which is from two and a half
    // to three and a half heartbeats from now, and never later while the node is there.
    tokio::time::sleep(WATCH_HEARTBEAT / 2).await;
    proxy.discard_every_reply();
    let cut = Instant::now();
    let event = tokio::time::timeout(Duration::from_secs(10), watch.next())
        .await
        .expect("a stream that stays silent is not waited on forever")
        .expect("the stream stays open")
        .expect("the silence is told of");
    assert_eq!(event, WatchEvent::Interrupted(Interrupt::Disconnected));
    let silent = cut.elapsed();
    assert!(
        silent >= WATCH_HEARTBEAT * 2,
        "the node was not given its heartbeats to say it is there: {silent:?}"
    );
    assert!(
        silent < WATCH_HEARTBEAT * 5,
        "the watcher waited {silent:?} for a node that said nothing"
    );

    // The line carries again. A snapshot restores the view, and nothing more is made of
    // the gap.
    proxy.restore();
    let restored = tokio::time::timeout(ASK * 3, watch.next())
        .await
        .expect("the view is restored")
        .expect("the stream stays open")
        .expect("the restored view is delivered");
    assert!(matches!(restored, WatchEvent::Snapshot { name: None, .. }));
}

#[tokio::test]
async fn a_watch_counts_its_time_only_once_it_is_asked() {
    let cluster = Cluster::start(1, WINDOW, Mode::Embedded).await;
    let leader = cluster.await_leader().await;
    let proxy = ReplyBlackhole::start(cluster.voter(leader.get()).client_addr());
    let mut watch = watcher(&cluster, &proxy).watch(&name("example.absent"));

    // It sits for longer than one operation before anyone asks it for a view.
    tokio::time::sleep(ASK * 2).await;
    let first = watch.next().await.unwrap().unwrap();
    assert!(
        matches!(first, WatchEvent::Snapshot { name: None, .. }),
        "a watch that is asked late still gets its view, got {first:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_watch_view_uses_a_revision_at_or_after_its_visible_fence() {
    use rgproc::endpoint::{
        EndpointAddress, EndpointDescription, EndpointProtocol, EndpointSlot, EndpointSpec,
    };
    use rgproc::id::{EndpointId, Target};

    let cluster = Cluster::start(1, Duration::from_secs(90), Mode::Embedded).await;
    let directory = cluster.client(Who::Writer);
    let resource = name("review.watched");
    let boot = BootId::mint();
    let held = directory
        .register(boot, [Claim::exclusive(&resource)])
        .await
        .unwrap();
    let endpoint = |n| {
        EndpointSpec::new(
            EndpointSlot::parse(&format!("slot-{n}")).unwrap(),
            Target::new(boot, EndpointId::mint()),
            EndpointDescription::new(
                EndpointProtocol::parse("review").unwrap(),
                EndpointAddress::parse(&"x".repeat(4000)).unwrap(),
            ),
        )
    };
    let mut offer = Offer::resource(&resource);
    offer.endpoints = (0..16).map(endpoint).collect();
    held.ready([offer.clone()]).await.unwrap();

    let mut watch = cluster.client(Who::Observer).watch(&resource);
    let first = watch.next().await.unwrap().unwrap();
    assert!(matches!(first, WatchEvent::Snapshot { name: Some(_), .. }));
    // Let the slow consumer's stream queue contain old notifications.
    for _ in 0..100 {
        held.suspend([resource.clone()]).await.unwrap();
        held.ready([offer.clone()]).await.unwrap();
    }
    held.close().await.unwrap();
    let next = directory
        .register(BootId::mint(), [Claim::exclusive(&resource)])
        .await
        .unwrap();
    next.ready([Offer::resource(&resource)]).await.unwrap();
    let next_index = next.grant(&resource).unwrap().index();

    for _ in 0..300 {
        let event = tokio::time::timeout(Duration::from_secs(10), watch.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let WatchEvent::Changed {
            revision,
            name: Some(view),
            ..
        } = event
        {
            for member in view.members {
                let index = member.fence.index();
                assert!(
                    revision.get() >= index,
                    "the watch emitted revision {} for a view already containing the grant at {}",
                    revision.get(),
                    index,
                );
                if index == next_index {
                    return;
                }
            }
        }
    }
    panic!("the new holder never appeared in the watch");
}
