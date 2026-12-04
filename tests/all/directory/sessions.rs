//! Sessions against a live directory: the lease, the local admission gate, takeover,
//! drain, close, and watching a name.

use std::time::Duration;

use futures::StreamExt;
use rgproc::client::ClientError;
use rgproc::client::LookupError;
use rgproc::client::LostReason;
use rgproc::client::WatchEvent;
use rgproc::id::BootId;
use rgproc::protocol::Authority;
use rgproc::protocol::UnavailableReason;
use rgproc::resource::Claim;
use rgproc::resource::GrantFence;
use rgproc::resource::Offer;
use rgproc::server::state_machine::MemberPhase;
use rgproc::server::state_machine::Rejection;

use crate::support::Cluster;
use crate::support::Mode;
use crate::support::ReplyBlackhole;
use crate::support::Who;
use crate::support::name;
use crate::support::register_ready;

/// A short lease window: the local gate closes within 600 ms, the directory reclaims
/// within a second.
const WINDOW: Duration = Duration::from_secs(1);

/// A window with room for a leader change, which a loaded machine makes slower.
const ROOMY: Duration = Duration::from_secs(2);

/// A window with room for a leader change and a log being purged, on a machine that
/// is loaded enough to hold a holder's renewal back: nothing in that test waits for
/// a lease to end, so the window costs nothing there.
const LOADED: Duration = Duration::from_secs(5);

/// The writing side of a resource outside the directory, as an archive store would be.
///
/// It activates the fence of the current holder and refuses a write that carries another
/// one. This is the downstream check that keeps an isolated holder from writing.
#[derive(Default)]
struct Downstream {
    active: Option<GrantFence>,
    accepted: Vec<GrantFence>,
}

impl Downstream {
    /// Activate the fence of a holder the directory granted.
    fn activate(&mut self, grant: &GrantFence) {
        // A fence never moves back: a later grant always carries a larger position.
        assert!(
            self.active
                .as_ref()
                .is_none_or(|active| active.index < grant.index),
            "a fence that moves back is not activated"
        );
        self.active = Some(grant.clone());
    }

    /// Write under `grant`. Refused when another holder is active.
    fn write(&mut self, grant: &GrantFence) -> Result<(), GrantFence> {
        match &self.active {
            Some(active) if active == grant => {
                self.accepted.push(grant.clone());
                Ok(())
            }
            Some(active) => Err(active.clone()),
            None => Err(grant.clone()),
        }
    }
}

/// Claim a name as the next holder, for as long as the directory still holds the
/// previous one.
async fn take_over(
    cluster: &Cluster,
    name: &rgproc::resource::ResourceName,
) -> rgproc::registration::Registration {
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        let claim = cluster
            .client(Who::Writer)
            .register(BootId::mint(), [Claim::exclusive(name)])
            .await;
        match claim {
            Ok(registration) => return registration,
            // The previous holder still holds the name: that is not an error of the
            // claim, only not its turn yet.
            Err(ClientError::Rejected(Rejection::NameInUse { .. })) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "the name is never released"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(error) => panic!("the claim fails for another reason: {error}"),
        }
    }
}

#[tokio::test]
async fn an_isolated_holder_stops_admitting_work_before_the_next_holder_is_granted() {
    let cluster = Cluster::start(3, WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");

    // The holder reaches the leader through one proxy, which the test cuts later.
    let leader = cluster.await_leader().await;
    let proxy = ReplyBlackhole::start(cluster.voter(leader.get()).client_addr());
    let holder = cluster
        .client_with_seeds(Who::Writer, [proxy.address.clone()])
        .register(BootId::mint(), [Claim::exclusive(&archive)])
        .await
        .expect("the holder claims the name");
    holder.ready([Offer::resource(&archive)]).await.unwrap();
    let old_grant = holder.grant(&archive).unwrap().clone();
    let mut downstream = Downstream::default();
    downstream.activate(&old_grant);

    // A renew is confirmed while the line is up.
    tokio::time::sleep(WINDOW).await;
    assert_eq!(holder.ownership().admit(), Ok(()));

    // The line goes dead. The holder learns it from its own clock, without the directory.
    proxy.discard_every_reply();
    let lost = tokio::time::timeout(WINDOW * 4, holder.ownership().lost())
        .await
        .expect("the local gate closes on its own");
    assert_eq!(lost, LostReason::LeaseExpired);
    // An observer created after the loss sees it too.
    assert_eq!(
        holder.ownership().lost().await,
        LostReason::LeaseExpired,
        "a late observer sees the terminal state"
    );
    assert_eq!(
        holder.ownership().admit(),
        Err(ClientError::Lost(LostReason::LeaseExpired))
    );
    // The isolated holder takes no new work: its command is refused before it is sent.
    assert!(matches!(
        holder.ready([Offer::resource(&archive)]).await,
        Err(ClientError::Lost(LostReason::LeaseExpired))
    ));

    // The directory reclaims the idle session and grants the next holder a newer fence.
    // Its window is longer than the one of the holder, so the grant comes later.
    let successor = take_over(&cluster, &archive).await;
    let new_grant = successor.grant(&archive).unwrap().clone();
    assert!(new_grant.index > old_grant.index);
    assert!(
        holder.ownership().admit().is_err(),
        "the old holder admits nothing once the new one is granted"
    );

    // The writing side activates the new fence. The old holder cannot write; the new one can.
    downstream.activate(&new_grant);
    assert_eq!(downstream.write(&old_grant), Err(new_grant.clone()));
    assert_eq!(downstream.write(&new_grant), Ok(()));
    assert_eq!(downstream.accepted, vec![new_grant.clone()]);

    // The old holder's release arrives late and cannot touch the grant of the successor.
    proxy.restore();
    assert!(matches!(holder.close().await, Err(ClientError::Lost(_))));
    successor.ready([Offer::resource(&archive)]).await.unwrap();
    let located = cluster
        .client(Who::Observer)
        .whereis(&archive)
        .await
        .unwrap()
        .expect("the successor is ready");
    assert_eq!(located.fence, new_grant);
}

#[tokio::test]
async fn a_leader_change_neither_moves_the_grant_nor_ends_the_ownership() {
    let mut cluster = Cluster::start(3, ROOMY, Mode::Embedded).await;
    let archive = name("example.archive.writer");
    let holder = register_ready(&cluster, Who::Writer, &archive).await;
    let grant = holder.grant(&archive).unwrap().clone();

    let leader = cluster.await_leader().await;
    cluster.stop_voter(leader.get()).await;
    let next = cluster.await_leader().await;
    assert_ne!(next, leader);

    let observer = cluster.client(Who::Observer);
    let located = observer
        .whereis(&archive)
        .await
        .unwrap()
        .expect("the holder is ready");
    assert_eq!(located.fence, grant, "a leader change keeps the grant");

    // The new leader gives the inherited session a full window: renews keep the
    // ownership alive past the window the holder had before the change.
    tokio::time::sleep(ROOMY + ROOMY / 2).await;
    assert_eq!(holder.ownership().loss(), None);
    assert_eq!(holder.ownership().admit(), Ok(()));
    holder
        .suspend([archive.clone()])
        .await
        .expect("the holder still commands the name");
    holder.ready([Offer::resource(&archive)]).await.unwrap();
    assert_eq!(
        observer.whereis(&archive).await.unwrap().unwrap().fence,
        grant
    );
}

#[tokio::test]
async fn drain_withdraws_routing_and_keeps_the_grant_until_close() {
    // The lease is not waited out here, only watched renewing: a window with room for
    // a loaded machine is what the session is given, and one whole window of it is
    // watched. Were the renewals to stop, the lease would end within that window.
    let cluster = Cluster::start(3, LOADED, Mode::Embedded).await;
    let archive = name("example.archive.writer");
    let holder = register_ready(&cluster, Who::Writer, &archive).await;
    let grant = holder.grant(&archive).unwrap().clone();
    let observer = cluster.client(Who::Observer);
    let ownership = holder.ownership();
    assert_eq!(ownership.admit(), Ok(()));

    holder.drain().await.expect("the holder drains");

    // Routing is gone, the grant stays, and the session keeps renewing. It takes no new
    // work from the moment it was drained, and has lost nothing.
    assert_eq!(observer.whereis(&archive).await.unwrap(), None);
    let held = observer.inspect_name(&archive).await.unwrap().view.names[0].members[0].clone();
    assert_eq!(held.phase, MemberPhase::Draining);
    assert_eq!(held.fence, grant);
    assert_eq!(ownership.admit(), Err(ClientError::Draining));
    tokio::time::sleep(LOADED).await;
    assert_eq!(
        holder.ownership().loss(),
        None,
        "a draining session keeps its lease"
    );
    assert_eq!(ownership.admit(), Err(ClientError::Draining));

    // Draining is one-way: no command makes the session routable again.
    assert_eq!(
        holder.ready([Offer::resource(&archive)]).await.unwrap_err(),
        ClientError::Rejected(Rejection::Draining)
    );
    // The refusal is final for that command, and nothing else changed.
    assert_eq!(holder.ownership().loss(), None);
    // Nobody else gets the name while the holder finishes its work in flight.
    let refused = cluster
        .client(Who::Writer)
        .register(BootId::mint(), [Claim::exclusive(&archive)])
        .await
        .unwrap_err();
    assert_eq!(
        refused,
        ClientError::Rejected(Rejection::NameInUse {
            name: archive.clone(),
            holder: holder.session()
        })
    );

    // Close releases every name, and the local gate ends with it.
    let ownership = holder.ownership();
    holder.close().await.expect("the holder closes");
    assert_eq!(ownership.lost().await, LostReason::Closed);
    assert!(
        observer
            .inspect_name(&archive)
            .await
            .unwrap()
            .view
            .names
            .is_empty()
    );
    let successor = take_over(&cluster, &archive).await;
    assert!(successor.grant(&archive).unwrap().index > grant.index);
}

#[tokio::test]
async fn a_watch_recovers_after_a_leader_change_with_a_snapshot_that_matches_a_strong_read() {
    let mut cluster = Cluster::prepare(3, LOADED, Mode::Embedded);
    // Compact early, so that the reconnect happens while the log is being purged.
    for voter in &mut cluster.voters {
        voter.config.raft.snapshot_after_logs = 5;
        voter.config.raft.logs_kept_with_snapshot = 5;
    }
    cluster.start_every_voter().await;
    cluster.form().await;
    let archive = name("example.archive.writer");
    let observer = cluster.client(Who::Observer);
    let mut watch = observer.watch(&archive);

    // The stream starts with a snapshot: the name does not exist.
    let WatchEvent::Snapshot {
        cluster: of,
        revision: mut last,
        name: None,
    } = watch.next().await.unwrap().unwrap()
    else {
        panic!("the first event is a snapshot of an absent name");
    };
    assert_eq!(of, cluster.id, "a view says which cluster it is of");

    // Every change arrives as a complete view at a later position. The last one shows
    // the ready holder with its grant.
    let holder = register_ready(&cluster, Who::Writer, &archive).await;
    let grant = holder.grant(&archive).unwrap().clone();
    loop {
        match watch.next().await.unwrap().unwrap() {
            WatchEvent::Changed {
                revision,
                name: Some(view),
                ..
            } => {
                assert!(revision.get() > last.get(), "revisions only move forward");
                last = revision;
                if view.members[0].phase == MemberPhase::Ready {
                    assert_eq!(view.members[0].fence, grant);
                    break;
                }
            }
            other => panic!("a change of the name follows the snapshot, got {other:?}"),
        }
    }

    // The leader stops. The view is interrupted first, and nothing is delivered until
    // a snapshot restores it.
    let leader = cluster.await_leader().await;
    cluster.stop_voter(leader.get()).await;
    match watch.next().await.unwrap().unwrap() {
        WatchEvent::Interrupted(_) => {}
        other => panic!("the interruption comes first, got {other:?}"),
    }

    // While the stream restores itself, the log moves past what the snapshots keep.
    for _ in 0..20 {
        holder.suspend([archive.clone()]).await.unwrap();
        holder.ready([Offer::resource(&archive)]).await.unwrap();
    }

    // The view comes back as one snapshot, once a leader is elected again. The election
    // takes longer than the quiet window that collects what follows.
    let restored = tokio::time::timeout(Duration::from_secs(10), watch.next())
        .await
        .expect("the stream restores its view")
        .expect("the stream stays open")
        .expect("the restored view is delivered");
    let mut events = Vec::new();
    let mut latest = match restored {
        WatchEvent::Snapshot { revision, name, .. } => {
            assert!(revision.get() > last.get(), "revisions only move forward");
            last = revision;
            name
        }
        other => panic!("a snapshot restores the view, got {other:?}"),
    };

    // What changed since then arrives as complete views, and then the stream is quiet.
    while let Ok(Some(event)) = tokio::time::timeout(Duration::from_millis(400), watch.next()).await
    {
        let event = event.unwrap();
        match &event {
            WatchEvent::Snapshot { revision, name, .. } => {
                assert!(revision.get() > last.get(), "revisions only move forward");
                last = *revision;
                latest = name.clone();
            }
            WatchEvent::Changed { revision, name, .. } => {
                assert!(revision.get() > last.get(), "revisions only move forward");
                last = *revision;
                latest = name.clone();
            }
            WatchEvent::Interrupted(_) => {}
        }
        events.push(event);
    }
    assert!(
        events
            .iter()
            .all(|event| !matches!(event, WatchEvent::Interrupted(_))),
        "the view stays continuous, got {events:?}"
    );

    // The last view the stream delivered is one the strong read agrees with.
    let strong = observer.inspect_name(&archive).await.unwrap();
    assert_eq!(strong.authority, Authority::Confirmed);
    assert_eq!(
        strong.view.names,
        vec![latest.expect("the name still exists")]
    );
}

#[tokio::test]
async fn an_unavailable_directory_an_absent_name_and_a_starting_instance_are_three_different_results()
 {
    let mut cluster = Cluster::start(3, WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");
    let absent = name("example.absent");
    let observer = cluster.client(Who::Observer);

    // An absent name is a successful empty result, and inspection shows nothing.
    assert_eq!(observer.whereis(&absent).await.unwrap(), None);
    assert!(
        observer
            .inspect_name(&absent)
            .await
            .unwrap()
            .view
            .names
            .is_empty()
    );

    // A name whose holder is still starting is also an empty result, but inspection
    // tells the two apart.
    let holder = cluster
        .client(Who::Writer)
        .register(BootId::mint(), [Claim::exclusive(&archive)])
        .await
        .expect("the name is claimed");
    assert_eq!(observer.whereis(&archive).await.unwrap(), None);
    let starting = observer.inspect_name(&archive).await.unwrap().view.names[0].members[0].clone();
    assert_eq!(starting.phase, MemberPhase::Starting);
    assert_eq!(starting.fence, *holder.grant(&archive).unwrap());

    // Without a quorum there is no authoritative answer at all: neither for a name
    // that exists nor for one that does not.
    let leader = cluster.await_leader().await;
    let others: Vec<_> = cluster
        .voters
        .iter()
        .filter(|voter| voter.id != leader)
        .map(|voter| voter.id.get())
        .collect();
    for voter in others {
        cluster.stop_voter(voter).await;
    }
    let alone = cluster.client_of(Who::Observer, leader.get());
    // The reason is the one the isolated leader gives, not a timeout of the client.
    assert_eq!(
        alone.whereis(&archive).await.unwrap_err(),
        LookupError::Unavailable(UnavailableReason::NoQuorum)
    );
    assert_eq!(
        alone.whereis(&absent).await.unwrap_err(),
        LookupError::Unavailable(UnavailableReason::NoQuorum)
    );
    // The directory as a whole is unreachable: no node can even be reached.
    cluster.stop_voter(leader.get()).await;
    let nobody = cluster.client(Who::Observer);
    assert_eq!(
        nobody.whereis(&archive).await.unwrap_err(),
        LookupError::Unavailable(UnavailableReason::Unreachable)
    );
    // The holder notices on its own clock that its lease ran out.
    let lost = tokio::time::timeout(WINDOW * 4, holder.ownership().lost())
        .await
        .expect("the holder loses its lease without the directory");
    assert_eq!(lost, LostReason::LeaseExpired);
}
