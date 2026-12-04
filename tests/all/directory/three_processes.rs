//! Three `gprocd` processes, each on its own volume: what survives a killed leader, a
//! lost reply, a minority, a failing disk and an interrupted snapshot.

use std::cell::Cell;
use std::time::Duration;

use rgproc::client::ClientError;
use rgproc::client::LookupError;
use rgproc::id::BootId;
use rgproc::id::NodeId;
use rgproc::id::Revision;
use rgproc::protocol::Authority;
use rgproc::resource::Claim;
use rgproc::resource::Offer;
use rgproc::server::storage::FaultAction;
use rgproc::server::storage::FaultArm;
use rgproc::server::storage::FaultPoint;

use crate::support::Cluster;
use crate::support::Mode;
use crate::support::ReplyBlackhole;
use crate::support::Who;
use crate::support::await_condition;
use crate::support::name;
use crate::support::register_ready;

const WINDOW: Duration = Duration::from_secs(10);

/// A cluster of three `gprocd` processes on separate volumes.
async fn three_processes() -> Cluster {
    Cluster::start(3, WINDOW, Mode::Processes).await
}

#[tokio::test]
async fn killing_the_leader_keeps_the_holder_and_its_grant_readable_from_the_new_leader() {
    let mut cluster = three_processes().await;
    let archive = name("example.archive.writer");
    let holder = register_ready(&cluster, Who::Writer, &archive).await;
    let grant = holder.grant(&archive).unwrap().clone();

    // The holder keeps its grant through the change of leadership.
    let leader = cluster.await_leader().await;
    cluster.crash_voter(leader.get());
    let next = cluster.await_leader().await;
    assert_ne!(next, leader);

    let observer = cluster.client(Who::Observer);
    let located = observer
        .whereis(&archive)
        .await
        .unwrap()
        .expect("the holder is still ready");
    assert_eq!(located.session, holder.session());
    assert_eq!(located.fence, grant);
    let read = observer.inspect_name(&archive).await.unwrap();
    assert_eq!(read.authority, Authority::Confirmed);

    // The session of the holder lives on: it still commands the name through the new leader.
    holder.suspend([archive.clone()]).await.unwrap();
    assert_eq!(observer.whereis(&archive).await.unwrap(), None);
    holder.ready([Offer::resource(&archive)]).await.unwrap();
    assert_eq!(
        observer.whereis(&archive).await.unwrap().unwrap().fence,
        grant
    );
}

#[tokio::test]
async fn a_lost_reply_is_answered_with_the_original_grant_under_the_same_command_identity() {
    let mut cluster = three_processes().await;
    let archive = name("example.archive.writer");

    // The client reaches the leader through a proxy that discards the reply to its
    // second request. The first is the `Open`, the second the `AcquireAll`.
    let leader = cluster.await_leader().await;
    let proxy = ReplyBlackhole::start(cluster.voter(leader.get()).client_addr());
    let others: Vec<String> = cluster
        .voters
        .iter()
        .filter(|voter| voter.id != leader)
        .map(|voter| voter.client_addr().to_owned())
        .collect();
    let mut seeds = vec![proxy.address.clone()];
    seeds.extend(others);
    let client = cluster.client_with_seeds(Who::Writer, seeds);
    proxy.discard_reply_to(2);

    let claimed = archive.clone();
    let claiming = tokio::spawn(async move {
        client
            .register(BootId::mint(), [Claim::exclusive(&claimed)])
            .await
    });

    // The first application happened: the directory shows the grant. Its reply is lost.
    let observer = cluster.client(Who::Observer);
    await_condition("the first application", Duration::from_secs(5), || async {
        matches!(
            observer.inspect_name(&archive).await,
            Ok(view) if !view.view.names.is_empty()
        )
    })
    .await;
    let first = observer.inspect_name(&archive).await.unwrap().view.names[0].members[0]
        .fence
        .clone();

    // The reply was lost for good: the holder is still waiting for it, and was not
    // answered in the meantime.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !claiming.is_finished(),
        "the holder was answered although the reply to its claim was held back"
    );

    // The leader that applied it dies before the client's resend. The resend carries the
    // same `(session, seq)`, so the new leader replays the stored reply.
    cluster.crash_voter(leader.get());
    let registration = claiming
        .await
        .unwrap()
        .expect("the claim settles under its identity");
    assert_eq!(*registration.grant(&archive).unwrap(), first);
    // Exactly one member exists: the resend was not applied a second time.
    let view = observer.inspect_name(&archive).await.unwrap().view;
    assert_eq!(view.names[0].members.len(), 1);
    assert_eq!(view.names[0].members[0].session, registration.session());
}

#[tokio::test]
async fn a_minority_cannot_confirm_a_new_grant() {
    let mut cluster = three_processes().await;
    let archive = name("example.archive.writer");

    // Two of three voters crash. The last one keeps its Raft node but has no quorum.
    let leader = cluster.await_leader().await;
    let others: Vec<_> = cluster
        .voters
        .iter()
        .filter(|voter| voter.id != leader)
        .map(|voter| voter.id.get())
        .collect();
    for voter in others {
        cluster.crash_voter(voter);
    }
    let alone = cluster.client_of(Who::Writer, leader.get());
    let observer = cluster.client_of(Who::Observer, leader.get());
    let applied_before = observer.status().await.unwrap().applied;

    let refused = alone
        .register(BootId::mint(), [Claim::exclusive(&archive)])
        .await
        .unwrap_err();
    assert!(
        matches!(refused, ClientError::Unavailable(_)),
        "a minority answers that it cannot confirm, got {refused:?}"
    );
    // Nothing was taken: no command was applied by the isolated voter.
    assert_eq!(observer.status().await.unwrap().applied, applied_before);
    // A lookup has no authoritative answer, while an inspection still shows the last
    // observation of the voter, marked stale.
    assert!(matches!(
        observer.whereis(&archive).await,
        Err(LookupError::Unavailable(_))
    ));
    let view = observer.inspect().await.unwrap();
    assert_eq!(view.authority, Authority::Stale);

    // With the quorum back, the name is still free: the unconfirmed grant never existed.
    cluster.start_every_voter().await;
    cluster.await_leader().await;
    let observer = cluster.client(Who::Observer);
    assert_eq!(observer.whereis(&archive).await.unwrap(), None);
    assert!(
        observer
            .inspect_name(&archive)
            .await
            .unwrap()
            .view
            .names
            .is_empty()
    );
    let registration = cluster
        .client(Who::Writer)
        .register(BootId::mint(), [Claim::exclusive(&archive)])
        .await
        .expect("the name is free");
    assert_eq!(registration.holds().len(), 1);
}

#[tokio::test]
async fn a_lost_reply_is_answered_from_the_stored_reply_after_the_whole_group_restarted() {
    whole_group_restart(Compaction::KeepsTheLog).await;
}

#[tokio::test]
async fn a_group_that_compacted_its_log_restarts_with_the_same_state_and_replies() {
    whole_group_restart(Compaction::SnapshotsEarly).await;
}

/// How the log of the group is kept before it is restarted.
#[derive(Clone, Copy)]
enum Compaction {
    /// As configured by default: nothing is purged while the test runs.
    KeepsTheLog,
    /// A snapshot is taken after every five logs, and the log is purged with it: the
    /// restart finds the log shorter than what was applied.
    SnapshotsEarly,
}

/// Claim a name whose reply is lost, restart every voter on its volume, and see that
/// the grant, the members and the reply of the first application are what they were.
async fn whole_group_restart(compaction: Compaction) {
    // A window long enough for the holder to outlive a restart of the directory.
    let window = Duration::from_secs(30);
    let mut cluster = Cluster::prepare(3, window, Mode::Processes);
    if let Compaction::SnapshotsEarly = compaction {
        for voter in &mut cluster.voters {
            voter.config.raft.snapshot_after_logs = 5;
            voter.config.raft.logs_kept_with_snapshot = 5;
        }
    }
    cluster.start_every_voter().await;
    cluster.form().await;
    let archive = name("example.archive.writer");

    // The holder reaches the leader through a proxy alone, which discards the reply to
    // its `AcquireAll`: the second request, after the `Open`.
    let leader = cluster.await_leader().await;
    let proxy = ReplyBlackhole::start(cluster.voter(leader.get()).client_addr());
    let client = cluster.client_with_seeds(Who::Writer, [proxy.address.clone()]);
    proxy.discard_reply_to(2);
    let claimed = archive.clone();
    let claiming = tokio::spawn(async move {
        client
            .register(BootId::mint(), [Claim::exclusive(&claimed)])
            .await
    });

    // The grant was applied once. From here on every reply is discarded, so the holder
    // keeps asking under the same command identity.
    let observer = cluster.client(Who::Observer);
    await_condition("the first application", Duration::from_secs(5), || async {
        matches!(
            observer.inspect_name(&archive).await,
            Ok(view) if !view.view.names.is_empty()
        )
    })
    .await;
    proxy.discard_every_reply();
    let first = observer.inspect_name(&archive).await.unwrap().view.names[0].members[0]
        .fence
        .clone();
    // The reply to the claim was lost, and none arrives any more: the holder is still
    // waiting, and was not answered in the meantime.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !claiming.is_finished(),
        "the holder was answered although the reply to its claim was held back"
    );

    // With snapshots taken early, the log is purged past what a snapshot keeps. The
    // holder of the claim asks no further, as every reply to it is discarded: another
    // session changes a name of its own back and forth, until thrice as many logs
    // as a snapshot waits for were applied since the grant on every voter.
    if let Compaction::SnapshotsEarly = compaction {
        let churn = name("example.archive.churn");
        let churning = register_ready(&cluster, Who::Admin, &churn).await;
        let past = Revision::new(first.index + 15);
        let routable = Cell::new(true);
        await_condition(
            "the log moved past what a snapshot keeps",
            Duration::from_secs(20),
            || async {
                if routable.get() {
                    churning.suspend([churn.clone()]).await.unwrap();
                } else {
                    churning.ready([Offer::resource(&churn)]).await.unwrap();
                }
                routable.set(!routable.get());
                for voter in 1..=3 {
                    match cluster.status_of(voter).await {
                        Some(status) if status.applied.is_some_and(|applied| applied >= past) => {}
                        _ => return false,
                    }
                }
                true
            },
        )
        .await;
    }

    // Every voter restarts on its volume, and comes back with the same state.
    for voter in 1..=3 {
        cluster.stop_voter(voter).await;
    }
    cluster.start_every_voter().await;
    cluster.await_leader().await;
    cluster.await_applied_everywhere(first.index).await;
    for voter in 1..=3 {
        let status = cluster.status_of(voter).await.unwrap();
        assert_eq!(
            status.voters,
            vec![NodeId::new(1), NodeId::new(2), NodeId::new(3)]
        );
    }

    // The reply that finally arrives is the one of the first application: the same
    // grant, and still exactly one member under the session of the holder.
    proxy.restore();
    let registration = claiming
        .await
        .unwrap()
        .expect("the claim settles under its identity");
    assert_eq!(*registration.grant(&archive).unwrap(), first);
    let view = observer.inspect_name(&archive).await.unwrap().view;
    assert_eq!(view.names[0].members.len(), 1);
    assert_eq!(view.names[0].members[0].session, registration.session());
    assert_eq!(view.names[0].members[0].fence, first);
}

#[tokio::test]
async fn a_failed_flush_of_the_first_membership_stops_the_voter_instead_of_reporting_success() {
    // The fault fires at the WAL flush of the very first append, which is the entry that
    // holds the initial membership.
    let mut cluster = Cluster::prepare(1, WINDOW, Mode::Processes);
    cluster.voters[0].config.faults =
        vec![FaultArm::new(FaultPoint::AppendFlush, FaultAction::Fail)];
    cluster.start_voter(1).await;
    cluster.await_listeners().await;

    let admin = cluster.client(Who::Admin);
    let voters = cluster.endpoints();
    let outcome = admin.admin().bootstrap(cluster.lease, voters).await;
    assert!(
        outcome.is_err(),
        "a flush that failed is not a formed cluster: {outcome:?}"
    );

    // The voter takes itself out of arbitration instead of serving on a state it cannot
    // prove to have persisted.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = cluster.voters[0].collect_exited() {
            break status;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the voter keeps running after a failed flush"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert!(!status.success(), "the voter ends with a failure");

    // The same volume starts again and forms the cluster: no half-formed state remains.
    cluster.voters[0].config.faults.clear();
    cluster.start_voter(1).await;
    cluster.form().await;
    let status = cluster.status_of(1).await.expect("the voter answers");
    assert!(status.is_leader);
    assert!(status.applied.is_some());
}

#[tokio::test]
async fn an_interrupted_snapshot_installation_recovers_into_the_state_the_cluster_committed() {
    let mut cluster = Cluster::prepare(3, WINDOW, Mode::Processes);
    // Snapshot early and keep little log, so a voter that was away needs a snapshot.
    for voter in &mut cluster.voters {
        voter.config.raft.snapshot_after_logs = 5;
        voter.config.raft.logs_kept_with_snapshot = 5;
    }
    cluster.start_every_voter().await;
    cluster.form().await;
    let archive = name("example.archive.writer");
    let holder = register_ready(&cluster, Who::Writer, &archive).await;
    let grant = holder.grant(&archive).unwrap().clone();
    let observer = cluster.client(Who::Observer);

    // One voter that does not lead crashes, and the log moves on past what it kept.
    let leader = cluster.await_leader().await;
    let away_id = if cluster.voters[0].id == leader { 2 } else { 1 };
    cluster.crash_voter(away_id);
    for _ in 0..20 {
        holder.suspend([archive.clone()]).await.unwrap();
        holder.ready([Offer::resource(&archive)]).await.unwrap();
    }

    // The voter comes back and receives the snapshot. It halts where the snapshot is
    // about to become current, and is killed there.
    cluster.voters[away_id as usize - 1].config.faults = vec![FaultArm::new(
        FaultPoint::SnapshotSwitchBefore,
        FaultAction::Halt,
    )];
    cluster.start_voter(away_id).await;
    let marker = cluster.voters[away_id as usize - 1]
        .data_dir()
        .join("faults")
        .join(format!(
            "fault-reached-{:?}",
            FaultPoint::SnapshotSwitchBefore
        ));
    await_condition(
        "the snapshot is about to be switched in",
        Duration::from_secs(20),
        || async { marker.exists() },
    )
    .await;
    cluster.crash_voter(away_id);

    // It comes back without the fault, takes the snapshot, and ends in the committed
    // state: the same holder with the same grant, which did not move back.
    cluster.voters[away_id as usize - 1].config.faults.clear();
    cluster.start_voter(away_id).await;
    cluster.await_leader().await;
    await_condition(
        "the returned voter catches up",
        Duration::from_secs(20),
        || async {
            let leaders = cluster.leaders().await;
            let Some(leader) = leaders.first() else {
                return false;
            };
            match (
                cluster.status_of(away_id).await,
                cluster.status_of(leader.get()).await,
            ) {
                (Some(behind), Some(leader)) => {
                    behind.applied.is_some() && behind.applied == leader.applied
                }
                _ => false,
            }
        },
    )
    .await;
    let located = observer
        .whereis(&archive)
        .await
        .unwrap()
        .expect("the holder is ready");
    assert_eq!(located.fence, grant);

    // The whole group restarts on its volumes. The holder, its grant and the applied
    // position are the same everywhere, and the session still commands the name.
    for voter in 1..=3 {
        cluster.stop_voter(voter).await;
    }
    cluster.start_every_voter().await;
    cluster.await_leader().await;
    // The applied position is the same everywhere. The cluster goes on applying
    // meanwhile, as the holder's session keeps renewing, so the three positions are
    // read together, and read again until they agree.
    await_condition(
        "every voter is at one applied position",
        Duration::from_secs(20),
        || {
            let cluster = &cluster;
            async move {
                let statuses =
                    futures::future::join_all((1..=3).map(|voter| cluster.status_of(voter))).await;
                let applied: Vec<_> = statuses
                    .iter()
                    .map(|status| status.as_ref().and_then(|status| status.applied))
                    .collect();
                applied.iter().all(|at| at.is_some() && *at == applied[0])
            }
        },
    )
    .await;
    // The membership every voter applied is the same three voters.
    for voter in 1..=3 {
        assert_eq!(
            cluster.status_of(voter).await.unwrap().voters,
            vec![NodeId::new(1), NodeId::new(2), NodeId::new(3)]
        );
    }
    let located = observer
        .whereis(&archive)
        .await
        .unwrap()
        .expect("the holder survived the restart");
    assert_eq!(located.fence, grant);
    holder
        .suspend([archive.clone()])
        .await
        .expect("the session survived the restart");
    assert_eq!(observer.whereis(&archive).await.unwrap(), None);
}
