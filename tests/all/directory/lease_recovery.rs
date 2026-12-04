use std::time::Duration;

use rgproc::client::LostReason;
use rgproc::id::BootId;
use rgproc::id::NodeId;
use rgproc::resource::Claim;
use rgproc::resource::Offer;

use crate::support::Cluster;
use crate::support::Mode;
use crate::support::ReplyBlackhole;
use crate::support::Who;
use crate::support::await_condition;
use crate::support::name;

#[tokio::test]
async fn a_learner_that_installed_a_snapshot_reclaims_idle_leases_when_promoted() {
    let window = Duration::from_secs(2);
    let mut cluster = Cluster::prepare(2, window, Mode::Embedded);
    for voter in &mut cluster.voters {
        voter.config.raft.snapshot_after_logs = 5;
        voter.config.raft.logs_kept_with_snapshot = 0;
    }
    cluster.start_every_voter().await;
    let current = cluster.voter(2).data_dir().join("sm/CURRENT");
    let original = std::fs::read_to_string(&current).unwrap();
    cluster.form_with(cluster.endpoints_of(&[1])).await;
    let first = cluster.client_of(Who::Writer, 1);
    for round in 0..8 {
        let resource = name(&format!("review.compaction.{round}"));
        let held = first
            .register(BootId::mint(), [Claim::exclusive(&resource)])
            .await
            .unwrap();
        held.close().await.unwrap();
    }

    let admin = cluster.client(Who::Admin).admin();
    admin
        .add_learner(cluster.voter(2).endpoint())
        .await
        .unwrap();
    assert_ne!(
        std::fs::read_to_string(&current).unwrap(),
        original,
        "the previously empty learner must have installed a checkpoint"
    );
    admin
        .change_voters([NodeId::new(1), NodeId::new(2)])
        .await
        .unwrap();
    admin.change_voters([NodeId::new(2)]).await.unwrap();
    cluster.stop_voter(1).await;
    assert_eq!(cluster.await_leader().await, NodeId::new(2));

    let proxy = ReplyBlackhole::start(cluster.voter(2).client_addr());
    let holder = cluster.client_with_seeds(Who::Writer, [proxy.address.clone()]);
    let observer = cluster.client_of(Who::Observer, 2);
    let resource = name("review.leased");
    let registration = holder
        .register(BootId::mint(), [Claim::exclusive(&resource)])
        .await
        .unwrap();
    registration
        .ready([Offer::resource(&resource)])
        .await
        .unwrap();
    proxy.hold_requests_from(1);
    proxy.discard_every_reply();
    let lost = tokio::time::timeout(window * 2, registration.ownership().lost())
        .await
        .expect("the disconnected writer quits local admission");
    assert_eq!(lost, LostReason::LeaseExpired);
    await_condition(
        "the promoted learner reclaims the idle name",
        window * 3,
        || async { matches!(observer.whereis(&resource).await, Ok(None)) },
    )
    .await;
}
