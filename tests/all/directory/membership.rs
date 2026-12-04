//! Changing the voters of a cluster: one joins as a learner that caught up before it
//! becomes a voter, and one leaves.

use std::time::Duration;
use std::time::Instant;

use rgproc::client::AdminError;
use rgproc::client::ClientError;
use rgproc::id::BootId;
use rgproc::id::NodeId;
use rgproc::protocol::AdminReply;
use rgproc::protocol::UnavailableReason;
use rgproc::resource::Claim;

use crate::support::Cluster;
use crate::support::Mode;
use crate::support::Who;
use crate::support::await_condition;
use crate::support::await_voters;
use crate::support::name;
use crate::support::node_ids;
use crate::support::register_ready;

const WINDOW: Duration = Duration::from_secs(10);
const SOON: Duration = Duration::from_secs(20);

#[tokio::test]
async fn a_voter_joins_as_a_learner_that_caught_up_before_it_counts_and_leaves_the_same_way() {
    // Three `gprocd` processes form the cluster. A fourth is prepared, with a volume of
    // its own, and is not a member.
    let mut cluster = Cluster::prepare(4, WINDOW, Mode::Processes);
    for voter in 1..=3 {
        cluster.start_voter(voter).await;
    }
    cluster.form_with(cluster.endpoints_of(&[1, 2, 3])).await;
    let leader = cluster.await_leader().await;
    let admin = cluster.client(Who::Admin).admin();
    let observer = cluster.client(Who::Observer);

    // A voter that was never added as a learner cannot be made one of the voters.
    let refused = admin
        .change_voters(node_ids(&[1, 2, 3, 4]))
        .await
        .unwrap_err();
    assert_eq!(
        refused,
        AdminError::Refused(AdminReply::NotALearner {
            voter: NodeId::new(4)
        })
    );

    // The voter starts on its empty volume. It is added as a learner, and the call
    // returns once it caught up with the leader.
    cluster.start_voter(4).await;
    cluster.await_listeners().await;
    let applied = cluster
        .status_of(leader.get())
        .await
        .unwrap()
        .applied
        .expect("the leader applied the configuration of the cluster");
    let added = admin.add_learner(cluster.voter(4).endpoint()).await;
    assert_eq!(added, Ok(NodeId::new(4)));
    await_condition("the learner caught up", SOON, || async {
        matches!(cluster.status_of(4).await, Some(status) if status.applied.is_some_and(|at| at >= applied))
    })
    .await;
    // It is no voter yet: the cluster is still made of the first three, whom forming it
    // again names.
    await_voters(&cluster, &[1, 2, 3, 4], &[1, 2, 3]).await;
    let formed_again = admin
        .bootstrap(cluster.lease, cluster.endpoints_of(&[1, 2, 3]))
        .await;
    assert_eq!(formed_again, Ok(node_ids(&[1, 2, 3])));

    // It becomes one of the voters: the cluster is no longer the one the first three
    // form, and saying so is refused.
    let changed = admin.change_voters(node_ids(&[1, 2, 3, 4])).await;
    assert_eq!(changed, Ok(node_ids(&[1, 2, 3, 4])));
    await_voters(&cluster, &[1, 2, 3, 4], &[1, 2, 3, 4]).await;
    let refused = admin
        .bootstrap(cluster.lease, cluster.endpoints_of(&[1, 2, 3]))
        .await
        .unwrap_err();
    assert_eq!(
        refused,
        AdminError::Refused(AdminReply::BootstrapConflict {
            voters: node_ids(&[1, 2, 3, 4])
        })
    );

    // It counts. With it and the first voter gone, the two left are no quorum of four,
    // and no grant is confirmed. Were the cluster still made of the first three, they
    // would be a quorum. That the refused grant took nothing is seen once the voters
    // are back: the name is still free.
    cluster.crash_voter(4);
    cluster.crash_voter(1);
    let brief = cluster.client_within(Who::Writer, Duration::from_secs(2));
    let archive = name("example.archive.writer");
    let refused = brief
        .register(BootId::mint(), [Claim::exclusive(&archive)])
        .await
        .unwrap_err();
    assert!(
        matches!(refused, ClientError::Unavailable(_)),
        "two of four voters confirm nothing, got {refused:?}"
    );

    // Back on their volumes, all four confirm a grant again.
    cluster.start_voter(1).await;
    cluster.start_voter(4).await;
    cluster.await_listeners().await;
    cluster.await_leader().await;
    let holder = register_ready(&cluster, Who::Writer, &archive).await;
    assert_eq!(
        observer.whereis(&archive).await.unwrap().unwrap().session,
        holder.session()
    );

    // It is taken out: the cluster is made of the first three again. It left altogether
    // and is not kept as a learner: making it a voter again takes adding it first.
    let changed = admin.change_voters(node_ids(&[1, 2, 3])).await;
    assert_eq!(changed, Ok(node_ids(&[1, 2, 3])));
    await_voters(&cluster, &[1, 2, 3], &[1, 2, 3]).await;
    let refused = admin
        .change_voters(node_ids(&[1, 2, 3, 4]))
        .await
        .expect_err("a voter that left is no learner");
    assert_eq!(
        refused,
        AdminError::Refused(AdminReply::NotALearner {
            voter: NodeId::new(4)
        })
    );

    // It no longer counts. With it and the first voter gone again, the two left are a
    // quorum of three and confirm a grant. They could not, were it still a voter.
    cluster.crash_voter(4);
    cluster.crash_voter(1);
    let next = name("example.archive.next");
    let holder = register_ready(&cluster, Who::Writer, &next).await;
    assert_eq!(
        observer.whereis(&next).await.unwrap().unwrap().session,
        holder.session()
    );
}

#[tokio::test]
async fn a_learner_that_does_not_catch_up_in_time_is_said_to_be_behind() {
    // Three `gprocd` processes form the cluster. A fourth voter is named at an address
    // nobody answers.
    let mut cluster = Cluster::prepare(4, WINDOW, Mode::Processes);
    for voter in 1..=3 {
        cluster.start_voter(voter).await;
    }
    cluster.form_with(cluster.endpoints_of(&[1, 2, 3])).await;
    cluster.await_leader().await;
    let reserved = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let nowhere = reserved.local_addr().unwrap().port();
    drop(reserved);
    let nowhere = rgproc::protocol::VoterEndpoint {
        node_id: NodeId::new(4),
        raft_addr: format!("127.0.0.1:{nowhere}"),
        client_addr: format!("127.0.0.1:{nowhere}"),
    };

    // The call waits for the learner only as long as the node gives it, and then says
    // what came of it: the voter is a learner that is behind, not one that caught up.
    // The client is left with its usual timings: a management client gives this one
    // request the time a node takes, or it would give up before the node answers.
    let admin = cluster.client(Who::Admin).admin();
    let begun = Instant::now();
    let refused = admin.add_learner(nowhere).await.unwrap_err();
    assert_eq!(
        refused,
        AdminError::Refused(AdminReply::LearnerBehind {
            voter: NodeId::new(4)
        })
    );
    assert!(
        begun.elapsed() < Duration::from_secs(30),
        "the call waited {:?} for a learner that does not answer",
        begun.elapsed()
    );

    // The cluster is still made of the first three: a learner is no voter.
    await_voters(&cluster, &[1, 2, 3], &[1, 2, 3]).await;
}

#[tokio::test]
async fn a_learner_is_not_said_to_be_added_while_the_cluster_cannot_commit_it() {
    // Three voters form the cluster, and a fourth is started to be its learner.
    let mut cluster = Cluster::prepare(4, WINDOW, Mode::Embedded);
    for voter in 1..=3 {
        cluster.start_voter(voter).await;
    }
    cluster.form_with(cluster.endpoints_of(&[1, 2, 3])).await;
    let leader = cluster.await_leader().await;
    cluster.start_voter(4).await;
    cluster.await_listeners().await;
    let admin = cluster.client(Who::Admin).admin();

    // Two voters are gone: the leader has no quorum to commit anything by. It writes
    // the entry that makes the fourth a learner, and the fourth takes it as it takes
    // the whole log, and none of that is committed. The fourth is no learner of the
    // cluster yet, and the leader does not say it is one: it gave the learner its time
    // and could not make it one, which is what the caller hears.
    for voter in 1..=3 {
        if voter != leader.get() {
            cluster.stop_voter(voter).await;
        }
    }
    let begun = Instant::now();
    let told = admin
        .add_learner(cluster.voter(4).endpoint())
        .await
        .expect_err("the cluster cannot commit the learner");
    assert_eq!(told, AdminError::Unavailable(UnavailableReason::Timeout));
    assert!(
        begun.elapsed() < Duration::from_secs(25),
        "the caller waited {:?} to hear what one node could not do in its whole time",
        begun.elapsed()
    );

    // With the voters back the entry is committed. The fourth is a learner that caught
    // up, and is made a voter.
    for voter in 1..=3 {
        if voter != leader.get() {
            cluster.start_voter(voter).await;
        }
    }
    cluster.await_listeners().await;
    cluster.await_leader().await;
    assert_eq!(
        admin.add_learner(cluster.voter(4).endpoint()).await,
        Ok(NodeId::new(4))
    );
    let changed = admin.change_voters(node_ids(&[1, 2, 3, 4])).await;
    assert_eq!(changed, Ok(node_ids(&[1, 2, 3, 4])));
    await_voters(&cluster, &[1, 2, 3, 4], &[1, 2, 3, 4]).await;

    // Asking again for a voter the cluster holds, now as a voter, is answered as
    // added: a procedure that is run again after a lost reply finds it so.
    assert_eq!(
        admin.add_learner(cluster.voter(4).endpoint()).await,
        Ok(NodeId::new(4))
    );
}
