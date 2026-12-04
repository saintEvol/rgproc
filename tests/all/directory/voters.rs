//! Changing the voters of a cluster: one entry for each voter that comes or goes,
//! taken from what the cluster committed, with a learner that has to be there and
//! caught up before it counts.

use std::time::Duration;

use rgproc::client::AdminError;
use rgproc::client::ClientError;
use rgproc::id::BootId;
use rgproc::id::NodeId;
use rgproc::protocol::AdminReply;
use rgproc::resource::Claim;

use crate::support::Cluster;
use crate::support::Mode;
use crate::support::ReplyBlackhole;
use crate::support::Who;
use crate::support::applied_of;
use crate::support::await_applied;
use crate::support::await_voters;
use crate::support::name;
use crate::support::node_ids;
use crate::support::register_ready;

const WINDOW: Duration = Duration::from_secs(10);
const SOON: Duration = Duration::from_secs(20);

#[tokio::test]
async fn a_change_of_several_voters_is_made_one_entry_for_each() {
    // Two voters form the cluster; three more are added as learners and caught up.
    let mut cluster = Cluster::prepare(5, WINDOW, Mode::Embedded);
    for voter in 1..=2 {
        cluster.start_voter(voter).await;
    }
    cluster.form_with(cluster.endpoints_of(&[1, 2])).await;
    cluster.await_leader().await;
    for voter in 3..=5 {
        cluster.start_voter(voter).await;
    }
    cluster.await_listeners().await;
    let admin = cluster.client(Who::Admin).admin();
    for learner in [3u64, 4, 5] {
        assert_eq!(
            admin.add_learner(cluster.voter(learner).endpoint()).await,
            Ok(NodeId::new(learner))
        );
    }

    // Three voters come at once, each as one entry that takes effect at once, after
    // one entry that changes nothing and tells which voters are there: four entries.
    // The cluster is never in a joint configuration. Replacing the set at once goes
    // through one, as two voters cannot out-vote three: two entries, three with the
    // one that changes nothing. What voter 2 applied counts the entries, once it
    // applied what any voter applied. A leader that changed in between adds one blank
    // entry, which is why the count is only bounded below.
    let before = applied_of(&cluster, 2).await;
    let every = node_ids(&[1, 2, 3, 4, 5]);
    assert_eq!(admin.change_voters(every.clone()).await, Ok(every.clone()));
    await_voters(&cluster, &[1, 2, 3, 4, 5], &[1, 2, 3, 4, 5]).await;
    await_applied(&cluster, &[1, 2, 3, 4, 5], 2).await;
    let added = applied_of(&cluster, 2).await - before;
    assert!(
        added >= 4,
        "three voters coming were made with {added} entries, where one at a time takes four"
    );

    // Asking for the same set again changes nothing.
    assert_eq!(admin.change_voters(every.clone()).await, Ok(every));

    // Three voters go at once, the leader among them: four entries again, one that
    // changes nothing and one for each voter that goes, counted by one that stays the
    // same way. Which of them leaves first is pinned by the unit tests of the
    // membership step, not here: a leader that leaves first keeps leading a moment
    // and may step down mid-call, and the new leader asks for an entry that changes
    // nothing again, so the count would be higher, not lower.
    let leader = cluster.await_leader().await;
    let staying: Vec<u64> = (1..=5)
        .filter(|voter| *voter != leader.get())
        .take(2)
        .collect();
    let staying_ids = node_ids(&staying);
    let before = applied_of(&cluster, staying[0]).await;
    assert_eq!(
        admin.change_voters(staying_ids.clone()).await,
        Ok(staying_ids.clone())
    );
    await_voters(&cluster, &staying, &staying).await;
    // The leader left. The voters that went got nothing after the entry that took
    // them out, so they can be ahead of those that stay only until those applied
    // it: reading them too cannot make the maximum unreachable.
    cluster.await_leader().await;
    await_applied(&cluster, &[1, 2, 3, 4, 5], staying[0]).await;
    let gone = applied_of(&cluster, staying[0]).await - before;
    assert!(
        gone >= 4,
        "three voters going were made with {gone} entries, where one at a time takes four"
    );
    let archive = name("example.archive.writer");
    register_ready(&cluster, Who::Writer, &archive).await;
}

#[tokio::test]
async fn a_shrink_while_voters_are_gone_takes_those_out_first() {
    // Five voters; two are gone. Three are left, which is exactly a quorum of five.
    let mut cluster = Cluster::prepare(5, WINDOW, Mode::Embedded);
    cluster.start_every_voter().await;
    cluster.form().await;
    cluster.await_leader().await;
    cluster.stop_voter(2).await;
    cluster.stop_voter(3).await;
    let leader = cluster.await_leader().await;

    // The leader stays, with one more of the three that are there. Three go at once:
    // the two that are gone, and one that is there. Were that one taken out first,
    // the two left could not commit without one that is gone, and the change would
    // stop halfway. The voters that are gone go first, whichever node leads.
    let staying: Vec<u64> = [1, 4, 5]
        .into_iter()
        .filter(|voter| *voter == leader.get() || *voter != 1)
        .take(2)
        .collect();
    assert_eq!(staying.len(), 2);
    let admin = cluster.client(Who::Admin).admin();
    let changed = tokio::time::timeout(
        Duration::from_secs(20),
        admin.change_voters(node_ids(&staying)),
    )
    .await
    .expect("the change does not wait for a voter that is gone");
    assert_eq!(changed, Ok(node_ids(&staying)));
    await_voters(&cluster, &staying, &staying).await;

    // The two left are a cluster that confirms a grant.
    register_ready(&cluster, Who::Writer, &name("example.archive.writer")).await;
}

#[tokio::test]
async fn a_change_whose_last_entry_cannot_commit_is_not_reported_as_made() {
    // Four voters. The second is reached for Raft through a proxy, which can cut it
    // off from the rest.
    let mut cluster = Cluster::prepare(4, WINDOW, Mode::Embedded);
    cluster.start_every_voter().await;
    cluster.await_listeners().await;
    let proxy = ReplyBlackhole::start(cluster.voter(2).raft_addr());
    let mut voters = cluster.endpoints_of(&[1, 2, 3, 4]);
    voters[1].raft_addr = proxy.address.clone();
    cluster.form_with(voters).await;
    // The voter that is cut off is not the leader: a leader is cut off from nobody.
    while cluster.await_leader().await.get() == 2 {
        cluster.stop_voter(2).await;
        cluster.start_voter(2).await;
        cluster.await_listeners().await;
    }
    let leader = cluster.await_leader().await;
    let staying: Vec<u64> = (1..=4)
        .filter(|voter| *voter == 2 || *voter == leader.get())
        .collect();
    assert_eq!(staying.len(), 2);
    let admin = cluster.client(Who::Admin).admin();

    // The second voter is cut off. The change leaves it and the leader, so its last
    // entry needs the voter that is cut off, and cannot commit. A change writes an
    // entry to learn which voters are there first, then takes the others out one by
    // one; the last of those entries is the one that waits.
    proxy.discard_every_reply();
    let first = tokio::spawn({
        let admin = admin.clone();
        let staying = node_ids(&staying);
        async move { admin.change_voters(staying).await }
    });
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        !first.is_finished(),
        "the change completed without the voter that is cut off"
    );

    // A second call with the same voters comes while that entry is uncommitted. The
    // leader appended it, which is not that the cluster committed it: the call is not
    // answered as made.
    let mut second = tokio::spawn({
        let admin = admin.clone();
        let staying = node_ids(&staying);
        async move { admin.change_voters(staying).await }
    });
    let answered = tokio::time::timeout(Duration::from_secs(2), &mut second).await;
    assert!(
        answered.is_err(),
        "a change that is not committed was reported as made: {answered:?}"
    );
    let _ = answered;

    // Nothing commits while that entry does not: the leader already appended it, which
    // is not that the cluster committed it.
    let brief = cluster.client_within(Who::Writer, Duration::from_secs(1));
    assert!(
        matches!(
            brief
                .register(
                    BootId::mint(),
                    [Claim::exclusive(&name("example.archive.writer"))]
                )
                .await,
            Err(ClientError::Unavailable(_))
        ),
        "something committed while the change could not"
    );

    // The voter is reached again: the entry commits, and both calls are answered.
    proxy.restore();
    let made = Ok(node_ids(&staying));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(30), first)
            .await
            .expect("the caller task is not lost")
            .expect("the first task is not lost"),
        made
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(30), second)
            .await
            .expect("the second call is answered")
            .expect("the second task is not lost"),
        made
    );
}

#[tokio::test]
async fn a_learner_that_stopped_is_not_made_a_voter() {
    // Three voters, and a fourth added as a learner that then stops.
    let mut cluster = Cluster::prepare(4, WINDOW, Mode::Embedded);
    for voter in 1..=3 {
        cluster.start_voter(voter).await;
    }
    cluster.form_with(cluster.endpoints_of(&[1, 2, 3])).await;
    cluster.await_leader().await;
    cluster.start_voter(4).await;
    cluster.await_listeners().await;
    let admin = cluster.client(Who::Admin).admin();
    assert_eq!(
        admin.add_learner(cluster.voter(4).endpoint()).await,
        Ok(NodeId::new(4))
    );
    cluster.stop_voter(4).await;

    // A voter the cluster would have to wait for is not made one, and nothing of the
    // change is begun.
    assert_eq!(
        admin.change_voters(node_ids(&[1, 2, 3, 4])).await,
        Err(AdminError::Refused(AdminReply::LearnerBehind {
            voter: NodeId::new(4)
        }))
    );
    await_voters(&cluster, &[1, 2, 3], &[1, 2, 3]).await;
}

#[tokio::test]
async fn a_learner_that_comes_back_while_the_change_waits_is_made_a_voter() {
    // Three voters, and a fourth added as a learner that then stops.
    let mut cluster = Cluster::prepare(4, WINDOW, Mode::Embedded);
    for voter in 1..=3 {
        cluster.start_voter(voter).await;
    }
    cluster.form_with(cluster.endpoints_of(&[1, 2, 3])).await;
    cluster.await_leader().await;
    cluster.start_voter(4).await;
    cluster.await_listeners().await;
    let admin = cluster.client(Who::Admin).admin();
    assert_eq!(
        admin.add_learner(cluster.voter(4).endpoint()).await,
        Ok(NodeId::new(4))
    );
    cluster.stop_voter(4).await;

    // The change is asked for while the learner is gone. A learner that is behind may
    // be a moment behind the entry that just committed, or gone: the leader gives it
    // time before it refuses, and does not refuse at once.
    let changing = tokio::spawn({
        let admin = admin.clone();
        async move { admin.change_voters(node_ids(&[1, 2, 3, 4])).await }
    });
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(
        !changing.is_finished(),
        "the change was decided while the learner was still gone"
    );

    // The learner comes back within that time, catches up, and is made a voter.
    cluster.start_voter(4).await;
    cluster.await_listeners().await;
    let changed = tokio::time::timeout(SOON, changing)
        .await
        .expect("the change is answered once the learner is back")
        .expect("the caller task is not lost");
    assert_eq!(changed, Ok(node_ids(&[1, 2, 3, 4])));
    await_voters(&cluster, &[1, 2, 3, 4], &[1, 2, 3, 4]).await;
}

#[tokio::test]
async fn a_change_asked_of_a_follower_is_made_by_the_leader() {
    let mut cluster = Cluster::prepare(3, WINDOW, Mode::Embedded);
    cluster.start_every_voter().await;
    cluster.form().await;
    let leader = cluster.await_leader().await;
    cluster.await_listeners().await;

    // The caller knows a follower alone. The follower leads nowhere: it names the
    // leader, which makes the change, the follower leaving, and answers.
    let follower = (1..=3)
        .find(|voter| *voter != leader.get())
        .expect("a follower");
    let admin = cluster
        .client_with_seeds(
            Who::Admin,
            [cluster.voter(follower).client_addr().to_owned()],
        )
        .admin();
    let staying: Vec<u64> = (1..=3).filter(|voter| *voter != follower).collect();
    assert_eq!(
        admin.change_voters(node_ids(&staying)).await,
        Ok(node_ids(&staying))
    );
    await_voters(&cluster, &staying, &staying).await;
}

#[tokio::test]
async fn a_learner_that_stopped_is_not_made_a_voter_by_a_node_of_its_own_process() {
    // Three `gprocd` processes form the cluster. A fourth is added as a learner, and
    // crashes. A node of its own process serves requests on a runtime of several
    // threads: what it heard of the voters may be read the moment after the entry that
    // tells committed, before it was written down. It is waited for all the same.
    let mut cluster = Cluster::prepare(4, WINDOW, Mode::Processes);
    for voter in 1..=3 {
        cluster.start_voter(voter).await;
    }
    cluster.form_with(cluster.endpoints_of(&[1, 2, 3])).await;
    cluster.await_leader().await;
    cluster.start_voter(4).await;
    cluster.await_listeners().await;
    let admin = cluster.client(Who::Admin).admin();
    assert_eq!(
        admin.add_learner(cluster.voter(4).endpoint()).await,
        Ok(NodeId::new(4))
    );
    cluster.crash_voter(4);

    // A voter the cluster would have to count is not made one, and nothing of the
    // change is begun.
    assert_eq!(
        admin.change_voters(node_ids(&[1, 2, 3, 4])).await,
        Err(AdminError::Refused(AdminReply::LearnerBehind {
            voter: NodeId::new(4)
        }))
    );
    await_voters(&cluster, &[1, 2, 3], &[1, 2, 3]).await;
}
