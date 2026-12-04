//! Draining and closing a session: the session takes no new work from the moment its
//! holder asks, before the directory hears of it, and a close is decided by the
//! directory or by nobody.

use std::future::Future;
use std::future::poll_fn;
use std::task::Poll;
use std::time::Duration;
use std::time::Instant;

use rgproc::client::ClientError;
use rgproc::client::ClientTimings;
use rgproc::client::LostReason;
use rgproc::id::BootId;
use rgproc::registration::CommandReceipt;
use rgproc::resource::Claim;
use rgproc::resource::Offer;
use rgproc::resource::ResourceName;
use rgproc::server::state_machine::CommandReply;
use rgproc::server::state_machine::MemberPhase;

use crate::support::Cluster;
use crate::support::Mode;
use crate::support::ReplyBlackhole;
use crate::support::Who;
use crate::support::await_condition;
use crate::support::name;

/// A lease long enough that a holder outlives a directory that stops for a moment.
const LONG_WINDOW: Duration = Duration::from_secs(30);

const WINDOW: Duration = Duration::from_secs(5);

/// Longer than the gate of a let-go registration may stay open: one attempt of a
/// request the client gives this long, so a close that is not answered is given this
/// long by the client and cut shorter by nothing of the client's; the lease may end
/// the session under it.
const LONG_ASK: Duration = Duration::from_secs(30);

/// Room for a leader change on a loaded machine.
const SOON: Duration = Duration::from_secs(20);

/// A holder that knows the leader alone and waits as `timings` says.
async fn holder_of_the_leader_alone(
    cluster: &Cluster,
    leader: u64,
    archive: &ResourceName,
    timings: ClientTimings,
) -> rgproc::registration::Registration {
    cluster
        .client_timed(
            Who::Writer,
            [cluster.voter(leader).client_addr().to_owned()],
            timings,
        )
        .register(BootId::mint(), [Claim::exclusive(archive)])
        .await
        .expect("the holder claims the name")
}

/// Stop the leader, and wait until one of the two voters left leads. The holder, which
/// knows the leader alone, reaches no node of the directory from then on.
async fn take_the_leader_away(cluster: &mut Cluster, leader: u64) {
    cluster.stop_voter(leader).await;
    cluster.await_leader().await;
}

async fn bring_the_leader_back(cluster: &mut Cluster, leader: u64) {
    cluster.start_voter(leader).await;
    cluster.await_listeners().await;
}

/// The phase of `archive` at its one member, as a voter last saw it.
async fn phase_of(cluster: &Cluster, archive: &ResourceName) -> MemberPhase {
    cluster
        .client(Who::Observer)
        .inspect_name(archive)
        .await
        .unwrap()
        .view
        .names[0]
        .members[0]
        .phase
}

/// A lease whose renewals come every four seconds.
const RENEWING: Duration = Duration::from_secs(20);

#[tokio::test]
async fn a_close_under_way_is_not_overtaken_by_a_renew() {
    let cluster = Cluster::start(3, RENEWING, Mode::Embedded).await;
    let archive = name("example.archive.writer");

    // The holder reaches the leader through a proxy, and renews every four seconds
    // from now on.
    let leader = cluster.await_leader().await;
    let proxy = ReplyBlackhole::start(cluster.voter(leader.get()).client_addr());
    let renewed_from = tokio::time::Instant::now();
    let holder = cluster
        .client_with_seeds(Who::Writer, [proxy.address.clone()])
        .register(BootId::mint(), [Claim::exclusive(&archive)])
        .await
        .expect("the holder claims the name");
    holder.ready([Offer::resource(&archive)]).await.unwrap();
    let ownership = holder.ownership();

    // A second before a renew falls due, the holder closes. The reply to its `Close` is
    // held back, so the close is under way, and the directory has applied it, when the
    // renew falls due.
    let renew_every = RENEWING / 5;
    tokio::time::sleep_until(renewed_from + renew_every - Duration::from_secs(1)).await;
    proxy.hold_next_reply();
    let closing = tokio::spawn({
        let holder = holder.clone();
        async move { holder.close().await }
    });

    // From the moment the holder asks to close, the session is over for it: nothing is
    // admitted, while the close is still under way.
    await_condition(
        "the session is over for the holder",
        Duration::from_secs(4),
        || async { ownership.loss() == Some(LostReason::Closed) },
    )
    .await;
    assert_eq!(
        ownership.admit(),
        Err(ClientError::Lost(LostReason::Closed))
    );
    assert!(
        !closing.is_finished(),
        "the reply to the close is held back"
    );

    // No renew is sent past the close. The holder learns that it closed, not that the
    // directory took its session away.
    let closed = closing
        .await
        .expect("the caller of close is not lost")
        .expect("the holder closes");
    assert_eq!(closed.reply, CommandReply::Closed);
    assert_eq!(ownership.lost().await, LostReason::Closed);
    assert_eq!(
        cluster
            .client(Who::Observer)
            .whereis(&archive)
            .await
            .unwrap(),
        None
    );
}
#[tokio::test]
async fn a_drain_stops_admission_at_once_and_one_no_node_took_changes_nothing() {
    let mut cluster = Cluster::start(3, LONG_WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");
    let leader = cluster.await_leader().await;
    let holder = holder_of_the_leader_alone(
        &cluster,
        leader.get(),
        &archive,
        ClientTimings {
            attempt_timeout: Duration::from_millis(300),
            operation_timeout: Duration::from_millis(600),
            retry_pause: Duration::from_millis(50),
        },
    )
    .await;
    holder.ready([Offer::resource(&archive)]).await.unwrap();
    let ownership = holder.ownership();
    let observer = cluster.client(Who::Observer);

    // The holder reaches no node of the directory, and asks to drain. From the moment
    // it asks, before anything is sent, the session takes no new work. Nobody at the
    // directory knows: it still routes the name to the holder, as it was.
    take_the_leader_away(&mut cluster, leader.get()).await;
    let mut draining = Box::pin(holder.drain());
    let polled = poll_fn(|cx| Poll::Ready(draining.as_mut().poll(cx))).await;
    assert!(polled.is_pending(), "no node could answer the drain");
    assert_eq!(ownership.admit(), Err(ClientError::Draining));
    assert_eq!(
        ownership.loss(),
        None,
        "a session asked to drain lost nothing"
    );
    assert_eq!(phase_of(&cluster, &archive).await, MemberPhase::Ready);

    // A drain that no node takes is no drain: the holder is told so, the session admits
    // again, and it has still lost nothing.
    let refused = draining.await.expect_err("no node takes the drain");
    assert!(
        matches!(refused, ClientError::Unavailable(_)),
        "the holder is told that no node was reached, got {refused:?}"
    );
    assert_eq!(ownership.admit(), Ok(()));
    assert_eq!(ownership.loss(), None);

    // The directory heard nothing of it, under no number: the name is still routed to
    // the holder, and its next command takes the number the drain would have had. Were
    // that number spent, every command after it would skip ahead and be refused.
    let located = observer.whereis(&archive).await.unwrap();
    assert_eq!(
        located.expect("the name is routed").session,
        holder.session()
    );
    bring_the_leader_back(&mut cluster, leader.get()).await;
    assert_eq!(
        holder.suspend([archive.clone()]).await.unwrap().reply,
        CommandReply::Suspended
    );
    assert_eq!(
        holder
            .ready([Offer::resource(&archive)])
            .await
            .unwrap()
            .reply,
        CommandReply::Ready
    );
    assert_eq!(ownership.admit(), Ok(()));
}

/// A command of the session whose caller waits for its receipt, whatever comes of it.
type Command<'a> =
    std::pin::Pin<Box<dyn Future<Output = Result<CommandReceipt, ClientError>> + Send + 'a>>;

/// How many commands may wait for the driver at once, and one more: that one waits
/// for room, and so does anything asked of the driver after it.
const ONE_MORE_THAN_THE_QUEUE: usize = 33;

#[tokio::test]
async fn a_drain_given_up_before_the_driver_had_room_for_it_opens_the_gate_again() {
    let cluster = Cluster::start(3, LONG_WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");
    let holder = cluster
        .client(Who::Writer)
        .register(BootId::mint(), [Claim::exclusive(&archive)])
        .await
        .expect("the holder claims the name");
    holder.ready([Offer::resource(&archive)]).await.unwrap();
    let ownership = holder.ownership();

    // The queue of the driver is filled, and one command more waits for room. Each is
    // polled once and none is answered yet: this runtime runs one task at a time, and
    // nothing yields in between.
    let mut waiting: Vec<Command<'_>> = (0..ONE_MORE_THAN_THE_QUEUE)
        .map(|_| Box::pin(holder.ready([Offer::resource(&archive)])) as Command)
        .collect();
    for command in &mut waiting {
        let polled = poll_fn(|cx| Poll::Ready(command.as_mut().poll(cx))).await;
        assert!(polled.is_pending(), "no command is answered yet");
    }

    // The holder asks to drain, and gives up before the driver had room for it. From the
    // moment it asks the session takes no new work, and the directory will hear of no
    // drain: what is left is a gate draining for a drain that never comes.
    let mut draining = Box::pin(holder.drain());
    let polled = poll_fn(|cx| Poll::Ready(draining.as_mut().poll(cx))).await;
    assert!(
        polled.is_pending(),
        "the driver has no room for the drain yet"
    );
    assert_eq!(ownership.admit(), Err(ClientError::Draining));
    drop(draining);

    // The driver is told of the ask that was taken back. Nothing is left to decide, so
    // the gate opens again by itself, and the session lost nothing: it goes on taking
    // work, and the directory never heard of a drain.
    await_condition(
        "the gate opens again once the drain asked for was given up",
        Duration::from_secs(4),
        || async { ownership.admit() == Ok(()) },
    )
    .await;
    assert_eq!(ownership.loss(), None);

    // The commands that waited are answered in their turn, and the name is as ready as
    // it was.
    for command in waiting {
        let answered = tokio::time::timeout(Duration::from_secs(10), command)
            .await
            .expect("every command that waited is answered");
        assert_eq!(answered.unwrap().reply, CommandReply::Ready);
    }
    assert_eq!(phase_of(&cluster, &archive).await, MemberPhase::Ready);
    assert_eq!(ownership.admit(), Ok(()));
}

#[tokio::test]
async fn a_close_ends_the_session_here_before_the_directory_hears_of_it() {
    let mut cluster = Cluster::start(3, LONG_WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");
    let leader = cluster.await_leader().await;
    let holder = holder_of_the_leader_alone(
        &cluster,
        leader.get(),
        &archive,
        ClientTimings {
            attempt_timeout: LONG_ASK,
            operation_timeout: LONG_ASK,
            retry_pause: Duration::from_millis(50),
        },
    )
    .await;
    holder.ready([Offer::resource(&archive)]).await.unwrap();
    let ownership = holder.ownership();
    let observer = cluster.client(Who::Observer);

    // The holder reaches no node of the directory, and closes. From that moment the
    // session is over for the holder, whatever the directory will come to make of it:
    // nothing is admitted, and a watcher of the ownership sees the session closed.
    take_the_leader_away(&mut cluster, leader.get()).await;
    let closing = tokio::spawn({
        let holder = holder.clone();
        async move { holder.close().await }
    });
    assert_eq!(ownership.lost().await, LostReason::Closed);
    assert_eq!(
        ownership.admit(),
        Err(ClientError::Lost(LostReason::Closed))
    );
    assert!(!closing.is_finished(), "no node could take the close yet");
    assert_eq!(phase_of(&cluster, &archive).await, MemberPhase::Ready);

    // The directory is reached again. The close is decided by it and by nobody else:
    // the caller waits for that, and is not told that the outcome is unknown.
    bring_the_leader_back(&mut cluster, leader.get()).await;
    let closed = closing
        .await
        .expect("the caller of the close is not lost")
        .expect("the holder closes");
    assert_eq!(closed.reply, CommandReply::Closed);
    await_condition("the name is released", SOON, || {
        let observer = observer.clone();
        let archive = archive.clone();
        async move { observer.whereis(&archive).await.unwrap().is_none() }
    })
    .await;
}
#[tokio::test]
async fn a_close_no_node_can_take_ends_with_the_lease() {
    let mut cluster = Cluster::start(3, WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");
    let leader = cluster.await_leader().await;
    let holder = holder_of_the_leader_alone(
        &cluster,
        leader.get(),
        &archive,
        ClientTimings {
            attempt_timeout: LONG_ASK,
            operation_timeout: LONG_ASK,
            retry_pause: Duration::from_millis(50),
        },
    )
    .await;
    holder.ready([Offer::resource(&archive)]).await.unwrap();
    let ownership = holder.ownership();

    // No node can take the close, and no renew is sent past it: the session ends with
    // the lease. That is what the caller hears, and in that time, and not that the
    // outcome is unknown, which nobody could settle: the registration is gone.
    take_the_leader_away(&mut cluster, leader.get()).await;
    let begun = Instant::now();
    let told = holder.close().await.expect_err("no node takes the close");
    assert_eq!(told, ClientError::Lost(LostReason::LeaseExpired));
    assert!(
        begun.elapsed() < Duration::from_secs(10),
        "the caller waited {:?} to hear how the session ended",
        begun.elapsed()
    );

    // For the process the session was over from the moment the holder asked to close.
    assert_eq!(ownership.loss(), Some(LostReason::Closed));
}

#[tokio::test]
async fn a_drain_that_comes_to_nothing_after_the_session_was_drained_opens_no_gate() {
    let mut cluster = Cluster::start(3, LONG_WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");
    let leader = cluster.await_leader().await;
    let holder = holder_of_the_leader_alone(
        &cluster,
        leader.get(),
        &archive,
        ClientTimings {
            attempt_timeout: Duration::from_millis(300),
            operation_timeout: Duration::from_millis(600),
            retry_pause: Duration::from_millis(50),
        },
    )
    .await;
    holder.ready([Offer::resource(&archive)]).await.unwrap();
    let ownership = holder.ownership();

    // The session is drained, and that is for good.
    assert_eq!(holder.drain().await.unwrap().reply, CommandReply::Drained);
    assert_eq!(ownership.admit(), Err(ClientError::Draining));

    // A second drain reaches no node. The holder is told so, and nothing changed: the
    // session is as drained as it was, and goes on taking no new work.
    take_the_leader_away(&mut cluster, leader.get()).await;
    let told = holder
        .drain()
        .await
        .expect_err("no node takes the second drain");
    assert!(
        matches!(told, ClientError::Unavailable(_)),
        "the holder is told that no node was reached, got {told:?}"
    );
    assert_eq!(
        ownership.admit(),
        Err(ClientError::Draining),
        "a drained session stays drained"
    );
    assert_eq!(ownership.loss(), None);
}
