//! A registration nobody holds any more: its gate closes at once, and its session is
//! closed as well as the driver can.

use std::future::Future;
use std::future::poll_fn;
use std::task::Poll;
use std::time::Duration;

use rgproc::client::ClientError;
use rgproc::client::ClientTimings;
use rgproc::client::LostReason;
use rgproc::id::BootId;
use rgproc::id::CommandSeq;
use rgproc::resource::Claim;
use rgproc::resource::Offer;

use crate::support::Cluster;
use crate::support::Mode;
use crate::support::ReplyBlackhole;
use crate::support::Who;
use crate::support::await_condition;
use crate::support::name;

const WINDOW: Duration = Duration::from_secs(5);

/// A lease long enough that a holder outlives a directory that stops for a moment.
const LONG_WINDOW: Duration = Duration::from_secs(30);

/// Longer than the gate of a let-go registration may stay open: one attempt of a
/// request the client gives this long, so a close that is not answered is given this
/// long by the client and cut shorter by nothing of the client's; the lease may end
/// the session under it.
const LONG_ASK: Duration = Duration::from_secs(30);

/// Room for a leader change on a loaded machine.
const SOON: Duration = Duration::from_secs(20);

#[tokio::test]
async fn the_gate_of_a_registration_nobody_holds_closes_at_once() {
    let cluster = Cluster::start(3, WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");

    // The holder reaches the leader through a proxy alone, and gives each attempt of
    // its requests half a minute.
    let leader = cluster.await_leader().await;
    let proxy = ReplyBlackhole::start(cluster.voter(leader.get()).client_addr());
    let holder = cluster
        .client_timed(
            Who::Writer,
            [proxy.address.clone()],
            ClientTimings {
                attempt_timeout: LONG_ASK,
                operation_timeout: LONG_ASK,
                retry_pause: Duration::from_millis(50),
            },
        )
        .register(BootId::mint(), [Claim::exclusive(&archive)])
        .await
        .expect("the holder claims the name");
    holder.ready([Offer::resource(&archive)]).await.unwrap();
    let ownership = holder.ownership();
    assert_eq!(ownership.admit(), Ok(()));

    // The directory stops answering. Then the last handle of the registration goes:
    // whoever still keeps an ownership is told at once that nothing is admitted, and
    // not once the close is answered or given up: that would be half a minute.
    proxy.discard_every_reply();
    drop(holder);
    await_condition(
        "the gate of the registration closes",
        Duration::from_secs(4),
        || async { ownership.loss() == Some(LostReason::Closed) },
    )
    .await;
    assert_eq!(
        ownership.admit(),
        Err(ClientError::Lost(LostReason::Closed))
    );
    assert_eq!(ownership.lost().await, LostReason::Closed);
}

#[tokio::test]
async fn the_close_of_a_session_nobody_holds_follows_the_number_the_directory_expects() {
    let mut cluster = Cluster::start(3, LONG_WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");
    // The close of the holder asks slowly, two seconds between two attempts, and for
    // the time of an operation. It asks the voters in turn, the second one first, and
    // gives up once it has asked each of the three without reaching one: the voter that
    // comes back first is the third it asks, so a restart is borne up to that third
    // attempt, about four seconds, provided a leader is known by then.
    let holder = cluster
        .client_timed(
            Who::Writer,
            (1..=3).map(|voter| cluster.voter(voter).client_addr().to_owned()),
            ClientTimings {
                retry_pause: Duration::from_secs(2),
                ..ClientTimings::default()
            },
        )
        .register(BootId::mint(), [Claim::exclusive(&archive)])
        .await
        .expect("the holder claims the name");
    holder.ready([Offer::resource(&archive)]).await.unwrap();
    let ownership = holder.ownership();
    let observer = cluster.client(Who::Observer);
    let held = observer
        .whereis(&archive)
        .await
        .unwrap()
        .expect("the name is held and ready");
    assert_eq!(held.session, holder.session());

    // Every voter is gone: nobody leads and nobody takes the next change. The holder
    // asks for one, and the driver gives it its number and sends it, before the last
    // handle of the registration goes: the number is spent on a command no node ever
    // saw. It is asked for while no renew is due, a renew that is due being started in
    // the command's place. That the command is on its way is asked by its number: to
    // settle it is to wait for it, where a command not sent yet has no number to
    // settle under.
    for voter in 1..=3 {
        cluster.stop_voter(voter).await;
    }
    let mut asking = Box::pin(holder.ready([Offer::resource(&archive)]));
    let polled = poll_fn(|cx| Poll::Ready(asking.as_mut().poll(cx))).await;
    assert!(polled.is_pending());
    let third = CommandSeq::FIRST.next().next();
    await_condition("the command is on its way", SOON, || {
        let holder = &holder;
        async move {
            tokio::time::timeout(Duration::from_millis(20), holder.settle(third))
                .await
                .is_err()
        }
    })
    .await;
    drop(asking);
    drop(holder);
    assert_eq!(ownership.lost().await, LostReason::Closed);

    // The voters come back, and a leader is elected while the close keeps asking. The
    // close is sent under the number after the command nobody took, which skips ahead.
    // The directory says which number it expects, and the close follows: the session
    // is closed and the name is free, and does not wait for the lease to run out.
    for voter in 1..=3 {
        cluster.start_voter(voter).await;
    }
    await_condition("the name is released", SOON, || async {
        observer.whereis(&archive).await.unwrap().is_none()
    })
    .await;
}
