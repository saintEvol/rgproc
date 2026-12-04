//! Registering: what becomes of a registration whose reply to its `Open` was lost,
//! and of one made again for a start that is registered already.

use std::time::Duration;

use rgproc::client::ClientError;
use rgproc::client::ClientTimings;
use rgproc::client::LostReason;
use rgproc::id::BootId;
use rgproc::id::NodeId;
use rgproc::id::SessionId;
use rgproc::protocol::UnavailableReason;
use rgproc::resource::Claim;
use rgproc::resource::Offer;
use rgproc::server::state_machine::Rejection;

use crate::support::Cluster;
use crate::support::Mode;
use crate::support::ReplyBlackhole;
use crate::support::Who;
use crate::support::name;

const WINDOW: Duration = Duration::from_secs(5);

/// Register `boot` for `claims` through a proxy in front of `leader` that holds back
/// the first reply on every connection: the `Open` is applied, over and over as the
/// client sends it again, and never answered. The call comes to nothing with the
/// reason of a request that was sent and not answered in time: had no `Open` reached
/// the leader at all, a connection that failed, the reason would be `Unreachable`.
/// That the leader committed an `Open` is not said by the reason; what each test
/// asserts afterwards says it.
///
/// An attempt is made only with its whole time left, and none runs past the time of
/// the call: the call gives up between 4.2 and 4.6 seconds in, whatever the overhead
/// of the attempts and however many fit.
async fn lose_the_reply_of(
    cluster: &Cluster,
    leader: NodeId,
    boot: BootId,
    claims: impl IntoIterator<Item = Claim>,
) {
    let losing = ReplyBlackhole::start(cluster.voter(leader.get()).client_addr());
    losing.discard_reply_to(1);
    let first = cluster
        .client_timed(
            Who::Writer,
            [losing.address.clone()],
            ClientTimings {
                attempt_timeout: Duration::from_millis(400),
                operation_timeout: Duration::from_millis(4600),
                retry_pause: Duration::from_millis(50),
            },
        )
        .register(boot, claims)
        .await;
    assert!(
        matches!(
            first,
            Err(ClientError::Unavailable(UnavailableReason::Timeout))
        ),
        "the registration comes to nothing, its Open taken and never answered: {first:?}"
    );
}

#[tokio::test]
async fn a_registration_made_again_after_its_reply_was_lost_keeps_what_it_claims() {
    let cluster = Cluster::start(3, WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");
    let leader = cluster.await_leader().await;

    // The first registration comes to nothing, its reply lost every time.
    let boot = BootId::mint();
    lose_the_reply_of(&cluster, leader, boot, [Claim::exclusive(&archive)]).await;

    // The application registers again with the same start. The `Open` returns the
    // session that is already open and observes it anew, as a renew does: the session
    // is watched for a whole window from the moment the directory applied it. The
    // client counts from the first send of this call, a moment before.
    //
    // For that, the second `Open` is applied before the first window ends, five
    // seconds after the first `Open`: the call gives up at most 4.6 seconds in, which
    // leaves 400 ms for this `Open` to reach the leader and commit.
    let holder = cluster
        .client(Who::Writer)
        .register(boot, [Claim::exclusive(&archive)])
        .await
        .expect("the second registration claims the name");
    holder
        .ready([Offer::resource(&archive)])
        .await
        .expect("the name is reported ready");
    let ownership = holder.ownership();

    // Past the window that ran from the first `Open`, and past the first renew of the
    // client, a fifth of the window after its `Open`, the session is still held. Had
    // the window not started again, the leader would have proposed the reclaim at the
    // end of the first one, five seconds after the first `Open`, and it would have
    // been applied before that renew, which comes at 5.2 seconds at the earliest: the
    // client would have held the name locally while the directory released it, and
    // then heard `Revoked` from the renew.
    tokio::time::sleep(Duration::from_millis(2300)).await;
    assert_eq!(
        ownership.loss(),
        None,
        "the session was reclaimed while its holder was renewing it"
    );
    assert_eq!(ownership.admit(), Ok(()));
    let located = cluster
        .client(Who::Observer)
        .whereis(&archive)
        .await
        .unwrap()
        .expect("the name is still held");
    assert_eq!(located.session, holder.session());
}

#[tokio::test]
async fn a_session_whose_open_was_never_answered_is_reclaimed_a_window_after_the_last_open() {
    let cluster = Cluster::start(3, WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");
    let leader = cluster.await_leader().await;
    let observer = cluster.client(Who::Observer);

    // The registration comes to nothing and the application gives up on it: the claim
    // never left the client, for it follows the `Open`, so the session holds no name,
    // nothing renews it, and the application does not try again for a while.
    let boot = BootId::mint();
    lose_the_reply_of(&cluster, leader, boot, [Claim::exclusive(&archive)]).await;

    // Every `Open` that was applied observes the session anew, the last one included:
    // the leader watches the session for a window from that last `Open`, and reclaims
    // it there. That `Open` was applied at the start of the last attempt, 400 ms
    // before the call gave up at the least: a window after the call gave up is past
    // the reclaim by as much.
    tokio::time::sleep(WINDOW).await;
    let before = observer
        .status()
        .await
        .expect("the cluster answers")
        .applied
        .expect("the leader applied entries")
        .get();

    // The application registers again with the same start: the session it gets is a
    // new one, minted from a position after every entry by now. Were the first one
    // still open, the repeated `Open` would return it, under the id minted at its
    // first `Open`, before all the others.
    let holder = cluster
        .client(Who::Writer)
        .register(boot, [Claim::exclusive(&archive)])
        .await
        .expect("the registration opens a session and claims the name");
    assert!(
        holder.session() > SessionId::from_log_position(observer.cluster(), before),
        "the session is the one the lost registration opened: {}",
        holder.session()
    );
}

#[tokio::test]
async fn closing_a_registration_prevents_another_driver_from_admitting_on_its_session() {
    let cluster = Cluster::start(1, WINDOW, Mode::Embedded).await;
    let directory = cluster.client(Who::Writer);
    let archive = name("example.archive.writer");
    let boot = BootId::mint();
    let first = directory
        .register(boot, [Claim::exclusive(&archive)])
        .await
        .unwrap();
    let ownership = first.ownership();
    let session = first.session();

    // The first command is still the grant. Replaying it through an independent
    // client would start another driver if the SDK admitted the second registration.
    let second = cluster
        .client(Who::Writer)
        .register(boot, [Claim::exclusive(&archive)])
        .await;
    assert_eq!(second.unwrap_err(), ClientError::RegistrationInUse { boot });

    first.close().await.unwrap();
    let replacement = directory
        .register(BootId::mint(), [Claim::exclusive(&archive)])
        .await
        .unwrap();
    assert_ne!(replacement.session(), session);
    assert_eq!(
        ownership.admit(),
        Err(ClientError::Lost(LostReason::Closed))
    );
}

#[tokio::test]
async fn a_registration_made_again_for_a_live_start_and_refused_leaves_the_first_whole() {
    let cluster = Cluster::start(3, WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");
    let boot = BootId::mint();

    // A registration of the start holds the name, and reported it ready.
    let holder = cluster
        .client(Who::Writer)
        .register(boot, [Claim::exclusive(&archive)])
        .await
        .expect("the registration claims the name");
    holder
        .ready([Offer::resource(&archive)])
        .await
        .expect("the name is reported ready");

    // The application registers again for the same start. The local permit rejects
    // it before a second `Open` can affect the active session.
    let again = cluster
        .client(Who::Writer)
        .register(boot, [Claim::exclusive(&archive)])
        .await;
    assert_eq!(again.unwrap_err(), ClientError::RegistrationInUse { boot });

    // Past its next renew, the first registration still holds the name: the refused
    // one did not close the session under it.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let ownership = holder.ownership();
    assert_eq!(
        ownership.loss(),
        None,
        "the session was closed under its holder"
    );
    assert_eq!(ownership.admit(), Ok(()));
    let located = cluster
        .client(Who::Observer)
        .whereis(&archive)
        .await
        .unwrap()
        .expect("the name is still held");
    assert_eq!(located.session, holder.session());
}

#[tokio::test]
async fn a_start_whose_registration_was_refused_registers_again_once_the_name_is_free() {
    let cluster = Cluster::start(3, WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");
    let boot = BootId::mint();

    // Another holds the name: the registration of the start is refused for good, and
    // its session is closed with it. Left open, the session would keep the refusal
    // under the first number and answer the start with it again.
    let other = cluster
        .client(Who::Writer)
        .register(BootId::mint(), [Claim::exclusive(&archive)])
        .await
        .expect("the other claims the name");
    other
        .ready([Offer::resource(&archive)])
        .await
        .expect("the other reports the name ready");
    let refused = cluster
        .client(Who::Writer)
        .register(boot, [Claim::exclusive(&archive)])
        .await;
    assert!(
        matches!(
            refused,
            Err(ClientError::Rejected(Rejection::NameInUse { .. }))
        ),
        "the registration loses the name: {refused:?}"
    );

    // The other lets the name go. The same start registers again and gets the name:
    // a new session, a new arbitration.
    other
        .close()
        .await
        .expect("the other closes its registration");
    let holder = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let again = cluster
                .client(Who::Writer)
                .register(boot, [Claim::exclusive(&archive)])
                .await;
            if let Ok(holder) = again {
                return holder;
            }
            // The refused session is being closed: it answers with its refusal until it
            // is gone, or goes under the claim of this very try.
            assert!(
                matches!(
                    again,
                    Err(ClientError::Rejected(Rejection::NameInUse { .. }))
                        | Err(ClientError::Lost(LostReason::Revoked))
                        | Err(ClientError::RegistrationInUse { .. })
                ),
                "the start is refused otherwise than for the name: {again:?}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the start registers again once the name is free");
    holder
        .ready([Offer::resource(&archive)])
        .await
        .expect("the name is reported ready");
    let located = cluster
        .client(Who::Observer)
        .whereis(&archive)
        .await
        .unwrap()
        .expect("the name is held");
    assert_eq!(located.session, holder.session());
}
