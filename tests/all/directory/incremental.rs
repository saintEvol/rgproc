use crate::support::{Cluster, Mode, Who, name};
use rgproc::client::ClientError;
use rgproc::id::BootId;
use rgproc::protocol::{Capability, Refusal};
use rgproc::resource::{Claim, Offer};
use std::time::Duration;

#[tokio::test]
async fn same_live_session_can_drop_every_name_and_reacquire_without_reopening_old_gates() {
    let cluster = Cluster::start(3, Duration::from_secs(5), Mode::Embedded).await;
    let client = cluster.client(Who::Writer);
    let a = name("cart.first");
    let b = name("cart.second");
    let live = client
        .register_dynamic(BootId::mint(), [Claim::exclusive(&a)])
        .await
        .unwrap();
    let first = live.grant(&a).await.unwrap();
    live.ready(first.hold(), Offer::resource(&a)).await.unwrap();
    let other = live.clone();
    let (one, two) = tokio::join!(
        live.claim(Claim::exclusive(&b)),
        other.claim(Claim::exclusive(&b))
    );
    let second = one.unwrap();
    let alias = two.unwrap();
    assert_eq!(second.hold(), alias.hold());
    live.ready(second.hold(), Offer::resource(&b))
        .await
        .unwrap();
    other.suspend(second.hold()).await.unwrap();
    assert!(client.whereis(&b).await.unwrap().is_none());
    second.admit().unwrap();
    other.release(second.hold()).await.unwrap();
    assert!(second.admit().is_err() && alias.admit().is_err());
    first.admit().unwrap();
    assert_eq!(
        client.whereis(&a).await.unwrap().unwrap().fence,
        first.hold().fence
    );
    live.release(first.hold()).await.unwrap();
    assert!(other.holds().await.is_empty());
    let next = other.claim(Claim::exclusive(&b)).await.unwrap();
    assert!(next.hold().fence.index() > second.hold().fence.index());
    assert!(live.release(second.hold()).await.is_err());
    assert!(
        live.ready(second.hold(), Offer::resource(&b))
            .await
            .is_err()
    );
    assert!(alias.admit().is_err());
    next.admit().unwrap();
    assert_eq!(
        live.claim(Claim::group_member(&a)).await.unwrap_err(),
        ClientError::Refused(Refusal::Forbidden {
            capability: Capability::Group
        })
    );
    live.ready(next.hold(), Offer::resource(&b)).await.unwrap();
    assert_eq!(
        client.whereis(&b).await.unwrap().unwrap().session,
        live.session()
    );
    live.close().await.unwrap();
    assert!(next.admit().is_err());
}

/// The leader can commit a command whose acknowledgement is lost. Cancelling
/// the caller after that point must not cancel the driver's local bookkeeping.
#[tokio::test]
async fn cancelled_client_and_lost_reply_do_not_strand_or_revive_a_grant() {
    use crate::support::ReplyBlackhole;
    use rgproc::client::ClientTimings;
    let cluster = Cluster::start(3, Duration::from_secs(20), Mode::Embedded).await;
    let leader = cluster.await_leader().await;
    let proxy = ReplyBlackhole::start(cluster.voter(leader.get()).client_addr());
    let client = cluster.client_timed(
        Who::Writer,
        [proxy.address.clone()],
        ClientTimings {
            attempt_timeout: Duration::from_millis(450),
            operation_timeout: Duration::from_millis(950),
            retry_pause: Duration::from_millis(50),
        },
    );
    let observer = cluster.client(Who::Observer);
    let a = name("cart.first");
    let b = name("cart.second");
    let live = client
        .register_dynamic(BootId::mint(), [Claim::exclusive(&a)])
        .await
        .unwrap();
    let first = live.grant(&a).await.unwrap();
    proxy.hold_next_reply();
    let other = live.clone();
    let claim = Claim::exclusive(&b);
    let waiter = tokio::spawn(async move { other.claim(claim).await });
    let remote = tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let view = observer.inspect_name(&b).await.unwrap();
            if let Some(item) = view.view.names.first() {
                break item.members[0].fence.clone();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    waiter.abort();
    let held = tokio::time::timeout(Duration::from_secs(4), live.grant(&b))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(held.hold().fence, remote);
    proxy.hold_next_reply();
    let other = live.clone();
    let hold = held.hold().clone();
    let waiter = tokio::spawn(async move { other.release(&hold).await });
    tokio::time::timeout(Duration::from_secs(4), async {
        while !observer
            .inspect_name(&b)
            .await
            .unwrap()
            .view
            .names
            .is_empty()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    waiter.abort();
    assert!(held.admit().is_err());
    first.admit().unwrap();
    let after = tokio::time::timeout(Duration::from_secs(4), live.holds())
        .await
        .unwrap();
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].hold(), first.hold());
    let fresh = live.claim(Claim::exclusive(&b)).await.unwrap();
    assert!(fresh.hold().fence.index() > remote.index());
    assert!(held.admit().is_err());
    live.close().await.unwrap();
}
