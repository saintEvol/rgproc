//! What a holder is told when the directory does not answer: a command a node took
//! without reporting keeps its identity until it settles, its outcome can be asked for
//! by that identity, and the resend is answered from the record of the first
//! application, not by applying it again.

use std::time::Duration;

use rgproc::client::ClientError;
use rgproc::client::ClientTimings;
use rgproc::endpoint::EndpointAddress;
use rgproc::endpoint::EndpointDescription;
use rgproc::endpoint::EndpointProtocol;
use rgproc::endpoint::EndpointSlot;
use rgproc::endpoint::EndpointSpec;
use rgproc::id::BootId;
use rgproc::id::CommandSeq;
use rgproc::id::EndpointId;
use rgproc::id::Target;
use rgproc::resource::Claim;
use rgproc::resource::Offer;
use rgproc::server::state_machine::CommandReply;
use rgproc::server::state_machine::Rejection;

use crate::support::Cluster;
use crate::support::Mode;
use crate::support::ReplyBlackhole;
use crate::support::Who;
use crate::support::name;

/// A lease long enough that a holder outlives a directory that stops for a moment.
const LONG_WINDOW: Duration = Duration::from_secs(30);

#[tokio::test]
async fn a_command_a_node_took_without_answering_is_held_until_it_settles() {
    let mut cluster = Cluster::start(3, LONG_WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");

    // The holder reaches the leader through a proxy alone, and does not wait long for
    // one attempt.
    let leader = cluster.await_leader().await;
    let proxy = ReplyBlackhole::start(cluster.voter(leader.get()).client_addr());
    let holder = cluster
        .client_timed(
            Who::Writer,
            [proxy.address.clone()],
            ClientTimings {
                attempt_timeout: Duration::from_millis(300),
                operation_timeout: Duration::from_millis(600),
                retry_pause: Duration::from_millis(50),
            },
        )
        .register(BootId::mint(), [Claim::exclusive(&archive)])
        .await
        .expect("the holder claims the name");
    holder.ready([Offer::resource(&archive)]).await.unwrap();

    // The directory takes a command, but from then on none of its replies arrives. The
    // holder is told the outcome is unknown, under which sequence number.
    proxy.discard_every_reply();
    let told = holder
        .suspend([archive.clone()])
        .await
        .expect_err("the reply is lost");
    let ClientError::Indeterminate { seq, .. } = told else {
        panic!("an unknown outcome is told apart, got {told:?}");
    };

    // Then no node is reached at all for a while: the directory is gone.
    for voter in 1..=3 {
        cluster.stop_voter(voter).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;

    // The directory is back. The driver settles the command on its own, and only then
    // is it asked for under its identity: the answer is kept for the caller that was
    // told the outcome was unknown. It is what the directory made of the command the
    // first time: it was not given up on while no node was reached, and nothing was
    // applied a second time.
    cluster.start_every_voter().await;
    cluster.await_leader().await;
    proxy.restore();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let settled = holder
        .settle(seq)
        .await
        .expect("the command settles under its identity");
    assert_eq!(settled.reply, CommandReply::Suspended);
    assert_eq!(
        cluster
            .client(Who::Observer)
            .whereis(&archive)
            .await
            .unwrap(),
        None
    );

    // The session goes on behind it, with the next sequence number.
    holder.ready([Offer::resource(&archive)]).await.unwrap();
    let located = cluster
        .client(Who::Observer)
        .whereis(&archive)
        .await
        .unwrap()
        .expect("the name is ready again");
    assert_eq!(located.session, holder.session());

    // A command whose outcome was never unknown has nothing to settle.
    assert_eq!(
        holder.settle(CommandSeq::FIRST).await,
        Err(ClientError::NothingPending)
    );
}

/// An endpoint of the process start `boot` to put into `slot`, reached at `address`.
fn endpoint_in(boot: BootId, slot: &str, address: &str) -> EndpointSpec {
    EndpointSpec::new(
        EndpointSlot::parse(slot).expect("the slot name is valid"),
        Target::new(boot, EndpointId::mint()),
        EndpointDescription::new(
            EndpointProtocol::parse("kameo-remote").expect("the protocol is valid"),
            EndpointAddress::parse(address).expect("the address is valid"),
        ),
    )
}

#[tokio::test]
async fn a_command_whose_reply_was_lost_is_answered_from_the_record_and_not_applied_again() {
    let cluster = Cluster::start(3, LONG_WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");

    // The holder reaches the leader through a proxy alone, and does not wait long for
    // one attempt.
    let leader = cluster.await_leader().await;
    let proxy = ReplyBlackhole::start(cluster.voter(leader.get()).client_addr());
    let holder = cluster
        .client_timed(
            Who::Writer,
            [proxy.address.clone()],
            ClientTimings {
                attempt_timeout: Duration::from_millis(300),
                operation_timeout: Duration::from_millis(600),
                retry_pause: Duration::from_millis(50),
            },
        )
        .register(BootId::mint(), [Claim::exclusive(&archive)])
        .await
        .expect("the holder claims the name");
    holder.ready([Offer::resource(&archive)]).await.unwrap();

    // From now on no reply arrives. The holder puts an endpoint into the empty slot
    // `rpc`: the directory takes the command, and the holder is told its outcome is
    // unknown, under which sequence number.
    let spec = endpoint_in(holder.boot(), "rpc", "127.0.0.1:7001");
    proxy.discard_every_reply();
    let told = holder
        .replace_endpoint(&archive, spec.slot.clone(), None, Some(spec.clone()))
        .await
        .expect_err("the reply is lost");
    let ClientError::Indeterminate { seq, .. } = told else {
        panic!("an unknown outcome is told apart, got {told:?}");
    };

    // The directory is reached again, and the command settles under its identity. The
    // holder is answered with what the first application came to. The resend was not
    // applied a second time: it could not have come to that, as the slot is no longer
    // empty.
    proxy.restore();
    let settled = holder
        .settle(seq)
        .await
        .expect("the command settles under its identity");
    assert_eq!(
        settled.reply,
        CommandReply::EndpointChanged {
            slot: spec.slot.clone(),
            endpoint: Some(spec.clone()),
        }
    );

    // The same change asked for again, as a new command, is refused for that reason.
    let refused = holder
        .replace_endpoint(&archive, spec.slot.clone(), None, Some(spec))
        .await
        .expect_err("the slot holds an endpoint");
    assert_eq!(
        refused,
        ClientError::Rejected(Rejection::StaleTarget {
            name: archive.clone(),
            slot: EndpointSlot::parse("rpc").unwrap(),
        })
    );
}
