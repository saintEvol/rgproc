//! The driver run against the node of the test, over HTTPS on the loopback interface:
//! the order of what it sends, and what it closes on its way out.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::client::ClientError;
use crate::client::DirectoryClient;
use crate::client::ExchangeOutcome;
use crate::client::fake_node::Node;
use crate::client::fake_node::identities;
use crate::client::fake_node::node;
use crate::client::fake_node::reaching;
use crate::id::ClusterId;
use crate::id::Revision;
use crate::protocol::NodeReply;
use crate::protocol::SessionRequest;
use crate::registration::command_receipt::CommandReceipt;
use crate::registration::drain_intents::DrainIntents;
use crate::registration::driver_request::DriverRequest;
use crate::registration::waiter::Waiter;
use crate::server::state_machine::CommandReply;
use crate::server::state_machine::SessionCommand;
use crate::tls::PinnedTls;

use super::held_driver;
use super::ready;
use super::send;

/// What the node answers a command with, as the caller receives it.
fn applied(reply: CommandReply) -> Result<CommandReceipt, ClientError> {
    Ok(CommandReceipt {
        revision: Revision::new(1),
        reply,
    })
}

/// A node that answers the requests of a session as the directory would: a command
/// by its reply, a renew by a confirmation. With it what it was asked, in order: the
/// command by its name, or `renew`.
async fn directory() -> (PinnedTls, ClusterId, Node, Arc<Mutex<Vec<String>>>) {
    let (identity, client) = identities();
    let cluster = ClusterId::mint();
    let asked = Arc::new(Mutex::new(Vec::new()));
    let record = Arc::clone(&asked);
    let serving = node(
        &identity,
        Arc::new(move |_, body| {
            let request: SessionRequest =
                serde_json::from_slice(body).expect("a request of a session");
            // Every request the driver sends carries the proof of the holder: a renew
            // and a close as much as any other command.
            assert!(
                matches!(
                    &request,
                    SessionRequest::Renew { proof: Some(_), .. }
                        | SessionRequest::Command { proof: Some(_), .. }
                ),
                "a request of the session came without the proof of its holder"
            );
            let (what, value) = match &request {
                SessionRequest::Renew { .. } => (
                    "renew",
                    CommandReply::Renewed {
                        revision: Revision::new(1),
                    },
                ),
                SessionRequest::Command { body, .. } => {
                    let value = match body {
                        SessionCommand::Ready { .. } => CommandReply::Ready,
                        SessionCommand::Close => CommandReply::Closed,
                        other => panic!("a command the test did not mean to send: {other:?}"),
                    };
                    (
                        if matches!(body, SessionCommand::Close) {
                            "close"
                        } else {
                            "ready"
                        },
                        value,
                    )
                }
            };
            record
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(what.to_owned());
            Some(
                serde_json::to_vec(&NodeReply::Answered {
                    cluster,
                    revision: Some(Revision::new(1)),
                    value,
                })
                .expect("a reply is encoded"),
            )
        }),
    )
    .await;
    (client, cluster, serving, asked)
}

/// What the node was asked, in order.
fn asks(asked: &Arc<Mutex<Vec<String>>>) -> Vec<String> {
    Arc::clone(asked)
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
}

#[tokio::test]
async fn a_close_that_arrived_is_taken_in_before_the_next_item_is_chosen() {
    let (tls, cluster, serving, asked) = directory().await;
    let (mut driver, requests) = held_driver(
        DirectoryClient::over(reaching(
            &[&serving],
            &tls,
            cluster,
            Duration::from_secs(1),
            Duration::from_millis(50),
        )),
        &DrainIntents::default(),
    );
    // The holder asks to close while the renew is overdue. The ask is in the channel
    // still, not in the queue.
    let (reply, closing) = oneshot::channel();
    requests
        .try_send(send(SessionCommand::Close, Waiter::patient(reply)))
        .expect("there is room in the queue");
    driver.next_renew_at = Instant::now() - Duration::from_secs(1);
    // The first command's answer is in hand, so that nothing is in flight once the
    // first turn is over.
    let (reply, _) = oneshot::channel();
    let mut first = ready(Waiter::impatient(reply));
    first.exchange = Some(Box::pin(async {
        ExchangeOutcome::Answered {
            revision: None,
            value: CommandReply::Ready,
        }
    }));

    // The close that arrived is seen before the next item is chosen, and is sent
    // before the renew that is due, as none is sent past it. The session ends as
    // closed once the close applied, and its caller hears it.
    driver.run(first).await;
    assert_eq!(asks(&asked), ["close"]);
    assert_eq!(closing.await, Ok(applied(CommandReply::Closed)));
}

#[tokio::test]
async fn a_registration_handed_over_has_its_session_closed_once_nobody_holds_it() {
    let (tls, cluster, serving, asked) = directory().await;
    let (driver, requests) = held_driver(
        DirectoryClient::over(reaching(
            &[&serving],
            &tls,
            cluster,
            Duration::from_secs(1),
            Duration::from_millis(50),
        )),
        &DrainIntents::default(),
    );
    let (reply, heard) = oneshot::channel();
    let running = tokio::spawn(driver.run(ready(Waiter::impatient(reply))));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), heard).await,
        Ok(Ok(applied(CommandReply::Ready)))
    );

    // The application received the registration, and lets it go: the session is
    // closed as well as the driver can.
    requests
        .try_send(DriverRequest::OwnsSession)
        .expect("there is room in the queue");
    drop(requests);
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .expect("the driver ends once nobody holds the session")
        .expect("the driver task joins");
    assert_eq!(asks(&asked), ["ready", "close"]);
}

#[tokio::test]
async fn a_registration_the_application_never_received_closes_nothing_once_nobody_holds_it() {
    let (tls, cluster, serving, asked) = directory().await;
    let (driver, requests) = held_driver(
        DirectoryClient::over(reaching(
            &[&serving],
            &tls,
            cluster,
            Duration::from_secs(1),
            Duration::from_millis(50),
        )),
        &DrainIntents::default(),
    );
    let (reply, heard) = oneshot::channel();
    let running = tokio::spawn(driver.run(ready(Waiter::impatient(reply))));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), heard).await,
        Ok(Ok(applied(CommandReply::Ready)))
    );

    // The registration was never handed over, its making given up on: nobody closes
    // the session, which another registration of the same start may hold by now.
    drop(requests);
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .expect("the driver ends once nobody holds the session")
        .expect("the driver task joins");
    assert_eq!(asks(&asked), ["ready"]);
}
