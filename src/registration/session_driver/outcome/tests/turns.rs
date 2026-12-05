//! The turns of the driver: what is started when, and what is heard first.

use std::future::poll_fn;
use std::task::Poll;
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::client::ClientError;
use crate::client::DirectoryClient;
use crate::client::ExchangeOutcome;
use crate::client::LostReason;
use crate::id::CommandSeq;
use crate::id::Revision;
use crate::protocol::UnavailableReason;
use crate::registration::command_receipt::CommandReceipt;
use crate::registration::drain_intents::DrainIntents;
use crate::registration::driver_request::DriverRequest;
use crate::registration::inflight::Inflight;
use crate::registration::queued::Queued;
use crate::registration::refusals::Refusals;
use crate::registration::waiter::Waiter;
use crate::server::state_machine::CommandReply;
use crate::server::state_machine::Rejection;
use crate::server::state_machine::SessionCommand;

use super::driver_of;
use super::held_driver;
use super::no_node_took;
use super::queued;
use super::ready;
use super::refused;
use super::refused_before_the_log;
use super::send;
use super::suspend;
use super::told;

#[test]
fn a_renew_that_cuts_the_attempt_of_a_command_tells_its_caller_nothing_yet() {
    let asked = DrainIntents::default();
    let (mut driver, mut heard) = driver_of(suspend(), &asked);
    // The command has an attempt under way when the renew falls due.
    driver.start_exchange();
    assert!(matches!(
        &driver.inflight,
        Some(Inflight::Command(pending)) if pending.exchange.is_some()
    ));
    driver.next_renew_at = Instant::now() - Duration::from_secs(1);

    // The attempt is cut short. A node may have taken the command in it: the command
    // parks with its identity, as one whose outcome is unknown. Its caller is told
    // nothing, and still waits for it: the command is sent again once the renew is
    // confirmed, and what that comes to is told as any attempt's outcome is. Told the
    // outcome is unknown here, a caller would take for a fault what is the order of
    // the session, the renew before the command.
    driver.on_wake();
    assert_eq!(told(&mut heard), None);
    assert!(matches!(driver.inflight, Some(Inflight::Renew(_))));
    assert!(matches!(
        driver.queue.front(),
        Some(Queued::Parked(parked)) if parked.unknown && parked.waiters.len() == 1
    ));

    // One who sends the same command meanwhile is told nothing either: it waits for
    // this one, under its number.
    let (reply, mut second) = oneshot::channel();
    driver.on_request(send(suspend(), Waiter::impatient(reply)));
    assert!(second.try_recv().is_err());
    assert_eq!(driver.queue.len(), 1);
    assert!(matches!(
        driver.queue.front(),
        Some(Queued::Parked(parked)) if parked.waiters.len() == 2
    ));
}

#[test]
fn a_renew_that_parks_an_unknown_command_makes_the_row_of_refusals_stand_still() {
    let asked = DrainIntents::default();
    let (mut driver, mut heard) = driver_of(suspend(), &asked);
    driver.on_outcome(ExchangeOutcome::Unresolved {
        submitted: true,
        reason: UnavailableReason::Timeout,
    });
    assert!(matches!(
        told(&mut heard),
        Some(Err(ClientError::Indeterminate { .. }))
    ));
    // Two seconds of refusals before this one, which is refused too.
    driver.refusals = Refusals::already(Duration::from_secs(2));
    driver.on_outcome(refused_before_the_log());
    assert!(driver.refusals.going());

    // The renew falls due. The command parks with its identity, and the time of the
    // refusals stands still: it is not counted while nothing is attempted, and it is
    // not lost either.
    driver.next_renew_at = Instant::now() - Duration::from_secs(1);
    driver.on_wake();
    assert!(!driver.refusals.going());
    assert!(driver.refusals.stood() >= Duration::from_secs(2));
    assert!(matches!(driver.inflight, Some(Inflight::Renew(_))));
    assert!(matches!(driver.queue.front(), Some(Queued::Parked(_))));

    // The renew is confirmed and the command starts again: its refusals add to those
    // before the park.
    driver.on_outcome(ExchangeOutcome::Answered {
        revision: None,
        value: CommandReply::Renewed {
            revision: Revision::new(1),
        },
    });
    driver.launch();
    assert!(matches!(
        &driver.inflight,
        Some(Inflight::Command(pending)) if pending.unknown
    ));
    driver.on_outcome(refused_before_the_log());
    assert!(driver.refusals.going());
    assert!(driver.refusals.stood() >= Duration::from_secs(2));

    // Past a budget of refusals in flight, the renew notwithstanding, the session ends.
    driver.refusals = Refusals::already(Duration::from_secs(11));
    driver.on_outcome(refused_before_the_log());
    assert_eq!(driver.end, Some(LostReason::Refused));
}

#[test]
fn a_renew_that_is_due_is_started_before_the_command_that_waits() {
    let asked = DrainIntents::default();
    let (mut driver, mut heard) = driver_of(suspend(), &asked);
    // The command in flight is over for want of a node that took it; another waits
    // behind it, and the renew falls due.
    driver.on_outcome(no_node_took());
    assert!(told(&mut heard).is_some());
    let (reply, mut waiting) = oneshot::channel();
    driver
        .queue
        .push_back(queued(suspend(), Waiter::impatient(reply)));
    driver.next_renew_at = Instant::now() - Duration::from_secs(1);

    // The renew is started, and the command waits for it unnumbered. Started in its
    // place, it would have its attempt cut at the turn that follows, and be marked as
    // one a node may have taken, where the attempt had no more than begun.
    driver.launch();
    assert!(matches!(driver.inflight, Some(Inflight::Renew(_))));
    assert!(matches!(driver.queue.front(), Some(Queued::Fresh { .. })));
    assert_eq!(driver.next_seq, CommandSeq::FIRST);
    assert!(waiting.try_recv().is_err());

    // The renew confirmed, the command starts as new: not one whose outcome is unknown.
    driver.on_outcome(ExchangeOutcome::Answered {
        revision: None,
        value: CommandReply::Renewed {
            revision: Revision::new(1),
        },
    });
    driver.launch();
    assert!(matches!(
        &driver.inflight,
        Some(Inflight::Command(pending)) if pending.seq == CommandSeq::FIRST && !pending.unknown
    ));
    assert!(driver.queue.is_empty());
}

#[test]
fn a_close_that_is_next_to_be_sent_is_sent_before_a_renew_that_is_due() {
    let asked = DrainIntents::default();
    let (mut driver, mut heard) = driver_of(suspend(), &asked);
    driver.on_outcome(no_node_took());
    assert!(told(&mut heard).is_some());
    let (reply, mut closing) = oneshot::channel();
    driver
        .queue
        .push_back(queued(SessionCommand::Close, Waiter::patient(reply)));
    driver.next_renew_at = Instant::now() - Duration::from_secs(1);

    // No renew is started before the close the holder asked for, as none is sent past
    // one in flight: a renew that finds the session gone would end the session as
    // revoked, where the close is what it set out to do.
    driver.launch();
    assert!(driver.closing());
    assert!(driver.queue.is_empty());

    // The directory no longer knows the session: the close is answered all the same.
    driver.on_outcome(refused(Rejection::AlreadyClosed));
    assert_eq!(
        closing.try_recv().ok(),
        Some(Ok(CommandReceipt {
            revision: Revision::BEFORE_ANY,
            reply: CommandReply::Closed,
        }))
    );
    assert_eq!(driver.end, Some(LostReason::Closed));
}

#[test]
fn a_close_that_waits_behind_another_command_does_not_keep_the_renew_back() {
    let asked = DrainIntents::default();
    let (mut driver, mut heard) = driver_of(suspend(), &asked);
    driver.on_outcome(no_node_took());
    assert!(told(&mut heard).is_some());
    // Another command waits, and behind it the close the holder asked for.
    let (reply, _) = oneshot::channel();
    driver
        .queue
        .push_back(queued(suspend(), Waiter::impatient(reply)));
    let (reply, _) = oneshot::channel();
    driver
        .queue
        .push_back(queued(SessionCommand::Close, Waiter::patient(reply)));
    driver.next_renew_at = Instant::now() - Duration::from_secs(1);

    // The renew that is due is started, and the command is not. Only a close that is
    // next keeps a renew back; started in its place, this command would have its
    // attempt cut by the turn that follows, and be marked as one a node may have
    // taken where the attempt had no more than begun.
    driver.launch();
    assert!(matches!(driver.inflight, Some(Inflight::Renew(_))));
    assert_eq!(driver.queue.len(), 2);
    assert_eq!(driver.next_seq, CommandSeq::FIRST);
}

#[test]
fn a_command_refused_for_its_proof_leaves_its_number_free_and_the_session_goes_on() {
    let asked = DrainIntents::default();
    let (mut driver, mut heard) = driver_of(suspend(), &asked);

    // The directory refused the command for good: the sender did not show itself as
    // the holder. The caller hears it, the session is not over, and the number of the
    // command is free: were it spent, every command after it would skip ahead.
    driver.on_outcome(refused(Rejection::ProofInvalid));
    assert_eq!(
        told(&mut heard),
        Some(Err(ClientError::Rejected(Rejection::ProofInvalid)))
    );
    assert!(driver.inflight.is_none());
    assert_eq!(driver.end, None);
    assert_eq!(driver.next_seq, CommandSeq::FIRST);
}

#[tokio::test(start_paused = true)]
async fn an_answer_in_hand_as_the_renew_falls_due_is_used_before_the_renew() {
    let (mut driver, requests) =
        held_driver(DirectoryClient::reaching_nobody(), &DrainIntents::default());
    driver.next_renew_at = Instant::now() + Duration::from_secs(1);
    let (reply, heard) = oneshot::channel();
    let mut first = ready(Waiter::impatient(reply));
    // The attempt of the command ends when the test says so.
    let (answer, answered) = oneshot::channel::<ExchangeOutcome<CommandReply>>();
    first.exchange = Some(Box::pin(async move {
        answered.await.expect("the test ends the attempt")
    }));
    // The driver takes its first turn by hand, while the renew is still ahead: the
    // timer of the renew is set, and the attempt is waited on.
    let mut running = Box::pin(driver.run(first));
    let polled = poll_fn(|cx| Poll::Ready(running.as_mut().poll(cx))).await;
    assert!(polled.is_pending());

    // The renew falls due while the answer is still out: on the paused clock the
    // test's own sleep runs past it, and the timer fires by itself, as tokio promises
    // for a runtime left with nothing to run. Then the answer comes. Both are ready at
    // the next turn of the driver, whatever order the scheduler would have taken them
    // in. The wakers the first poll set are the test's own: nothing may count on a
    // wake from inside that poll once the driver runs as a task of its own.
    tokio::time::sleep(Duration::from_secs(2)).await;
    answer
        .send(ExchangeOutcome::Answered {
            revision: None,
            value: CommandReply::Ready,
        })
        .expect("the driver waits for the attempt");
    let running = tokio::spawn(running);

    // The answer is used: the caller hears the command was applied. Were the renew
    // heard first, the driver would cut the attempt, park the command as one a node
    // may have taken, and send a renew that reaches nobody: the caller would hear
    // nothing while the holder holds the session.
    let heard = tokio::time::timeout(Duration::from_secs(5), heard)
        .await
        .expect("the caller hears the command");
    assert_eq!(
        heard,
        Ok(Ok(CommandReceipt {
            revision: Revision::BEFORE_ANY,
            reply: CommandReply::Ready,
        }))
    );

    // The holder goes away: the driver ends, and closes nothing, the registration
    // never having been handed over.
    drop(requests);
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .expect("the driver ends once nobody holds the session")
        .expect("the driver task joins");
}

#[test]
fn only_a_registration_whose_session_is_its_own_is_closed_on_the_way_out() {
    let asked = DrainIntents::default();
    let (mut driver, _) = driver_of(suspend(), &asked);
    assert!(!driver.closes_on_its_own());
    driver.on_request(DriverRequest::OwnsSession);
    assert!(driver.closes_on_its_own());

    // A session that ended otherwise is not closed again.
    driver.on_outcome(refused(Rejection::AlreadyClosed));
    assert_eq!(driver.end, Some(LostReason::Revoked));
    assert!(!driver.closes_on_its_own());
}
