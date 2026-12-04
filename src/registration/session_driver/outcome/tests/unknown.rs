//! A command a node may have taken and did not report: what is told of it, what ends
//! it, and who waits for it.

use std::time::Duration;

use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::client::ClientError;
use crate::client::ExchangeOutcome;
use crate::client::LostReason;
use crate::id::CommandSeq;
use crate::id::Revision;
use crate::protocol::Refusal;
use crate::protocol::UnavailableReason;
use crate::registration::command_receipt::CommandReceipt;
use crate::registration::driver_request::DriverRequest;
use crate::registration::gate_state::GateState;
use crate::registration::inflight::Inflight;
use crate::registration::queued::Queued;
use crate::registration::refusals::Refusals;
use crate::registration::waiter::Waiter;
use crate::server::state_machine::CommandReply;
use crate::server::state_machine::SessionCommand;

use super::driver_of;
use super::refused_before_the_log;
use super::told;

fn suspend() -> SessionCommand {
    SessionCommand::Suspend { holds: Vec::new() }
}

/// A node took the command and did not say what became of it.
fn a_node_took_it() -> ExchangeOutcome<CommandReply> {
    ExchangeOutcome::Unresolved {
        submitted: true,
        reason: UnavailableReason::Timeout,
    }
}

fn answered(revision: u64, reply: CommandReply) -> ExchangeOutcome<CommandReply> {
    ExchangeOutcome::Answered {
        revision: Some(Revision::new(revision)),
        value: reply,
    }
}

fn send(body: SessionCommand, waiter: Waiter) -> DriverRequest {
    DriverRequest::Send { body, waiter }
}

#[test]
fn a_command_a_node_took_is_kept_when_another_node_refuses_its_resend() {
    let asked = Default::default();
    let (mut driver, mut heard) = driver_of(suspend(), &asked);

    // A node took the command and did not report. The resend is refused by
    // another node before anything entered its log: that says nothing of what
    // the first made of it. The command keeps its number; its caller, who was told
    // the outcome is unknown, hears nothing more.
    driver.on_outcome(a_node_took_it());
    assert!(matches!(
        told(&mut heard),
        Some(Err(ClientError::Indeterminate { .. }))
    ));
    driver.on_outcome(refused_before_the_log());
    assert!(matches!(
        &driver.inflight,
        Some(Inflight::Command(pending)) if pending.unknown
    ));
    assert_eq!(driver.next_seq, CommandSeq::FIRST.next());
    assert_eq!(told(&mut heard), None);
    assert!(
        driver.refusals.going(),
        "the refusals in a row are counted from the first"
    );

    // Another outcome ends the row of refusals: the next one counts from itself.
    driver.on_outcome(a_node_took_it());
    assert!(!driver.refusals.going());

    // A command no node took that is refused is over for its caller, and its
    // number is given back.
    let (mut driver, mut heard) = driver_of(suspend(), &asked);
    driver.on_outcome(refused_before_the_log());
    assert!(driver.inflight.is_none());
    assert_eq!(driver.next_seq, CommandSeq::FIRST);
    assert_eq!(
        told(&mut heard),
        Some(Err(ClientError::Refused(Refusal::Malformed)))
    );
}

#[test]
fn a_command_every_node_keeps_refusing_ends_the_session_after_an_operation() {
    let asked = Default::default();
    let (mut driver, mut heard) = driver_of(suspend(), &asked);
    // A second caller, who waits for the command to be decided.
    let (reply, mut patient) = oneshot::channel();
    if let Some(Inflight::Command(pending)) = &mut driver.inflight {
        pending.waiters.push(Waiter::patient(reply));
    }
    driver.on_outcome(a_node_took_it());
    assert!(matches!(
        told(&mut heard),
        Some(Err(ClientError::Indeterminate { .. }))
    ));
    assert!(patient.try_recv().is_err());

    // Refused before the log, the command keeps its identity and the caller who
    // waits for it, who hears nothing.
    driver.on_outcome(refused_before_the_log());
    assert!(matches!(
        &driver.inflight,
        Some(Inflight::Command(pending)) if pending.unknown
    ));
    assert!(patient.try_recv().is_err());

    // For as long as the client gives an operation. Past it nothing can settle the
    // command and nothing goes past it: the session ends, the gate with it, and the
    // caller hears why.
    driver.refusals = Refusals::already(Duration::from_secs(11));
    driver.on_outcome(refused_before_the_log());
    assert!(driver.inflight.is_none());
    assert_eq!(driver.gate.state(), GateState::Lost(LostReason::Refused));
    assert_eq!(
        patient.try_recv().ok(),
        Some(Err(ClientError::Lost(LostReason::Refused)))
    );
    // What the holder is told a driver that is gone ended the session for.
    assert_eq!(driver.end, Some(LostReason::Refused));
    assert_eq!(driver.ended.get(), Some(LostReason::Refused));
}

#[test]
fn a_caller_that_joins_a_command_whose_outcome_is_unknown_is_told_so_at_once() {
    let asked = Default::default();
    let (mut driver, mut heard) = driver_of(suspend(), &asked);
    driver.on_outcome(a_node_took_it());
    assert!(matches!(
        told(&mut heard),
        Some(Err(ClientError::Indeterminate { .. }))
    ));

    // A second caller of the same command, who does not wait: told at once, under
    // the same identity and with the reason the first caller was given. Nothing
    // new is queued.
    let (reply, mut second) = oneshot::channel();
    driver.on_request(send(suspend(), Waiter::impatient(reply)));
    assert_eq!(
        second.try_recv().ok(),
        Some(Err(ClientError::Indeterminate {
            session: driver.session,
            seq: CommandSeq::FIRST,
            reason: UnavailableReason::Timeout,
        }))
    );
    assert!(driver.queue.is_empty());

    // One who waits, waits: the command is still to be settled.
    let (reply, mut patient) = oneshot::channel();
    driver.on_request(send(suspend(), Waiter::patient(reply)));
    assert!(patient.try_recv().is_err());
    assert!(matches!(
        &driver.inflight,
        Some(Inflight::Command(pending)) if pending.waiters.len() == 1
    ));
}

#[test]
fn a_caller_that_settles_a_command_parked_for_a_renew_waits_for_what_it_comes_to() {
    let asked = Default::default();
    let (mut driver, mut heard) = driver_of(suspend(), &asked);
    // The command is one whose outcome is unknown, and the renew that is due parks it.
    driver.on_outcome(a_node_took_it());
    assert!(told(&mut heard).is_some());
    driver.next_renew_at = Instant::now() - Duration::from_secs(1);
    driver.on_wake();
    assert!(matches!(driver.queue.front(), Some(Queued::Parked(_))));

    // Asked what became of it, the caller waits for the command, parked as it is.
    let (reply, mut settling) = oneshot::channel();
    driver.on_request(DriverRequest::Settle {
        seq: CommandSeq::FIRST,
        waiter: Waiter::patient(reply),
    });
    assert!(settling.try_recv().is_err());

    // The renew is confirmed and the command is sent again: refused once more, it
    // waits still; answered, the caller hears what it came to.
    driver.on_outcome(ExchangeOutcome::Answered {
        revision: None,
        value: CommandReply::Renewed {
            revision: Revision::new(1),
        },
    });
    driver.launch();
    driver.on_outcome(refused_before_the_log());
    assert!(settling.try_recv().is_err());
    driver.on_outcome(answered(2, CommandReply::Suspended));
    assert_eq!(
        settling.try_recv().ok(),
        Some(Ok(CommandReceipt {
            revision: Revision::new(2),
            reply: CommandReply::Suspended,
        }))
    );
}
