//! The gate of the session as what came of a drain decides it.

use tokio::sync::oneshot;

use crate::client::ClientError;
use crate::client::ExchangeOutcome;
use crate::id::CommandSeq;
use crate::protocol::UnavailableReason;
use crate::registration::gate_state::GateState;
use crate::registration::inflight::Inflight;
use crate::registration::queued::Queued;
use crate::registration::waiter::Waiter;
use crate::server::state_machine::CommandReply;
use crate::server::state_machine::SessionCommand;

use super::draining;
use super::driver_of;
use super::gap_in_the_numbers;
use super::in_flight;
use super::no_node_took;
use super::told;

#[test]
fn a_drain_no_node_took_or_that_the_directory_refused_opens_the_gate_again() {
    for outcome in [no_node_took(), gap_in_the_numbers()] {
        let asked = Default::default();
        let (mut driver, mut heard) = driver_of(SessionCommand::Drain, &asked);
        driver.gate.drain();
        assert!(draining(&driver));

        driver.on_outcome(outcome);
        assert!(
            matches!(driver.gate.state(), GateState::Open { .. }),
            "the session admits again: nothing was drained"
        );
        assert!(matches!(
            told(&mut heard),
            Some(Err(ClientError::Unavailable(_) | ClientError::Rejected(_)))
        ));
        assert!(driver.inflight.is_none());
    }
}

#[test]
fn a_drain_answered_with_no_answer_keeps_the_gate_until_the_directory_decides() {
    let asked = Default::default();
    let (mut driver, mut heard) = driver_of(SessionCommand::Drain, &asked);
    driver.gate.drain();

    // A node answers the drain with the reply to another command. Whether the
    // session is drained is not known, and the gate stays as the caller left it.
    driver.on_outcome(ExchangeOutcome::Answered {
        revision: None,
        value: CommandReply::Ready,
    });
    assert!(draining(&driver));
    assert!(matches!(
        told(&mut heard),
        Some(Err(ClientError::Protocol(_)))
    ));

    // A drain asked for and given up before the driver had it opens nothing.
    drop(asked.ask());
    driver.gate_kept_for_nothing();
    assert!(draining(&driver));

    // Nor does a drain that no node takes: that says nothing of the first.
    drop(in_flight(
        &mut driver,
        CommandSeq::FIRST.next(),
        SessionCommand::Drain,
    ));
    driver.on_outcome(no_node_took());
    assert!(draining(&driver));

    // The directory refuses a drain for good: the session is not drained, and the
    // gate opens again as after any drain that came to nothing.
    drop(in_flight(
        &mut driver,
        CommandSeq::FIRST.next().next(),
        SessionCommand::Drain,
    ));
    driver.on_outcome(gap_in_the_numbers());
    assert!(matches!(driver.gate.state(), GateState::Open { .. }));
}

#[test]
fn a_drain_a_node_took_without_saying_keeps_the_gate_and_its_number() {
    let asked = Default::default();
    let (mut driver, mut heard) = driver_of(SessionCommand::Drain, &asked);
    driver.gate.drain();

    // A node took the drain and did not report: the caller is told the outcome is
    // unknown, the drain stays in flight under its number, and so does the gate.
    driver.on_outcome(ExchangeOutcome::Unresolved {
        submitted: true,
        reason: UnavailableReason::Timeout,
    });
    assert!(draining(&driver));
    assert!(matches!(
        told(&mut heard),
        Some(Err(ClientError::Indeterminate { .. }))
    ));
    assert!(matches!(
        &driver.inflight,
        Some(Inflight::Command(pending))
            if pending.seq == CommandSeq::FIRST
                && pending.unknown
                && matches!(pending.body, SessionCommand::Drain)
    ));

    // The directory says it drained the session: that is for good.
    driver.on_outcome(ExchangeOutcome::Answered {
        revision: None,
        value: CommandReply::Drained,
    });
    assert!(draining(&driver));
    assert!(!driver.drains.came_to_nothing(false));
    assert!(!driver.drains.given_up(false));
}

#[test]
fn a_drain_that_comes_to_nothing_while_another_waits_opens_no_gate() {
    let asked = Default::default();
    let (mut driver, _) = driver_of(SessionCommand::Drain, &asked);
    driver.gate.drain();
    let (reply, second) = oneshot::channel();
    driver.queue.push_back(Queued::Fresh {
        body: SessionCommand::Drain,
        waiter: Waiter::impatient(reply),
    });

    // The first drain comes to nothing with the second waiting to be sent: the
    // gate is not opened, whichever way the second comes out.
    driver.on_outcome(no_node_took());
    assert!(draining(&driver));

    // The second comes to nothing too, and nothing is left: the gate opens.
    driver.launch();
    driver.on_outcome(no_node_took());
    assert!(matches!(driver.gate.state(), GateState::Open { .. }));
    drop(second);
}
