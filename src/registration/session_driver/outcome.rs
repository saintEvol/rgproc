//! What came of the item that was in flight, a command or a renew: answered, refused,
//! or not answered at all, and what that means for the session, for its gate and for
//! the callers of the command.

use tokio::time::Instant;

use crate::client::ClientError;
use crate::client::ExchangeOutcome;
use crate::client::LostReason;
use crate::id::ClusterId;
use crate::id::Revision;
use crate::protocol::Refusal;
use crate::registration::answered::Answered;
use crate::registration::command_receipt::CommandReceipt;
use crate::registration::inflight::Inflight;
use crate::registration::pending_command::PendingCommand;
use crate::registration::session_driver::SessionDriver;
use crate::server::state_machine::CommandReply;
use crate::server::state_machine::Rejection;
use crate::server::state_machine::SessionCommand;

impl SessionDriver {
    /// The attempt of the item in flight came to `outcome`. What the item is decides
    /// of what that means, and whether it stays in flight under its identity.
    pub(super) fn on_outcome(&mut self, outcome: ExchangeOutcome<CommandReply>) {
        let Some(inflight) = self.inflight.take() else {
            return;
        };
        match inflight {
            Inflight::Command(mut pending) => {
                pending.exchange = None;
                let closes = matches!(pending.body, SessionCommand::Close);
                // A refusal before the log of a command a node may have taken is
                // counted from the first in a row of them. Any other outcome ends the
                // row.
                let refused_again =
                    pending.unknown && matches!(outcome, ExchangeOutcome::Refused { .. });
                if !refused_again {
                    self.refusals.ended();
                }
                match outcome {
                    ExchangeOutcome::Answered {
                        revision,
                        value: reply,
                    } => match pending.answered(revision, reply) {
                        // A drain that was applied leaves the gate as the caller asked:
                        // draining, from the moment it asked. No reply opens it again.
                        Answered::Applied(reply) => {
                            if matches!(pending.body, SessionCommand::Drain) {
                                self.drains.applied();
                            }
                            let applied = Ok(CommandReceipt {
                                revision: revision.unwrap_or(Revision::BEFORE_ANY),
                                reply,
                            });
                            self.settle_command(pending, applied);
                            if closes {
                                self.end(LostReason::Closed);
                            }
                        }
                        Answered::Settled(outcome) => {
                            if matches!(pending.body, SessionCommand::Drain) {
                                match &outcome {
                                    // The directory refused the drain for good: the
                                    // session is not drained, and takes work again as
                                    // if no node took it.
                                    Err(ClientError::Rejected(_)) => {
                                        self.drains.refused();
                                        self.resume_gate(&pending);
                                    }
                                    // A node answered with what is no answer to a drain.
                                    // Whether the session is drained is not known, so
                                    // the gate stays as the caller left it: draining.
                                    Err(ClientError::Protocol(_)) => self.drains.undecided(),
                                    _ => {}
                                }
                            }
                            self.settle_command(pending, outcome)
                        }
                        // The directory took nothing of the command, as when no node
                        // did: its number is given back.
                        Answered::Unproven(error) => {
                            self.not_taken(&pending);
                            self.settle_command(pending, Err(error));
                        }
                        Answered::Over(outcome, reason) => {
                            self.settle_command(pending, outcome);
                            self.end(reason);
                        }
                    },
                    ExchangeOutcome::Refused { reason } => match reason {
                        Refusal::ClusterMismatch { served } => {
                            self.cluster_mismatch_over(pending, served);
                        }
                        // A command a node took before keeps its identity: the refusal
                        // of another node says nothing of what became of it. It is
                        // sent again, from the next seed. Should every node keep
                        // refusing it before the log, for longer than the client gives
                        // an operation while the command is in flight, nothing will
                        // settle it and nothing can go past it: the session ends, and
                        // every caller hears why.
                        _ if pending.unknown => {
                            if self.refusals.refused(self.client.operation_timeout()) {
                                return self.end_over(pending, LostReason::Refused);
                            }
                            self.keep_in_flight(Inflight::Command(pending))
                        }
                        refusal => {
                            self.not_taken(&pending);
                            self.settle_command(pending, Err(ClientError::Refused(refusal)));
                        }
                    },
                    // No node took the command in this exchange. A node may have taken
                    // it in one before: such a command keeps its identity, and nothing
                    // is answered until it settles or the session is lost.
                    ExchangeOutcome::Unresolved {
                        submitted: false, ..
                    } if pending.unknown => self.keep_in_flight(Inflight::Command(pending)),
                    // No node took it. Nobody could send the close of a registration
                    // again: the registration goes with it. The close stays in flight
                    // until a node answers, or the session is lost for want of a renew.
                    ExchangeOutcome::Unresolved {
                        submitted: false, ..
                    } if closes => self.keep_in_flight(Inflight::Command(pending)),
                    // No node took it: the command is over for its callers.
                    ExchangeOutcome::Unresolved {
                        submitted: false,
                        reason,
                    } => {
                        self.not_taken(&pending);
                        self.settle_command(pending, Err(ClientError::Unavailable(reason)))
                    }
                    // A node took it and did not report. The callers learn what is
                    // known; the command keeps its identity and is sent again.
                    ExchangeOutcome::Unresolved {
                        submitted: true,
                        reason,
                    } => {
                        pending.outcome_unknown(self.session, reason);
                        self.keep_in_flight(Inflight::Command(pending));
                    }
                    ExchangeOutcome::ClusterMismatch { served } => {
                        self.cluster_mismatch_over(pending, served);
                    }
                }
            }
            Inflight::Renew(mut renew) => {
                renew.exchange = None;
                match outcome {
                    ExchangeOutcome::Answered {
                        value: CommandReply::Renewed { .. },
                        ..
                    } => {
                        // The window counts from the first send of this round. A
                        // confirmation that arrives after it cannot reopen the gate.
                        let Some(deadline) = renew.confirmed(&self.lease, self.clock) else {
                            return self.end(LostReason::LeaseExpired);
                        };
                        self.deadline = deadline;
                        self.gate.extend(deadline);
                        self.next_round = renew.round.next();
                        self.next_renew_at = Instant::now() + self.lease.renew_interval();
                    }
                    ExchangeOutcome::Answered {
                        value: CommandReply::Rejected(Rejection::AlreadyClosed),
                        ..
                    } => self.end(LostReason::Revoked),
                    ExchangeOutcome::Refused {
                        reason: Refusal::ClusterMismatch { served },
                    }
                    | ExchangeOutcome::ClusterMismatch { served } => self.cluster_mismatch(served),
                    // No confirmation yet. The round stays the same, so its first send
                    // stays the anchor of the local deadline.
                    ExchangeOutcome::Answered { .. }
                    | ExchangeOutcome::Refused { .. }
                    | ExchangeOutcome::Unresolved { .. } => {
                        self.keep_in_flight(Inflight::Renew(renew));
                    }
                }
            }
        }
    }

    /// No node took the command: the directory never saw its sequence number, which is
    /// given back, or every command of the session after it would skip ahead.
    fn not_taken(&mut self, pending: &PendingCommand) {
        self.next_seq = self.next_seq.min(pending.seq);
        self.resume_gate(pending);
    }

    /// A drain in `pending` left the session as it was, no node having taken it or the
    /// directory having refused it: the session admits work again, until the deadline
    /// it had, unless the session is drained all the same. It is when a drain was
    /// applied before, or when another drain is on its way or waits to be sent:
    /// whichever way that one comes out, the gate is no one's to open here. The gate
    /// may have closed in the meantime too, and then it stays closed.
    ///
    /// Whether every drain asked for was received is asked under the lock of the gate:
    /// a drain asked for on another thread just before is seen, or closes the gate
    /// itself just after.
    fn resume_gate(&mut self, pending: &PendingCommand) {
        if !matches!(pending.body, SessionCommand::Drain)
            || !self
                .drains
                .came_to_nothing(self.waiting_for(&SessionCommand::Drain))
        {
            return;
        }
        self.gate
            .resume(self.deadline, || self.drains.all_received());
    }

    /// A drain the holder asked for was given up before it was handed over, and the
    /// gate may have been kept draining for it. Nothing is left to decide for that one:
    /// the gate opens again, unless a drain is still to be decided, or the session was
    /// drained. Whether every drain asked for was received, or given up, is asked under
    /// the lock of the gate, as in [`SessionDriver::resume_gate`]. What is in flight
    /// and what waits are the driver's own, and are read before.
    pub(super) fn gate_kept_for_nothing(&mut self) {
        let pending = self.drain_pending();
        self.gate
            .resume(self.deadline, || self.drains.given_up(pending));
    }

    /// Whether a `Drain` is in flight or waits to be sent: its outcome, or the
    /// directory's own, decides of the gate.
    fn drain_pending(&self) -> bool {
        matches!(&self.inflight, Some(Inflight::Command(pending)) if matches!(pending.body, SessionCommand::Drain))
            || self.waiting_for(&SessionCommand::Drain)
    }

    /// A command came to `outcome`: a command that was unknown has it kept for a
    /// caller that asks for it later, and every caller is answered.
    fn settle_command(
        &mut self,
        pending: PendingCommand,
        outcome: Result<CommandReceipt, ClientError>,
    ) {
        if pending.unknown {
            self.settled.keep(pending.seq, outcome.clone());
        }
        pending.resolve(outcome);
    }

    fn cluster_mismatch(&mut self, served: ClusterId) {
        self.end(LostReason::ClusterMismatch {
            expected: self.client.cluster(),
            served,
        });
    }

    /// The session ends while `pending` is the command its outcome was the cause of.
    /// The callers of that command hear why, and not only that the driver is gone.
    fn end_over(&mut self, pending: PendingCommand, reason: LostReason) {
        self.end(reason);
        pending.resolve(Err(ClientError::Lost(reason)));
    }

    fn cluster_mismatch_over(&mut self, pending: PendingCommand, served: ClusterId) {
        let reason = LostReason::ClusterMismatch {
            expected: self.client.cluster(),
            served,
        };
        self.end_over(pending, reason);
    }

    /// Keep an item in flight and pace its next attempt.
    fn keep_in_flight(&mut self, inflight: Inflight) {
        self.retry_at = Some(Instant::now() + self.client.retry_pause());
        self.inflight = Some(inflight);
    }
}

#[cfg(test)]
mod tests;
