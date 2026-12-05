//! The one serial driver of a session.
//!
//! It renews the lease, sends the commands of the session in order and keeps the local
//! admission gate. One item is in flight at a time. A renew comes first: it parks the
//! command in flight, which keeps its `(session, seq)` and starts again afterwards. A
//! command a node took without reporting its outcome keeps its identity and is resent
//! until it settles, the session ends, or every node refuses it before the log for
//! longer than the client gives an operation while it is in flight, which ends the
//! session; nothing new is sent past it. Its outcome is kept once it settled, for a
//! caller that was told it was unknown and asks later.
//!
//! At every turn the outcome of the attempt is heard before the timers: an answer in
//! hand as the renew falls due, or as the lease runs out locally, is given to its
//! caller as what it is, and the renew or the end of the session follows at the next
//! turn.

use std::collections::VecDeque;

use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TryRecvError;
use tokio::time::Instant;

use crate::client::ClientError;
use crate::client::DirectoryClient;
use crate::client::LostReason;
use crate::client::OpenedSession;
use crate::holder::BootKey;
use crate::id::CommandSeq;
use crate::id::RenewRound;
use crate::id::SessionId;
use crate::registration::Drains;
use crate::registration::LeaseClock;
use crate::registration::Queued;
use crate::registration::Refusals;
use crate::registration::Remembered;
use crate::registration::driver_request::DriverRequest;
use crate::registration::gate::Gate;
use crate::registration::inflight::Inflight;
use crate::registration::inflight::outcome_of;
use crate::registration::lease_deadline::LeaseDeadline;
use crate::registration::pending_command::PendingCommand;
use crate::registration::renew_attempt::RenewAttempt;
use crate::registration::session_end::SessionEnd;
use crate::registration::session_shared::SessionShared;
use crate::registration::unattended_close::close_unattended;
use crate::server::state_machine::LeasePolicy;
use crate::server::state_machine::SessionCommand;

/// What came of the item that was in flight, and what it means for the session.
mod outcome;

pub(crate) struct SessionDriver {
    client: DirectoryClient,
    session: SessionId,
    lease: LeasePolicy,
    /// The key the session is bound to. Every request the driver sends for the session
    /// carries a proof made with it.
    holder: BootKey,
    gate: Gate,
    clock: LeaseClock,
    requests: mpsc::Receiver<DriverRequest>,
    inflight: Option<Inflight>,
    queue: VecDeque<Queued>,
    next_seq: CommandSeq,
    next_round: RenewRound,
    next_renew_at: Instant,
    /// When the next attempt of the item in flight may start.
    retry_at: Option<Instant>,
    /// Until when the session admits work locally.
    deadline: LeaseDeadline,
    /// The outcomes of commands that were unknown, once they settled.
    settled: Remembered,
    /// How long the attempts of the command in flight were refused before the log.
    refusals: Refusals,
    /// Set once the session ended, with why. The first loss is the one that counts.
    end: Option<LostReason>,
    /// The drains of the session, as the driver keeps them.
    drains: Drains,
    /// Why the driver ended the session, for a caller it could not answer.
    ended: SessionEnd,
    /// Whether the session is the registration's own, as [`DriverRequest::OwnsSession`]
    /// says of one. Until then it is being made, and one abandoned while it is, or
    /// refused for a fault of the numbers, closes nothing.
    owns_session: bool,
}

impl SessionDriver {
    /// Build the driver of `session`, `next_seq` being the number after that of the
    /// `AcquireAll` the caller hands to [`SessionDriver::run`]. The first grant admits
    /// locally until `deadline`. See [`SessionShared`] for what is shared with the
    /// holder.
    pub(crate) fn new(
        client: DirectoryClient,
        opened: OpenedSession,
        requests: mpsc::Receiver<DriverRequest>,
        deadline: LeaseDeadline,
        next_seq: CommandSeq,
        shared: SessionShared,
    ) -> Self {
        let SessionShared { gate, drains, end } = shared;
        let lease = opened.lease;
        Self {
            client,
            session: opened.session,
            lease,
            holder: opened.key,
            gate,
            drains,
            ended: end,
            clock: LeaseClock,
            requests,
            inflight: None,
            queue: VecDeque::new(),
            next_seq,
            next_round: RenewRound::FIRST,
            next_renew_at: Instant::now() + lease.renew_interval(),
            retry_at: None,
            deadline,
            settled: Remembered::default(),
            refusals: Refusals::default(),
            end: None,
            owns_session: false,
        }
    }

    /// Drive the session until it ends. `first` is the `AcquireAll` of the registration.
    pub(crate) async fn run(mut self, first: PendingCommand) {
        self.inflight = Some(Inflight::Command(first));
        let mut unattended = false;

        while self.end.is_none() {
            if self.clock.now().has_passed(&self.deadline) {
                self.end(LostReason::LeaseExpired);
                break;
            }
            // What the holder asked for already is taken in before anything is
            // started: a `Close` that arrived is then seen when the next item is
            // chosen, and a holder that went away is seen before one renew more.
            if !self.take_requests() {
                unattended = true;
                break;
            }
            self.launch();
            let wake = self.wake();

            tokio::select! {
                biased;
                // The outcome of the attempt first: an answer in hand as the renew
                // falls due is used, not thrown away to send the command again.
                outcome = outcome_of(&mut self.inflight) => self.on_outcome(outcome),
                _ = tokio::time::sleep_until(wake) => self.on_wake(),
                request = self.requests.recv() => match request {
                    Some(request) => self.on_request(request),
                    None => unattended = true,
                },
                _ = self.drains.taken_back() => self.gate_kept_for_nothing(),
            }

            if unattended {
                break;
            }
        }

        // When nobody holds the registration any more: nothing is admitted from here
        // on, whoever still keeps an ownership, and renewing stops.
        //
        // The session of a registration whose own it is gets closed if a node still
        // answers; otherwise the committed expiry cleans it up. Neither is a release
        // the application can rely on.
        //
        // The session is the registration's own once the application received it, and
        // once its names were refused for no fault of the numbers. It is not so for a
        // registration abandoned while it was being made, nor for one refused for a
        // fault of the numbers: a close of its own would be a close of the session another
        // registration of the same start took over in the meantime, which would hear
        // it as a revocation. Left alone, that session is the other registration's, or
        // is reclaimed when its lease runs out.
        let closing = unattended && self.closes_on_its_own();
        self.end(LostReason::Closed);
        if closing {
            close_unattended(
                self.client.clone(),
                self.holder.clone(),
                self.session,
                self.next_seq,
                Instant::now() + self.client.operation_timeout(),
            )
            .await;
        }
    }

    /// Start what can be started: the next command, the next renew, or the next attempt
    /// of the item in flight.
    fn launch(&mut self) {
        let now = Instant::now();
        if self.retry_at.is_some_and(|at| at > now) {
            return;
        }
        self.retry_at = None;

        if self.inflight.is_none() {
            // A renew that is due comes before the command that waits. Started in its
            // place, the command would have its attempt cut at once by the turn that
            // follows, the timer of the renew being up already, and be marked as one a
            // node may have taken, where the attempt had no more than begun.
            //
            // Not before a `Close` that is next to be sent: none is sent past the
            // close the holder asked for, as none is past one in flight. One that waits
            // behind another command does not keep the renew back, no more than it does
            // when that command is in flight and the renew falls due under it.
            self.inflight = if now >= self.next_renew_at && !self.close_is_next() {
                Some(Inflight::Renew(RenewAttempt::new(
                    self.next_round,
                    self.clock.now(),
                )))
            } else {
                match self.queue.pop_front() {
                    Some(Queued::Parked(parked)) => Some(Inflight::Command(parked)),
                    Some(Queued::Fresh { body, waiter }) => {
                        let seq = self.next_seq;
                        self.next_seq = seq.next();
                        Some(Inflight::Command(PendingCommand::new(seq, body, waiter)))
                    }
                    None => None,
                }
            };
        }
        self.start_exchange();
    }

    /// Whether the `Close` of the session is the next command to be sent.
    fn close_is_next(&self) -> bool {
        self.queue.front().is_some_and(|queued| match queued {
            Queued::Fresh { body, .. } => matches!(body, SessionCommand::Close),
            Queued::Parked(parked) => matches!(parked.body, SessionCommand::Close),
        })
    }

    /// Take in every request that waits already, and say whether the session is held
    /// still. It is not once nobody can ask any more and nothing is left to take.
    fn take_requests(&mut self) -> bool {
        loop {
            match self.requests.try_recv() {
                Ok(request) => self.on_request(request),
                Err(TryRecvError::Empty) => return true,
                Err(TryRecvError::Disconnected) => return false,
            }
        }
    }

    /// Whether the session is closed on the driver's way out: the session did not end
    /// otherwise, and it is the registration's own.
    fn closes_on_its_own(&self) -> bool {
        self.owns_session && self.end.is_none()
    }

    /// Give the item in flight an attempt, unless it has one.
    fn start_exchange(&mut self) {
        // No attempt runs past the local deadline: by then the session is lost anyway.
        let deadline =
            (Instant::now() + self.client.operation_timeout()).min(self.deadline.monotonic);
        let session = self.session;
        if let Some(inflight) = self.inflight.as_mut() {
            inflight.start_exchange(&self.client, &self.holder, session, deadline);
        }
    }

    /// When the driver has to wake up on its own.
    fn wake(&self) -> Instant {
        let mut wake = self.deadline.monotonic;
        if let Some(retry_at) = self.retry_at {
            wake = wake.min(retry_at);
        }
        // A renew in flight holds the timer for the next one, or the driver would spin.
        // So does a session being closed: it has no next renew.
        if !self.renew_in_flight() && !self.closing() {
            wake = wake.min(self.next_renew_at);
        }
        wake
    }

    fn on_wake(&mut self) {
        if self.clock.now().has_passed(&self.deadline) {
            return self.end(LostReason::LeaseExpired);
        }
        if Instant::now() < self.next_renew_at || self.renew_in_flight() || self.closing() {
            return;
        }

        // The lease comes first. The command parks with its identity and starts again
        // once the renew is confirmed. Had it an attempt under way, a node may have
        // taken the command in it: from here on the command is one whose outcome is
        // unknown. Its callers are told nothing: what the command comes to is told
        // as that of any command is, once a later attempt ends with it possibly
        // taken or it settles.
        match self.inflight.take() {
            Some(Inflight::Command(mut parked)) => {
                parked.attempt_cut();
                self.queue.push_front(Queued::Parked(parked));
                // Nothing is attempted while the renew is under way: the time of the
                // refusals before the log stands still.
                self.refusals.parked();
            }
            // Out of reach above: a renew in flight is waited for.
            Some(renew @ Inflight::Renew(_)) => self.inflight = Some(renew),
            None => {}
        }
        self.retry_at = None;
        self.inflight = Some(Inflight::Renew(RenewAttempt::new(
            self.next_round,
            self.clock.now(),
        )));
    }

    fn on_request(&mut self, request: DriverRequest) {
        match request {
            DriverRequest::Send { body, waiter } => {
                if matches!(body, SessionCommand::Drain) {
                    self.drains.received();
                }
                // The same content as the command whose outcome is unknown waits for
                // that command, under its original sequence number.
                let session = self.session;
                if let Some(pending) =
                    self.command_with(|pending| pending.unknown && pending.body == body)
                {
                    pending.joined(session, waiter);
                    return;
                }
                self.queue.push_back(Queued::Fresh { body, waiter });
            }
            DriverRequest::Settle { seq, waiter } => {
                // The command is still unsettled: the caller waits for what it comes to.
                if let Some(pending) = self.command_with(|pending| pending.seq == seq) {
                    pending.waiters.push(waiter);
                    return;
                }
                // It settled before the caller asked: what it came to is kept.
                match self.settled.get(seq) {
                    Some(outcome) => waiter.answer(outcome.clone()),
                    None => waiter.answer(Err(ClientError::NothingPending)),
                }
            }
            DriverRequest::OwnsSession => self.owns_session = true,
        }
    }

    /// The command sent under its sequence number, in flight or parked for a renew,
    /// when `what` holds for it.
    fn command_with(
        &mut self,
        what: impl Fn(&PendingCommand) -> bool,
    ) -> Option<&mut PendingCommand> {
        if matches!(&self.inflight, Some(Inflight::Command(pending)) if what(pending)) {
            return match &mut self.inflight {
                Some(Inflight::Command(pending)) => Some(pending),
                _ => None,
            };
        }
        if matches!(self.queue.front(), Some(Queued::Parked(parked)) if what(parked)) {
            return match self.queue.front_mut() {
                Some(Queued::Parked(parked)) => Some(parked),
                _ => None,
            };
        }
        None
    }

    /// Whether a command of the session with the body `body` waits behind the item in
    /// flight.
    fn waiting_for(&self, body: &SessionCommand) -> bool {
        self.queue.iter().any(|queued| match queued {
            Queued::Fresh { body: waiting, .. } => waiting == body,
            Queued::Parked(parked) => &parked.body == body,
        })
    }

    /// Whether the `Close` of the session is under way.
    ///
    /// A renew is not sent past it. The directory may have applied the `Close` already,
    /// and a renew arriving after it is that of a session that is gone: answered so, it
    /// would pass for a session that was reclaimed.
    fn closing(&self) -> bool {
        matches!(&self.inflight, Some(Inflight::Command(pending)) if matches!(pending.body, SessionCommand::Close))
    }

    /// End the session: close the gate and answer every caller.
    fn end(&mut self, reason: LostReason) {
        if self.end.is_some() {
            return;
        }
        self.end = Some(reason);
        self.ended.set(reason);
        self.gate.lose(reason);
        let lost = Err(ClientError::Lost(reason));
        if let Some(Inflight::Command(pending)) = self.inflight.take() {
            pending.resolve(lost.clone());
        }
        for queued in self.queue.drain(..) {
            queued.resolve(lost.clone());
        }
    }

    fn renew_in_flight(&self) -> bool {
        matches!(self.inflight, Some(Inflight::Renew(_)))
    }
}
