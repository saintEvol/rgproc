use std::pin::Pin;

use crate::client::ClientError;
use crate::client::ExchangeOutcome;
use crate::id::CommandSeq;
use crate::id::SessionId;
use crate::protocol::UnavailableReason;
use crate::registration::command_receipt::CommandReceipt;
use crate::registration::waiter::Waiter;
use crate::server::state_machine::CommandReply;
use crate::server::state_machine::SessionCommand;

/// The exchange of one attempt, as the driver stores it between polls.
pub(crate) type ExchangeFuture =
    Pin<Box<dyn std::future::Future<Output = ExchangeOutcome<CommandReply>> + Send>>;

/// A sequenced command between its submission and its reply.
pub(crate) struct PendingCommand {
    pub(crate) seq: CommandSeq,
    pub(crate) body: SessionCommand,
    pub(crate) waiters: Vec<Waiter>,
    /// The attempt in progress, if any. Dropping it cancels the attempt; the command
    /// keeps its `(session, seq)` and is sent again.
    pub(crate) exchange: Option<ExchangeFuture>,
    /// A node may have taken the command and did not say what became of it.
    pub(crate) unknown: bool,
    /// The reason of the first attempt that ended with the command possibly taken,
    /// once one did: it is what the first caller not waiting was told, and what a
    /// newcomer not waiting is told with. A renew that cuts an attempt marks the
    /// command unknown and leaves this as it was: no attempt ended there.
    told_unknown: Option<UnavailableReason>,
}

impl PendingCommand {
    pub(crate) fn new(seq: CommandSeq, body: SessionCommand, waiter: Waiter) -> Self {
        Self {
            seq,
            body,
            waiters: vec![waiter],
            exchange: None,
            unknown: false,
            told_unknown: None,
        }
    }

    /// A node may have taken the command and did not say what became of it. From here
    /// on the outcome is unknown, and the command keeps its identity.
    ///
    /// An impatient caller is told so at once, with the identity to ask under. A
    /// patient one keeps waiting; see [`Waiter::patient`](crate::registration::waiter::Waiter).
    pub(crate) fn outcome_unknown(&mut self, session: SessionId, reason: UnavailableReason) {
        self.unknown = true;
        // The first reason stays: it is the one the caller not waiting was told.
        self.told_unknown.get_or_insert(reason);
        let indeterminate = Err(ClientError::Indeterminate {
            session,
            seq: self.seq,
            reason,
        });
        for waiter in std::mem::take(&mut self.waiters) {
            if waiter.patient {
                self.waiters.push(waiter);
            } else {
                waiter.answer(indeterminate.clone());
            }
        }
    }

    /// A renew cuts the attempt of the command, which parks until the renew is
    /// confirmed. Had the command an attempt under way, a node may have taken it in
    /// that attempt: from here on the command is one whose outcome is unknown.
    ///
    /// Nobody is told. The command is sent again once the renew is confirmed, and what
    /// its attempts come to is told as before. Told the outcome is unknown here, a
    /// caller would take for a fault what is the routine order of the session: the
    /// renew comes before the command, at every renew that falls due under one. What
    /// an attempt ended with before stays: a newcomer is told what the first caller
    /// was.
    pub(crate) fn attempt_cut(&mut self) {
        self.unknown |= self.exchange.take().is_some();
    }

    /// A caller sends the same content as this command, whose outcome is unknown: it
    /// waits for this command, under its original sequence number.
    ///
    /// A caller that does not wait is told the outcome is unknown, as the first caller
    /// was, with the reason the first caller was given. Has no attempt ended with the
    /// command possibly taken yet, as when a renew cut one, the newcomer is told
    /// nothing either and waits with it.
    pub(crate) fn joined(&mut self, session: SessionId, waiter: Waiter) {
        match self.told_unknown {
            Some(reason) if !waiter.patient => waiter.answer(Err(ClientError::Indeterminate {
                session,
                seq: self.seq,
                reason,
            })),
            _ => self.waiters.push(waiter),
        }
    }

    /// Answer every caller with the same result.
    pub(crate) fn resolve(self, result: Result<CommandReceipt, crate::client::ClientError>) {
        for waiter in self.waiters {
            waiter.answer(result.clone());
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::oneshot;

    use crate::client::ClientError;
    use crate::client::ExchangeOutcome;
    use crate::id::ClusterId;
    use crate::id::CommandSeq;
    use crate::id::SessionId;
    use crate::protocol::UnavailableReason;
    use crate::registration::command_receipt::CommandReceipt;
    use crate::registration::waiter::Waiter;
    use crate::server::state_machine::SessionCommand;

    use super::PendingCommand;

    #[tokio::test]
    async fn an_unknown_outcome_is_told_to_the_impatient_and_waited_out_by_the_patient() {
        let (impatient, mut impatient_heard) = oneshot::channel();
        let (patient, mut patient_heard) = oneshot::channel();
        let mut pending = PendingCommand::new(
            CommandSeq::new(7),
            SessionCommand::Drain,
            Waiter::impatient(impatient),
        );
        pending.waiters.push(Waiter::patient(patient));

        // A node took the command and said nothing of what became of it.
        pending.outcome_unknown(
            SessionId::from_log_position(ClusterId::mint(), 1),
            UnavailableReason::Timeout,
        );
        assert!(pending.unknown);

        // The impatient caller is told the outcome is unknown, under which identity.
        assert!(matches!(
            impatient_heard.try_recv(),
            Ok(Err(ClientError::Indeterminate {
                seq,
                reason: UnavailableReason::Timeout,
                ..
            })) if seq == CommandSeq::new(7)
        ));
        // The patient caller hears nothing: it waits for the command to settle.
        assert!(matches!(
            patient_heard.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
    }

    /// A command with an attempt under way, whose attempt never comes to anything,
    /// and where its impatient caller waits.
    fn under_way() -> (
        PendingCommand,
        oneshot::Receiver<Result<CommandReceipt, ClientError>>,
    ) {
        let (reply, heard) = oneshot::channel();
        let mut pending = PendingCommand::new(
            CommandSeq::new(7),
            SessionCommand::Drain,
            Waiter::impatient(reply),
        );
        pending.exchange = Some(Box::pin(async {
            ExchangeOutcome::Unresolved {
                submitted: false,
                reason: UnavailableReason::Timeout,
            }
        }));
        (pending, heard)
    }

    #[tokio::test]
    async fn a_renew_that_cuts_the_attempt_marks_the_command_and_tells_nobody() {
        let session = SessionId::from_log_position(ClusterId::mint(), 1);
        let (mut pending, mut heard) = under_way();

        // The attempt is cut: a node may have taken the command in it. The attempt is
        // gone, and the command is one whose outcome is unknown.
        pending.attempt_cut();
        assert!(pending.unknown);
        assert!(pending.exchange.is_none());
        // The impatient caller hears nothing, and is still waiting.
        assert!(matches!(
            heard.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert_eq!(pending.waiters.len(), 1);

        // One who sends the same command now waits with the first caller: told the
        // outcome is unknown at once, it would take for a fault what is the order of
        // the session, the renew before the command.
        let (second, mut second_heard) = oneshot::channel();
        pending.joined(session, Waiter::impatient(second));
        assert!(matches!(
            second_heard.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert_eq!(pending.waiters.len(), 2);

        // Without an attempt the cut marks nothing. A command not yet sent is never in
        // flight; one in flight without an attempt waits to be sent again, its outcome
        // unknown already or a close nobody took.
        let (mut waiting, _) = under_way();
        waiting.exchange = None;
        waiting.attempt_cut();
        assert!(!waiting.unknown);
    }

    #[tokio::test]
    async fn a_caller_that_joins_is_told_what_the_first_caller_was() {
        let session = SessionId::from_log_position(ClusterId::mint(), 1);
        let (mut pending, mut heard) = under_way();

        // The attempt ended with the command possibly taken: the first caller, who
        // does not wait, was told so. A newcomer who does not wait is told the same,
        // under the same identity and with the same reason.
        pending.outcome_unknown(session, UnavailableReason::Timeout);
        assert!(matches!(
            heard.try_recv(),
            Ok(Err(ClientError::Indeterminate { .. }))
        ));
        let (second, mut second_heard) = oneshot::channel();
        pending.joined(session, Waiter::impatient(second));
        assert_eq!(
            second_heard.try_recv().ok(),
            Some(Err(ClientError::Indeterminate {
                session,
                seq: CommandSeq::new(7),
                reason: UnavailableReason::Timeout,
            }))
        );
        assert!(pending.waiters.is_empty());

        // One who waits, waits.
        let (third, mut third_heard) = oneshot::channel();
        pending.joined(session, Waiter::patient(third));
        assert!(matches!(
            third_heard.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert_eq!(pending.waiters.len(), 1);

        // A renew cuts a later attempt of the command: the one who waits is told
        // nothing, and a newcomer is told what the first caller was, all the same.
        pending.exchange = Some(Box::pin(async {
            ExchangeOutcome::Unresolved {
                submitted: false,
                reason: UnavailableReason::Unreachable,
            }
        }));
        pending.attempt_cut();
        assert!(third_heard.try_recv().is_err());
        let (fourth, mut fourth_heard) = oneshot::channel();
        pending.joined(session, Waiter::impatient(fourth));
        assert!(matches!(
            fourth_heard.try_recv(),
            Ok(Err(ClientError::Indeterminate {
                reason: UnavailableReason::Timeout,
                ..
            }))
        ));

        // A later attempt ends with the command possibly taken again, for another
        // reason: the first reason stays, and it is what a newcomer is told with.
        pending.outcome_unknown(session, UnavailableReason::Unreachable);
        let (fifth, mut fifth_heard) = oneshot::channel();
        pending.joined(session, Waiter::impatient(fifth));
        assert_eq!(
            fifth_heard.try_recv().ok(),
            Some(Err(ClientError::Indeterminate {
                session,
                seq: CommandSeq::new(7),
                reason: UnavailableReason::Timeout,
            }))
        );
    }
}
