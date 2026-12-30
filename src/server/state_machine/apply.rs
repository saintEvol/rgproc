//! Applying one log entry to the directory state.

use crate::holder::HolderKey;
use crate::holder::HolderProof;
use crate::id::BootId;
use crate::id::CommandSeq;
use crate::id::Principal;
use crate::id::RenewRound;
use crate::id::Revision;
use crate::id::SessionId;

use crate::server::state_machine::Applied;
use crate::server::state_machine::AppliedCommand;
use crate::server::state_machine::Command;
use crate::server::state_machine::CommandFingerprint;
use crate::server::state_machine::CommandReply;
use crate::server::state_machine::Effect;
use crate::server::state_machine::ExpiryMiss;
use crate::server::state_machine::Rejection;
use crate::server::state_machine::SessionCommand;
use crate::server::state_machine::SessionPhase;
use crate::server::state_machine::SessionState;
use crate::server::state_machine::acquisition;
use crate::server::state_machine::cluster;
use crate::server::state_machine::directory_state::DirectoryState;
use crate::server::state_machine::lease;
use crate::server::state_machine::permissions;
use crate::server::state_machine::publishing;
use crate::server::state_machine::session_lifecycle;
use crate::server::state_machine::transition::Transition;

impl DirectoryState {
    /// Apply the command of the entry at `log_position` and return what it decided.
    pub fn apply(&mut self, log_position: u64, command: &Command) -> Applied {
        let position = Revision::new(log_position);
        let transition = match command {
            Command::Open {
                principal,
                boot,
                holder,
            } => self.open(principal, *boot, *holder, position),
            Command::Session {
                session,
                principal,
                seq,
                body,
                proof,
            } => self.session(*session, principal, *seq, body, proof.as_ref(), position),
            Command::Renew {
                session,
                principal,
                round,
                proof,
            } => lease::renew(
                &mut self.sessions,
                *session,
                principal,
                *round,
                proof.as_ref(),
                position,
            ),
            Command::ExpireIf {
                session,
                expected_renew_revision,
            } => self.expire(*session, *expected_renew_revision),
            Command::ConfigureCluster { cluster, lease } => {
                cluster::configure(&mut self.cluster, &mut self.lease, *cluster, *lease)
            }
            Command::SetClaimPermissions {
                principal,
                expected,
                grants,
            } => permissions::set(
                &mut self.permissions,
                principal,
                *expected,
                grants,
                position,
            ),
        };
        self.last_applied = Some(position);
        Applied::new(transition.reply, transition.effects)
    }

    /// Record that an entry without a command, a blank or a membership entry, was applied.
    pub fn advance_to(&mut self, log_position: u64) {
        self.last_applied = Some(Revision::new(log_position));
    }

    /// Open a session. Repeating the `Open` for the same principal and the same process
    /// start returns the session that is already open, and observes it anew as a renew
    /// does. The caller anchors the lease of the session to the first send of its own
    /// call: were the window of the directory to keep running from the first `Open`,
    /// it could end under a caller that still holds the session open locally.
    ///
    /// The rounds of the renew start again too: the `Open` is a driver taking the
    /// session, and the rounds of the one before mean nothing to it. Were they kept,
    /// the first rounds of the new driver would pass for duplicates, extending nothing
    /// while its caller counts them as confirmations.
    ///
    /// The SDK reserves the process start before issuing this command, and its key with
    /// it. A retry of `Open` therefore belongs to the one driver for that start, and
    /// presents the key the first send did.
    ///
    /// The binding of a session is made once. An `Open` that offers another key for a
    /// session that is bound already is refused: whoever presents the certificate and
    /// knows the start id is not thereby the process that opened the session.
    fn open(
        &mut self,
        principal: &Principal,
        boot: BootId,
        holder: Option<HolderKey>,
        position: Revision,
    ) -> Transition {
        let Some((cluster, lease)) = self.cluster.zip(self.lease) else {
            return Transition::refused(Rejection::NotConfigured);
        };

        if let Some(existing) = self
            .sessions
            .values_mut()
            .find(|session| &session.principal == principal && session.boot == boot)
        {
            let session = existing.id;
            if let Some(offered) = holder {
                match existing.holder {
                    Some(bound) if bound != offered => {
                        return Transition::refused(Rejection::HolderMismatch);
                    }
                    Some(_) => {}
                    // A session from before sessions were bound takes the key of the
                    // first repeated `Open` that presents one. From then on it is bound.
                    None => existing.holder = Some(offered),
                }
            }
            let bound = existing.holder;
            existing.renew_revision = position;
            existing.renew_round = RenewRound::BEFORE_FIRST;
            return Transition::changed(
                CommandReply::Opened {
                    session,
                    lease,
                    holder: bound,
                },
                vec![
                    Effect::SessionChanged { session },
                    Effect::LeaseObserved {
                        session,
                        revision: position,
                    },
                ],
            );
        }

        // The log position never repeats in this cluster, so the id minted from it is
        // never reused.
        let id = SessionId::from_log_position(cluster, position.get());
        self.sessions.insert(
            id,
            SessionState::opened(id, principal.clone(), boot, holder, position),
        );
        Transition::changed(
            CommandReply::Opened {
                session: id,
                lease,
                holder,
            },
            vec![
                Effect::SessionChanged { session: id },
                Effect::LeaseObserved {
                    session: id,
                    revision: position,
                },
            ],
        )
    }

    /// Apply the sequenced command `(session, seq)`, or answer a resend from the record.
    fn session(
        &mut self,
        session: SessionId,
        principal: &Principal,
        seq: CommandSeq,
        body: &SessionCommand,
        proof: Option<&HolderProof>,
        position: Revision,
    ) -> Transition {
        let fingerprint = CommandFingerprint::of(body);
        {
            let Some(state) = self.sessions.get_mut(&session) else {
                return Transition::refused(Rejection::AlreadyClosed);
            };
            if &state.principal != principal {
                return Transition::refused(Rejection::NotSessionOwner);
            }
            // A session the directory holds a binding for takes nothing without a proof
            // of that binding. It is asked for before anything is recorded: whoever fails
            // it leaves the number of the command free for the holder.
            if !state.command_proven(proof, seq, body) {
                return Transition::refused(Rejection::ProofInvalid);
            }
            let current = state
                .last_command
                .as_ref()
                .map_or(CommandSeq::BEFORE_FIRST, |applied| applied.seq);

            // An old number, the current number with another content, and a number that
            // skips ahead are three different faults. Nothing new is applied for any.
            match seq.get().cmp(&current.get()) {
                std::cmp::Ordering::Less => {
                    return Transition::refused(Rejection::StaleSequence { seq });
                }
                std::cmp::Ordering::Equal => {
                    let reply = match &state.last_command {
                        Some(applied) if applied.fingerprint == fingerprint => {
                            applied.reply.clone()
                        }
                        Some(_) => CommandReply::Rejected(Rejection::SequenceReused { seq }),
                        None => CommandReply::Rejected(Rejection::StaleSequence { seq }),
                    };
                    return Transition::unchanged(reply);
                }
                std::cmp::Ordering::Greater => {
                    if seq != current.next() {
                        return Transition::refused(Rejection::SequenceGap {
                            seq,
                            expected: current.next(),
                        });
                    }
                }
            }
        }

        let transition = self.step(session, body, position);

        // A `Close` leaves no session to record on. Resending that `Close` therefore
        // reports `AlreadyClosed` instead of replaying the receipt.
        match self.sessions.get_mut(&session) {
            Some(state) => {
                state.last_command = Some(AppliedCommand {
                    seq,
                    fingerprint,
                    reply: transition.reply.clone(),
                });
                Transition {
                    effects: once(Effect::SessionChanged { session })
                        .chain(transition.effects)
                        .collect(),
                    ..transition
                }
            }
            None => transition,
        }
    }

    /// Apply a new sequenced command. Successes and determinate refusals are both
    /// recorded as the reply of the sequence number.
    fn step(
        &mut self,
        session: SessionId,
        body: &SessionCommand,
        position: Revision,
    ) -> Transition {
        let Some(state) = self.sessions.get_mut(&session) else {
            return Transition::refused(Rejection::AlreadyClosed);
        };

        // Draining is one-way: no command adds routing to a draining session.
        let adds_routing = matches!(
            body,
            SessionCommand::AcquireAll { .. }
                | SessionCommand::ClaimOne { .. }
                | SessionCommand::Ready { .. }
                | SessionCommand::Suspend { .. }
                | SessionCommand::PublishEndpoint { .. }
        );
        if adds_routing && state.phase == SessionPhase::Draining {
            return Transition::refused(Rejection::Draining);
        }

        match body {
            SessionCommand::Close => {
                let released = session_lifecycle::release(&mut self.names, session);
                self.sessions.remove(&session);
                Transition::changed(
                    CommandReply::Closed,
                    session_lifecycle::end_effects(session, released),
                )
            }
            SessionCommand::AcquireAll { claims } => match self.cluster {
                Some(cluster) => acquisition::acquire(
                    &mut self.names,
                    &self.permissions,
                    state,
                    cluster,
                    position,
                    claims,
                    false,
                ),
                None => Transition::refused(Rejection::NotConfigured),
            },
            SessionCommand::ClaimOne { claim } => match self.cluster {
                Some(cluster) => acquisition::acquire(
                    &mut self.names,
                    &self.permissions,
                    state,
                    cluster,
                    position,
                    std::slice::from_ref(claim),
                    true,
                ),
                None => Transition::refused(Rejection::NotConfigured),
            },
            SessionCommand::ReleaseOne { hold } => {
                acquisition::release_one(&mut self.names, state, hold)
            }
            SessionCommand::Ready { publications } => {
                publishing::ready(&mut self.names, state, publications)
            }
            SessionCommand::PublishEndpoint {
                publications,
                endpoint,
            } => publishing::publish_endpoint(&mut self.names, state, publications, endpoint),
            SessionCommand::WithdrawEndpoint {
                holds,
                slot,
                endpoint,
            } => publishing::withdraw_endpoint(&mut self.names, state, holds, slot, *endpoint),
            SessionCommand::Suspend { holds } => publishing::suspend(&mut self.names, state, holds),
            SessionCommand::ReplaceEndpoint {
                hold,
                slot,
                expected,
                replacement,
            } => publishing::replace_endpoint(
                &mut self.names,
                state,
                hold,
                slot,
                expected.as_ref(),
                replacement.as_ref(),
            ),
            SessionCommand::Drain => session_lifecycle::drain(&mut self.names, state),
        }
    }

    /// Reclaim the session if it is still at the revision the proposer observed.
    fn expire(&mut self, session: SessionId, expected_renew_revision: Revision) -> Transition {
        match self.sessions.get(&session) {
            None => Transition::unchanged(CommandReply::ExpiryNotApplicable {
                reason: ExpiryMiss::SessionClosed,
            }),
            Some(state) if state.renew_revision != expected_renew_revision => {
                // A newer renew, or a repeated `Open`, was applied first: the late
                // proposal changes nothing.
                Transition::unchanged(CommandReply::ExpiryNotApplicable {
                    reason: ExpiryMiss::RenewAdvanced,
                })
            }
            Some(_) => {
                let released = session_lifecycle::release(&mut self.names, session);
                self.sessions.remove(&session);
                Transition::changed(
                    CommandReply::Expired { session },
                    session_lifecycle::end_effects(session, released),
                )
            }
        }
    }
}

/// The one-item iterator over `effect`.
fn once(effect: Effect) -> impl Iterator<Item = Effect> {
    std::iter::once(effect)
}
