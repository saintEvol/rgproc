//! A directory state machine driven by a deterministic log: positions count up from zero,
//! and no clock or random source takes part.

use std::collections::BTreeMap;
use std::time::Duration;

use rgproc::id::BootId;
use rgproc::id::CommandSeq;
use rgproc::id::Principal;
use rgproc::id::SessionId;
use rgproc::resource::Claim;
use rgproc::server::state_machine::Applied;
use rgproc::server::state_machine::Command;
use rgproc::server::state_machine::CommandReply;
use rgproc::server::state_machine::DirectoryState;
use rgproc::server::state_machine::LeasePolicy;

use crate::support::TestIds;

pub(crate) struct DirectoryFixture {
    pub state: DirectoryState,
    next_position: u64,
    next_seq: BTreeMap<SessionId, CommandSeq>,
    principals: BTreeMap<SessionId, Principal>,
}

impl DirectoryFixture {
    /// A cluster that was not configured yet: its first entry is still open.
    pub(crate) fn unconfigured() -> Self {
        Self {
            state: DirectoryState::new(),
            next_position: 0,
            next_seq: BTreeMap::new(),
            principals: BTreeMap::new(),
        }
    }

    /// A cluster whose identity and lease policy are the first entry of the log.
    pub(crate) fn configured(ids: &TestIds) -> Self {
        let mut fixture = Self::unconfigured();
        let configured = fixture.apply(Command::ConfigureCluster {
            cluster: ids.cluster,
            lease: LeasePolicy::new(Duration::from_secs(15)).unwrap(),
        });
        assert_eq!(configured.reply, CommandReply::ClusterConfigured);
        fixture
    }

    /// Apply `command` at the next log position.
    pub(crate) fn apply(&mut self, command: Command) -> Applied {
        let position = self.next_position;
        self.next_position += 1;
        self.state.apply(position, &command)
    }

    /// The position the last applied entry took.
    pub(crate) fn last_position(&self) -> u64 {
        self.next_position - 1
    }

    /// Open a session for `principal` and `boot`.
    pub(crate) fn open(&mut self, principal: &str, boot: BootId) -> SessionId {
        let CommandReply::Opened { session, .. } = self
            .apply(Command::Open {
                principal: Principal::parse(principal).unwrap(),
                boot,
            })
            .reply
        else {
            panic!("the Open did not open a session");
        };
        self.next_seq.entry(session).or_insert(CommandSeq::FIRST);
        self.principals
            .insert(session, Principal::parse(principal).unwrap());
        session
    }

    /// The next sequence number of the session, and the one after it.
    pub(crate) fn next_seq(&mut self, session: SessionId) -> CommandSeq {
        let seq = self
            .next_seq
            .get(&session)
            .copied()
            .unwrap_or(CommandSeq::FIRST);
        self.next_seq.insert(session, seq.next());
        seq
    }

    /// Send an `AcquireAll` as the next sequenced command of the session.
    pub(crate) fn acquire(
        &mut self,
        session: SessionId,
        claims: impl IntoIterator<Item = Claim>,
    ) -> Applied {
        let seq = self.next_seq(session);
        self.sequence(
            session,
            seq,
            rgproc::server::state_machine::SessionCommand::AcquireAll {
                claims: claims.into_iter().collect(),
            },
        )
    }

    /// Send `body` as the next sequenced command of the session.
    pub(crate) fn command(
        &mut self,
        session: SessionId,
        body: rgproc::server::state_machine::SessionCommand,
    ) -> Applied {
        let seq = self.next_seq(session);
        self.sequence(session, seq, body)
    }

    /// Send a sequenced command with an explicit sequence number, as the principal of
    /// the session.
    pub(crate) fn sequence(
        &mut self,
        session: SessionId,
        seq: CommandSeq,
        body: rgproc::server::state_machine::SessionCommand,
    ) -> Applied {
        let principal = self.principals[&session].clone();
        self.sequence_as(principal, session, seq, body)
    }

    /// Send a sequenced command as `principal`, whoever opened the session.
    pub(crate) fn sequence_as(
        &mut self,
        principal: Principal,
        session: SessionId,
        seq: CommandSeq,
        body: rgproc::server::state_machine::SessionCommand,
    ) -> Applied {
        self.apply(Command::Session {
            session,
            principal,
            seq,
            body,
        })
    }

    /// Renew the session with `round`, as the principal of the session.
    pub(crate) fn renew(&mut self, session: SessionId, round: u64) -> Applied {
        let principal = self.principals[&session].clone();
        self.apply(Command::Renew {
            session,
            principal,
            round: rgproc::id::RenewRound::new(round),
        })
    }
}

/// Whether an applied entry changed a name.
pub(crate) fn changed_names(applied: &Applied) -> Vec<rgproc::resource::ResourceName> {
    applied
        .effects
        .iter()
        .filter_map(|effect| match effect {
            rgproc::server::state_machine::Effect::NameChanged { name } => Some(name.clone()),
            _ => None,
        })
        .collect()
}
