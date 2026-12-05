//! A directory state machine driven by a deterministic log: positions count up from zero,
//! and no clock or random source takes part.
//!
//! A session the fixture opens is bound to a key of its own, and whatever the fixture
//! sends for it carries a proof of that key, as the SDK signs what it sends.

use std::collections::BTreeMap;
use std::time::Duration;

use rgproc::holder::BootKey;
use rgproc::holder::HolderKey;
use rgproc::id::BootId;
use rgproc::id::CommandSeq;
use rgproc::id::Principal;
use rgproc::id::RenewRound;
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
    /// The key of each session the fixture signs for, by session.
    keys: BTreeMap<SessionId, BootKey>,
    /// The seed of the key of the next session opened bound. Fixed seeds keep the
    /// fixture deterministic.
    next_seed: u8,
}

impl DirectoryFixture {
    /// A cluster that was not configured yet: its first entry is still open.
    pub(crate) fn unconfigured() -> Self {
        Self {
            state: DirectoryState::new(),
            next_position: 0,
            next_seq: BTreeMap::new(),
            principals: BTreeMap::new(),
            keys: BTreeMap::new(),
            next_seed: 0,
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

    /// Open a session for `principal` and `boot`, bound to a key of its own. The
    /// fixture signs what it sends for the session with that key.
    pub(crate) fn open(&mut self, principal: &str, boot: BootId) -> SessionId {
        self.next_seed += 1;
        let key = BootKey::from_seed([self.next_seed; 32]);
        let holder = key.public();
        let session = self.open_bound(principal, boot, Some(holder));
        self.keys.insert(session, key);
        session
    }

    /// Open a session that is bound to no key: one written before sessions were bound.
    pub(crate) fn open_unbound(&mut self, principal: &str, boot: BootId) -> SessionId {
        self.open_bound(principal, boot, None)
    }

    /// Open a session for `principal` and `boot`, bound to `holder` when it is given.
    pub(crate) fn open_bound(
        &mut self,
        principal: &str,
        boot: BootId,
        holder: Option<HolderKey>,
    ) -> SessionId {
        let principal = Principal::parse(principal).unwrap();
        let CommandReply::Opened { session, .. } = self
            .apply(Command::Open {
                principal: principal.clone(),
                boot,
                holder,
            })
            .reply
        else {
            panic!("the Open did not open a session");
        };
        self.next_seq.entry(session).or_insert(CommandSeq::FIRST);
        self.principals.insert(session, principal);
        session
    }

    /// The key the session is bound to, when the fixture holds it.
    pub(crate) fn key(&self, session: SessionId) -> Option<&BootKey> {
        self.keys.get(&session)
    }

    /// Have the fixture sign what it sends for `session` with `key`, which the session
    /// is bound to.
    pub(crate) fn sign_with(&mut self, session: SessionId, key: BootKey) {
        self.keys.insert(session, key);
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

    /// Send `body` as the next sequenced command of the session, without any proof: as
    /// a process that holds no key of the session sends it. The number is the one the
    /// holder would use next, and the holder's count does not move for it: the
    /// directory records nothing of a command refused for its proof.
    pub(crate) fn command_unproven(
        &mut self,
        session: SessionId,
        body: rgproc::server::state_machine::SessionCommand,
    ) -> Applied {
        let seq = self
            .next_seq
            .get(&session)
            .copied()
            .unwrap_or(CommandSeq::FIRST);
        self.apply(Command::Session {
            session,
            principal: self.principals[&session].clone(),
            seq,
            body,
            proof: None,
        })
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
        // Signed with the key of the session when the fixture holds it; a session that
        // is bound to no key is sent no proof, as none could be checked.
        let proof = self
            .keys
            .get(&session)
            .map(|key| key.sign_command(session, seq, &body));
        self.apply(Command::Session {
            session,
            principal,
            seq,
            body,
            proof,
        })
    }

    /// Renew the session with `round`, as the principal of the session, with a proof of
    /// the key of the session when the fixture holds it.
    pub(crate) fn renew(&mut self, session: SessionId, round: u64) -> Applied {
        let round = RenewRound::new(round);
        let principal = self.principals[&session].clone();
        let proof = self
            .keys
            .get(&session)
            .map(|key| key.sign_renew(session, round));
        self.apply(Command::Renew {
            session,
            principal,
            round,
            proof,
        })
    }

    /// Renew the session with `round` without any proof, as a process that holds no key
    /// of the session sends it.
    pub(crate) fn renew_unproven(&mut self, session: SessionId, round: u64) -> Applied {
        let principal = self.principals[&session].clone();
        self.apply(Command::Renew {
            session,
            principal,
            round: RenewRound::new(round),
            proof: None,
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
