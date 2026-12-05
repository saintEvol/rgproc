//! The replicated directory state and its read-only views. The transitions live in
//! [`apply`] and in one module per command family.

use std::collections::BTreeMap;

use crate::id::ClusterId;
use crate::id::Revision;
use crate::id::SessionId;
use crate::resource::NameMode;
use crate::resource::ResourceName;

use crate::server::state_machine::ClaimPermissions;
use crate::server::state_machine::DirectoryView;
use crate::server::state_machine::LeasePolicy;
use crate::server::state_machine::Located;
use crate::server::state_machine::MemberRecord;
use crate::server::state_machine::MemberView;
use crate::server::state_machine::ModeMismatch;
use crate::server::state_machine::NameRecord;
use crate::server::state_machine::NameView;
use crate::server::state_machine::SessionState;
use crate::server::state_machine::SessionView;

/// The names, by name.
pub(super) type Names = BTreeMap<ResourceName, NameRecord>;

/// The state every replica derives from the same log.
///
/// Applying is a pure transition: the same command at the same log position gives the
/// same reply and the same effects. No clock is read and no random value is drawn.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DirectoryState {
    pub(super) cluster: Option<ClusterId>,
    pub(super) lease: Option<LeasePolicy>,
    pub(super) last_applied: Option<Revision>,
    pub(super) sessions: BTreeMap<SessionId, SessionState>,
    pub(super) names: Names,
    pub(super) permissions: ClaimPermissions,
}

impl DirectoryState {
    /// The state of a cluster that was not configured yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// Rebuild the state from what persistence kept.
    #[cfg(feature = "server")]
    pub(crate) fn from_parts(
        cluster: Option<ClusterId>,
        lease: Option<LeasePolicy>,
        sessions: BTreeMap<SessionId, SessionState>,
        names: Names,
        permissions: ClaimPermissions,
    ) -> Self {
        Self {
            cluster,
            lease,
            last_applied: None,
            sessions,
            names,
            permissions,
        }
    }

    /// The identity fixed by `ConfigureCluster`, once the cluster is configured.
    pub fn cluster(&self) -> Option<ClusterId> {
        self.cluster
    }

    /// The lease policy fixed together with the identity.
    pub fn lease_policy(&self) -> Option<LeasePolicy> {
        self.lease
    }

    /// The log position applied so far.
    pub fn revision(&self) -> Option<Revision> {
        self.last_applied
    }

    /// The record of one open session, for persistence.
    #[cfg(feature = "server")]
    pub(crate) fn session_record(&self, session: &SessionId) -> Option<&SessionState> {
        self.sessions.get(session)
    }

    /// The record of one name, for persistence. `None` when no holder is left.
    #[cfg(feature = "server")]
    pub(crate) fn name_record(&self, name: &ResourceName) -> Option<&NameRecord> {
        self.names.get(name)
    }

    /// Which names each principal may claim, beyond what its capabilities allow.
    pub fn permissions(&self) -> &ClaimPermissions {
        &self.permissions
    }

    /// Every open session, with the log position its lease was last observed at.
    pub fn sessions(&self) -> impl Iterator<Item = SessionView> + '_ {
        self.sessions.values().map(SessionView::of)
    }

    /// Every name with every holder and its phase.
    pub fn view(&self) -> DirectoryView {
        DirectoryView {
            cluster: self.cluster,
            revision: self.last_applied,
            lease: self.lease,
            names: self
                .names
                .values()
                .map(|record| self.name_view(record))
                .collect(),
        }
    }

    /// One name with every holder and its phase.
    pub fn inspect(&self, name: &ResourceName) -> Option<NameView> {
        self.names.get(name).map(|record| self.name_view(record))
    }

    /// The ready holder of an exclusive name.
    ///
    /// `Ok(None)` is a successful empty result: the name is absent, or its holder is not
    /// ready. A name of another mode is the error [`ModeMismatch`].
    pub fn lookup_exclusive(&self, name: &ResourceName) -> Result<Option<Located>, ModeMismatch> {
        match self.names.get(name) {
            None => Ok(None),
            Some(record) if record.mode != NameMode::Exclusive => {
                Err(ModeMismatch::exclusive(name, record.mode))
            }
            Some(record) => Ok(record
                .members
                .values()
                .find(|member| member.is_routable())
                .and_then(|member| self.locate(member, self.read_revision()))),
        }
    }

    /// Every ready member of a group. An empty vector is a successful empty result.
    pub fn lookup_group(&self, name: &ResourceName) -> Result<Vec<Located>, ModeMismatch> {
        match self.names.get(name) {
            None => Ok(Vec::new()),
            Some(record) if record.mode != NameMode::Group => {
                Err(ModeMismatch::group(name, record.mode))
            }
            Some(record) => Ok(record
                .members
                .values()
                .filter(|member| member.is_routable())
                .filter_map(|member| self.locate(member, self.read_revision()))
                .collect()),
        }
    }

    /// The position to stamp on a read. A holder exists only after an entry was applied,
    /// so this is the real position whenever a lookup returns one.
    fn read_revision(&self) -> Revision {
        self.last_applied.unwrap_or(Revision::BEFORE_ANY)
    }

    /// The name with every holder, each with the principal and the key of the session
    /// behind it.
    ///
    /// A member is left out whose session is not open. No transition leaves one: the
    /// session of a member ends in the entry that releases its names.
    fn name_view(&self, record: &NameRecord) -> NameView {
        NameView {
            name: record.name.clone(),
            mode: record.mode,
            members: record
                .members
                .values()
                .filter_map(|member| {
                    Some(MemberView::of(member, self.sessions.get(&member.session)?))
                })
                .collect(),
        }
    }

    /// The holder as a lookup returns it, with the principal and the key of the session
    /// behind it. `None` for a member whose session is not open, which no transition
    /// leaves.
    fn locate(&self, member: &MemberRecord, revision: Revision) -> Option<Located> {
        Some(Located::of(
            member,
            self.sessions.get(&member.session)?,
            revision,
        ))
    }
}
