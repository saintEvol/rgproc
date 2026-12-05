//! The directory state machine on RocksDB.
//!
//! The state is kept in memory and every applied batch is written once, durably, before
//! its replies leave. A later entry of a batch therefore sees the effects of the earlier
//! ones, and a restart replays only the committed entries that were not applied yet.
//!
//! The generation directory follows the OpenRaft `sm-rocks` example. The transition of
//! each entry is the pure [`DirectoryState`] transition.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use futures::Stream;
use futures::TryStreamExt;
use openraft::EntryPayload;
use openraft::OptionalSend;
use openraft::storage::ApplyResponder;
use openraft::storage::EntryResponder;
use openraft::storage::RaftStateMachine;
use rocksdb::ColumnFamily;
use rocksdb::DB;
use rocksdb::IteratorMode;
use rocksdb::WriteBatch;
use rocksdb::WriteOptions;
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::id::ClusterId;
use crate::id::SessionId;
use crate::resource::ResourceName;
use crate::server::applied_changes::AppliedChanges;
use crate::server::raft_types::LogId;
use crate::server::raft_types::Snapshot;
use crate::server::raft_types::SnapshotMeta;
use crate::server::raft_types::StoredMembership;
use crate::server::raft_types::TypeConfig;
use crate::server::state_machine::ClaimPermissions;
use crate::server::state_machine::Command;
use crate::server::state_machine::CommandReply;
use crate::server::state_machine::DirectoryState;
use crate::server::state_machine::Effect;
use crate::server::state_machine::LeasePolicy;
use crate::server::storage::FaultPlan;
use crate::server::storage::FaultPoint;
use crate::server::storage::active_db::ActiveDb;
use crate::server::storage::blocking::blocking;
use crate::server::storage::column_families::META;
use crate::server::storage::column_families::NAMES;
use crate::server::storage::column_families::SESSIONS;
use crate::server::storage::rocks_snapshot_data::RocksSnapshotData;
use crate::server::storage::snapshot_builder::SnapshotBuilder;
use crate::server::storage::state_keys;

/// How many applied batches a slow observer may fall behind before it has to resync.
const CHANGE_CAPACITY: usize = 4096;

/// The state machine store of a directory node.
#[derive(Debug)]
pub(crate) struct DirectoryStateMachine {
    /// The directory holding `CURRENT` and every generation.
    base_dir: PathBuf,
    /// The identity this voter is configured for. A persisted state of another cluster is
    /// refused.
    cluster: ClusterId,
    /// The active writable generation, shared with the blocking tasks that write and
    /// checkpoint it.
    active: Arc<ActiveDb>,
    state: DirectoryState,
    /// The newest snapshot built or installed since startup.
    current_snapshot: Option<Snapshot>,
    changes: broadcast::Sender<AppliedChanges>,
    fault: Arc<FaultPlan>,
}

impl DirectoryStateMachine {
    /// Open the state machine under `base_dir`, creating it when absent.
    pub(crate) fn open(
        base_dir: impl AsRef<Path>,
        cluster: ClusterId,
        fault: Arc<FaultPlan>,
    ) -> io::Result<Self> {
        fs::create_dir_all(base_dir.as_ref())?;
        // Generation directories are absolute. Using the same path form keeps a relative
        // base from making the active generation look stale during cleanup.
        let base_dir = fs::canonicalize(base_dir.as_ref())?;
        let active = ActiveDb::open_or_create(&base_dir, Arc::clone(&fault))?;
        let state = read_state(active.db())?;
        if let Some(persisted) = state.cluster()
            && persisted != cluster
        {
            // Two cluster histories must never meet in one directory.
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "the directory holds the state of cluster {persisted}, not of the configured cluster {cluster}"
                ),
            ));
        }
        let (changes, _) = broadcast::channel(CHANGE_CAPACITY);
        Ok(Self {
            base_dir,
            cluster,
            active,
            state,
            current_snapshot: None,
            changes,
            fault,
        })
    }

    /// The directory state as it stands. Read inside `Raft::with_state_machine`, where
    /// no apply is in progress.
    pub(crate) fn state(&self) -> &DirectoryState {
        &self.state
    }

    /// A receiver of the batches applied from now on.
    pub(crate) fn subscribe(&self) -> broadcast::Receiver<AppliedChanges> {
        self.changes.subscribe()
    }

    /// Capture a checkpoint of the active generation together with its position.
    ///
    /// The caller holds `&mut self`, so nothing writes between reading the position and
    /// capturing the checkpoint.
    async fn checkpoint(&self) -> io::Result<Snapshot> {
        let active = Arc::clone(&self.active);
        let base_dir = self.base_dir.clone();
        blocking(move || {
            let (last_log_id, last_membership) = read_position(active.db())?;
            let snapshot = RocksSnapshotData::checkpoint(active.db(), &base_dir)?;
            Ok(Snapshot {
                meta: SnapshotMeta {
                    last_log_id,
                    last_membership,
                },
                snapshot,
            })
        })
        .await
    }
}

impl RaftStateMachine<TypeConfig> for DirectoryStateMachine {
    type SnapshotData = RocksSnapshotData;

    type SnapshotBuilder = SnapshotBuilder;

    async fn applied_state(&mut self) -> io::Result<(Option<LogId>, StoredMembership)> {
        let active = Arc::clone(&self.active);
        blocking(move || read_position(active.db())).await
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> io::Result<()>
    where
        Strm: Stream<Item = io::Result<EntryResponder<TypeConfig>>> + Unpin + OptionalSend,
    {
        let db = self.active.db();
        let mut batch = WriteBatch::default();
        let mut last_applied: Option<LogId> = None;
        let mut membership: Option<StoredMembership> = None;
        let mut responses = Vec::new();
        let mut effects = Vec::new();

        while let Some((entry, responder)) = entries.try_next().await? {
            let position = entry.log_id.index;
            match entry.payload {
                EntryPayload::Blank => {
                    self.state.advance_to(position);
                    last_applied = Some(entry.log_id);
                    // Whoever proposed the entry is answered, like for any other.
                    answered(&mut responses, responder);
                }
                EntryPayload::Normal(command) => {
                    // Two cluster histories never meet in one directory. The first
                    // command of a log says which cluster it belongs to. One of another
                    // cluster than this voter serves is refused as it is at open: the
                    // node stops, rather than serve another cluster's names under its own.
                    if let Command::ConfigureCluster { cluster, .. } = &command
                        && *cluster != self.cluster
                    {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "the log holds the configuration of cluster {cluster}, and this voter serves {}",
                                self.cluster
                            ),
                        ));
                    }
                    let applied = self.state.apply(position, &command);
                    stage(&mut batch, db, &self.state, &applied.effects)?;
                    effects.extend(applied.effects);
                    if let Some(responder) = responder {
                        responses.push((responder, applied.reply));
                    }
                    last_applied = Some(entry.log_id);
                }
                EntryPayload::Membership(config) => {
                    membership = Some(StoredMembership::new(Some(entry.log_id), config));
                    self.state.advance_to(position);
                    last_applied = Some(entry.log_id);
                    // The management request that proposed the membership waits for
                    // this: it is answered once the membership is applied.
                    answered(&mut responses, responder);
                }
            }
        }
        let Some(last_applied) = last_applied else {
            return Ok(());
        };

        // Metadata joins the batch, so data, progress and membership commit together.
        let cf_meta = column_family(db, META)?;
        batch.put_cf(cf_meta, state_keys::LAST_APPLIED, encode(&last_applied)?);
        if let Some(membership) = &membership {
            batch.put_cf(cf_meta, state_keys::LAST_MEMBERSHIP, encode(membership)?);
        }

        // Persist everything atomically before acknowledging the applied entries.
        let active = Arc::clone(&self.active);
        let fault = Arc::clone(&self.fault);
        blocking(move || {
            fault.check(FaultPoint::ApplyCommitBefore, None)?;
            let mut write_options = WriteOptions::default();
            write_options.set_sync(true);
            active
                .db()
                .write_opt(batch, &write_options)
                .map_err(io::Error::other)?;
            fault.check(FaultPoint::ApplyCommitAfter, None)
        })
        .await?;

        // Only now is the write durable, and only now do the replies leave.
        for (responder, reply) in responses {
            responder.send(reply);
        }
        // An observer is optional: having none is not an error.
        let _ = self.changes.send(AppliedChanges {
            applied: Some(last_applied),
            effects,
        });
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        let prepared = self.checkpoint().await;
        if let Ok(snapshot) = &prepared {
            self.current_snapshot = Some(snapshot.clone());
        }
        SnapshotBuilder::new(prepared)
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta,
        snapshot: RocksSnapshotData,
    ) -> io::Result<()> {
        let base_dir = self.base_dir.clone();
        let fault = Arc::clone(&self.fault);
        // The received checkpoint is opened read-only and copied into a new generation.
        let candidate = {
            let snapshot = snapshot.clone();
            blocking(move || ActiveDb::from_snapshot(&base_dir, &snapshot, fault)).await?
        };

        let stored = read_position(candidate.db())?;
        if stored.0 != meta.last_log_id || stored.1 != meta.last_membership {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "the snapshot metadata does not match the database received with it",
            ));
        }
        let state = read_state(candidate.db())?;
        if let Some(persisted) = state.cluster()
            && persisted != self.cluster
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "the snapshot holds the state of cluster {persisted}, not of the configured cluster {}",
                    self.cluster
                ),
            ));
        }

        // The switch is durable before the live handles follow. An interruption before
        // it leaves the previous generation current; one after it leaves this one.
        {
            let candidate = Arc::clone(&candidate);
            let base_dir = self.base_dir.clone();
            blocking(move || candidate.make_current(&base_dir)).await?;
        }
        self.active.mark_for_removal();
        self.active = candidate;
        self.state = state;

        self.current_snapshot = Some(Snapshot {
            meta: meta.clone(),
            snapshot,
        });
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> io::Result<Option<Snapshot>> {
        Ok(self.current_snapshot.clone())
    }
}

/// Answer whoever proposed an entry that no session command produced, if anyone
/// waits for it: the entry has no result beyond having been applied.
fn answered(
    responses: &mut Vec<(ApplyResponder<TypeConfig>, CommandReply)>,
    responder: Option<ApplyResponder<TypeConfig>>,
) {
    responses.extend(responder.map(|responder| (responder, CommandReply::NoCommand)));
}

/// Add the writes that keep the persisted records equal to the changed state.
fn stage(
    batch: &mut WriteBatch,
    db: &DB,
    state: &DirectoryState,
    effects: &[Effect],
) -> io::Result<()> {
    for effect in effects {
        match effect {
            Effect::ClusterConfigured { .. } => {
                batch.put_cf(
                    column_family(db, META)?,
                    state_keys::CLUSTER,
                    encode(&state.cluster())?,
                );
                batch.put_cf(
                    column_family(db, META)?,
                    state_keys::LEASE,
                    encode(&state.lease_policy())?,
                );
            }
            Effect::PermissionsChanged => {
                batch.put_cf(
                    column_family(db, META)?,
                    state_keys::CLAIM_PERMISSIONS,
                    encode(state.permissions())?,
                );
            }
            Effect::SessionChanged { session } => {
                let Some(record) = state.session_record(session) else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("session {session} changed but is absent"),
                    ));
                };
                batch.put_cf(
                    column_family(db, SESSIONS)?,
                    session.to_string(),
                    encode(record)?,
                );
            }
            Effect::SessionRemoved { session } => {
                batch.delete_cf(column_family(db, SESSIONS)?, session.to_string());
            }
            Effect::NameChanged { name } => match state.name_record(name) {
                Some(record) => {
                    batch.put_cf(column_family(db, NAMES)?, name.as_str(), encode(record)?)
                }
                None => batch.delete_cf(column_family(db, NAMES)?, name.as_str()),
            },
            Effect::LeaseObserved { .. } => {}
        }
    }
    Ok(())
}

/// The applied position and the membership a generation keeps.
fn read_position(db: &DB) -> io::Result<(Option<LogId>, StoredMembership)> {
    let last_applied = read::<LogId>(db, META, state_keys::LAST_APPLIED)?;
    // Before the first membership entry there is none; OpenRaft then takes it from the log.
    let membership =
        read::<StoredMembership>(db, META, state_keys::LAST_MEMBERSHIP)?.unwrap_or_default();
    Ok((last_applied, membership))
}

/// Read the whole state a generation keeps.
fn read_state(db: &DB) -> io::Result<DirectoryState> {
    let last_applied = read::<LogId>(db, META, state_keys::LAST_APPLIED)?;
    let mut sessions = BTreeMap::new();
    for item in db.iterator_cf(column_family(db, SESSIONS)?, IteratorMode::Start) {
        let (key, value) = item.map_err(io::Error::other)?;
        let session = decode_session(&key)?;
        sessions.insert(session, decode(&value)?);
    }
    let mut names = BTreeMap::new();
    for item in db.iterator_cf(column_family(db, NAMES)?, IteratorMode::Start) {
        let (key, value) = item.map_err(io::Error::other)?;
        let name = decode_name(&key)?;
        names.insert(name, decode(&value)?);
    }
    let cluster = read::<ClusterId>(db, META, state_keys::CLUSTER)?;
    let lease = read::<LeasePolicy>(db, META, state_keys::LEASE)?;
    // Absent while no permissions were given: every principal is then held to its
    // capabilities alone, which is what the default says.
    let permissions =
        read::<ClaimPermissions>(db, META, state_keys::CLAIM_PERMISSIONS)?.unwrap_or_default();
    let mut state = DirectoryState::from_parts(cluster, lease, sessions, names, permissions);
    if let Some(log_id) = last_applied {
        state.advance_to(log_id.index);
    }
    Ok(state)
}

/// Read a value of a column family. `None` when it was never written.
fn read<T: serde::de::DeserializeOwned>(db: &DB, family: &str, key: &str) -> io::Result<Option<T>> {
    let Some(bytes) = db
        .get_cf(column_family(db, family)?, key)
        .map_err(io::Error::other)?
    else {
        return Ok(None);
    };
    decode(&bytes).map(Some)
}

fn column_family<'a>(db: &'a DB, name: &str) -> io::Result<&'a ColumnFamily> {
    db.cf_handle(name)
        .ok_or_else(|| io::Error::other(format!("column family `{name}` is missing")))
}

/// Encode a record as JSON, the form every replica writes identically.
fn encode<T: serde::Serialize>(value: &T) -> io::Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

/// Decode a record that was written as JSON.
fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    serde_json::from_slice(bytes).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

fn decode_session(key: &[u8]) -> io::Result<SessionId> {
    let text = std::str::from_utf8(key)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    let uuid =
        Uuid::parse_str(text).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    Ok(SessionId::from_uuid(uuid))
}

fn decode_name(key: &[u8]) -> io::Result<ResourceName> {
    let text = std::str::from_utf8(key)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    ResourceName::parse(text).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::Arc;
    use std::time::Duration;

    use futures::stream;
    use openraft::EntryPayload;
    use openraft::LogId;
    use openraft::RaftTypeConfig;
    use openraft::storage::RaftStateMachine;
    use openraft::vote::RaftLeaderIdExt;

    use crate::holder::BootKey;
    use crate::id::ClusterId;
    use crate::id::CommandSeq;
    use crate::id::NodeId;
    use crate::id::Principal;
    use crate::id::Revision;
    use crate::resource::Claim;
    use crate::resource::ResourceName;
    use crate::server::raft_types::Entry;
    use crate::server::raft_types::TypeConfig;
    use crate::server::state_machine::Command;
    use crate::server::state_machine::LeasePolicy;
    use crate::server::state_machine::SessionCommand;
    use crate::server::storage::FaultPlan;

    use super::DirectoryStateMachine;

    fn opened(cluster: ClusterId) -> DirectoryStateMachine {
        let directory = tempfile::tempdir().expect("a directory for the state");
        DirectoryStateMachine::open(directory.path(), cluster, Arc::new(FaultPlan::none()))
            .expect("the state machine opens")
    }

    fn configuration(at: u64, cluster: ClusterId) -> Entry {
        Entry {
            log_id: LogId::new(
                <TypeConfig as RaftTypeConfig>::LeaderId::new_committed(1, NodeId::new(1)),
                at,
            ),
            payload: EntryPayload::Normal(Command::ConfigureCluster {
                cluster,
                lease: LeasePolicy::new(Duration::from_secs(15)).unwrap(),
            }),
        }
    }

    async fn apply(store: &mut DirectoryStateMachine, entry: Entry) -> io::Result<()> {
        store.apply(stream::iter([Ok((entry, None))])).await
    }

    #[tokio::test]
    async fn the_log_of_another_cluster_is_refused_as_it_is_applied() {
        let own = ClusterId::mint();
        let mut store = opened(own);
        let elsewhere = ClusterId::mint();
        assert_ne!(own, elsewhere);

        // The first command of the log of another cluster reaches this voter.
        let refused = apply(&mut store, configuration(1, elsewhere)).await;
        let error = refused.expect_err("a voter serves one cluster");
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        assert!(
            error.to_string().contains(&elsewhere.to_string()),
            "{error}"
        );
        assert_eq!(store.state().cluster(), None, "nothing of it was applied");

        // Its own cluster's configuration is applied, and kept.
        apply(&mut store, configuration(1, own)).await.unwrap();
        assert_eq!(store.state().cluster(), Some(own));
    }

    /// The entry of `command` at `at`, as the leader of the first term wrote it.
    fn entry_of(at: u64, command: Command) -> Entry {
        Entry {
            log_id: LogId::new(
                <TypeConfig as RaftTypeConfig>::LeaderId::new_committed(1, NodeId::new(1)),
                at,
            ),
            payload: EntryPayload::Normal(command),
        }
    }

    /// Open the state machine of the cluster `own` under the directory of `directory`.
    fn reopen(directory: &tempfile::TempDir, own: ClusterId) -> DirectoryStateMachine {
        DirectoryStateMachine::open(directory.path(), own, Arc::new(FaultPlan::none()))
            .expect("the state machine opens again")
    }

    #[tokio::test]
    async fn the_permissions_and_the_binding_of_a_session_survive_a_restart() {
        let own = ClusterId::mint();
        let directory = tempfile::tempdir().expect("a directory for the state");
        let writer = Principal::parse("writer").unwrap();
        let archive = ResourceName::parse("example.archive.writer").unwrap();
        let key = BootKey::from_seed([7; 32]);

        {
            let mut store = reopen(&directory, own);
            apply(&mut store, configuration(1, own)).await.unwrap();
            apply(
                &mut store,
                entry_of(
                    2,
                    Command::SetClaimPermissions {
                        principal: writer.clone(),
                        expected: None,
                        grants: vec![Claim::exclusive(&archive)],
                    },
                ),
            )
            .await
            .unwrap();
            let opened = entry_of(
                3,
                Command::Open {
                    principal: writer.clone(),
                    boot: crate::id::BootId::mint(),
                    holder: Some(key.public()),
                },
            );
            apply(&mut store, opened).await.unwrap();
        }

        // Everything the node kept is read back: which names the principal may claim,
        // and the key its session is bound to. The key still proves the commands of the
        // session after the restart.
        let mut store = reopen(&directory, own);
        let permissions = store.state().permissions();
        assert_eq!(permissions.revision(), Some(Revision::new(2)));
        assert_eq!(
            permissions.grants(&writer),
            Some(&[Claim::exclusive(&archive)].into_iter().collect())
        );
        let session = store.state().sessions().next().unwrap().session;
        let claim = SessionCommand::AcquireAll {
            claims: vec![Claim::exclusive(&archive)],
        };
        apply(
            &mut store,
            entry_of(
                4,
                Command::Session {
                    session,
                    principal: writer.clone(),
                    seq: CommandSeq::FIRST,
                    proof: Some(key.sign_command(session, CommandSeq::FIRST, &claim)),
                    body: claim,
                },
            ),
        )
        .await
        .unwrap();
        // The grant is `Starting` until the holder reports ready: the member is read by
        // inspection, which shows the principal and the key behind it.
        let member = &store.state().inspect(&archive).unwrap().members[0];
        assert_eq!(member.principal, writer);
        assert_eq!(member.holder, Some(key.public()));
    }

    #[tokio::test]
    async fn a_generation_written_before_permissions_existed_opens_with_none() {
        let own = ClusterId::mint();
        let directory = tempfile::tempdir().expect("a directory for the state");
        {
            let mut store = reopen(&directory, own);
            apply(&mut store, configuration(1, own)).await.unwrap();
        }

        // No permissions were ever written to the generation: the node opens with none,
        // and every principal is held to its capabilities alone.
        let store = reopen(&directory, own);
        let permissions = store.state().permissions();
        assert_eq!(permissions.revision(), None);
        assert_eq!(
            permissions.grants(&Principal::parse("writer").unwrap()),
            None
        );
    }
}
