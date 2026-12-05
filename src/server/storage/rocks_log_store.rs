//! The Raft log on RocksDB: the `meta` and `logs` column families, with the log index as
//! a big-endian key.
//!
//! The organization follows the OpenRaft `log-rocks` example. RocksDB types, and the
//! OpenRaft errors that reach this store, stay inside the `server` module.

use std::fmt::Debug;
use std::io;
use std::ops::RangeBounds;
use std::path::Path;
use std::sync::Arc;

use byteorder::BigEndian;
use byteorder::ReadBytesExt;
use byteorder::WriteBytesExt;
use openraft::LogState;
use openraft::OptionalSend;
use openraft::RaftLogReader;
use openraft::storage::IOFlushed;
use openraft::storage::RaftLogStorage;
use rocksdb::ColumnFamily;
use rocksdb::ColumnFamilyDescriptor;
use rocksdb::DB;
use rocksdb::Direction;
use rocksdb::Options;
use rocksdb::WriteBatch;

use crate::server::network::append_limit::APPEND_ENTRIES_BUDGET;
use crate::server::raft_types::Entry;
use crate::server::raft_types::LogId;
use crate::server::raft_types::TypeConfig;
use crate::server::raft_types::Vote;
use crate::server::storage::FaultPlan;
use crate::server::storage::FaultPoint;
use crate::server::storage::blocking::blocking;
use crate::server::storage::blocking::detached;

/// The key of the last purged log id, in `meta`.
const LAST_PURGED: &str = "last_purged_log_id";

/// The key of the vote, in `meta`.
const VOTE: &str = "vote";

/// The Raft log and the vote of one voter, in one RocksDB database.
#[derive(Debug, Clone)]
pub(crate) struct RocksLogStore {
    db: Arc<DB>,
    fault: Arc<FaultPlan>,
}

impl RocksLogStore {
    /// Open the log store at `path`, creating it when absent.
    pub(crate) fn open(path: impl AsRef<Path>, fault: Arc<FaultPlan>) -> io::Result<Self> {
        let mut options = Options::default();
        options.create_missing_column_families(true);
        options.create_if_missing(true);
        let descriptors = ["meta", "logs"]
            .into_iter()
            .map(|name| ColumnFamilyDescriptor::new(name, Options::default()));
        let db = DB::open_cf_descriptors(&options, path, descriptors).map_err(io::Error::other)?;
        Ok(Self {
            db: Arc::new(db),
            fault,
        })
    }

    /// Read a value of `meta`. `None` when it was never written.
    fn get_meta<T: serde::de::DeserializeOwned>(db: &DB, key: &str) -> io::Result<Option<T>> {
        let Some(bytes) = db.get_cf(cf(db, "meta"), key).map_err(io::Error::other)? else {
            return Ok(None);
        };
        let value = serde_json::from_slice(&bytes)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        Ok(Some(value))
    }

    /// Write a value of `meta`. The write is durable once the WAL is flushed.
    fn put_meta<T: serde::Serialize>(db: &DB, key: &str, value: &T) -> io::Result<()> {
        let json = serde_json::to_vec(value)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        db.put_cf(cf(db, "meta"), key, json)
            .map_err(io::Error::other)
    }
}

impl RaftLogReader<TypeConfig> for RocksLogStore {
    async fn try_get_log_entries<RB>(&mut self, range: RB) -> io::Result<Vec<Entry>>
    where
        RB: RangeBounds<u64> + Clone + Debug + OptionalSend,
    {
        // The bounds are owned before they move to the blocking thread.
        let start = match range.start_bound() {
            std::ops::Bound::Included(index) => std::ops::Bound::Included(*index),
            std::ops::Bound::Excluded(index) => std::ops::Bound::Excluded(*index),
            std::ops::Bound::Unbounded => std::ops::Bound::Unbounded,
        };
        let end = match range.end_bound() {
            std::ops::Bound::Included(index) => std::ops::Bound::Included(*index),
            std::ops::Bound::Excluded(index) => std::ops::Bound::Excluded(*index),
            std::ops::Bound::Unbounded => std::ops::Bound::Unbounded,
        };
        let db = Arc::clone(&self.db);
        blocking(move || {
            let from = match &start {
                std::ops::Bound::Included(index) => *index,
                std::ops::Bound::Excluded(index) => index + 1,
                std::ops::Bound::Unbounded => 0,
            };
            let mut entries = Vec::new();
            for item in db.iterator_cf(
                cf(&db, "logs"),
                rocksdb::IteratorMode::From(&index_to_bin(from), Direction::Forward),
            ) {
                let (key, value) = item.map_err(read_err)?;
                let index = bin_to_index(&key);
                if !(start, end).contains(&index) {
                    break;
                }
                let entry: Entry = serde_json::from_slice(&value).map_err(read_err)?;
                if entry.log_id.index != index {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "the log entry stored at {index} says it is at {}",
                            entry.log_id.index
                        ),
                    ));
                }
                entries.push(entry);
            }
            Ok(entries)
        })
        .await
    }

    /// The entries from `start`, as many as one replication request may carry.
    ///
    /// OpenRaft asks for a range and sends what it gets as one request. The listener of
    /// the other voter takes a request of at most [`MAX_APPEND_BYTES`], so more than
    /// that is never asked for: an entry that fits in no request could be replicated
    /// by nobody. The entries are cut where the next one would not fit. The first goes
    /// alone however large it is, as it was a client request the listener took.
    ///
    /// An entry is kept as the JSON it is sent as, so its size on disk is its size on
    /// the line.
    ///
    /// [`MAX_APPEND_BYTES`]: crate::server::network::append_limit::MAX_APPEND_BYTES
    async fn limited_get_log_entries(&mut self, start: u64, end: u64) -> io::Result<Vec<Entry>> {
        let db = Arc::clone(&self.db);
        blocking(move || {
            let mut entries = Vec::new();
            let mut carried = 0usize;
            for item in db.iterator_cf(
                cf(&db, "logs"),
                rocksdb::IteratorMode::From(&index_to_bin(start), Direction::Forward),
            ) {
                let (key, value) = item.map_err(read_err)?;
                let index = bin_to_index(&key);
                if index >= end {
                    break;
                }
                if carried > 0 && carried + value.len() > APPEND_ENTRIES_BUDGET {
                    break;
                }
                carried += value.len();
                let entry: Entry = serde_json::from_slice(&value).map_err(read_err)?;
                if entry.log_id.index != index {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "the log entry stored at {index} says it is at {}",
                            entry.log_id.index
                        ),
                    ));
                }
                entries.push(entry);
            }
            Ok(entries)
        })
        .await
    }

    async fn read_vote(&mut self) -> io::Result<Option<Vote>> {
        let db = Arc::clone(&self.db);
        blocking(move || Self::get_meta(&db, VOTE)).await
    }
}

impl RaftLogStorage<TypeConfig> for RocksLogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> io::Result<LogState<TypeConfig>> {
        let db = Arc::clone(&self.db);
        blocking(move || {
            let last_log_id = match db
                .iterator_cf(cf(&db, "logs"), rocksdb::IteratorMode::End)
                .next()
            {
                None => None,
                Some(item) => {
                    let (_, value) = item.map_err(read_err)?;
                    let entry: Entry = serde_json::from_slice(&value).map_err(read_err)?;
                    Some(entry.log_id)
                }
            };
            // A purged log counts as the end of the log once no entry is left.
            let last_purged: Option<LogId> = Self::get_meta(&db, LAST_PURGED)?;
            Ok(LogState {
                last_purged_log_id: last_purged,
                last_log_id: last_log_id.or(last_purged),
            })
        })
        .await
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote) -> io::Result<()> {
        let db = Arc::clone(&self.db);
        let fault = Arc::clone(&self.fault);
        let vote = *vote;
        blocking(move || {
            Self::put_meta(&db, VOTE, &vote)?;
            // The vote is on disk before this returns.
            fault.check(FaultPoint::VoteFlush, None)?;
            db.flush_wal(true).map_err(io::Error::other)
        })
        .await
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<TypeConfig>) -> io::Result<()>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let entries: Vec<Entry> = entries.into_iter().collect();
        let last_index = entries.last().map(|entry| entry.log_id.index);

        // The entries are readable as soon as this returns, so their write is waited for.
        let db = Arc::clone(&self.db);
        blocking(move || {
            let mut batch = WriteBatch::default();
            for entry in entries {
                let value = serde_json::to_vec(&entry)
                    .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
                batch.put_cf(cf(&db, "logs"), index_to_bin(entry.log_id.index), value);
            }
            db.write(batch).map_err(io::Error::other)
        })
        .await?;

        // The callback reports when the entries are on disk. It runs where dropping the
        // future of this call cannot cancel it.
        let db = Arc::clone(&self.db);
        let fault = Arc::clone(&self.fault);
        detached(move || {
            let result = fault
                .check(FaultPoint::AppendFlush, last_index)
                .and_then(|()| db.flush_wal(true).map_err(io::Error::other));
            callback.io_completed(result);
        });
        Ok(())
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogId>) -> io::Result<()> {
        let db = Arc::clone(&self.db);
        blocking(move || {
            let start = last_log_id.map_or(0, |log_id| log_id.index + 1);
            // The removal goes from the end of the log backwards, so no hole appears.
            db.delete_range_cf(cf(&db, "logs"), index_to_bin(start), index_to_bin(u64::MAX))
                .map_err(io::Error::other)
        })
        .await
    }

    async fn purge(&mut self, log_id: LogId) -> io::Result<()> {
        let db = Arc::clone(&self.db);
        blocking(move || {
            // The purge position is written first. Entries at or before it are ignored by
            // OpenRaft afterwards, whether or not their removal reached the disk.
            Self::put_meta(&db, LAST_PURGED, &log_id)?;
            db.delete_range_cf(
                cf(&db, "logs"),
                index_to_bin(0),
                index_to_bin(log_id.index + 1),
            )
            .map_err(io::Error::other)
        })
        .await
    }
}

fn cf<'a>(db: &'a DB, name: &str) -> &'a ColumnFamily {
    db.cf_handle(name)
        .expect("the log store opens its column families")
}

/// Encode a log index so that the key order is the index order.
fn index_to_bin(index: u64) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(8);
    bytes
        .write_u64::<BigEndian>(index)
        .expect("writing into a vector cannot fail");
    bytes
}

fn bin_to_index(bytes: &[u8]) -> u64 {
    (&bytes[0..8])
        .read_u64::<BigEndian>()
        .expect("a log key is eight bytes")
}

fn read_err(error: impl std::fmt::Display) -> io::Error {
    io::Error::other(error.to_string())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use openraft::EntryPayload;
    use openraft::LogId;
    use openraft::RaftLogReader;
    use openraft::RaftTypeConfig;
    use openraft::storage::IOFlushed;
    use openraft::storage::RaftLogStorage;
    use openraft::vote::RaftLeaderIdExt;

    use crate::id::ClusterId;
    use crate::id::CommandSeq;
    use crate::id::NodeId;
    use crate::id::Principal;
    use crate::id::SessionId;
    use crate::resource::Hold;
    use crate::server::network::append_limit::APPEND_ENTRIES_BUDGET;
    use crate::server::raft_types::Entry;
    use crate::server::raft_types::TypeConfig;
    use crate::server::state_machine::Command;
    use crate::server::state_machine::Publication;
    use crate::server::state_machine::SessionCommand;
    use crate::server::storage::FaultPlan;

    use super::RocksLogStore;

    /// An entry carrying `publications` empty publications, so about as long.
    fn entry(index: u64, publications: usize) -> Entry {
        let name = crate::resource::ResourceName::parse("example.resource").unwrap();
        let fence = crate::resource::GrantFence {
            cluster: ClusterId::mint(),
            name: name.clone(),
            index,
        };
        Entry {
            log_id: LogId::new(
                <TypeConfig as RaftTypeConfig>::LeaderId::new_committed(1, NodeId::new(1)),
                index,
            ),
            payload: EntryPayload::Normal(Command::Session {
                session: SessionId::from_log_position(ClusterId::mint(), 1),
                principal: Principal::parse("writer").unwrap(),
                seq: CommandSeq::FIRST,
                proof: None,
                body: SessionCommand::Ready {
                    publications: (0..publications)
                        .map(|_| Publication {
                            hold: Hold::new(name.clone(), fence.clone()),
                            endpoints: Vec::new(),
                        })
                        .collect(),
                },
            }),
        }
    }

    fn size(entry: &Entry) -> usize {
        serde_json::to_vec(entry).unwrap().len()
    }

    async fn store_of(entries: Vec<Entry>) -> RocksLogStore {
        let directory = tempfile::tempdir().expect("a directory for the log");
        let mut store = RocksLogStore::open(directory.path(), Arc::new(FaultPlan::none()))
            .expect("the log store opens");
        store.append(entries, IOFlushed::noop()).await.unwrap();
        store
    }

    #[tokio::test]
    async fn one_request_carries_no_more_than_the_other_voter_takes() {
        // A backlog of entries a fifteenth of the budget each, as a catching-up voter
        // would be sent.
        let sized = entry(1, 1);
        let each = APPEND_ENTRIES_BUDGET / 15;
        let publications = each / (size(&sized) - size(&entry(1, 0)));
        let entries: Vec<Entry> = (1..=60).map(|index| entry(index, publications)).collect();
        let mut store = store_of(entries).await;

        let taken = store.limited_get_log_entries(1, 61).await.unwrap();
        let carried: usize = taken.iter().map(size).sum();
        assert!(
            carried <= APPEND_ENTRIES_BUDGET,
            "a request carries {carried} bytes"
        );
        assert!(taken.len() > 1, "small entries go together");
        let next = taken.last().unwrap().log_id.index + 1;
        let carried_next = size(&store.limited_get_log_entries(next, next + 1).await.unwrap()[0]);
        assert!(
            carried + carried_next > APPEND_ENTRIES_BUDGET,
            "the request stopped for no reason: {carried} bytes carried, the next entry is {carried_next}"
        );
        // The rest follows in the next requests, all of it.
        let mut all = taken;
        while all.len() < 60 {
            let from = all.last().unwrap().log_id.index + 1;
            let more = store.limited_get_log_entries(from, 61).await.unwrap();
            assert!(!more.is_empty(), "the log goes on at {from}");
            assert!(
                more.iter().map(size).sum::<usize>() <= APPEND_ENTRIES_BUDGET || more.len() == 1,
                "a request of several entries is within the budget"
            );
            all.extend(more);
        }
        assert_eq!(all.len(), 60);
    }

    #[tokio::test]
    async fn an_entry_past_the_budget_goes_alone() {
        // One entry as large as a client request may be, between small ones.
        let sized = entry(1, 1);
        let publications = APPEND_ENTRIES_BUDGET / (size(&sized) - size(&entry(1, 0)));
        let entries = vec![entry(1, 0), entry(2, publications), entry(3, 0)];
        let mut store = store_of(entries).await;

        let first = store.limited_get_log_entries(1, 4).await.unwrap();
        assert_eq!(
            first.len(),
            1,
            "the large entry does not fit behind a small one"
        );
        let alone = store.limited_get_log_entries(2, 4).await.unwrap();
        assert_eq!(alone.len(), 1);
        assert!(size(&alone[0]) > APPEND_ENTRIES_BUDGET);
        let last = store.limited_get_log_entries(3, 4).await.unwrap();
        assert_eq!(last.len(), 1);
    }
}
