//! The writable database of the active generation, and switching to another one.

use std::io;
use std::path::Path;
use std::sync::Arc;

use rocksdb::DB;
use rocksdb::Options;

use crate::server::storage::FaultPlan;
use crate::server::storage::FaultPoint;
use crate::server::storage::column_families;
use crate::server::storage::generation_files;
use crate::server::storage::rocks_snapshot_data::RocksSnapshotData;

/// The open writable database of the active generation.
#[derive(Debug)]
pub(crate) struct ActiveDb {
    db: DB,
    /// The generation directory, held by the same handle type a snapshot carries.
    generation: RocksSnapshotData,
    fault: Arc<FaultPlan>,
}

impl ActiveDb {
    /// Open the generation named by `CURRENT`, creating the first one when the file is
    /// absent, then remove every other generation left behind by an earlier process.
    pub(crate) fn open_or_create(base_dir: &Path, fault: Arc<FaultPlan>) -> io::Result<Arc<Self>> {
        std::fs::create_dir_all(base_dir)?;
        let active = match generation_files::read_current(base_dir)? {
            Some(path) => Self::open(RocksSnapshotData::existing(path), Options::default(), fault)?,
            None => Self::create_initial(base_dir, fault)?,
        };
        generation_files::remove_inactive_generations(base_dir, active.db_path())?;
        Ok(active)
    }

    /// Open a writable copy of a received snapshot's checkpoint as a new generation.
    ///
    /// The candidate is not current yet: [`ActiveDb::make_current`] switches to it once
    /// its contents were validated.
    pub(crate) fn from_snapshot(
        base_dir: &Path,
        snapshot: &RocksSnapshotData,
        fault: Arc<FaultPlan>,
    ) -> io::Result<Arc<Self>> {
        let checkpoint = snapshot.open_read_only()?;
        let copy = RocksSnapshotData::checkpoint(&checkpoint, base_dir)?;
        // The read-only handle has to go before the received directory can be removed.
        drop(checkpoint);
        Self::open(copy, Options::default(), fault)
    }

    pub(crate) fn db(&self) -> &DB {
        &self.db
    }

    pub(crate) fn db_path(&self) -> &Path {
        self.generation.db_path()
    }

    /// Durably point `CURRENT` at this generation, so that a restart opens it.
    pub(crate) fn make_current(&self, base_dir: &Path) -> io::Result<()> {
        // The directory entry of the generation is durable before `CURRENT` names it,
        // then the `CURRENT` replacement is. RocksDB already synced the generation.
        generation_files::sync_directory(base_dir)?;
        // A rename error or the following sync can leave `CURRENT` naming this
        // generation. Keep it through unwinding: startup resolves the selection and
        // reclaims the other one.
        self.generation.persist();
        self.fault.check(FaultPoint::SnapshotSwitchBefore, None)?;
        generation_files::write_current(base_dir, self.generation.name())?;
        self.fault.check(FaultPoint::SnapshotSwitchAfter, None)?;
        generation_files::sync_directory(base_dir)
    }

    /// Remove the generation when the last handle to it drops.
    pub(crate) fn mark_for_removal(&self) {
        self.generation.mark_for_removal();
    }

    fn create_initial(base_dir: &Path, fault: Arc<FaultPlan>) -> io::Result<Arc<Self>> {
        let generation = RocksSnapshotData::new_empty(base_dir)?;
        let active = Self::open(generation, column_families::create_options(), fault)?;
        active.make_current(base_dir)?;
        Ok(active)
    }

    fn open(
        generation: RocksSnapshotData,
        options: Options,
        fault: Arc<FaultPlan>,
    ) -> io::Result<Arc<Self>> {
        let db = DB::open_cf_descriptors(
            &options,
            generation.db_path(),
            column_families::descriptors(),
        )
        .map_err(io::Error::other)?;
        Ok(Arc::new(Self {
            db,
            generation,
            fault,
        }))
    }
}
