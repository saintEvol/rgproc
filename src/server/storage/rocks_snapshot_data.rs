//! A handle to one RocksDB generation directory, as snapshots carry it.

use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use rocksdb::DB;
use rocksdb::Options;
use rocksdb::checkpoint::Checkpoint;
use tempfile::Builder;

use crate::server::storage::generation_dir::GENERATION_DIR_PREFIX;
use crate::server::storage::generation_dir::GenerationDir;

/// One RocksDB database directory under the state-machine directory.
///
/// Every generation is one of these: a checkpoint captured for a snapshot, a checkpoint
/// received from a leader, or the active database. Clones share the directory, which is
/// removed when the last clone drops unless it was persisted.
#[derive(Debug, Clone)]
pub struct RocksSnapshotData {
    generation: Arc<GenerationDir>,
}

impl RocksSnapshotData {
    /// Create a new empty generation directory, for a transport to receive a checkpoint
    /// into.
    pub fn new_empty(base_dir: &Path) -> io::Result<Self> {
        std::fs::create_dir_all(base_dir)?;
        let path = Builder::new()
            .prefix(GENERATION_DIR_PREFIX)
            .tempdir_in(base_dir)?
            .keep();
        Ok(Self::new(path, true))
    }

    /// The directory of the database.
    pub fn db_path(&self) -> &Path {
        self.generation.path()
    }

    /// Create a new generation holding a checkpoint of `db`.
    ///
    /// RocksDB hard-links the SST files, so the checkpoint shares them with the source
    /// and copies little.
    pub(crate) fn checkpoint(db: &DB, base_dir: &Path) -> io::Result<Self> {
        // RocksDB creates the checkpoint directory itself and refuses an existing one:
        // reserve a unique name and hand over the path of the removed empty directory.
        let generation = Self::new_empty(base_dir)?;
        std::fs::remove_dir(generation.db_path())?;

        let checkpoint = Checkpoint::new(db).map_err(io::Error::other)?;
        checkpoint
            .create_checkpoint(generation.db_path())
            .map_err(io::Error::other)?;
        Ok(generation)
    }

    /// Wrap the existing active generation, which is kept on drop.
    pub(crate) fn existing(path: PathBuf) -> Self {
        Self::new(path, false)
    }

    /// Open every column family, because RocksDB rejects opening only a subset.
    pub(crate) fn open_read_only(&self) -> io::Result<DB> {
        let options = Options::default();
        let column_families = DB::list_cf(&options, self.db_path()).map_err(io::Error::other)?;
        DB::open_cf_for_read_only(&options, self.db_path(), column_families, false)
            .map_err(io::Error::other)
    }

    /// The name of the generation directory.
    pub(crate) fn name(&self) -> &str {
        self.generation
            .path()
            .file_name()
            .and_then(|name| name.to_str())
            .expect("generation names are ASCII")
    }

    /// Keep the directory when the last clone drops.
    pub(crate) fn persist(&self) {
        self.generation.persist();
    }

    /// Remove the directory when the last clone drops.
    pub(crate) fn mark_for_removal(&self) {
        self.generation.mark_for_removal();
    }

    fn new(path: PathBuf, remove_on_drop: bool) -> Self {
        Self {
            generation: Arc::new(GenerationDir::new(path, remove_on_drop)),
        }
    }
}
