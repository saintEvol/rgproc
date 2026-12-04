//! One generation directory and when it is removed.

use std::fs;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

/// The prefix of every generation directory under the state-machine directory.
pub(crate) const GENERATION_DIR_PREFIX: &str = "openraft-db-";

/// The directory of one generation, shared by every handle to that generation.
///
/// It is removed when the last handle drops, unless the generation was persisted by
/// naming it in `CURRENT`.
#[derive(Debug)]
pub(crate) struct GenerationDir {
    path: PathBuf,
    remove_on_drop: AtomicBool,
}

impl GenerationDir {
    pub(crate) fn new(path: PathBuf, remove_on_drop: bool) -> Self {
        Self {
            path,
            remove_on_drop: AtomicBool::new(remove_on_drop),
        }
    }

    pub(crate) fn path(&self) -> &std::path::Path {
        &self.path
    }

    /// Keep the directory when the last handle drops.
    pub(crate) fn persist(&self) {
        self.remove_on_drop.store(false, Ordering::Relaxed);
    }

    /// Remove the directory when the last handle drops.
    pub(crate) fn mark_for_removal(&self) {
        self.remove_on_drop.store(true, Ordering::Relaxed);
    }
}

impl Drop for GenerationDir {
    fn drop(&mut self) {
        if !self.remove_on_drop.load(Ordering::Relaxed) {
            return;
        }
        // A read-only handle that is still open keeps its files. The owner of the handle
        // is responsible for dropping it before the generation.
        if let Err(error) = fs::remove_dir_all(&self.path)
            && error.kind() != io::ErrorKind::NotFound
        {
            tracing::warn!(path = %self.path.display(), %error, "failed to remove a RocksDB generation");
        }
    }
}
