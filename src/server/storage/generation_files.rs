//! The `CURRENT` file that names the active generation, and the cleanup of the others.

use std::fs;
use std::io;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;

use tempfile::NamedTempFile;

use crate::server::storage::generation_dir::GENERATION_DIR_PREFIX;

/// Holds the name of the active generation.
pub(crate) const CURRENT_FILE: &str = "CURRENT";

/// The generation named by `CURRENT`, or `None` when the file does not exist.
pub(crate) fn read_current(base_dir: &Path) -> io::Result<Option<PathBuf>> {
    match fs::read_to_string(base_dir.join(CURRENT_FILE)) {
        Ok(content) => Ok(Some(base_dir.join(content.trim()))),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// Replace `CURRENT` atomically by renaming a synced temporary file over it.
pub(crate) fn write_current(base_dir: &Path, name: &str) -> io::Result<()> {
    let mut temporary = NamedTempFile::new_in(base_dir)?;
    writeln!(temporary, "{name}")?;
    temporary.as_file().sync_all()?;
    temporary
        .persist(base_dir.join(CURRENT_FILE))
        .map_err(|error| error.error)?;
    Ok(())
}

/// Make the directory entries of `path` durable.
#[cfg(unix)]
pub(crate) fn sync_directory(path: &Path) -> io::Result<()> {
    fs::File::open(path)?.sync_all()
}

/// Make the directory entries of `path` durable.
#[cfg(not(unix))]
pub(crate) fn sync_directory(_path: &Path) -> io::Result<()> {
    // This platform offers no portable way to sync a directory. Machine-failure
    // durability of a generation switch is not established here.
    Ok(())
}

/// Remove every generation under `base_dir` other than `active_path`.
///
/// A leftover generation comes from a checkpoint, a received snapshot or an interrupted
/// switch. The active generation was opened first, so whatever else carries the prefix
/// is not in use.
pub(crate) fn remove_inactive_generations(base_dir: &Path, active_path: &Path) -> io::Result<()> {
    for entry in fs::read_dir(base_dir)? {
        let entry = entry?;
        if entry.file_type()?.is_dir()
            && entry
                .file_name()
                .to_string_lossy()
                .starts_with(GENERATION_DIR_PREFIX)
            && entry.path() != active_path
        {
            fs::remove_dir_all(entry.path())?;
        }
    }
    Ok(())
}
