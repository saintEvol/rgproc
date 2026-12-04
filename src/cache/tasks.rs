use std::sync::Mutex;
use std::sync::PoisonError;

use tokio::task::JoinHandle;

/// The tasks that keep a dataset current in this process.
///
/// They belong to the dataset: when it goes, they are stopped, and nothing it started
/// outlives it.
#[derive(Default)]
pub(crate) struct Tasks {
    running: Mutex<Vec<JoinHandle<()>>>,
}

impl Tasks {
    /// Keep `task` with the dataset.
    pub(crate) fn keep(&self, task: JoinHandle<()>) {
        self.lock().push(task);
    }
}

impl Drop for Tasks {
    fn drop(&mut self) {
        for task in self.lock().drain(..) {
            task.abort();
        }
    }
}

impl std::fmt::Debug for Tasks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} tasks", self.lock().len())
    }
}

impl Tasks {
    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<JoinHandle<()>>> {
        self.running.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
