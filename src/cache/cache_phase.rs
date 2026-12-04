use crate::cache::Interrupt;

/// Where the view of a dataset in this process is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CachePhase {
    /// The view is being set up, and holds nothing yet.
    Initializing,
    /// The view is loading, or catching up with the changes made while it loaded.
    /// Its keys cannot be read yet.
    CatchingUp,
    /// The view applied the dataset up to its cursor, and is kept there.
    Ready,
    /// The view is not continuously confirmed any more, or never became ready.
    Interrupted(Interrupt),
}
