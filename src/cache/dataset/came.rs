use crate::cache::CacheError;

/// How taking in what the source gave ended, before it is said of the view.
pub(super) enum Came {
    /// The view the source was asked for is gone: it was taken away, or loaded again,
    /// while the source was asked. What the source said is of that view, and is said
    /// of no other: the view that is now answers for itself.
    Gone,
    /// The source failed, or the view that is `view` cannot take in what it gave.
    /// What that means for that view is said, and for no other.
    Failed { view: u64, error: CacheError },
}
