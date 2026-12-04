use crate::cache::DataCursor;

/// How a round of keeping a view current ended, which is also what the next round
/// starts from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Step {
    /// The view is at a cursor of the history the source is in, and takes what comes
    /// after it.
    Ready,
    /// The source could not be reached, or would not answer. The view stays where it is
    /// until it is back.
    Away,
    /// The view cannot continue from where it is, and is loaded again: it has no
    /// cursor, or was told that what comes after its cursor is no longer kept, is of
    /// another history, or does not follow it.
    Lost,
    /// The dataset does not fit the capacity this process gave it, as the source was
    /// at the cursor. The view is not followed.
    ///
    /// Only a removal after that cursor can have made the dataset smaller, so only
    /// that is a reason to load the view again: not a whole snapshot for every change
    /// that cannot help it.
    Full(DataCursor),
}
