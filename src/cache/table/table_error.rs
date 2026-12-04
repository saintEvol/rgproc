use crate::cache::DataCursor;
use crate::cache::HistoryId;

/// Why a view did not take a change batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TableError {
    /// The batch is of another history than the view.
    HistoryChanged { left: HistoryId },
    /// The batch does not follow where the view is: a batch in between is missing.
    Gap {
        applied: DataCursor,
        before: DataCursor,
    },
    /// The view is at no cursor. A batch does not start a view: it has to be loaded.
    NoCursor,
    /// Applying the whole batch would exceed the decoded data budget.
    Capacity,
}
