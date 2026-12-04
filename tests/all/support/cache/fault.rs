/// A fault a store plays on the stream of its changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fault {
    /// Every change is answered twice, for good.
    RepeatEach,
    /// Once two changes came after the cursor together, answer with the second only.
    SkipOne,
    /// Say once that the changes after the cursor are no longer kept.
    ClaimCompacted,
    /// Refuse once to answer a reading of the changes, as a store that cannot be
    /// reached is.
    RefuseOnce,
    /// Say once that the changes after the cursor are no longer kept.
    BehindOnce,
    /// Take a change once, and answer as a store whose answer was lost does: with a
    /// failure.
    LoseAnswerOnce,
    /// Refuse a change once, as a store that does not let this caller change that key
    /// does. Nothing is committed.
    RefuseChangeOnce,
    /// Refuse a reading of the changes once, as a source that does not let this
    /// process read the dataset does.
    RefuseReadingOnce,
    /// Refuse a change once, as a store that was rebuilt meanwhile is: its history is
    /// not the one the caller read from. Nothing is committed.
    ChangeOfAnotherHistoryOnce,
    /// Refuse once to say where the store is, and to give a snapshot of it, as a store
    /// that cannot be loaded from is.
    RefuseLoadingOnce,
    /// For good, say that what comes after the cursor is no longer kept when a change
    /// came, and refuse to say where the store is or to give a snapshot: a store that
    /// lost its changes, and cannot be loaded from.
    LostChanges,
}
