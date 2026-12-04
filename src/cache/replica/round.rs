use std::sync::Weak;
use std::time::Duration;

use crate::cache::CachePhase;
use crate::cache::DataCursor;
use crate::cache::DatasetSource;
use crate::cache::Interrupt;
use crate::cache::SourceError;
use crate::cache::dataset::Dataset;
use crate::cache::replica::follow::follow;
use crate::cache::replica::step::Step;
use crate::cache::snapshot_load::read_snapshot;
use crate::cache::table::TableError;

/// Bring the view to where it can follow the source, as `step` says it needs, and
/// follow until that ends.
///
/// The dataset is never held across an await: a dataset that nobody holds any more goes
/// in the middle of a round too, and the round ends with it.
pub(super) async fn round(
    dataset: &Weak<Dataset>,
    source: &dyn DatasetSource,
    step: Step,
    pause: &mut Duration,
) -> Step {
    let began = match step {
        Step::Lost => load(dataset, source).await,
        // A view that does not fit is asked whether anything changed since the dataset
        // was seen not to fit, before anything is loaded.
        Step::Full(seen) => {
            // A ready view that already reached this point can be followed.
            // Otherwise see whether the source has moved past the over-budget
            // revision. The local view still holds its last complete revision.
            let Some(current) = dataset.upgrade() else {
                return Step::Away;
            };
            let phase = current.phase();
            let at = current.table().applied();
            drop(current);
            if phase == CachePhase::Ready
                && at.is_some_and(|at| at.history == seen.history && !at.is_before(&seen))
            {
                resume(dataset, source).await
            } else if at.is_none() && phase != CachePhase::Interrupted(Interrupt::Capacity) {
                load(dataset, source).await
            } else {
                match smaller_now(dataset, source, seen).await {
                    Step::Lost => load(dataset, source).await,
                    other => other,
                }
            }
        }
        // What cannot be continued is loaded in this round, not after a pause.
        Step::Ready | Step::Away => match resume(dataset, source).await {
            Step::Lost => load(dataset, source).await,
            continued => continued,
        },
    };
    match began {
        Step::Ready => follow(dataset, source, pause).await,
        ended => ended,
    }
}

/// Continue a view that is at a cursor, as long as the source is of its history.
async fn resume(dataset: &Weak<Dataset>, source: &dyn DatasetSource) -> Step {
    let applied = {
        let Some(current) = dataset.upgrade() else {
            return Step::Away;
        };
        let Some(applied) = current.table().applied() else {
            return Step::Lost;
        };
        applied
    };
    match source.head().await {
        Ok(head) if head.history == applied.history => Step::Ready,
        Ok(_) => {
            interrupt(dataset, Interrupt::HistoryChanged);
            Step::Lost
        }
        Err(error) => refused(dataset, error),
    }
}

/// Say whether a view that does not fit the dataset is loaded again: it is, once
/// anything changed after `seen`, where the source was when the dataset was seen not
/// to fit.
///
/// What makes a dataset smaller is not known from its changes alone: a removal does,
/// and so does a value overwritten with a smaller one. One question to the source says
/// whether to look at all: a snapshot is not taken while nothing changed.
async fn smaller_now(
    dataset: &Weak<Dataset>,
    source: &dyn DatasetSource,
    seen: DataCursor,
) -> Step {
    match source.changes_after(seen).await {
        // Nothing changed since: the dataset is as it was.
        Ok(batches) if batches.is_empty() => Step::Full(seen),
        // Something changed: the view is loaded again, and found to fit or not.
        Ok(_) => Step::Lost,
        // The source is away, or busy: it is asked again later.
        Err(SourceError::Unavailable(_) | SourceError::Indeterminate(_) | SourceError::Busy) => {
            Step::Full(seen)
        }
        // What came since is no longer kept, is of another history, or is refused:
        // whether the dataset is smaller is read from a snapshot.
        Err(error) => refused(dataset, error),
    }
}

/// Say that the dataset does not fit this process, as the source was at `seen`.
///
/// Not when the view that is took in everything up to `seen` since, and fits: a change
/// committed through this process while the snapshot was read made the dataset fit
/// again after it was taken, and the view is simply continued from where it is. To say
/// of a view that is ready that it does not fit would refuse it until the next round.
fn too_big(dataset: &Weak<Dataset>, seen: DataCursor) -> Step {
    let fits_again = dataset.upgrade().is_some_and(|current| {
        current.commits_here() && current.table().took_in(&seen) && current.table().fits()
    });
    if fits_again {
        return Step::Ready;
    }
    tracing::debug!(%seen, "the dataset does not fit the view");
    interrupt(dataset, Interrupt::Capacity);
    Step::Full(seen)
}

/// Load the view from a snapshot, take it to a barrier, and put it in front of the
/// readers in one step.
///
/// Nothing of it can be read while it loads. The barrier is where the source was when
/// the snapshot was in: everything up to it is applied before the view is published,
/// so a reader never sees half of what was committed by then.
///
/// A view that could not be loaded is not given up on: the next round tries to continue
/// it from where it was, and loads it again when that is not possible.
async fn load(dataset: &Weak<Dataset>, source: &dyn DatasetSource) -> Step {
    // The view is not said to be loading until there is a snapshot to load: one that is
    // interrupted for a reason that stands stays so.
    let snapshot = match source.open_snapshot().await {
        Ok(snapshot) => snapshot,
        Err(error) => return refused(dataset, error),
    };
    let capacity = match dataset.upgrade() {
        Some(current) => {
            // A view that does not fit stays said so while it is loaded again: a
            // change may make it fit, and is taken in meanwhile.
            if current.phase() != CachePhase::Interrupted(Interrupt::Capacity) {
                current.view().set(CachePhase::CatchingUp);
            }
            current.spec().capacity
        }
        // The dataset is gone: the host holds the snapshot for this view no longer.
        None => {
            snapshot.done().await;
            return Step::Away;
        }
    };
    let loaded = read_snapshot(snapshot.as_ref(), capacity, || dataset.strong_count() > 0).await;
    // However reading went, the host holds the snapshot for this view no longer.
    snapshot.done().await;
    let mut state = match loaded {
        // The dataset does not fit this process. Nothing of it is put in front of the
        // readers, and the view says why it is not ready. What has to come after the
        // snapshot for the dataset to be smaller is read later.
        Ok(None) => return too_big(dataset, snapshot.cursor()),
        Ok(Some(state)) => state,
        Err(error) => return refused(dataset, error),
    };
    let from = state.applied().expect("a loaded view is at a cursor");
    let head = match source.head().await {
        Ok(head) => head,
        Err(error) => return refused(dataset, error),
    };
    // The source started another history between the snapshot and now. Its changes
    // cannot be followed from the snapshot: the next load takes the new history.
    if head.history != from.history {
        interrupt(dataset, Interrupt::HistoryChanged);
        return Step::Lost;
    }
    let mut at = from;
    while at.is_before(&head) {
        // A dataset that nobody holds any more is not loaded any further.
        if dataset.strong_count() == 0 {
            return Step::Away;
        }
        let batches = match source.changes_after(at).await {
            Ok(batches) => batches,
            Err(error) => return refused(dataset, error),
        };
        // The view is not put in front of the readers as complete up to the barrier
        // while the source gives nothing of what it says comes before it.
        if batches.is_empty() {
            return withheld(
                dataset,
                format!("nothing follows {at}, though the head is {head}"),
            );
        }
        let mut moved = false;
        for batch in &batches {
            match state.apply(batch) {
                Ok(true) => {
                    at = batch.after;
                    moved = true;
                }
                // A batch the staged view has is not one that moves it on.
                Ok(false) => {}
                Err(error) => {
                    // What comes after the snapshot is not of its history, or does
                    // not follow it: the view is loaded again from what is there now.
                    let why = match error {
                        TableError::Capacity => return too_big(dataset, batch.after),
                        TableError::HistoryChanged { .. } => Interrupt::HistoryChanged,
                        TableError::Gap { .. } => Interrupt::Behind,
                        TableError::NoCursor => {
                            Interrupt::Load("the view is at no cursor".to_owned())
                        }
                    };
                    interrupt(dataset, why);
                    return Step::Lost;
                }
            }
        }
        if !moved {
            return withheld(dataset, format!("no change follows {at}"));
        }
    }
    let Some(current) = dataset.upgrade() else {
        return Step::Away;
    };
    // The view is complete up to the barrier: it is ready as it is put in front of the
    // readers.
    current.table().install(state);
    current.refresh();
    Step::Ready
}

/// Take it as the source being away that it withholds what it says it has: the view
/// waits for it, and is not put in front of the readers as if it were complete.
fn withheld(dataset: &Weak<Dataset>, what: String) -> Step {
    refused(dataset, SourceError::Unavailable(what))
}

/// Take a failure of the source as the view being interrupted, and say what the next
/// round does: wait for the source when it is away or busy, load the view again when
/// what it says will not change by waiting.
fn refused(dataset: &Weak<Dataset>, error: SourceError) -> Step {
    let next = match error {
        SourceError::Unavailable(_) | SourceError::Indeterminate(_) | SourceError::Busy => {
            Step::Away
        }
        SourceError::HistoryChanged { .. }
        | SourceError::Compacted { .. }
        | SourceError::NotPermitted
        | SourceError::Conflict { .. }
        | SourceError::TooLarge
        | SourceError::Capacity => Step::Lost,
    };
    tracing::debug!(?error, next = ?next, "the view could not be brought to where it follows its source");
    fail(dataset, error);
    next
}

fn fail(dataset: &Weak<Dataset>, error: impl Into<Interrupt>) {
    if let Some(current) = dataset.upgrade() {
        current.fail(error);
    }
}

fn interrupt(dataset: &Weak<Dataset>, interrupt: Interrupt) {
    if let Some(current) = dataset.upgrade() {
        current.interrupt(interrupt);
    }
}

#[cfg(test)]
mod tests;
