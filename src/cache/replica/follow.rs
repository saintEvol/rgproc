use std::sync::Weak;
use std::time::Duration;
use std::time::Instant;

use crate::cache::DatasetSource;
use crate::cache::Interrupt;
use crate::cache::SourceError;
use crate::cache::dataset::Dataset;
use crate::cache::replica::step::Step;
use crate::cache::table::TableError;

/// How soon a view that just took a change asks for the next one.
const SOON: Duration = Duration::from_millis(2);

/// How long a view that found nothing to take waits before it asks again.
const LATER: Duration = Duration::from_millis(50);

/// How long a view has to take changes in for before what ends it is a new problem,
/// which is tried again soon rather than after the pause it left off with.
const SETTLED: Duration = Duration::from_secs(1);

/// Apply every change as it comes, until the view loses continuity with the source.
///
/// The dataset is held for one step at a time only, and never while the source is
/// asked.
pub(super) async fn follow(
    dataset: &Weak<Dataset>,
    source: &dyn DatasetSource,
    pause: &mut Duration,
) -> Step {
    let mut idle = SOON;
    let mut taking_since: Option<Instant> = None;
    loop {
        let (asked, view) = {
            // The dataset is held for one step only: a dataset that nobody holds any
            // more goes, and this ends with it.
            let Some(current) = dataset.upgrade() else {
                return Step::Away;
            };
            // Which view it is, is known before where it is: a view replaced in
            // between is seen as another one.
            let view = current.table().generation();
            let Some(at) = current.table().applied() else {
                return Step::Lost;
            };
            (at, view)
        };
        let answer = source.changes_after(asked).await;
        let Some(current) = dataset.upgrade() else {
            return Step::Away;
        };
        // The view was taken away, or loaded again, by a call while the source was
        // asked. What the source said is of the view that was, and is said of no
        // other: the next round reads the view that is now.
        if current.table().generation() != view {
            return Step::Ready;
        }
        let moved = match answer {
            Ok(batches) if batches.is_empty() => false,
            Ok(batches) => {
                for batch in &batches {
                    match current.table().apply_as(batch, view) {
                        // The view started over or was replaced under the answer: the
                        // next round reads the view that is now, and nothing is said of
                        // it here.
                        Ok(None) => return Step::Ready,
                        Ok(Some(_)) => {}
                        Err(error) => {
                            // A change that is not of the history of the view, or that
                            // does not follow it, is not applied. The view cannot skip
                            // what it missed: it is loaded again.
                            // Said of the view the answer was for, and of no other,
                            // wherever it is said.
                            match error {
                                TableError::Capacity => {
                                    current.interrupt_as(view, Interrupt::Capacity);
                                    return Step::Full(batch.after);
                                }
                                TableError::HistoryChanged { .. } => {
                                    current.interrupt_as(view, Interrupt::HistoryChanged);
                                }
                                TableError::Gap { .. } => {
                                    current.interrupt_as(view, Interrupt::Behind);
                                }
                                // Cannot come: a view that loses its cursor starts over
                                // first, which is answered as that.
                                TableError::NoCursor => {}
                            }
                            return Step::Lost;
                        }
                    }
                }
                current.table().applied() != Some(asked)
            }
            Err(error) => return ended(&current, error),
        };
        // The source answered from where the view is: the view is where it is said
        // to be.
        current.refresh();
        drop(current);
        // A view that took changes in for a while followed its source in peace.
        // Whatever ends such a round is new, and is tried again soon.
        match taking_since {
            Some(since) if since.elapsed() >= SETTLED => *pause = SOON,
            Some(_) => {}
            None => taking_since = Some(Instant::now()),
        }
        // Nothing moved the view on. The next ask comes after a pause that grows, up to
        // a point: a source that answers with what does not move it is not asked again
        // without end either.
        if !moved {
            tokio::time::sleep(idle).await;
            idle = (idle * 2).min(LATER);
        } else {
            idle = SOON;
        }
    }
}

/// Take a failure of the source as the view being interrupted, and say how following
/// ended: the source is away or busy, or the view cannot continue from where it is.
fn ended(current: &Dataset, error: SourceError) -> Step {
    current.fail(error.clone());
    match error {
        SourceError::Unavailable(_) | SourceError::Indeterminate(_) | SourceError::Busy => {
            Step::Away
        }
        SourceError::HistoryChanged { .. }
        | SourceError::Compacted { .. }
        | SourceError::NotPermitted
        | SourceError::Conflict { .. }
        | SourceError::TooLarge
        | SourceError::Capacity => Step::Lost,
    }
}
