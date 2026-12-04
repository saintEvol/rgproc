use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::Weak;
use std::time::Duration;

use futures::FutureExt;
use tokio::sync::watch;

use crate::cache::CachePhase;
use crate::cache::DatasetSource;
use crate::cache::Interrupt;
use crate::cache::dataset::Dataset;

use super::round::round;
use super::step::Step;

/// How soon a round that ended is followed by the next one, at least.
const SOON: Duration = Duration::from_millis(2);

/// How long a view that made no progress waits before the next round, at most.
const RETRY: Duration = Duration::from_secs(1);

/// How long a view waits before it is asked again, at most, when what keeps it from
/// being current does not change from one second to the next: a view that may not read
/// the dataset, and one that does not fit it.
const LATER: Duration = Duration::from_secs(30);

/// Start keeping the view of the dataset current. The task belongs to the dataset.
pub(crate) fn spawn(dataset: &Arc<Dataset>) {
    let Some(source) = dataset.followed() else {
        return;
    };
    // A view that was loaded by whoever opened the dataset continues from where it is.
    // Any other view is loaded first.
    let step = if dataset.table().applied().is_some() {
        Step::Ready
    } else {
        Step::Lost
    };
    dataset.tasks().keep(tokio::spawn(keep_current(
        Arc::downgrade(dataset),
        source,
        step,
        dataset.view().commits(),
    )));
}

/// Keep the view current for as long as the dataset is.
///
/// A view that has to be loaded is loaded from a snapshot, and one that is at a cursor
/// of the history the source is in continues from there. Either way, every change that
/// comes after is applied as it comes, until the view loses continuity with the source.
/// Then it is said so, and the next round loads the view again, or continues it.
///
/// The task holds the dataset weakly. It belongs to the dataset, so a dataset that
/// nobody holds any more must not be kept alive by it.
async fn keep_current(
    dataset: Weak<Dataset>,
    source: Arc<dyn DatasetSource>,
    mut step: Step,
    mut commits: watch::Receiver<u64>,
) {
    let mut pause = SOON;
    loop {
        // A failure of the round itself is not let end this task without a word:
        // whatever the view is, the next round reads it from the dataset.
        step = match AssertUnwindSafe(round(&dataset, source.as_ref(), step, &mut pause))
            .catch_unwind()
            .await
        {
            Ok(step) => step,
            Err(_) => {
                tracing::error!("a round of keeping a view current failed; another is tried");
                step
            }
        };
        // What stands until it is told otherwise: a view that may not read the dataset,
        // one that does not fit it, and one whose process lost the name it hosts under.
        let settled = matches!(step, Step::Full(_))
            || dataset.upgrade().is_some_and(|current| {
                matches!(
                    current.phase(),
                    CachePhase::Interrupted(Interrupt::NotPermitted | Interrupt::NotHeld)
                )
            });
        // A round waits before it is tried again, and the wait grows while no round
        // gets on, so that a source that is away, or a view that cannot be loaded, is
        // not asked without end. What stands until it is told otherwise is waited for
        // from the first, and more and more rarely, up to a while: a view that does
        // not fit is not loaded again for every change that comes.
        let floor = if settled { RETRY } else { SOON };
        let longest = if settled { LATER } else { RETRY };
        let wait = waiting(&mut pause, floor, longest);
        // Where the view stands may be changed by a call meanwhile: a view that fits
        // again because of a change committed through this process is followed at
        // once, and not once the pause is over. The pause is left twice as long all
        // the same, as if the wait had gone by.
        let mut standing = dataset.upgrade().map(|current| current.view().subscribe());
        tokio::select! {
            _ = tokio::time::sleep(wait) => {}
            _ = commits.changed() => {}
            moved = async {
                match standing.as_mut() {
                    Some(standing) => standing.changed().await,
                    None => std::future::pending().await,
                }
            } => {
                let _ = moved;
            }
        }
    }
}

/// How long to wait before the next round, from the pause the round before left and
/// what the round that ended allows: at least `floor`, and at most `longest`. The pause
/// is left twice as long as the wait, up to `longest`.
///
/// The wait is cut to what is allowed before it is waited, not after: a round that
/// ended after a long wait was left behind does not wait it out once what ended says
/// the next round may come soon.
fn waiting(pause: &mut Duration, floor: Duration, longest: Duration) -> Duration {
    let wait = (*pause).max(floor).min(longest);
    *pause = (wait * 2).min(longest);
    wait
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use crate::cache::Allowed;
    use crate::cache::CachePhase;
    use crate::cache::Change;
    use crate::cache::ChangeRequest;
    use crate::cache::DatasetId;
    use crate::cache::DatasetSource;
    use crate::cache::DatasetSpec;
    use crate::cache::Encoding;
    use crate::cache::Interrupt;
    use crate::cache::dataset::Dataset;
    use crate::cache::fill::Fill;
    use crate::cache::host::Host;
    use crate::cache::replica::spawn;
    use crate::cache::replica::testing::Rebuilt;

    use super::LATER;
    use super::RETRY;
    use super::SOON;
    use super::waiting;

    #[test]
    fn a_long_wait_left_behind_is_not_waited_out_once_soon_is_allowed_again() {
        // A view that was not loaded for a while leaves the longest wait behind.
        let mut pause = LATER;
        // Then rounds end in ways that are tried again soon.
        assert_eq!(waiting(&mut pause, SOON, RETRY), RETRY);
        assert_eq!(pause, RETRY);
        assert_eq!(waiting(&mut pause, SOON, RETRY), RETRY);
    }

    #[test]
    fn the_wait_grows_from_what_is_allowed_up_to_the_longest() {
        let mut pause = SOON;
        assert_eq!(waiting(&mut pause, RETRY, LATER), RETRY);
        assert_eq!(pause, RETRY * 2);
        assert_eq!(waiting(&mut pause, RETRY, LATER), RETRY * 2);
        assert_eq!(pause, RETRY * 4);
        // What stands is never waited for longer than the longest, whatever was left
        // behind.
        let mut pause = LATER * 2;
        assert_eq!(waiting(&mut pause, RETRY, LATER), LATER);
        assert_eq!(pause, LATER);
    }

    #[tokio::test(start_paused = true)]
    async fn a_view_that_fits_again_is_followed_at_once_and_not_once_the_wait_is_over() {
        let source = Arc::new(Rebuilt::new());
        let behind: Arc<dyn DatasetSource> = source.clone();
        let dataset = Arc::new(Dataset::hosted(
            DatasetSpec::replicated(
                DatasetId::new("example", "prices").unwrap(),
                Encoding::parse("text").unwrap(),
                40,
                Allowed {
                    readers: BTreeSet::new(),
                    writers: BTreeSet::new(),
                },
            ),
            Arc::new(Host {
                source: behind,
                fill: Fill::None,
                ownership: None,
            }),
        ));
        dataset.load_whole().await.unwrap();
        // Its own change makes the view past its capacity.
        dataset
            .commit_here(ChangeRequest::one(Change::put(b"key", vec![b'v'; 100])))
            .await
            .unwrap();

        // The task that keeps the view current finds that it does not fit, and waits
        // longer and longer between its looks: twice the longest wait on, it is in
        // its longest wait.
        spawn(&dataset);
        tokio::time::sleep(LATER * 2).await;
        assert_eq!(
            dataset.phase(),
            CachePhase::Interrupted(Interrupt::Capacity)
        );

        // Its own change wakes the follower to rebuild the view before its next
        // scheduled retry.
        let mut phase = dataset.view().subscribe();
        dataset
            .commit_here(ChangeRequest::one(Change::put(b"key", b"small".to_vec())))
            .await
            .unwrap();
        tokio::time::timeout(
            RETRY / 10,
            phase.wait_for(|phase| *phase == CachePhase::Ready),
        )
        .await
        .expect("the commit wakes the follower before its retry timer")
        .unwrap();
        // A change committed directly at the source is followed again.
        source.commit(Change::put(b"another", vec![b'v'; 10]));
        // Far short of the longest wait.
        tokio::time::sleep(RETRY).await;
        assert_eq!(
            dataset.table().get(b"another").as_deref(),
            Some(&b"vvvvvvvvvv"[..])
        );
    }
}
