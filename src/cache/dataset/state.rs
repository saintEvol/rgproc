//! Where the view stands: waiting for it, what it says of itself, how it is loaded,
//! how it recovers, and how it is interrupted.

use std::time::Duration;
use std::time::Instant;

use crate::cache::CacheError;
use crate::cache::CacheMode;
use crate::cache::CachePhase;
use crate::cache::CacheStatus;
use crate::cache::DataCursor;
use crate::cache::Entry;
use crate::cache::Interrupt;
use crate::cache::dataset::Dataset;
use crate::cache::fill::Fill;
use crate::cache::snapshot_load::load_snapshot;

/// How long waiting for the view to be ready goes at least between two attempts to
/// bring it back, whatever moves the view in between.
const ASK_AGAIN: Duration = Duration::from_secs(1);

impl Dataset {
    /// Resolve once the view is applied to `cursor` or beyond it.
    pub(crate) async fn wait_applied(
        &self,
        cursor: DataCursor,
        deadline: Instant,
    ) -> Result<(), CacheError> {
        if self.spec.mode != CacheMode::Replicated
            && self.host.is_some()
            && !self.table.took_in(&cursor)
        {
            let _ = self.wait_ready(deadline).await;
        }
        self.table
            .wait_applied(cursor, deadline)
            .await
            .map_err(|applied| CacheError::Timeout { applied })
    }

    /// Resolve once the view is ready, or say why it is not when the deadline passes.
    ///
    /// A view that this process hosts, and that a call brings back once it may be read
    /// again, is brought back by this one too: waiting for it to be ready is a call.
    ///
    /// While the deadline is not reached, the view is asked again now and then,
    /// whatever moves it: an asking that moves the view itself, by what it fails at, is
    /// no reason to ask again at once, and a source that just said to come back later
    /// is not asked without end.
    pub(crate) async fn wait_ready(&self, deadline: Instant) -> Result<(), CacheError> {
        let mut phase = self.view.subscribe();
        let until = tokio::time::Instant::from_std(deadline);
        // When the view was last asked to be brought back.
        let mut asked: Option<tokio::time::Instant> = None;
        loop {
            if asked.is_none_or(|asked| asked.elapsed() >= ASK_AGAIN) {
                asked = Some(tokio::time::Instant::now());
                // What cannot be brought back before the deadline is waited for no
                // longer.
                let _ = tokio::time::timeout_at(until, self.current()).await;
            }
            if self.phase() == CachePhase::Ready {
                return Ok(());
            }
            // A host that lost its name never becomes ready: that is known now.
            if self.lost() {
                return self.readable();
            }
            // The view is looked at again once it moves, once it may be asked again,
            // or when the deadline passes.
            let again = asked.expect("the view was asked") + ASK_AGAIN;
            match tokio::time::timeout_at(until.min(again), phase.changed()).await {
                // The view moved: it is looked at again.
                Ok(Ok(())) => {
                    phase.borrow_and_update();
                }
                Ok(Err(_)) => return self.readable(),
                // The deadline passed.
                Err(_) if tokio::time::Instant::now() >= until => return self.readable(),
                // The time to ask again came.
                Err(_) => {}
            }
        }
    }

    pub(crate) fn status(&self) -> CacheStatus {
        // What the view reached and when it reached it are said as of one step: the
        // moment is the one of that cursor, and not of a later one.
        let reached = self.table.reached();
        CacheStatus {
            phase: self.phase(),
            applied: reached.map(|(cursor, _)| cursor),
            applied_at: reached.map(|(_, at)| at),
            ready_at: self.view.ready_at(),
            bytes: self.table.bytes(),
            capacity: self.spec.capacity,
            traffic: self.traffic.traffic(),
            received: self
                .hosted
                .get()
                .map(|hosted| hosted.received().traffic())
                .unwrap_or_default(),
        }
    }

    /// Every key and value of the view, in key order.
    pub(crate) fn entries(&self) -> Result<Vec<Entry>, CacheError> {
        self.held()?;
        Ok(self.table.entries())
    }

    /// Load the whole dataset into the view, before anything reads it.
    ///
    /// This is how a process that holds a full replica of a dataset starts, whatever
    /// is behind the dataset: its view is a snapshot of the dataset, taken to where the
    /// source is now.
    pub(crate) async fn load_whole(&self) -> Result<(), CacheError> {
        let host = self
            .host
            .as_ref()
            .expect("a hosted dataset has what commits its changes");
        let state = match load_snapshot(host.source.as_ref(), self.spec.capacity).await {
            Ok(Some(state)) => state,
            // The dataset does not fit this process. Nothing of it is put in front of
            // the readers, and the view says why it is not ready.
            Ok(None) => {
                self.interrupt(Interrupt::Capacity);
                return Err(CacheError::Capacity);
            }
            Err(error) => return Err(self.failed(error)),
        };
        self.table.install(state);
        // Catching up says where the view stands once it is done.
        self.catch_up().await
    }

    /// Load the view from what commits the changes, before anything reads it.
    ///
    /// Behind a store, the view holds what it is asked for and starts where the store
    /// is. Otherwise the view is the whole dataset, and starts as a snapshot of it.
    pub(crate) async fn load(&self) -> Result<(), CacheError> {
        let host = self
            .host
            .as_ref()
            .expect("a hosted dataset has what commits its changes");
        if matches!(host.fill, Fill::Store) {
            // The view holds what it is asked for, and starts at where the store is.
            let head = match host.source.head().await {
                Ok(head) => head,
                Err(error) => return Err(self.failed(error)),
            };
            self.table.adopt(head);
        } else {
            // The view is the whole dataset, and starts as a snapshot of it.
            let loaded = load_snapshot(host.source.as_ref(), self.spec.capacity).await;
            let state = match loaded {
                Ok(Some(state)) => state,
                // The dataset does not fit this process. Nothing of it is put in front
                // of the readers, and the view says why it is not ready.
                Ok(None) => {
                    self.interrupt(Interrupt::Capacity);
                    return Err(CacheError::Capacity);
                }
                Err(error) => return Err(self.failed(error)),
            };
            self.table.install(state);
        }
        self.catch_up().await
    }

    /// Make sure the view may be read now.
    ///
    /// A view that this process hosts, and that lost touch with what commits its
    /// changes, is not left that way: before it is used again it takes in what it
    /// missed, or is loaded again when it cannot. A replicated dataset leaves that to
    /// its follower, which goes on without a call.
    pub(crate) async fn current(&self) -> Result<(), CacheError> {
        self.make_current(None).await
    }

    /// A single receipt can supply the read barrier if every earlier confirmation
    /// was already checked. With outstanding receipts, ask for the authoritative head.
    pub(super) async fn make_current(
        &self,
        receipt: Option<(u64, DataCursor)>,
    ) -> Result<(), CacheError> {
        if self.readable().is_ok() {
            return Ok(());
        }
        if self.host.is_none() || self.spec.mode == CacheMode::Replicated {
            return self.readable();
        }
        self.held()?;
        // One caller at a time brings the view back: each other finds it back, or
        // still not, when that one is done.
        let _recovering = self.recovering.lock().await;
        if self.readable().is_ok() {
            return Ok(());
        }
        let phase = self.view.phase();
        let at_cursor = self.table.applied().is_some();
        let confirmed_writes = self.view.confirmed_writes();
        let commit_cursor = receipt.and_then(|(writes, cursor)| {
            (writes == confirmed_writes && self.view.is_synchronized_through(writes - 1))
                .then_some(cursor)
        });
        let recovered = match phase {
            CachePhase::Ready => match commit_cursor {
                Some(cursor) => self.catch_up_to(cursor).await,
                None => self.catch_up().await,
            },
            CachePhase::Interrupted(Interrupt::Capacity) if self.view.has_pending_writes() => {
                self.load().await
            }
            // What it missed is still there to be read.
            CachePhase::Interrupted(Interrupt::Disconnected | Interrupt::Load(_)) if at_cursor => {
                self.catch_up().await
            }
            // What it missed is no longer kept, or is of another history.
            CachePhase::Interrupted(Interrupt::Behind | Interrupt::HistoryChanged) => {
                self.load().await
            }
            // A view that holds nothing was taken away, as the source would not let
            // this process read the dataset, or loading it failed. It is loaded again:
            // whether it may be is the source's to say, and waiting heals neither.
            // Only a view that holds nothing because the dataset does not fit is not
            // loaded again for every call: it is looked at once something changed.
            CachePhase::Interrupted(interrupt)
                if !at_cursor && interrupt != Interrupt::Capacity =>
            {
                self.load().await
            }
            _ => return self.readable(),
        };
        // Catching up, or loading and then catching up, said where the view stands
        // once it was done. What could not be recovered is what the view says of
        // itself, and what the call that needed the view answers with.
        if matches!(recovered, Ok(()) | Err(CacheError::Capacity)) {
            self.view.synchronized_through(confirmed_writes);
        }
        recovered?;
        self.readable()
    }

    /// Say where the view is, from what it holds.
    ///
    /// A view at no cursor holds nothing of the dataset, and is not said to be ready.
    pub(crate) fn refresh(&self) {
        self.table
            .refresh(|fits| self.view.set(Self::standing(fits)));
    }

    /// Say where the view that is `generation` is, from what it holds, and only while
    /// it still is that view: whether it was, so that nothing is said of a view that
    /// was replaced in between.
    pub(crate) fn refresh_if(&self, generation: u64) -> bool {
        self.table
            .refresh_as(generation, |fits| self.view.set(Self::standing(fits)))
    }

    /// Where a view stands from whether it fits: ready, or interrupted for capacity.
    fn standing(fits: bool) -> CachePhase {
        if fits {
            CachePhase::Ready
        } else {
            CachePhase::Interrupted(Interrupt::Capacity)
        }
    }

    pub(crate) fn interrupt(&self, interrupt: Interrupt) {
        self.view.set(CachePhase::Interrupted(interrupt));
    }

    /// Say of the view that is `generation` that it is interrupted, and only while it
    /// still is that view: what was found of a view that was replaced in between is
    /// not said of the one that is now.
    pub(crate) fn interrupt_as(&self, generation: u64, interrupt: Interrupt) {
        self.table
            .say(Some(generation), |_| self.interrupt(interrupt));
    }

    /// Take a failure as the view being interrupted, and for what it says.
    ///
    /// A process that may no longer read the dataset has its view taken away. The view
    /// says it is not current before anything is taken, so that no caller finds it
    /// ready over nothing.
    pub(crate) fn fail(&self, error: impl Into<Interrupt>) {
        self.fail_as(None, error);
    }

    /// Take a failure of the view that is `generation` as [`Dataset::fail`] does, and
    /// only while the view still is that one: a failure found of a view that was
    /// replaced in between is not said of the one that is now, nor takes it away.
    pub(crate) fn fail_as(&self, generation: Option<u64>, error: impl Into<Interrupt>) {
        let interrupt = error.into();
        if interrupt == Interrupt::NotPermitted {
            // Said under the lock that takes the view away: no caller finds the view
            // ready in between, and no caller is told it is ready over nothing.
            self.table.clear(generation, || self.interrupt(interrupt));
            return;
        }
        self.table.say(generation, |_| self.interrupt(interrupt));
    }

    /// Take a failure of the view that is `generation` as the view being interrupted,
    /// as [`Dataset::failed`] does, and only while it still is that view.
    pub(in crate::cache::dataset) fn failed_as(
        &self,
        generation: u64,
        error: impl Into<CacheError>,
    ) -> CacheError {
        let error = error.into();
        if matches!(
            &error,
            CacheError::Unavailable(_)
                | CacheError::Interrupted(_)
                | CacheError::NotPermitted
                | CacheError::Capacity
        ) {
            self.fail_as(Some(generation), error.clone());
        }
        error
    }

    /// Take a failure of a call as the view being interrupted, when it says that the
    /// view may not be current with what commits its changes: the source is away, is
    /// of another history, no longer keeps what the view asks for, or no longer lets
    /// this process read. Says the failure as the caller gets it.
    pub(super) fn failed(&self, error: impl Into<CacheError>) -> CacheError {
        let error = error.into();
        if matches!(
            &error,
            CacheError::Unavailable(_) | CacheError::Interrupted(_) | CacheError::NotPermitted
        ) {
            self.fail(error.clone());
        }
        error
    }

    /// What a call that needs the view to hold something is answered when it holds
    /// nothing: why the view says it may not be read, or that it is not loaded.
    pub(crate) fn holds_nothing(&self) -> CacheError {
        self.readable().err().unwrap_or(CacheError::NotLoaded)
    }

    /// Whether a call may read the view now.
    pub(crate) fn readable(&self) -> Result<(), CacheError> {
        self.held()?;
        match self.view_phase() {
            CachePhase::Ready => Ok(()),
            CachePhase::Initializing | CachePhase::CatchingUp => Err(CacheError::NotLoaded),
            CachePhase::Interrupted(interrupt) => Err(CacheError::Interrupted(interrupt)),
        }
    }

    /// Whether this process still holds the names it hosts the dataset under.
    pub(crate) fn held(&self) -> Result<(), CacheError> {
        // A host that lost its name does not serve the dataset, not even to its own
        // process: what it would answer for is not the dataset any more.
        if self.lost() {
            return Err(CacheError::Interrupted(Interrupt::NotHeld));
        }
        Ok(())
    }

    /// Whether the process lost a name it hosts the dataset under.
    pub(crate) fn lost(&self) -> bool {
        self.host.as_ref().is_some_and(|host| {
            host.ownership
                .as_ref()
                .is_some_and(|ownership| ownership.admit().is_err())
        })
    }

    /// Where the view is, as a caller sees it: a host that lost its name is
    /// interrupted, whatever its view holds.
    pub(crate) fn phase(&self) -> CachePhase {
        if self.lost() {
            return CachePhase::Interrupted(Interrupt::NotHeld);
        }
        self.view_phase()
    }

    fn view_phase(&self) -> CachePhase {
        let phase = self.view.phase();
        if phase == CachePhase::Ready
            && self.spec.mode != CacheMode::Replicated
            && self.view.has_pending_writes()
        {
            return CachePhase::CatchingUp;
        }
        phase
    }
}
