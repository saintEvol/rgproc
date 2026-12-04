use std::sync::RwLock;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Instant;
use std::time::SystemTime;

use bytes::Bytes;
use tokio::sync::watch;

use crate::cache::CacheError;
use crate::cache::ChangeBatch;
use crate::cache::DataCursor;
use crate::cache::Entry;
use crate::cache::ReadSet;
use crate::cache::StaleRead;
use crate::cache::filled::Filled;
use crate::cache::table::TableError;
use crate::cache::table::TableState;
use crate::cache::table::Taken;

/// The view of one dataset in this process, shared by every handle of it.
///
/// One lock guards the keys and the cursor they are read with, so a read of several
/// keys sees one revision. A batch is applied whole under the write lock, and a whole
/// new view built outside the lock replaces the old one in it. The old view, and
/// everything received or decoded for it, is dropped outside.
pub(crate) struct LocalTable {
    state: RwLock<TableState>,
    /// The cursor the view is applied to and when it got there, for those who wait
    /// for one.
    applied: watch::Sender<Option<(DataCursor, SystemTime)>>,
    /// Which view this is. It changes whenever the view starts over or is replaced
    /// whole, so that a fill which began reading for the view before is not taken into
    /// the one after.
    generation: AtomicU64,
}

impl LocalTable {
    pub(crate) fn new(capacity: usize) -> Self {
        let (applied, _) = watch::channel(None);
        Self {
            state: RwLock::new(TableState::new(capacity)),
            applied,
            generation: AtomicU64::new(0),
        }
    }

    /// Start the view at a cursor of the source, holding nothing yet.
    pub(crate) fn adopt(&self, cursor: DataCursor) {
        let capacity = self.read().capacity();
        self.install(TableState::at(capacity, Some(cursor)));
    }

    pub(crate) fn get(&self, key: &[u8]) -> Option<Bytes> {
        self.read().get(key)
    }

    /// Read several keys of one revision: the values and the cursor they were read at.
    /// Which view they were read of is said with them, as of the same step, for a
    /// caller that checks it is the view it made current.
    pub(crate) fn get_many(&self, keys: &[&[u8]]) -> (ReadSet, u64) {
        let state = self.read();
        (
            ReadSet {
                cursor: state.applied(),
                values: state.get_many(keys),
            },
            self.current_generation(),
        )
    }

    pub(crate) fn entries(&self) -> Vec<Entry> {
        self.read().entries()
    }

    /// Read a key from the view as it is, as of one step: what the view holds of the
    /// key, or that the view holds nothing at all, which is not a key the dataset
    /// lacks.
    pub(crate) fn get_as_it_is(&self, key: &[u8]) -> Result<StaleRead, TableError> {
        let state = self.read();
        let cursor = state.applied().ok_or(TableError::NoCursor)?;
        Ok(StaleRead {
            value: state.get(key),
            cursor,
        })
    }

    /// Where the view says the key was last set or removed, as of one step, or that
    /// the view holds nothing at all.
    pub(crate) fn cursor_as_it_is(&self, key: &[u8]) -> Result<Option<DataCursor>, TableError> {
        let state = self.read();
        if state.applied().is_none() {
            return Err(TableError::NoCursor);
        }
        Ok(state.cursor_of(key))
    }

    /// The cursor the view is applied to, as it is read with the keys.
    pub(crate) fn applied(&self) -> Option<DataCursor> {
        self.read().applied()
    }

    /// The cursor the view is applied to and when it got there, as of one step: what
    /// the view reached is said with the moment it reached it, and not with the moment
    /// it reached a later cursor.
    pub(crate) fn reached(&self) -> Option<(DataCursor, SystemTime)> {
        *self.applied.borrow()
    }

    /// Whether the view took in every change up to `cursor`: it is at `cursor` or
    /// beyond it, in the history `cursor` is in.
    pub(crate) fn took_in(&self, cursor: &DataCursor) -> bool {
        self.read()
            .applied()
            .is_some_and(|at| at.history == cursor.history && !at.is_before(cursor))
    }

    pub(crate) fn bytes(&self) -> usize {
        self.read().bytes()
    }

    /// Whether the view fits the capacity of the dataset in this process.
    pub(crate) fn fits(&self) -> bool {
        self.read().fits()
    }

    /// The cursor the key was last set or removed at, as far as the view knows.
    pub(crate) fn cursor_of(&self, key: &[u8]) -> Option<DataCursor> {
        self.read().cursor_of(key)
    }

    /// Apply one batch to the view that is `generation`, and say whether it changed
    /// anything.
    ///
    /// A batch the view already has changes nothing. A batch of another history, or one
    /// that does not follow where the view is, is refused: the view is then missing
    /// what came in between, and is not made to look otherwise.
    ///
    /// `None` says the view is another one than `generation`: it started over, or was
    /// replaced whole, since the caller came to know it. Nothing is applied to it then.
    /// Whether it is that view is decided in the step that applies, under the write
    /// lock: a view replaced in between is not applied to, nor said anything of.
    pub(crate) fn apply_as(
        &self,
        batch: &ChangeBatch,
        generation: u64,
    ) -> Result<Option<bool>, TableError> {
        let mut state = self.write();
        if self.current_generation() != generation {
            return Ok(None);
        }
        let changed = state.apply(batch)?;
        // Said under the lock, so that the cursor the waiters see never falls behind
        // the one the view is at. A woken reader takes the lock on its own. A batch
        // the view already had wakes nobody.
        if changed {
            self.announce(state.applied());
        }
        Ok(Some(changed))
    }

    /// Note that a fill began to read keys from behind the dataset: what removes a key
    /// from the view until the last fill ends is kept. Says which view it reads for.
    pub(crate) fn fill_begun(&self) -> u64 {
        let mut state = self.write();
        state.fill_begun();
        self.current_generation()
    }

    /// Take a key in that was read from behind the dataset for the view that was
    /// `generation`, and is not a change of it, and say what the fill came to.
    ///
    /// Nothing is taken into a view that started over or was replaced since the fill
    /// began: what the fill read does not say where the key sits in that one. Nothing
    /// takes the place of a key the view changed since `seen`, and nothing makes the
    /// view grow past its capacity.
    ///
    /// What the view holds of the key is said in the step that took the key in or found
    /// the key changed: a view that is taken away right after is not read as holding
    /// nothing, and answered so.
    pub(crate) fn fill_here(
        &self,
        key: &[u8],
        seen: Option<DataCursor>,
        entry: Option<Entry>,
        generation: u64,
    ) -> Filled {
        let mut state = self.write();
        if self.current_generation() != generation {
            return Filled::Again;
        }
        let Some(entry) = entry else {
            return Filled::Held(state.get(key));
        };
        match state.fill(key, seen, entry) {
            // Taken in, or changed since the fill began: either way it is what the view
            // holds now.
            Taken::Yes | Taken::No => Filled::Held(state.get(key)),
            Taken::Stale => Filled::Again,
            Taken::PastCapacity => Filled::Failed(CacheError::Capacity),
        }
    }

    /// The view that is now, for a caller that reads several keys of one view and
    /// checks that it is still that view when it has them.
    pub(crate) fn generation(&self) -> u64 {
        self.current_generation()
    }

    /// Note that a fill of the view that was `generation` ended. When none is under
    /// way, nothing is kept for the keys the view does not hold.
    pub(crate) fn fill_ended(&self, generation: u64) {
        let mut state = self.write();
        if self.current_generation() == generation {
            state.fill_ended();
        }
    }

    /// Say where the view is, from what it holds now: one lock sees both, so that it
    /// is not said of a view that was just taken away or is just being taken away.
    pub(crate) fn refresh(&self, say: impl FnOnce(bool)) {
        let state = self.write();
        self.say_of(&state, say);
    }

    /// Say where the view that is `generation` is, from what it holds now, as
    /// [`LocalTable::refresh`] does, and only while it still is that view. Whether it
    /// was: a view replaced in between is not said anything of.
    pub(crate) fn refresh_as(&self, generation: u64, say: impl FnOnce(bool)) -> bool {
        self.say(Some(generation), |state| self.say_of(state, say))
    }

    /// Say something of the view that is `generation`, under the write lock and seeing
    /// what it holds, and only while it still is that view. Whether it was said: a view
    /// replaced in between is not said anything of. No `generation` names the view that
    /// is, whatever it is.
    pub(crate) fn say(&self, generation: Option<u64>, say: impl FnOnce(&TableState)) -> bool {
        let state = self.write();
        if !self.is_still(generation) {
            return false;
        }
        say(&state);
        true
    }

    /// Whether the view still is the one `generation` names, when one is named. Called
    /// under the write lock, where nothing can replace the view in between.
    fn is_still(&self, generation: Option<u64>) -> bool {
        generation.is_none_or(|generation| generation == self.current_generation())
    }

    /// Say where the view is. Called under the write lock.
    fn say_of(&self, state: &TableState, say: impl FnOnce(bool)) {
        if state.applied().is_some() {
            say(state.fits());
        }
    }

    /// Make a view that was built outside the lock the one that is read. The view that
    /// was read before is released outside the lock.
    ///
    /// A view is not moved back within one history: what was loaded later is not put
    /// behind what was loaded before it.
    pub(crate) fn install(&self, state: TableState) {
        let mut loaded = Some(state);
        let before = {
            let mut current = self.write();
            let backwards = match (
                current.applied(),
                loaded.as_ref().and_then(|state| state.applied()),
            ) {
                (Some(have), Some(loaded)) => {
                    have.history == loaded.history && loaded.is_before(&have)
                }
                _ => false,
            };
            if backwards {
                None
            } else {
                let before =
                    std::mem::replace(&mut *current, loaded.take().expect("a view to install"));
                self.start_over();
                // Said under the lock, as after a batch.
                self.announce(current.applied());
                Some(before)
            }
        };
        drop(loaded);
        // The view that was read before is released outside the lock.
        drop(before);
    }

    /// Drop every key and the cursor, with `before` said first: what is held is
    /// released outside the lock, and nothing finds the view ready in between.
    ///
    /// With a `generation` named, only while the view still is that one: a view
    /// replaced in between is left as it is, and `false` says so.
    pub(crate) fn clear(&self, generation: Option<u64>, before: impl FnOnce()) -> bool {
        let held = {
            let mut current = self.write();
            if !self.is_still(generation) {
                return false;
            }
            before();
            let capacity = current.capacity();
            let held = std::mem::replace(&mut *current, TableState::new(capacity));
            self.start_over();
            self.announce(None);
            held
        };
        drop(held);
        true
    }

    /// Resolve once the view is applied to `cursor` or beyond it.
    ///
    /// What comes back otherwise is where the view was when the deadline passed: a
    /// cursor that is behind, one of another history, or none at all.
    pub(crate) async fn wait_applied(
        &self,
        cursor: DataCursor,
        deadline: Instant,
    ) -> Result<(), Option<DataCursor>> {
        let mut applied = self.applied.subscribe();
        let until = tokio::time::Instant::from_std(deadline);
        loop {
            let at = *applied.borrow_and_update();
            // A view of another history has not reached the cursor. It may still be
            // loaded again, into the history the cursor is in, so it is waited for.
            let reached =
                at.is_some_and(|(at, _)| at.history == cursor.history && !at.is_before(&cursor));
            if reached {
                return Ok(());
            }
            match tokio::time::timeout_at(until, applied.changed()).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) | Err(_) => return Err(self.applied()),
            }
        }
    }

    /// Make the cursor of the view known, and wake those who wait for one.
    fn announce(&self, cursor: Option<DataCursor>) {
        self.applied
            .send_replace(cursor.map(|cursor| (cursor, SystemTime::now())));
    }

    /// Say that the view is another one than it was. Called under the write lock.
    fn start_over(&self) {
        self.generation.fetch_add(1, Ordering::Relaxed);
    }

    /// Which view this is. Read under the write lock where it decides what is taken
    /// in: alone, it only says whether the view changed between two looks.
    fn current_generation(&self) -> u64 {
        self.generation.load(Ordering::Relaxed)
    }

    fn read(&self) -> std::sync::RwLockReadGuard<'_, TableState> {
        self.state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn write(&self) -> std::sync::RwLockWriteGuard<'_, TableState> {
        self.state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests;
