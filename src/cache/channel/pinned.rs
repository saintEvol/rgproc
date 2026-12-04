use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use crate::cache::Snapshot;
use crate::cache::channel::pinned_snapshot::PinnedSnapshot;
use crate::cache::channel::snapshot_id::SnapshotId;
use crate::id::Principal;

/// How many snapshots a host pins for callers at the same time.
pub(crate) const MAX_PINNED: usize = 16;

/// How many snapshots a host pins for one caller at the same time. One caller cannot
/// take them all: a view of another process that is loaded is let in all the same.
pub(crate) const MAX_PINNED_PER_CALLER: usize = 8;

/// How long a snapshot stays pinned after its caller last read a page of it.
///
/// A caller that stopped reading, because it lost interest or died, would keep a copy
/// of the whole dataset on this host. One that is not read for this long makes way;
/// a caller that still wanted it asks for its next page, is told the snapshot is gone,
/// and loads again.
pub(crate) const IDLE: Duration = Duration::from_secs(60);

/// How long after its caller last read a page a snapshot counts as being read.
pub(crate) const READING: Duration = Duration::from_secs(5);

/// The snapshots callers of a host are reading.
///
/// A snapshot is pinned under the id its caller gave it, so that every page the caller
/// asks for comes from the same state.
#[derive(Default)]
pub(crate) struct Pinned {
    snapshots: HashMap<SnapshotId, PinnedSnapshot>,
}

impl Pinned {
    /// Pin `snapshot` under `id` for `caller`, and give the snapshots that made way
    /// for it.
    ///
    /// When the caller, or the host, pins too many, the one that went unread the
    /// longest makes way, as long as it is not being read: a host does not take a
    /// snapshot from a caller that is reading it. With every one that could make way
    /// being read, nothing is pinned, and the snapshot comes back.
    pub(crate) fn pin(
        &mut self,
        id: SnapshotId,
        caller: &Principal,
        snapshot: Arc<dyn Snapshot>,
        now: Instant,
    ) -> Result<Vec<Arc<dyn Snapshot>>, Arc<dyn Snapshot>> {
        let mut made_way = Vec::new();
        let mine = |pin: &PinnedSnapshot| pin.caller == *caller;
        if self.count(mine) >= MAX_PINNED_PER_CALLER {
            match self.unread_longest(now, mine) {
                Some(oldest) => made_way.push(self.take_out(oldest)),
                None => return Err(snapshot),
            }
        }
        if self.snapshots.len() >= MAX_PINNED {
            match self.unread_longest(now, |_| true) {
                Some(oldest) => made_way.push(self.take_out(oldest)),
                None => return Err(snapshot),
            }
        }
        // A first page asked for again under the id of a snapshot that is still
        // pinned: that one makes way for the one taken now.
        if let Some(before) = self.snapshots.insert(
            id,
            PinnedSnapshot {
                caller: caller.clone(),
                answered: now,
                asking: 0,
                snapshot,
            },
        ) {
            made_way.push(before.snapshot);
        }
        Ok(made_way)
    }

    /// Whether one more snapshot for `caller` makes way for nothing: as many are
    /// pinned as may be, and every one that could make way is being read.
    pub(crate) fn full(&self, caller: &Principal, now: Instant) -> bool {
        let mine = |pin: &PinnedSnapshot| pin.caller == *caller;
        (self.count(mine) >= MAX_PINNED_PER_CALLER && self.unread_longest(now, mine).is_none())
            || (self.snapshots.len() >= MAX_PINNED && self.unread_longest(now, |_| true).is_none())
    }

    /// The snapshot pinned under `id`.
    pub(crate) fn get(&self, id: SnapshotId) -> Option<Arc<dyn Snapshot>> {
        self.snapshots.get(&id).map(|pin| Arc::clone(&pin.snapshot))
    }

    /// Note that the caller of the snapshot pinned under `id` was answered a page at
    /// `now`.
    pub(crate) fn read_at(&mut self, id: SnapshotId, now: Instant) {
        if let Some(pin) = self.snapshots.get_mut(&id) {
            pin.answered = now;
        }
    }

    /// The snapshot pinned under `id`, as a page of it is being read for its caller
    /// from now on, said in one step: the snapshot is taken from the caller by nobody,
    /// and is not let go as idle, until the reading is over.
    pub(crate) fn reading(&mut self, id: SnapshotId) -> Option<Arc<dyn Snapshot>> {
        let pin = self.snapshots.get_mut(&id)?;
        pin.asking += 1;
        Some(Arc::clone(&pin.snapshot))
    }

    /// Note that a page of the snapshot pinned under `id` is being read no longer.
    pub(crate) fn answered(&mut self, id: SnapshotId) {
        if let Some(pin) = self.snapshots.get_mut(&id) {
            pin.asking = pin.asking.saturating_sub(1);
        }
    }

    /// Let go of every snapshot whose caller was last answered a page before [`IDLE`]
    /// ago, and give them. One whose page is being read is not idle.
    pub(crate) fn evict_idle(&mut self, now: Instant) -> Vec<Arc<dyn Snapshot>> {
        let idle: Vec<_> = self
            .snapshots
            .iter()
            .filter(|(_, pin)| pin.asking == 0)
            .filter(|(_, pin)| now.saturating_duration_since(pin.answered) >= IDLE)
            .map(|(id, _)| *id)
            .collect();
        idle.into_iter().map(|id| self.take_out(id)).collect()
    }

    /// Let go of the snapshot pinned under `id`, and give it.
    pub(crate) fn unpin(&mut self, id: SnapshotId) -> Option<Arc<dyn Snapshot>> {
        self.snapshots.remove(&id).map(|pin| pin.snapshot)
    }

    /// How many pinned snapshots are the ones `of` names.
    fn count(&self, of: impl Fn(&PinnedSnapshot) -> bool) -> usize {
        self.snapshots.values().filter(|pin| of(pin)).count()
    }

    /// Of the pinned snapshots `of` names, the one whose caller was last answered a
    /// page the longest ago, when one was answered none for longer than [`READING`].
    /// A snapshot whose page is being read is not one that went unread.
    fn unread_longest(
        &self,
        now: Instant,
        of: impl Fn(&PinnedSnapshot) -> bool,
    ) -> Option<SnapshotId> {
        self.snapshots
            .iter()
            .filter(|(_, pin)| of(pin))
            .filter(|(_, pin)| pin.asking == 0)
            .filter(|(_, pin)| now.saturating_duration_since(pin.answered) >= READING)
            .min_by_key(|(_, pin)| pin.answered)
            .map(|(id, _)| *id)
    }

    /// Take the snapshot pinned under `id` out, and give it.
    fn take_out(&mut self, id: SnapshotId) -> Arc<dyn Snapshot> {
        self.snapshots
            .remove(&id)
            .expect("a snapshot is pinned under its id")
            .snapshot
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::time::Duration;
    use std::time::Instant;

    use crate::cache::DataCursor;
    use crate::cache::HistoryId;
    use crate::cache::MemorySnapshot;
    use crate::cache::Snapshot;
    use crate::cache::channel::snapshot_id::SnapshotId;
    use crate::id::Principal;

    use super::IDLE;
    use super::MAX_PINNED;
    use super::MAX_PINNED_PER_CALLER;
    use super::Pinned;
    use super::READING;

    /// A snapshot with nothing in it: what it holds is not what the tests are about.
    fn empty() -> Arc<dyn Snapshot> {
        Arc::new(MemorySnapshot::new(
            DataCursor::start_of(HistoryId::mint()),
            BTreeMap::new(),
        ))
    }

    fn caller(name: &str) -> Principal {
        Principal::parse(name).unwrap()
    }

    /// What made way for a snapshot that was pinned.
    fn made_way(
        outcome: Result<Vec<Arc<dyn Snapshot>>, Arc<dyn Snapshot>>,
    ) -> Vec<Arc<dyn Snapshot>> {
        match outcome {
            Ok(made_way) => made_way,
            Err(_) => panic!("the snapshot is pinned"),
        }
    }

    /// Pin one snapshot for `caller`, read at `now`, and give its id.
    fn pin(pinned: &mut Pinned, caller: &Principal, now: Instant) -> SnapshotId {
        let id = SnapshotId::mint();
        assert!(made_way(pinned.pin(id, caller, empty(), now)).is_empty());
        pinned.read_at(id, now);
        id
    }

    /// Pin as many snapshots as the host pins at the same time, as many as a caller
    /// gets from each of two callers in turn, each read at `now`, and give their ids.
    fn reading(
        pinned: &mut Pinned,
        first: &Principal,
        second: &Principal,
        now: Instant,
    ) -> Vec<SnapshotId> {
        let mut ids = Vec::new();
        for at in 0..MAX_PINNED {
            let caller = if at % 2 == 0 { first } else { second };
            ids.push(pin(pinned, caller, now));
        }
        ids
    }

    #[test]
    fn a_snapshot_nobody_reads_makes_way_and_one_still_read_stays() {
        let mut pinned = Pinned::default();
        let reader = caller("reader");
        let now = Instant::now();
        let abandoned = SnapshotId::mint();
        let kept = SnapshotId::mint();
        assert!(made_way(pinned.pin(abandoned, &reader, empty(), now)).is_empty());
        assert!(made_way(pinned.pin(kept, &reader, empty(), now)).is_empty());
        // Both were last read at `then`, and the other again half through the time.
        let then = Instant::now();
        pinned.read_at(abandoned, then);
        pinned.read_at(kept, then);

        // Read just now: nothing makes way.
        assert!(pinned.evict_idle(then).is_empty());
        assert!(pinned.get(abandoned).is_some());
        assert!(pinned.get(kept).is_some());

        // The one went unread for just short of the time: it stays.
        assert!(
            pinned
                .evict_idle(then + IDLE - Duration::from_millis(1))
                .is_empty()
        );
        assert!(pinned.get(abandoned).is_some());

        // The one makes way, and is given to be let go. The other stays.
        pinned.read_at(kept, then + Duration::from_secs(30));
        assert_eq!(pinned.evict_idle(then + IDLE).len(), 1);
        assert!(pinned.get(abandoned).is_none());
        assert!(pinned.get(kept).is_some());

        // The other went unread from its last page on for just as long: it makes way.
        assert_eq!(
            pinned
                .evict_idle(then + Duration::from_secs(30) + IDLE)
                .len(),
            1
        );
        assert!(pinned.get(kept).is_none());
    }

    #[test]
    fn the_snapshot_unread_the_longest_makes_way_when_too_many_are_pinned() {
        let mut pinned = Pinned::default();
        let first = caller("first");
        let second = caller("second");
        let ids = reading(&mut pinned, &first, &second, Instant::now());
        assert_eq!(ids.len(), MAX_PINNED);
        // Every one was read at its own moment within the last while, and the first
        // pinned latest of all.
        let now = Instant::now();
        let while_ago = now - Duration::from_secs(60);
        for (at, id) in ids.iter().enumerate() {
            pinned.read_at(*id, while_ago + Duration::from_millis(at as u64));
        }
        pinned.read_at(ids[0], now);

        // One more than the host pins at the same time, from a caller that has none.
        let last = SnapshotId::mint();
        let made_way = made_way(pinned.pin(last, &caller("third"), empty(), now));

        assert!(pinned.get(last).is_some());
        // The second pinned is the one that went unread the longest, whoever asked for
        // it, and is the one that made way.
        assert_eq!(made_way.len(), 1);
        assert!(pinned.get(ids[1]).is_none());
        for id in ids.iter().filter(|id| *id != &ids[1]) {
            assert!(pinned.get(*id).is_some(), "{id:?} stays pinned");
        }
    }

    #[test]
    fn a_snapshot_is_not_taken_from_a_caller_that_reads_it() {
        let mut pinned = Pinned::default();
        let first = caller("first");
        let second = caller("second");
        let now = Instant::now();
        let ids = reading(&mut pinned, &first, &second, now);

        // Every snapshot is being read, and one more comes: nothing makes way, and the
        // snapshot comes back to be let go.
        let third = caller("third");
        assert!(pinned.full(&third, now));
        let one_more = SnapshotId::mint();
        let snapshot = empty();
        assert!(matches!(
            pinned.pin(one_more, &third, Arc::clone(&snapshot), now),
            Err(not_pinned) if Arc::ptr_eq(&not_pinned, &snapshot)
        ));
        assert!(pinned.get(one_more).is_none());
        for id in &ids {
            assert!(pinned.get(*id).is_some());
        }

        // The one read first is not read for a while. It makes way for one more.
        let idle = ids[0];
        pinned.read_at(idle, now - READING);
        assert!(!pinned.full(&third, now));
        assert_eq!(
            made_way(pinned.pin(one_more, &third, empty(), now)).len(),
            1
        );
        assert!(pinned.get(idle).is_none());
        assert!(pinned.get(one_more).is_some());
    }

    #[test]
    fn one_caller_cannot_take_every_snapshot_a_host_pins() {
        let mut pinned = Pinned::default();
        let greedy = caller("greedy");
        let other = caller("other");
        let now = Instant::now();
        let taken = (0..MAX_PINNED_PER_CALLER)
            .map(|_| pin(&mut pinned, &greedy, now))
            .collect::<Vec<_>>();

        // The caller has as many as a caller gets, and reads them all: one more comes
        // back, and nothing of its own makes way.
        assert!(
            pinned
                .pin(SnapshotId::mint(), &greedy, empty(), now)
                .is_err()
        );
        assert!(pinned.full(&greedy, now));

        // Another process that loads its views is let in all the same, with as many
        // as a caller gets.
        let of_other = (0..MAX_PINNED_PER_CALLER)
            .map(|_| pin(&mut pinned, &other, now))
            .collect::<Vec<_>>();
        assert_eq!(of_other.len(), MAX_PINNED_PER_CALLER);

        // Now every snapshot the host pins is being read: nobody is let in.
        assert!(pinned.full(&other, now));
        assert!(
            pinned
                .pin(SnapshotId::mint(), &other, empty(), now)
                .is_err()
        );

        // One of the first caller's went unread: it makes way for a third caller, which
        // has none of its own.
        let idle = taken[0];
        pinned.read_at(idle, now - READING);
        let third = caller("third");
        assert!(!pinned.full(&third, now));
        assert_eq!(
            made_way(pinned.pin(SnapshotId::mint(), &third, empty(), now)).len(),
            1
        );
        assert!(pinned.get(idle).is_none());
    }

    #[test]
    fn a_snapshot_whose_page_is_being_read_is_taken_from_nobody_and_is_not_idle() {
        let mut pinned = Pinned::default();
        let first = caller("first");
        let second = caller("second");
        let ids = reading(&mut pinned, &first, &second, Instant::now());

        // Every snapshot went unread for longer than a snapshot counts as being read,
        // the first pinned longest of all, and a page of that one is being read for
        // its caller.
        let then = Instant::now();
        let now = then + READING + Duration::from_secs(1);
        for (at, id) in ids.iter().enumerate() {
            pinned.read_at(*id, then + Duration::from_millis(at as u64));
        }
        let slow = ids[0];
        assert!(pinned.reading(slow).is_some());

        // Another caller's snapshot makes way for one more, and so does one of its
        // own caller's: one that went unread, and not the one whose page is being
        // read, though it went unread the longest.
        let third = caller("third");
        assert!(!pinned.full(&third, now));
        assert_eq!(
            made_way(pinned.pin(SnapshotId::mint(), &third, empty(), now)).len(),
            1
        );
        assert!(pinned.get(slow).is_some());
        assert!(!pinned.full(&first, now));
        assert_eq!(
            made_way(pinned.pin(SnapshotId::mint(), &first, empty(), now)).len(),
            1
        );
        assert!(pinned.get(slow).is_some());

        // Nor is it let go as idle: long after, every other snapshot went unread for
        // longer than a snapshot stays, and it is the only one that stays.
        let long_after = now + IDLE;
        assert_eq!(pinned.evict_idle(long_after).len(), MAX_PINNED - 1);
        assert!(pinned.get(slow).is_some());

        // The page is answered: the snapshot is as any other again, and is let go as
        // the idle one it is.
        pinned.answered(slow);
        assert_eq!(pinned.evict_idle(long_after).len(), 1);
        assert!(pinned.get(slow).is_none());
    }

    #[test]
    fn a_first_page_asked_for_again_under_the_same_id_replaces_the_snapshot() {
        let mut pinned = Pinned::default();
        let reader = caller("reader");
        let now = Instant::now();
        let id = pin(&mut pinned, &reader, now);
        assert_eq!(made_way(pinned.pin(id, &reader, empty(), now)).len(), 1);
        assert!(pinned.get(id).is_some());
        assert!(pinned.unpin(id).is_some());
        assert!(pinned.unpin(id).is_none());
    }
}
