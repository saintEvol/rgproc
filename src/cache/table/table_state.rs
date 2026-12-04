use std::collections::HashMap;

use bytes::Bytes;

use crate::cache::ChangeBatch;
use crate::cache::DataCursor;
use crate::cache::Entry;
use crate::cache::Operation;
use crate::cache::table::TableEntry;
use crate::cache::table::TableError;
use crate::cache::table::Taken;

/// What a view of a dataset holds at one moment: its keys, the cursor it is applied
/// to, and how much memory that takes.
///
/// Nothing in it is shared: it sits behind the lock of a [`LocalTable`], or is built
/// up outside any lock while a snapshot loads, and installed in one step.
///
/// [`LocalTable`]: super::LocalTable
pub(crate) struct TableState {
    applied: Option<DataCursor>,
    entries: HashMap<Vec<u8>, TableEntry>,
    /// The keys a change removed while a fill was reading keys from behind the
    /// dataset, with the cursor that removed each. A fill that began before sees them,
    /// and does not bring such a key back.
    removed: HashMap<Vec<u8>, DataCursor>,
    /// The fills that read keys from behind the dataset now.
    filling: usize,
    /// The decoded bytes of every key and value. What is kept for the fills under way,
    /// the cursors that removed keys, is not counted.
    bytes: usize,
    capacity: usize,
}

impl TableState {
    pub(crate) fn new(capacity: usize) -> Self {
        Self::at(capacity, None)
    }

    /// A view that holds nothing, at `cursor` when it is at one.
    pub(crate) fn at(capacity: usize, cursor: Option<DataCursor>) -> Self {
        Self {
            applied: cursor,
            entries: HashMap::new(),
            removed: HashMap::new(),
            filling: 0,
            bytes: 0,
            capacity,
        }
    }

    pub(crate) fn get(&self, key: &[u8]) -> Option<Bytes> {
        self.entries.get(key).map(|entry| entry.value.clone())
    }

    /// The values of `keys`, in their order, all from this one state.
    pub(crate) fn get_many(&self, keys: &[&[u8]]) -> Vec<Option<Bytes>> {
        keys.iter().map(|key| self.get(key)).collect()
    }

    pub(crate) fn applied(&self) -> Option<DataCursor> {
        self.applied
    }

    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    /// The decoded bytes this process keeps for the dataset at most.
    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    /// Whether the view fits the capacity of the dataset in this process.
    pub(crate) fn fits(&self) -> bool {
        self.bytes <= self.capacity
    }

    /// Every key and value of the view, in key order.
    pub(crate) fn entries(&self) -> Vec<Entry> {
        let mut entries: Vec<Entry> = self
            .entries
            .iter()
            .map(|(key, entry)| Entry {
                key: key.clone(),
                value: entry.value.clone(),
                cursor: entry.cursor,
            })
            .collect();
        entries.sort_by(|a, b| a.key.cmp(&b.key));
        entries
    }

    /// Apply one batch, and say whether it changed anything.
    ///
    /// A batch the view already has changes nothing. A batch of another history, or one
    /// that does not follow where the view is, is refused: the view is then missing
    /// what came in between, and is not made to look otherwise.
    pub(crate) fn apply(&mut self, batch: &ChangeBatch) -> Result<bool, TableError> {
        // A view at no cursor holds nothing of the dataset. A batch does not start it.
        let applied = self.applied.ok_or(TableError::NoCursor)?;
        if applied.history != batch.after.history {
            return Err(TableError::HistoryChanged {
                left: applied.history,
            });
        }
        if batch.after.position <= applied.position {
            return Ok(false);
        }
        if batch.before != applied {
            return Err(TableError::Gap {
                applied,
                before: batch.before,
            });
        }
        if !self.fits_batch(batch) {
            return Err(TableError::Capacity);
        }
        for operation in &batch.changes {
            match operation {
                Operation::Put { key, value } => {
                    self.remove(key);
                    // The key is set again: a removal of it is no longer where it sits.
                    self.removed.remove(key);
                    self.bytes += key.len() + value.len();
                    self.entries.insert(
                        key.clone(),
                        TableEntry {
                            value: value.clone(),
                            cursor: Some(batch.after),
                        },
                    );
                }
                Operation::Delete { key } => {
                    self.remove(key);
                    // Only a fill that began before needs to know. With none under way,
                    // nothing is kept for what the view does not hold.
                    if self.filling > 0 {
                        self.removed.insert(key.clone(), batch.after);
                    }
                }
            }
        }
        self.applied = Some(batch.after);
        Ok(true)
    }

    /// Check the final size of the batch before changing the view. The final
    /// operation for each key determines its size, even within a multi-key write.
    fn fits_batch(&self, batch: &ChangeBatch) -> bool {
        let incoming = batch
            .changes
            .iter()
            .map(Operation::payload_bytes)
            .sum::<usize>();
        if self.bytes.saturating_add(incoming) <= self.capacity {
            return true;
        }
        Operation::bytes_after(self.bytes, &batch.changes, |key| {
            self.entries
                .get(key)
                .map_or(0, |entry| key.len() + entry.value.len())
        }) <= self.capacity
    }

    /// Start the view at a cursor of the source, holding nothing yet.
    ///
    /// The view then knows which history it is in, and a key it does not hold sits at
    /// the start of it.
    pub(crate) fn adopt(&mut self, cursor: DataCursor) {
        *self = Self::at(self.capacity, Some(cursor));
    }

    /// Take a key in that was read from behind the dataset, and is not a change of it.
    ///
    /// Nothing takes the place of a key the view changed since `seen`: one that was
    /// removed since is not brought back. Nothing makes the view grow past its capacity,
    /// and a view at no cursor takes nothing in.
    ///
    /// The entry says, when it knows, where the key was last set. A key taken in
    /// without that is one the view cannot place.
    pub(crate) fn fill(&mut self, key: &[u8], seen: Option<DataCursor>, entry: Entry) -> Taken {
        // A view at no cursor was taken away: it is not the view the fill began for.
        if self.applied.is_none() {
            return Taken::Stale;
        }
        if self.cursor_of(key) != seen {
            return Taken::No;
        }
        let held = self
            .entries
            .get(key)
            .map_or(0, |entry| key.len() + entry.value.len());
        let taken = key.len() + entry.value.len();
        if self.bytes - held + taken > self.capacity {
            return Taken::PastCapacity;
        }
        self.remove(key);
        // A removal of the key is not where it sits any more, whatever is known of
        // where that is.
        self.removed.remove(key);
        self.bytes += taken;
        self.entries.insert(
            key.to_vec(),
            TableEntry {
                value: entry.value,
                cursor: entry.cursor,
            },
        );
        Taken::Yes
    }

    /// Note that a fill began to read keys from behind the dataset: what removes a key
    /// from the view until the last fill ends is kept.
    pub(crate) fn fill_begun(&mut self) {
        self.filling += 1;
    }

    /// Note that a fill ended. When none is under way, nothing is kept for the keys the
    /// view does not hold.
    pub(crate) fn fill_ended(&mut self) {
        self.filling = self.filling.saturating_sub(1);
        if self.filling == 0 {
            self.removed.clear();
        }
    }

    /// The cursor the key was last set or removed at in this view, or `None` when
    /// that is not known here: the key was never seen, or was taken in from behind the
    /// dataset without it.
    pub(crate) fn cursor_of(&self, key: &[u8]) -> Option<DataCursor> {
        match self.entries.get(key) {
            Some(entry) => entry.cursor,
            None => self.removed.get(key).copied(),
        }
    }

    fn remove(&mut self, key: &[u8]) {
        if let Some(entry) = self.entries.remove(key) {
            self.bytes -= key.len() + entry.value.len();
        }
    }
}
