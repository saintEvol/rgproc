use std::collections::HashMap;
use std::collections::VecDeque;

use bytes::Bytes;

use crate::cache::ChangeBatch;
use crate::cache::ChangeRequest;
use crate::cache::Commit;
use crate::cache::DataCursor;
use crate::cache::Entry;
use crate::cache::HistoryId;
use crate::cache::Operation;
use crate::cache::RequestId;
use crate::cache::SourceError;
use crate::cache::WriteReceipt;
use crate::cache::memory_entry::MemoryEntry;

/// How many times the window of change batches a memory source keeps the receipts of
/// requests for. A request that is sent again under its id is answered with the receipt
/// of its first application for as long as that.
pub(crate) const RECEIPT_WINDOWS: usize = 16;

/// How many change batches one answer to a reading of the changes carries at most.
/// What is kept beyond that is read by asking again from where the answer ends.
pub(crate) const CHANGES_PER_ANSWER: usize = 256;

/// What the memory source holds, behind its lock.
#[derive(Debug)]
pub(crate) struct MemoryState {
    pub(crate) history: HistoryId,
    /// The position of the last committed change.
    head: u64,
    entries: HashMap<Vec<u8>, MemoryEntry>,
    /// Current key and value bytes, tracked only by an internally bounded source.
    bytes: usize,
    /// The latest batches, up to the window of the source.
    batches: VecDeque<ChangeBatch>,
    /// The receipts of the latest requests, for longer than the batches: a request that
    /// is sent again after its batch is gone must not be applied a second time.
    receipts: HashMap<RequestId, WriteReceipt>,
    /// The receipts in the order they came, oldest first: what is kept is the latest.
    receipt_order: VecDeque<RequestId>,
}

impl MemoryState {
    pub(crate) fn new(history: HistoryId) -> Self {
        Self {
            history,
            head: 0,
            entries: HashMap::new(),
            bytes: 0,
            batches: VecDeque::new(),
            receipts: HashMap::new(),
            receipt_order: VecDeque::new(),
        }
    }

    pub(crate) fn cursor_of(&self, key: &[u8]) -> DataCursor {
        DataCursor::new(
            self.history,
            self.entries.get(key).map_or(0, |entry| entry.cursor),
        )
    }

    /// Every key that holds a value, in key order, with where it was last set.
    pub(crate) fn live_entries(&self) -> impl Iterator<Item = Entry> {
        self.entries
            .iter()
            .filter(|(_, entry)| entry.value.is_some())
            .map(|(key, entry)| Entry {
                key: key.clone(),
                value: entry.value.clone().unwrap_or_default(),
                cursor: Some(DataCursor::new(self.history, entry.cursor)),
            })
    }

    pub(crate) fn load(&self, key: &[u8]) -> Option<Bytes> {
        self.entries.get(key).and_then(|entry| entry.value.clone())
    }

    pub(crate) fn head(&self) -> DataCursor {
        DataCursor::new(self.history, self.head)
    }

    /// Commit a request, once per request id.
    pub(crate) fn submit(
        &mut self,
        request: &ChangeRequest,
        window: usize,
        too_large: bool,
        capacity: Option<usize>,
    ) -> Result<WriteReceipt, SourceError> {
        if let Some(receipt) = self.receipts.get(&request.id) {
            return Ok(*receipt);
        }
        // A request the data channel could not carry is not committed, here or
        // anywhere: every view that follows the dataset would have to be answered it
        // again. Whether it is one was said of the request before the lock was taken.
        if too_large {
            return Err(SourceError::TooLarge);
        }
        // Every condition is checked before anything changes, so a request that is
        // refused leaves no half of it behind.
        for change in &request.changes {
            if let Some(expected) = change.expected {
                let found = self.cursor_of(change.key());
                if found != expected {
                    return Err(SourceError::Conflict { found });
                }
            }
        }

        // A request without a change is nothing to commit.
        if request.changes.is_empty() {
            return Ok(WriteReceipt {
                cursor: self.head(),
                commit: Commit::Cache,
            });
        }

        let changes: Vec<Operation> = request
            .changes
            .iter()
            .map(|change| change.operation.clone())
            .collect();
        if let Some(capacity) = capacity {
            let bytes = Operation::bytes_after(self.bytes, &changes, |key| {
                self.entries
                    .get(key)
                    .and_then(|entry| entry.value.as_ref())
                    .map_or(0, |value| key.len() + value.len())
            });
            if bytes > capacity {
                return Err(SourceError::Capacity);
            }
            self.bytes = bytes;
        }

        let before = self.head();
        self.head += 1;
        let after = self.head();
        for operation in &changes {
            let (key, value) = match operation {
                Operation::Put { key, value } => (key, Some(value.clone())),
                Operation::Delete { key } => (key, None),
            };
            self.entries.insert(
                key.clone(),
                MemoryEntry {
                    value,
                    cursor: self.head,
                },
            );
        }
        self.batches.push_back(ChangeBatch {
            before,
            after,
            changes,
        });
        let receipt = WriteReceipt {
            cursor: after,
            commit: Commit::Cache,
        };
        self.receipts.insert(request.id, receipt);
        self.receipt_order.push_back(request.id);
        while self.batches.len() > window {
            self.batches.pop_front();
        }
        while self.receipt_order.len() > window.saturating_mul(RECEIPT_WINDOWS) {
            if let Some(forgotten) = self.receipt_order.pop_front() {
                self.receipts.remove(&forgotten);
            }
        }
        Ok(receipt)
    }

    /// The batches after `cursor` that are still kept, as many as one answer carries.
    pub(crate) fn changes_after(
        &self,
        cursor: DataCursor,
    ) -> Result<Vec<ChangeBatch>, SourceError> {
        if cursor.history != self.history {
            return Err(SourceError::HistoryChanged {
                left: cursor.history,
            });
        }
        if cursor.position >= self.head {
            return Ok(Vec::new());
        }
        let Some(first) = self
            .batches
            .iter()
            .position(|batch| batch.after.position > cursor.position)
        else {
            return Err(SourceError::Compacted {
                earliest: self.head(),
            });
        };
        if self.batches[first].before.position > cursor.position {
            return Err(SourceError::Compacted {
                earliest: self.batches[first].before,
            });
        }
        Ok(self
            .batches
            .iter()
            .skip(first)
            .take(CHANGES_PER_ANSWER)
            .cloned()
            .collect())
    }

    /// Start over: everything is dropped, and the source is of a new history.
    pub(crate) fn reinitialize(&mut self) {
        *self = Self::new(HistoryId::mint());
    }
}
