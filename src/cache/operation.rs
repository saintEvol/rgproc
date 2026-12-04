use std::collections::HashMap;

use bytes::Bytes;

/// What one change does to one key.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Operation {
    /// Set the key to the value.
    Put { key: Vec<u8>, value: Bytes },
    /// Remove the key.
    Delete { key: Vec<u8> },
}

/// The bytes an operation takes on the data channel beyond its key and its value, at
/// most: the names of its kind and of its fields, and the marks that say what it is.
/// What says how long the key and the value are is counted with each.
const WIRE_BYTES: usize = 32;

impl Operation {
    /// The key the operation changes.
    pub fn key(&self) -> &[u8] {
        match self {
            Self::Put { key, .. } | Self::Delete { key } => key,
        }
    }

    /// The bytes of the key and the value of the operation: what it takes on the data
    /// channel at least, for names, lengths and cursors are encoded beyond them.
    pub(crate) fn payload_bytes(&self) -> usize {
        match self {
            Self::Put { key, value } => key.len() + value.len(),
            Self::Delete { key } => key.len(),
        }
    }

    /// The final decoded size after a batch. Only the last operation on each key
    /// contributes to the new size.
    pub(crate) fn bytes_after(
        current: usize,
        operations: &[Self],
        held_bytes: impl Fn(&[u8]) -> usize,
    ) -> usize {
        let last: HashMap<_, _> = operations
            .iter()
            .map(|operation| (operation.key(), operation))
            .collect();
        let replaced: usize = last.keys().map(|key| held_bytes(key)).sum();
        let added: usize = last
            .values()
            .map(|operation| match operation {
                Self::Put { key, value } => key.len() + value.len(),
                Self::Delete { .. } => 0,
            })
            .sum();
        (current - replaced).saturating_add(added)
    }

    /// An upper bound of the bytes the operation takes on the data channel, which
    /// encodes it with its field names.
    ///
    /// Never less than what is encoded: what a host answers and what a caller sends is
    /// bounded by it, and a test holds it to that.
    pub(crate) fn wire_bytes(&self) -> usize {
        match self {
            // What says how long the value is takes five bytes, at most.
            Self::Put { key, value } => WIRE_BYTES + key_wire_bytes(key) + value.len() + 5,
            Self::Delete { key } => WIRE_BYTES + key_wire_bytes(key),
        }
    }
}

/// What a key takes on the data channel, at most.
///
/// A key is encoded as a sequence of numbers, one after what says how many follow: a
/// byte below 0x80 is one of them, and one at or above it is two.
fn key_wire_bytes(key: &[u8]) -> usize {
    key.len() + key.iter().filter(|byte| **byte >= 0x80).count() + 5
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use crate::cache::Change;
    use crate::cache::ChangeBatch;
    use crate::cache::ChangeRequest;
    use crate::cache::DataCursor;
    use crate::cache::HistoryId;

    use super::Operation;

    /// The sizes of keys and values that meet each way of saying how long they are.
    const LENGTHS: [usize; 7] = [0, 1, 255, 256, 65_535, 65_536, 70_000];

    /// A key of `len` bytes, each of `byte`.
    fn key_of(len: usize, byte: u8) -> Vec<u8> {
        vec![byte; len]
    }

    #[test]
    fn what_a_batch_takes_on_the_channel_is_never_more_than_what_it_is_said_to() {
        let before = DataCursor::new(HistoryId::mint(), u64::MAX);
        let after = DataCursor::new(HistoryId::mint(), 1);
        let mut smallest_margin = usize::MAX;
        // Keys are encoded as numbers, one or two bytes each: every kind of byte is
        // tried, and the condition of a change is given the value too, for it is the
        // shape with the least to spare.
        for byte in [0x00, 0x6b, 0x7f, 0x80, 0xff] {
            for key in LENGTHS {
                for value in LENGTHS {
                    let batch = ChangeBatch {
                        before,
                        after,
                        changes: vec![
                            Operation::Put {
                                key: key_of(key, byte),
                                value: Bytes::from(vec![b'v'; value]),
                            },
                            Operation::Delete {
                                key: key_of(key, byte),
                            },
                        ],
                    };
                    let encoded = rmp_serde::to_vec_named(&batch).unwrap().len();
                    let said = batch.wire_bytes();
                    assert!(
                        said >= encoded,
                        "{byte:#x} {key} + {value}: {encoded} encoded, {said} said"
                    );
                    smallest_margin = smallest_margin.min(said - encoded);
                }
            }
        }
        // What is said is not said loosely: a batch is not cut in half for it.
        assert!(
            smallest_margin <= 128,
            "the smallest margin is {smallest_margin}"
        );
    }

    #[test]
    fn what_a_request_takes_on_the_channel_is_never_more_than_what_it_is_said_to() {
        let mut smallest_margin = usize::MAX;
        for byte in [0x00, 0x6b, 0x7f, 0x80, 0xff] {
            for key in LENGTHS {
                for value in LENGTHS {
                    let expected = DataCursor::new(HistoryId::mint(), u64::MAX);
                    let key = key_of(key, byte);
                    let key_len = key.len();
                    let request = ChangeRequest::transaction([
                        Change::put(key.clone(), Bytes::from(vec![b'v'; value])),
                        Change::put_if(key.clone(), Bytes::from(vec![b'v'; value]), expected),
                        Change::delete_if(key.clone(), expected),
                        Change::delete(key),
                    ]);
                    let encoded = rmp_serde::to_vec_named(&request).unwrap().len();
                    let said = request.wire_bytes();
                    assert!(
                        said >= encoded,
                        "{byte:#x} {key_len} + {value}: {encoded} encoded, {said} said"
                    );
                    smallest_margin = smallest_margin.min(said - encoded);
                }
            }
        }
        assert!(
            smallest_margin <= 256,
            "the smallest margin is {smallest_margin}"
        );
    }

    #[test]
    fn a_key_of_bytes_at_or_above_0x80_takes_more_on_the_channel_than_its_length() {
        // Encoded as numbers: each such byte is two on the channel.
        let low = Operation::Delete {
            key: vec![0x7f; 32],
        };
        let high = Operation::Delete {
            key: vec![0xff; 32],
        };
        let low = rmp_serde::to_vec_named(&low).unwrap().len();
        let high = rmp_serde::to_vec_named(&high).unwrap().len();
        assert_eq!(high - low, 32);
        assert!(high > 32, "the key takes {high} bytes on the channel");
    }
}
