use crate::cache::DataCursor;
use crate::cache::Operation;

/// The bytes a change takes on the data channel beyond its operation, at most: the
/// names of its two fields, and the cursor of its condition, which is a string of at
/// most fifty-seven characters.
const WIRE_BYTES: usize = 80;

/// One change of a request, and what it requires of its key first.
///
/// A change without a condition applies as it is. One with a condition applies only if
/// the key was last changed at exactly that cursor, which is how a caller that read a
/// value refuses to overwrite one that replaced it in the meantime.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Change {
    pub operation: Operation,
    /// The cursor the key has to be at, or `None` for no condition.
    pub expected: Option<DataCursor>,
}

impl Change {
    /// Set the key, whatever it holds.
    pub fn put(key: impl Into<Vec<u8>>, value: impl Into<bytes::Bytes>) -> Self {
        Self {
            operation: Operation::Put {
                key: key.into(),
                value: value.into(),
            },
            expected: None,
        }
    }

    /// Remove the key, whatever it holds.
    pub fn delete(key: impl Into<Vec<u8>>) -> Self {
        Self {
            operation: Operation::Delete { key: key.into() },
            expected: None,
        }
    }

    /// Set the key only if it was last changed at `expected`.
    pub fn put_if(
        key: impl Into<Vec<u8>>,
        value: impl Into<bytes::Bytes>,
        expected: DataCursor,
    ) -> Self {
        Self {
            expected: Some(expected),
            ..Self::put(key, value)
        }
    }

    /// Remove the key only if it was last changed at `expected`.
    pub fn delete_if(key: impl Into<Vec<u8>>, expected: DataCursor) -> Self {
        Self {
            expected: Some(expected),
            ..Self::delete(key)
        }
    }

    /// The key the change is about.
    pub fn key(&self) -> &[u8] {
        self.operation.key()
    }

    /// The bytes of the key and the value of the change, as
    /// [`Operation::payload_bytes`] says of its operation.
    pub(crate) fn payload_bytes(&self) -> usize {
        self.operation.payload_bytes()
    }

    /// An upper bound of the bytes the change takes on the data channel, as
    /// [`Operation::wire_bytes`] says of its operation.
    pub(crate) fn wire_bytes(&self) -> usize {
        WIRE_BYTES + self.operation.wire_bytes()
    }
}
