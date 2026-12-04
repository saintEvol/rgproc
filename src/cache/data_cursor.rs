use std::cmp::Ordering;
use std::fmt;

use crate::cache::HistoryId;
use crate::cache::InvalidCursor;

/// A committed position in one history of a dataset.
///
/// The source of the dataset provides the cursors, and every change batch carries the
/// one before it and the one after. Positions of one history may skip numbers; a cursor
/// of another history is never equal and never in between.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DataCursor {
    pub history: HistoryId,
    pub position: u64,
}

impl DataCursor {
    pub const fn new(history: HistoryId, position: u64) -> Self {
        Self { history, position }
    }

    /// The position before the first change of the history. A key that no change of
    /// the history touched sits there.
    pub const fn start_of(history: HistoryId) -> Self {
        Self {
            history,
            position: 0,
        }
    }

    /// Whether this cursor comes before `other` in the history they share. Cursors of
    /// two histories are never before one another.
    pub fn is_before(&self, other: &DataCursor) -> bool {
        self.history == other.history && self.position < other.position
    }
}

impl PartialOrd for DataCursor {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// A cursor is written as it reads, `history/position`, in every format.
impl serde::Serialize for DataCursor {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> serde::Deserialize<'de> for DataCursor {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;

        impl serde::de::Visitor<'_> for Visitor {
            type Value = DataCursor;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a data cursor as `history/position`")
            }

            fn visit_str<E: serde::de::Error>(self, text: &str) -> Result<Self::Value, E> {
                text.parse().map_err(E::custom)
            }
        }

        deserializer.deserialize_str(Visitor)
    }
}

/// Cursors of one history order by position. Cursors of two histories order by
/// history, which only makes the order total: it says nothing about which came first.
impl Ord for DataCursor {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.history, self.position).cmp(&(other.history, other.position))
    }
}

impl fmt::Display for DataCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.history, self.position)
    }
}

impl std::str::FromStr for DataCursor {
    type Err = InvalidCursor;

    /// Read a cursor as it is written, `history/position`.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let (history, position) = text.rsplit_once('/').ok_or(InvalidCursor::NoPosition)?;
        Ok(Self {
            history: history.parse().map_err(|_| InvalidCursor::NoHistory)?,
            position: position.parse().map_err(|_| InvalidCursor::NoPosition)?,
        })
    }
}
