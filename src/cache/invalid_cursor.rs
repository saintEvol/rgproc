use std::fmt;

/// Why text is not a data cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvalidCursor {
    /// The part before the slash is not a history.
    NoHistory,
    /// There is no slash, or the part after it is not a position.
    NoPosition,
}

impl fmt::Display for InvalidCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoHistory => write!(f, "the part before the slash is not a history"),
            Self::NoPosition => write!(
                f,
                "there is no slash, or the part after it is not a position"
            ),
        }
    }
}

impl std::error::Error for InvalidCursor {}
