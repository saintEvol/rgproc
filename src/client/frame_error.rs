use std::fmt;

/// Why a watch stream could not deliver a frame.
#[derive(Debug)]
pub(crate) enum FrameError {
    /// The connection broke or timed out.
    Transport(String),
    /// A line is not a watch frame.
    Decode(String),
    /// The stream ended in the middle of a frame.
    Truncated,
}

impl fmt::Display for FrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transport(detail) => write!(f, "the watch connection broke: {detail}"),
            Self::Decode(detail) => write!(f, "a watch frame could not be decoded: {detail}"),
            Self::Truncated => write!(f, "the watch stream ended in the middle of a frame"),
        }
    }
}
