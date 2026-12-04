use crate::cache::SourceError;

/// Why a request did not come to an answer.
#[derive(Debug)]
pub(crate) enum Broken {
    /// No connection was established, so the request was never sent.
    Unreachable(String),
    /// The host could not be reached, or did not answer as the data channel does.
    Transport(String),
    /// The request is larger than the channel carries. It was not sent, and the host
    /// is as good as it was.
    TooLarge,
}

impl Broken {
    /// What a caller of the dataset is told.
    pub(crate) fn into_source_error(self) -> SourceError {
        match self {
            Self::Transport(reason) | Self::Unreachable(reason) => SourceError::Unavailable(reason),
            Self::TooLarge => SourceError::TooLarge,
        }
    }
}
