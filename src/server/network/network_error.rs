use std::fmt;

use crate::tls::TlsError;

/// Why the Raft networking could not be set up.
#[derive(Debug)]
pub(crate) enum NetworkError {
    /// The TLS setting could not be used.
    Tls(TlsError),
    /// The HTTP client could not be built.
    HttpClient(String),
}

impl fmt::Display for NetworkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tls(error) => write!(f, "the TLS setting cannot be used: {error}"),
            Self::HttpClient(reason) => write!(f, "the HTTP client cannot be built: {reason}"),
        }
    }
}

impl std::error::Error for NetworkError {}

impl From<TlsError> for NetworkError {
    fn from(error: TlsError) -> Self {
        Self::Tls(error)
    }
}
