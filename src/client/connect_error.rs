use std::fmt;

use crate::tls::TlsError;

/// Why a client could not be set up.
#[derive(Debug)]
pub enum ConnectError {
    /// No seed address was given.
    NoSeeds,
    /// A seed is not a `host:port` address.
    InvalidSeed { seed: String },
    /// No certificate is trusted, so no node could ever be reached.
    NoTrustedCertificates,
    /// The HTTP client could not be built.
    HttpClient(String),
    /// The TLS setting could not be used.
    Tls(TlsError),
}

impl fmt::Display for ConnectError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoSeeds => write!(f, "no seed address was given"),
            Self::InvalidSeed { seed } => write!(f, "seed {seed:?} is not a host:port address"),
            Self::NoTrustedCertificates => {
                write!(f, "no certificate is trusted, so no node can be reached")
            }
            Self::HttpClient(reason) => write!(f, "the HTTP client cannot be built: {reason}"),
            Self::Tls(error) => write!(f, "the TLS setting cannot be used: {error}"),
        }
    }
}

impl std::error::Error for ConnectError {}

impl From<TlsError> for ConnectError {
    fn from(error: TlsError) -> Self {
        Self::Tls(error)
    }
}
