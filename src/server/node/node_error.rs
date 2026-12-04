use std::fmt;
use std::io;
use std::path::PathBuf;

use crate::tls::TlsError;

/// Why a directory node could not start or stopped.
///
/// OpenRaft errors stay inside the server; what reaches the caller names the cause and
/// what to do about it.
#[derive(Debug)]
pub enum NodeError {
    /// A file could not be read or written.
    Io(io::Error),
    /// The TLS material could not be used.
    Tls(TlsError),
    /// The HTTP client of the inner-network channel could not be built.
    HttpClient(String),
    /// The persisted state under this path cannot be used.
    Storage { path: PathBuf, error: io::Error },
    /// OpenRaft refused the configuration or could not start.
    Raft(String),
    /// No principal is configured, so the client listener could never be used.
    ///
    /// Add at least one `[[principals]]` entry with a certificate fingerprint and its
    /// capabilities.
    NoPrincipals,
    /// Two principals are configured behind one certificate.
    PrincipalTwice {
        fingerprint: crate::tls::CertFingerprint,
    },
    /// No voter is configured as trusted, so no Raft RPC could be taken from a peer or
    /// sent to one.
    ///
    /// Add the certificates of the voters to `trusted_voters`, that of this node among
    /// them.
    NoTrustedVoters,
    /// The Raft node stopped, so this voter stopped arbitrating.
    Stopped(String),
}

impl fmt::Display for NodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "a file operation failed: {error}"),
            Self::Tls(error) => write!(f, "{error}"),
            Self::HttpClient(reason) => write!(
                f,
                "the HTTP client of the Raft channel cannot be built: {reason}"
            ),
            Self::Storage { path, error } => {
                write!(
                    f,
                    "the state under {} cannot be used: {error}",
                    path.display()
                )
            }
            Self::Raft(reason) => write!(f, "Raft could not start: {reason}"),
            Self::NoPrincipals => write!(
                f,
                "no principal is configured: add a [[principals]] entry with a certificate fingerprint and its capabilities"
            ),
            Self::PrincipalTwice { fingerprint } => write!(
                f,
                "two principals are configured behind certificate {fingerprint}"
            ),
            Self::NoTrustedVoters => write!(
                f,
                "no voter is trusted: add the certificates of the voters to trusted_voters"
            ),
            Self::Stopped(reason) => write!(f, "the Raft node stopped: {reason}"),
        }
    }
}

impl std::error::Error for NodeError {}

impl From<io::Error> for NodeError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<TlsError> for NodeError {
    fn from(error: TlsError) -> Self {
        Self::Tls(error)
    }
}

impl From<crate::server::network::NetworkError> for NodeError {
    fn from(error: crate::server::network::NetworkError) -> Self {
        match error {
            crate::server::network::NetworkError::Tls(error) => Self::Tls(error),
            crate::server::network::NetworkError::HttpClient(reason) => Self::HttpClient(reason),
        }
    }
}
