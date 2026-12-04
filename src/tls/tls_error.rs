use std::fmt;

/// Why TLS material could not be loaded or used.
#[derive(Debug)]
pub enum TlsError {
    /// A PEM document could not be parsed.
    Pem(String),
    /// A PEM document that should hold a certificate holds none.
    NoCertificate,
    /// A PEM document that should hold a private key holds none.
    NoPrivateKey,
    /// The certificate and the private key do not belong together.
    MismatchedIdentity(String),
    /// The provider does not serve the protocol versions GPROC requires.
    UnsupportedProtocolVersions(String),
}

impl fmt::Display for TlsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pem(reason) => write!(f, "invalid PEM document: {reason}"),
            Self::NoCertificate => write!(f, "the PEM document holds no certificate"),
            Self::NoPrivateKey => write!(f, "the PEM document holds no private key"),
            Self::MismatchedIdentity(reason) => {
                write!(
                    f,
                    "the certificate does not match the private key: {reason}"
                )
            }
            Self::UnsupportedProtocolVersions(reason) => {
                write!(f, "TLS 1.2 and 1.3 are unavailable: {reason}")
            }
        }
    }
}

impl std::error::Error for TlsError {}
