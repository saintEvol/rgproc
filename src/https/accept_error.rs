use std::fmt;

/// Why an incoming TLS connection was not accepted.
#[derive(Debug)]
pub(crate) enum AcceptError {
    /// The TLS handshake failed, for example because the client presented no trusted
    /// certificate.
    Tls(String),
    /// The handshake passed without a client certificate.
    NoClientCertificate,
}

impl fmt::Display for AcceptError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tls(reason) => write!(f, "the TLS handshake failed: {reason}"),
            Self::NoClientCertificate => {
                write!(f, "the connection presented no client certificate")
            }
        }
    }
}

impl From<tokio_rustls::rustls::Error> for AcceptError {
    fn from(error: tokio_rustls::rustls::Error) -> Self {
        Self::Tls(error.to_string())
    }
}

impl From<std::io::Error> for AcceptError {
    fn from(error: std::io::Error) -> Self {
        Self::Tls(error.to_string())
    }
}
