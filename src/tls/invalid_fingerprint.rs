use std::fmt;

/// Text that is not the 64 hex digits of a certificate fingerprint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidFingerprint;

impl fmt::Display for InvalidFingerprint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "a certificate fingerprint is 64 hex digits")
    }
}

impl std::error::Error for InvalidFingerprint {}
