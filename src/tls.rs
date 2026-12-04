//! Mutual TLS with a fixed set of trusted certificates.
//!
//! A deployment lists the certificates it trusts. Every connection requires the peer to
//! present exactly one of them, as a client and as a server alike, so no name lookup or
//! certificate authority takes part. The handshake signature is still verified by rustls:
//! the peer has to hold the private key of the certificate it presents.

mod cert_fingerprint;
mod invalid_fingerprint;
mod pem;
mod pinned_client_verifier;
mod pinned_server_verifier;
mod pinned_tls;
mod tls_error;
mod tls_identity;
mod tls_trust;

pub use cert_fingerprint::CertFingerprint;
pub use invalid_fingerprint::InvalidFingerprint;
pub use pinned_tls::PinnedTls;
pub use tls_error::TlsError;
pub use tls_identity::TlsIdentity;
pub use tls_trust::TlsTrust;
