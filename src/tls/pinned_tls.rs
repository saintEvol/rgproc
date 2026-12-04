use std::sync::Arc;

use rustls::ClientConfig;
use rustls::ServerConfig;
use rustls::SupportedProtocolVersion;

use crate::tls::TlsError;
use crate::tls::TlsIdentity;
use crate::tls::TlsTrust;
use crate::tls::pinned_client_verifier::PinnedClientVerifier;
use crate::tls::pinned_server_verifier::PinnedServerVerifier;

/// The TLS setting of one node or client: the identity it presents and the certificates
/// it trusts the other side to present.
pub struct PinnedTls {
    // A private key is not `Clone`, so the identity is shared behind a pointer.
    identity: Arc<TlsIdentity>,
    trust: TlsTrust,
}

impl PinnedTls {
    pub fn new(identity: TlsIdentity, trust: TlsTrust) -> Self {
        Self {
            identity: Arc::new(identity),
            trust,
        }
    }

    /// The fingerprint other deployments list to trust this identity.
    pub fn fingerprint(&self) -> crate::tls::CertFingerprint {
        self.identity.fingerprint()
    }

    /// The same identity, trusting the certificates of `trust` instead.
    pub fn trusting(&self, trust: TlsTrust) -> Self {
        Self {
            identity: Arc::clone(&self.identity),
            trust,
        }
    }

    /// The certificates this setting trusts.
    pub fn trust(&self) -> &TlsTrust {
        &self.trust
    }

    /// The configuration for outgoing connections.
    pub fn client_config(&self) -> Result<ClientConfig, TlsError> {
        // The provider is named rather than taken from the process-wide default: two
        // dependencies must not disagree about it.
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let verifier = Arc::new(PinnedServerVerifier {
            trust: self.trust.clone(),
            provider: provider.clone(),
        });
        let mut config = ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(PROTOCOL_VERSIONS)
            .map_err(|error| TlsError::UnsupportedProtocolVersions(error.to_string()))?
            .dangerous()
            .with_custom_certificate_verifier(verifier)
            .with_client_auth_cert(
                vec![self.identity.certificate().clone()],
                self.identity.key().clone_key(),
            )
            .map_err(|error| TlsError::MismatchedIdentity(error.to_string()))?;
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        Ok(config)
    }

    /// The configuration for incoming connections, which requires a client certificate.
    pub fn server_config(&self) -> Result<ServerConfig, TlsError> {
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let verifier = PinnedClientVerifier::new(self.trust.clone(), provider.clone());
        let mut config = ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(PROTOCOL_VERSIONS)
            .map_err(|error| TlsError::UnsupportedProtocolVersions(error.to_string()))?
            .with_client_cert_verifier(Arc::new(verifier))
            .with_single_cert(
                vec![self.identity.certificate().clone()],
                self.identity.key().clone_key(),
            )
            .map_err(|error| TlsError::MismatchedIdentity(error.to_string()))?;
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        Ok(config)
    }
}

impl Clone for PinnedTls {
    fn clone(&self) -> Self {
        Self {
            identity: Arc::clone(&self.identity),
            trust: self.trust.clone(),
        }
    }
}

impl std::fmt::Debug for PinnedTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PinnedTls")
            .field("identity", &self.identity)
            .field("trust", &self.trust)
            .finish()
    }
}

const PROTOCOL_VERSIONS: &[&SupportedProtocolVersion] =
    &[&rustls::version::TLS13, &rustls::version::TLS12];
