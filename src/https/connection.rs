use tokio::net::TcpStream;
use tokio_rustls::server::TlsStream;

/// An accepted TLS connection and the certificate its client presented.
pub(crate) struct Connection {
    stream: TlsStream<TcpStream>,
    certificate: rustls_pki_types::CertificateDer<'static>,
}

impl Connection {
    pub(crate) fn new(
        stream: TlsStream<TcpStream>,
        certificate: rustls_pki_types::CertificateDer<'static>,
    ) -> Self {
        Self {
            stream,
            certificate,
        }
    }

    pub(crate) fn into_parts(
        self,
    ) -> (
        TlsStream<TcpStream>,
        rustls_pki_types::CertificateDer<'static>,
    ) {
        (self.stream, self.certificate)
    }
}
