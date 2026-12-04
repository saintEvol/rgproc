//! A node of a test: it answers as it is told, over HTTPS on the loopback interface,
//! and counts the requests it is given.
//!
//! The node cannot be told what to answer without seeing the request, so its answer is
//! a function of the request body and of the request's rank on the node.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use rcgen::CertifiedKey;
use rustls_pki_types::PrivateKeyDer;
use rustls_pki_types::PrivatePkcs8KeyDer;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio_rustls::TlsAcceptor;

use crate::client::ClientTimings;
use crate::client::SharedTransport;
use crate::client::transport::Transport;
use crate::id::ClusterId;
use crate::tls::CertFingerprint;
use crate::tls::PinnedTls;
use crate::tls::TlsIdentity;
use crate::tls::TlsTrust;

/// A node of the test. It counts the requests it is given; one that cannot be reached
/// counts the connections it lets in.
pub(crate) struct Node {
    pub(crate) address: String,
    pub(crate) asked: Arc<AtomicUsize>,
}

/// What a node answers to the request it is given `n`th, of which it sees the body: the
/// bytes of a node reply, or nothing, to say nothing at all.
pub(crate) type Answer = Arc<dyn Fn(usize, &[u8]) -> Option<Vec<u8>> + Send + Sync>;

/// The identity of every node of the test, and what trusts it: the one client.
pub(crate) fn identities() -> (PinnedTls, PinnedTls) {
    let CertifiedKey {
        cert: node_cert,
        signing_key: node_key,
    } = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()])
        .expect("rcgen signs a certificate");
    let CertifiedKey {
        cert: client_cert,
        signing_key: client_key,
    } = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()])
        .expect("rcgen signs a certificate");
    let key = |der: Vec<u8>| PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(der));
    let node = TlsIdentity::new(node_cert.der().clone(), key(node_key.serialize_der()));
    let client = TlsIdentity::new(client_cert.der().clone(), key(client_key.serialize_der()));
    let node_fingerprint = CertFingerprint::of(node_cert.der());
    let client_fingerprint = CertFingerprint::of(client_cert.der());
    (
        PinnedTls::new(node, TlsTrust::of([client_fingerprint])),
        PinnedTls::new(client, TlsTrust::of([node_fingerprint])),
    )
}

/// Start a node of the test, which answers as `answer` says.
pub(crate) async fn node(identity: &PinnedTls, answer: Answer) -> Node {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("the node listens on the loopback interface");
    let address = listener
        .local_addr()
        .expect("a bound listener has an address")
        .to_string();
    let acceptor = TlsAcceptor::from(Arc::new(
        identity.server_config().expect("the node is configured"),
    ));
    let asked = Arc::new(AtomicUsize::new(0));
    tokio::spawn({
        let asked = Arc::clone(&asked);
        async move {
            while let Ok((socket, _)) = listener.accept().await {
                let acceptor = acceptor.clone();
                let answer = Arc::clone(&answer);
                let asked = Arc::clone(&asked);
                tokio::spawn(async move {
                    let Ok(stream) = acceptor.accept(socket).await else {
                        return;
                    };
                    serve(stream, answer, asked).await;
                });
            }
        }
    });
    Node { address, asked }
}

/// Read one request of `stream`, and answer it as `answer` says.
async fn serve(mut stream: TlsStream, answer: Answer, asked: Arc<AtomicUsize>) {
    let mut request = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let Ok(read) = stream.read(&mut chunk).await else {
            return;
        };
        if read == 0 {
            return;
        }
        request.extend_from_slice(&chunk[..read]);
        if let Some(end) = request.windows(4).position(|window| window == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&request[..end]).to_ascii_lowercase();
            let length: usize = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length:"))
                .map_or(0, |value| value.trim().parse().expect("a length"));
            if request.len() >= end + 4 + length {
                break;
            }
        }
    }
    let given = asked.fetch_add(1, Ordering::SeqCst) + 1;
    // The loop above ends only once the end of the head is found, and the body with
    // it read.
    let end = request
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("the head of the request ended");
    let body = &request[end + 4..];
    let Some(reply) = answer(given, body) else {
        // The node says nothing until the client gives up on it.
        while let Ok(read) = stream.read(&mut chunk).await {
            if read == 0 {
                break;
            }
        }
        return;
    };
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        reply.len()
    );
    let _ = stream.write_all(head.as_bytes()).await;
    let _ = stream.write_all(&reply).await;
    let _ = stream.shutdown().await;
}

/// A node that cannot be reached: a listener that lets a connection in and then says
/// nothing, so that the handshake of the client to it never completes, and no request
/// is sent. What it counts is the connections it let in.
pub(crate) async fn unreachable() -> Node {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("the node listens on the loopback interface");
    let address = listener
        .local_addr()
        .expect("a bound listener has an address")
        .to_string();
    let let_in = Arc::new(AtomicUsize::new(0));
    tokio::spawn({
        let let_in = Arc::clone(&let_in);
        async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let_in.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut said = [0u8; 1024];
                    // Until the client gives up on the connection.
                    loop {
                        match socket.read(&mut said).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => {}
                        }
                    }
                });
            }
        }
    });
    Node {
        address,
        asked: let_in,
    }
}

/// The stream of a node of the test, after the handshake.
type TlsStream = tokio_rustls::server::TlsStream<TcpStream>;

/// A transport that reaches `nodes` through a client trusting the node identity.
pub(crate) fn reaching(
    nodes: &[&Node],
    client: &PinnedTls,
    cluster: ClusterId,
    attempt: Duration,
    pause: Duration,
) -> SharedTransport {
    let timings = ClientTimings {
        attempt_timeout: attempt,
        retry_pause: pause,
        ..ClientTimings::default()
    };
    let http = reqwest::Client::builder()
        .use_preconfigured_tls(client.client_config().expect("the client is configured"))
        .connect_timeout(timings.connect_timeout())
        .no_proxy()
        .build()
        .expect("the client is built");
    Arc::new(Transport::new(
        http,
        cluster,
        nodes.iter().map(|node| node.address.clone()).collect(),
        timings,
    ))
}

/// How many requests the node was given.
pub(crate) fn asked(node: &Node) -> usize {
    node.asked.load(Ordering::SeqCst)
}
