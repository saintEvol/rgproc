//! A TCP proxy in front of one listener of one voter, the client listener or the
//! Raft listener. It forwards what the client sends and can hold back what the voter
//! answers: one response, or every response from a moment on, which isolates a client
//! as a network partition would. It can hold back what the client sends too, from one
//! request on, so that the voter never hears of it.
//!
//! The proxy cannot read what is encrypted, so it tells the messages of the HTTP
//! connection apart by the headers of the TLS records: in TLS 1.3 the first encrypted
//! record of the client ends the handshake and is no request, every encrypted record
//! of the client after that begins a request unless one is under way, and the first
//! encrypted record the voter sends after the first of those is the beginning of the
//! response. A response held back is the end of what the connection carries back.
//! Pauses are not looked at, so two requests that follow each other at once are two.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;

use bytes::Bytes;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::io::split;
use tokio::net::TcpListener;
use tokio::net::TcpStream;

use crate::support::blackhole_policy::Policy;
use crate::support::tls_records::APPLICATION_DATA;
use crate::support::tls_records::Records;

/// The proxy between one client and one voter.
pub(crate) struct ReplyBlackhole {
    /// The address the client uses instead of the address of the voter.
    pub(crate) address: String,
    policy: Arc<Mutex<Policy>>,
}

impl ReplyBlackhole {
    /// Forward everything between the client and the voter at `target`.
    pub(crate) fn start(target: &str) -> Self {
        let std_listener = std::net::TcpListener::bind("127.0.0.1:0")
            .expect("the proxy listens on the loopback interface");
        let address = std_listener
            .local_addr()
            .expect("a bound listener has an address")
            .to_string();
        std_listener
            .set_nonblocking(true)
            .expect("the listener moves to the runtime");
        let listener = TcpListener::from_std(std_listener).expect("the runtime takes the listener");
        let policy = Arc::new(Mutex::new(Policy::default()));
        let target = target.to_owned();
        let relayed = Arc::clone(&policy);
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                // While every reply is held back, a new connection is let go at once:
                // the voter is not reached through here.
                if relayed
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .everything
                {
                    continue;
                }
                tokio::spawn(serve(client, target.clone(), Arc::clone(&relayed)));
            }
        });
        Self { address, policy }
    }

    /// Hold back the reply to the request the client sends `number`th on a
    /// connection, counting from 1. The request itself reaches the voter.
    pub(crate) fn discard_reply_to(&self, number: u64) {
        self.lock().discarded.push(number);
    }

    /// Hold back the response the voter sends next, once. The request reaches the
    /// voter, which may apply it, and the caller hears nothing of what became of it
    /// until it asks again.
    pub(crate) fn hold_next_reply(&self) {
        self.lock().next = true;
    }

    /// From the request numbered `number` on, counting over every connection from 1,
    /// let no request reach the voter. The requests before it go through, as do the
    /// replies to them. What the client sends in the same bytes as the first bytes of
    /// a request that is held does not reach the voter either.
    pub(crate) fn hold_requests_from(&self, number: u64) {
        self.lock().hold_requests_from = Some(number);
    }

    /// Hold back every reply from now on, and let no new connection stay: the voter no
    /// longer reaches the client.
    pub(crate) fn discard_every_reply(&self) {
        self.lock().everything = true;
    }

    /// Let replies through again, and keep new connections again. A connection whose
    /// replies were held back stays that way.
    pub(crate) fn restore(&self) {
        self.lock().everything = false;
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Policy> {
        self.policy.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Relay one client connection.
///
/// The client sends one request at a time. A reply the proxy holds back is the end of
/// what this connection carries back: from then on the voter's bytes are read no more,
/// as if the line went dead in one direction.
async fn serve(client: TcpStream, target: String, policy: Arc<Mutex<Policy>>) {
    let Ok(voter) = TcpStream::connect(&target).await else {
        return;
    };
    let (mut client_read, mut client_write) = split(client);
    let (mut voter_read, mut voter_write) = split(voter);
    let mut request = vec![0u8; 16 * 1024];
    let mut reply = vec![0u8; 16 * 1024];
    let mut from_client = Records::default();
    let mut from_voter = Records::default();
    // The first encrypted record of the client ends the handshake: it is no request.
    let mut client_encrypted = 0usize;
    // The first encrypted record of the voter is its half of the handshake, and is no
    // response. The tickets it issues come next, close to the first request of the
    // client: should they follow it, they are taken for the response and held in its
    // place, and the reply is lost all the same.
    let mut voter_encrypted = 0usize;
    // A request was sent that the voter has not begun to answer.
    let mut outstanding = false;
    // The responses the voter began on this connection.
    let mut responses = 0u64;
    // Whether the voter's replies are held back for good on this connection.
    let mut held = false;
    // Whether a request that is held began on this connection: what the client sends
    // is read no more.
    let mut holding = false;

    loop {
        tokio::select! {
            read = client_read.read(&mut request), if !holding => {
                match read {
                    Ok(0) | Err(_) => return,
                    Ok(sent) => {
                        let mut begins = false;
                        for kind in from_client.take(&Bytes::copy_from_slice(&request[..sent])) {
                            if kind != APPLICATION_DATA {
                                continue;
                            }
                            client_encrypted += 1;
                            if client_encrypted == 1 {
                                continue;
                            }
                            // Every encrypted record after the first begins a request,
                            // unless the record before it began one that is not answered
                            // yet: a request may take several records.
                            if !outstanding {
                                outstanding = true;
                                begins = true;
                            }
                        }
                        // A request begins in these bytes. Whether it is one the test
                        // held back is counted over every connection, under the lock,
                        // which is let go before anything is awaited.
                        let hold = begins && {
                            let mut policy = policy.lock().unwrap_or_else(PoisonError::into_inner);
                            policy.seen += 1;
                            policy
                                .hold_requests_from
                                .is_some_and(|from| policy.seen >= from)
                        };
                        if hold {
                            holding = true;
                            continue;
                        }
                        if voter_write.write_all(&request[..sent]).await.is_err() {
                            return;
                        }
                    }
                }
            }
            read = voter_read.read(&mut reply), if !held => {
                match read {
                    Ok(0) | Err(_) => return,
                    Ok(sent) => {
                        let bytes = Bytes::copy_from_slice(&reply[..sent]);
                        // Whether these bytes begin the response to the request under
                        // way, and whether that response is held back. Decided under the
                        // lock, which is let go before anything is awaited.
                        let hold = {
                            let mut policy = policy.lock().unwrap_or_else(PoisonError::into_inner);
                            if policy.everything {
                                true
                            } else {
                                let mut begins_response = false;
                                for kind in from_voter.take(&bytes) {
                                    if kind != APPLICATION_DATA {
                                        continue;
                                    }
                                    voter_encrypted += 1;
                                    if voter_encrypted > 1 && outstanding && !begins_response {
                                        begins_response = true;
                                    }
                                }
                                if begins_response {
                                    outstanding = false;
                                    responses += 1;
                                    let next = std::mem::take(&mut policy.next);
                                    next || policy.discarded.contains(&responses)
                                } else {
                                    false
                                }
                            }
                        };
                        if hold {
                            held = true;
                            continue;
                        }
                        if client_write.write_all(&reply[..sent]).await.is_err() {
                            return;
                        }
                    }
                }
            }
        }
    }
}
