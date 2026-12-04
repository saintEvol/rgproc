//! One HTTPS request per attempt, with the pinned TLS setting.

use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use futures::Stream;
use reqwest::Client as HttpClient;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::client::LeaderRouter;
use crate::client::attempt::Attempt;
use crate::client::attempt_failure::AttemptFailure;
use crate::client::client_timings::ClientTimings;
use crate::client::frame_error::FrameError;
use crate::host_port::is_host_port;
use crate::id::ClusterId;
use crate::protocol::NodeReply;
use crate::protocol::PATH_WATCH;
use crate::protocol::WatchFrame;

/// Sends requests to directory nodes and keeps the route to the leader.
#[derive(Debug)]
pub(crate) struct Transport {
    http: HttpClient,
    pub(crate) router: LeaderRouter,
    pub(crate) cluster: ClusterId,
    pub(crate) timings: ClientTimings,
}

/// A stream of decoded watch frames.
pub(crate) type WatchStream = Pin<Box<dyn Stream<Item = Result<WatchFrame, FrameError>> + Send>>;

impl Transport {
    pub(crate) fn new(
        http: HttpClient,
        cluster: ClusterId,
        seeds: Vec<String>,
        timings: ClientTimings,
    ) -> Self {
        Self {
            http,
            router: LeaderRouter::new(seeds),
            cluster,
            timings,
        }
    }

    /// Send `body` to one node and wait for its reply for at most `timeout`.
    pub(crate) async fn post_to<B, T>(
        &self,
        target: &str,
        path: &str,
        body: &B,
        timeout: Duration,
    ) -> Attempt<T>
    where
        B: Serialize + ?Sized,
        T: DeserializeOwned,
    {
        let url = match node_url(target, path) {
            Ok(url) => url,
            Err(error) => return Attempt::Failed(AttemptFailure::NotSent(error)),
        };
        let json = match serde_json::to_vec(body) {
            Ok(json) => json,
            Err(error) => {
                return Attempt::Failed(AttemptFailure::NotSent(format!(
                    "the request cannot be encoded: {error}"
                )));
            }
        };
        let request = self
            .http
            .post(&url)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(json)
            .timeout(timeout);

        // A failure to connect means nothing was sent, one that gave up on connecting
        // included: the client gives a connection a little less time than the attempt,
        // and its timeout is a failure to connect. The timeout of the request is
        // another matter: by then the request may be on its way. Any other failure
        // may have sent the request already, so whether the node took it stays
        // unknown. An attempt cut short by the time left for the operation, shorter
        // than a connection is given, is classed as one that may have been sent.
        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                return Attempt::Failed(Self::failure(&url, &error));
            }
        };

        let status = response.status();
        let bytes = match response.bytes().await {
            Ok(bytes) => bytes,
            Err(error) => {
                return Attempt::Failed(AttemptFailure::MaybeSent(format!("{url}: {error}")));
            }
        };
        match serde_json::from_slice::<NodeReply<T>>(&bytes) {
            Ok(reply) => Attempt::Replied(reply),
            Err(error) => Attempt::Failed(AttemptFailure::MaybeSent(format!(
                "{url} answered {status} with a body that is not a node reply: {error}"
            ))),
        }
    }

    /// Open a watch stream on one node, waiting for its headers for at most `timeout`.
    pub(crate) async fn watch_on(
        &self,
        target: &str,
        request: &crate::protocol::WatchRequest,
        timeout: Duration,
    ) -> Result<WatchStream, AttemptFailure> {
        let url = match node_url(target, PATH_WATCH) {
            Ok(url) => url,
            Err(error) => return Err(AttemptFailure::NotSent(error)),
        };
        // A request timeout of the client would also cut the stream of frames. The
        // timeout here ends once the headers arrive; the stream then runs until either
        // side closes it. It is the time of an attempt, which a connection gets less
        // of: a connection that never completes is a failure to connect, then, and not
        // a request that may have been sent.
        let response = tokio::time::timeout(timeout, self.http.post(&url).json(request).send())
            .await
            .map_err(|error| AttemptFailure::MaybeSent(format!("{url}: {error}")))?
            .map_err(|error| Self::failure(&url, &error))?;
        let status = response.status();
        if status != reqwest::StatusCode::OK {
            return Err(AttemptFailure::MaybeSent(format!(
                "{url} answered {status} to a watch"
            )));
        }
        Ok(Box::pin(frames(response)))
    }

    /// Classify a failed request by whether it could have reached the node. A request
    /// that could not even be built was not sent, any more than one whose connection
    /// failed.
    fn failure(url: &str, error: &reqwest::Error) -> AttemptFailure {
        if error.is_connect() || error.is_builder() {
            AttemptFailure::NotSent(format!("{url}: {error}"))
        } else {
            AttemptFailure::MaybeSent(format!("{url}: {error}"))
        }
    }
}

/// Decode the newline delimited JSON frames of a watch response.
fn frames(response: reqwest::Response) -> impl Stream<Item = Result<WatchFrame, FrameError>> {
    let mut chunks = response.bytes_stream();
    let mut buffer: Vec<u8> = Vec::new();
    futures::stream::poll_fn(move |context| {
        loop {
            if let Some(position) = buffer.iter().position(|byte| *byte == b'\n') {
                let line: Vec<u8> = buffer.drain(..=position).collect();
                let frame = serde_json::from_slice(&line[..line.len() - 1])
                    .map_err(|error| FrameError::Decode(error.to_string()));
                return Poll::Ready(Some(frame));
            }
            match Pin::new(&mut chunks).poll_next(context) {
                Poll::Ready(Some(Ok(chunk))) => buffer.extend_from_slice(&chunk),
                Poll::Ready(Some(Err(error))) => {
                    return Poll::Ready(Some(Err(FrameError::Transport(error.to_string()))));
                }
                Poll::Ready(None) => {
                    return Poll::Ready(if buffer.is_empty() {
                        None
                    } else {
                        Some(Err(FrameError::Truncated))
                    });
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    })
}

/// The URL of `path` on the node `target` names.
///
/// `target` is an address a caller gave as a seed, or one a node handed out as its
/// leader. One that is not a host and a port sends nothing: no request was made, and
/// none went anywhere else. Whatever passes [`is_host_port`] makes a URL of that host
/// at that port and of nothing else.
fn node_url(target: &str, path: &str) -> Result<String, String> {
    if !is_host_port(target) {
        return Err(format!("{target:?} names no node"));
    }
    Ok(format!("https://{target}{path}"))
}

/// A transport is shared by every request and stream of one client.
pub(crate) type SharedTransport = Arc<Transport>;

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::time::Instant;

    use super::Transport;
    use super::node_url;
    use crate::client::ClientTimings;
    use crate::client::attempt::Attempt;
    use crate::id::ClusterId;

    #[test]
    fn a_target_that_names_no_node_makes_no_url() {
        assert_eq!(
            node_url("127.0.0.1:7000", "/v1/whereis").as_deref(),
            Ok("https://127.0.0.1:7000/v1/whereis")
        );
        assert_eq!(
            node_url("directory.example:443", "/v1/status").as_deref(),
            Ok("https://directory.example:443/v1/status")
        );

        // An address with a path, a user or a bad port in it would send the request
        // somewhere else. Nothing is sent for it.
        for target in [
            "leader:443/elsewhere",
            "user@directory.example:443",
            "directory.example:99999",
            "directory.example:+443",
            "::1:7000",
            "directory.example:443:443",
            "directory|elsewhere:443",
            "[:::]:7000",
            "directory.example:443 ",
            "directory.example",
            "",
        ] {
            assert!(
                node_url(target, "/v1/status").is_err(),
                "{target:?} names no node"
            );
        }
    }

    /// A listener that lets a connection in and then says nothing: the handshake of
    /// the client to it never completes. Nothing of a request is sent before the
    /// handshake does. Where it listens.
    async fn mute_listener() -> String {
        use tokio::io::AsyncReadExt;

        let std_listener =
            std::net::TcpListener::bind("127.0.0.1:0").expect("a listener that stays mute");
        let target = std_listener
            .local_addr()
            .expect("a bound listener has an address")
            .to_string();
        std_listener
            .set_nonblocking(true)
            .expect("the listener moves to the runtime");
        let listener = tokio::net::TcpListener::from_std(std_listener)
            .expect("the runtime takes the listener");
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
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
        });
        target
    }

    /// A transport of the timings of the test, which gives a connection less time
    /// than an attempt.
    fn transport_of(timings: ClientTimings, target: &str) -> Transport {
        let http = reqwest::Client::builder()
            .connect_timeout(timings.connect_timeout())
            .no_proxy()
            .build()
            .expect("the client is built");
        Transport::new(http, ClusterId::mint(), vec![target.to_owned()], timings)
    }

    /// The timings of the tests of a connection that never completes.
    fn brief() -> ClientTimings {
        ClientTimings {
            attempt_timeout: Duration::from_millis(300),
            ..ClientTimings::default()
        }
    }

    #[tokio::test]
    async fn a_connection_that_never_completes_its_handshake_means_nothing_was_sent() {
        use super::AttemptFailure;

        let target = mute_listener().await;
        let timings = brief();
        let transport = transport_of(timings, &target);

        // The attempt ends with the timeout of the connection, not with the timeout
        // of the request, which starts a moment earlier: the failure is one to
        // connect, and nothing was sent.
        let begun = Instant::now();
        let attempt: Attempt<serde_json::Value> = transport
            .post_to(
                &target,
                "/v1/status",
                &serde_json::json!({}),
                timings.attempt_timeout,
            )
            .await;
        assert!(
            matches!(attempt, Attempt::Failed(AttemptFailure::NotSent(_))),
            "a connection that never completed passed for a request that may have been sent: {attempt:?}"
        );
        assert!(begun.elapsed() >= timings.connect_timeout());
        assert!(begun.elapsed() < timings.attempt_timeout + Duration::from_secs(1));
    }

    #[tokio::test]
    async fn a_watch_whose_connection_never_completes_its_handshake_was_not_sent() {
        use super::AttemptFailure;

        let target = mute_listener().await;
        let timings = brief();
        let transport = transport_of(timings, &target);
        let cluster = transport.cluster;

        // The watch waits for the headers of its stream with the time of an attempt.
        // A connection that never completes ends earlier, as one that failed: nothing
        // was sent, and the watch asks the next node.
        let begun = Instant::now();
        let opened = transport
            .watch_on(
                &target,
                &crate::protocol::WatchRequest {
                    cluster,
                    name: crate::resource::ResourceName::parse("example.archive.writer")
                        .expect("a valid name"),
                },
                timings.attempt_timeout,
            )
            .await;
        assert!(
            matches!(opened, Err(AttemptFailure::NotSent(_))),
            "a connection that never completed passed for a watch that may have been asked: {:?}",
            opened.as_ref().err()
        );
        assert!(begun.elapsed() < timings.attempt_timeout);
    }

    #[test]
    fn a_request_that_could_not_be_built_was_not_sent() {
        use super::AttemptFailure;

        // A request reqwest refuses to build was sent nowhere, any more than one whose
        // connection failed. Nothing else is: the node may have had it.
        let unbuilt = reqwest::Client::new()
            .get("https://127.0.0.1:7000/v1/status")
            .header("x-directory", "a header value with a newline\n in it")
            .build()
            .expect_err("a header value with a newline is not built");
        assert!(unbuilt.is_builder(), "the error is one of the builder");
        assert!(matches!(
            Transport::failure("https://127.0.0.1:7000", &unbuilt),
            AttemptFailure::NotSent(_)
        ));
    }
}
